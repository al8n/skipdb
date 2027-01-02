use core::ops::AddAssign;
use std::{borrow::Cow, collections::VecDeque};

use parking_lot::{Mutex, MutexGuard};
use txn_core::sync::Cm;

use wmark::{Closer, WaterMark};

#[derive(Debug)]
pub(super) struct OracleInner<C> {
  next_txn_ts: u64,

  last_cleanup_ts: u64,

  /// Contains all committed writes (contains fingerprints
  /// of keys written and their latest commit counter).
  pub(super) committed_txns: VecDeque<CommittedTxn<C>>,
}

pub(super) enum CreateCommitTimestampResult<C> {
  Timestamp(u64),
  Conflict(Option<C>),
}

#[derive(Debug)]
pub(super) struct Oracle<C> {
  // write_serialize_lock is for ensuring that transactions go to the write
  // channel in the same order as their commit timestamps.
  pub(super) write_serialize_lock: Mutex<()>,

  pub(super) inner: Mutex<OracleInner<C>>,

  /// Used by DB
  pub(super) read_mark: WaterMark,

  /// Used to block new transaction, so all previous commits are visible to a new read.
  pub(super) txn_mark: WaterMark,

  /// closer is used to stop watermarks.
  closer: Closer,
}

impl<C> Oracle<C>
where
  C: Cm,
{
  pub(super) fn new_commit_ts(
    &self,
    done_read: &mut bool,
    read_ts: u64,
    mut conflict_manager: Option<C>,
  ) -> CreateCommitTimestampResult<C> {
    let mut inner = self.inner.lock();

    let conflict_manager = conflict_manager.take().unwrap();

    if let Some(last) = inner.committed_txns.back() {
      // committed_txns is appended in strictly ascending ts order.
      // If the newest committed_txn.ts is <= read_ts, all committed txns
      // finished before the current transaction started and cannot conflict.
      if last.ts > read_ts {
        let start = inner
          .committed_txns
          .partition_point(|txn| txn.ts <= read_ts);
        for committed_txn in inner.committed_txns.range(start..) {
          if let Some(old_conflict_manager) = &committed_txn.conflict_manager {
            if conflict_manager.has_conflict(old_conflict_manager) {
              return CreateCommitTimestampResult::Conflict(Some(conflict_manager));
            }
          }
        }
      }
    }

    let ts = {
      if !*done_read {
        self.read_mark.done(read_ts).unwrap();
        *done_read = true;
      }

      self.cleanup_committed_transactions(true, &mut inner);

      // This is the general case, when user doesn't specify the read and commit ts.
      let ts = inner.next_txn_ts;
      inner.next_txn_ts += 1;
      self.txn_mark.begin(ts).unwrap();
      ts
    };

    assert!(ts >= inner.last_cleanup_ts);

    // We should ensure that txns are not added to o.committedTxns slice when
    // conflict detection is disabled otherwise this slice would keep growing.
    inner.committed_txns.push_back(CommittedTxn {
      ts,
      conflict_manager: Some(conflict_manager),
    });

    CreateCommitTimestampResult::Timestamp(ts)
  }

  #[inline]
  fn cleanup_committed_transactions(
    &self,
    detect_conflicts: bool,
    inner: &mut MutexGuard<OracleInner<C>>,
  ) {
    if !detect_conflicts {
      // When detectConflicts is set to false, we do not store any
      // committedTxns and so there's nothing to clean up.
      return;
    }

    let max_read_ts = self.read_mark.done_until().unwrap();

    assert!(max_read_ts >= inner.last_cleanup_ts);

    // do not run clean up if the max_read_ts (read timestamp of the
    // oldest transaction that is still in flight) has not increased
    if max_read_ts == inner.last_cleanup_ts {
      return;
    }

    inner.last_cleanup_ts = max_read_ts;

    while let Some(front) = inner.committed_txns.front() {
      if front.ts <= max_read_ts {
        inner.committed_txns.pop_front();
      } else {
        break;
      }
    }
  }
}

impl<C> Oracle<C> {
  #[inline]
  pub fn new(
    read_mark_name: Cow<'static, str>,
    txn_mark_name: Cow<'static, str>,
    next_txn_ts: u64,
  ) -> Self {
    let closer = Closer::new(2);
    let mut orc = Self {
      write_serialize_lock: Mutex::new(()),
      inner: Mutex::new(OracleInner {
        next_txn_ts,
        last_cleanup_ts: 0,
        committed_txns: VecDeque::new(),
      }),
      read_mark: WaterMark::new(read_mark_name),
      txn_mark: WaterMark::new(txn_mark_name),
      closer,
    };

    orc.read_mark.init(orc.closer.clone());
    orc.txn_mark.init(orc.closer.clone());
    orc
  }

  #[inline]
  pub(super) fn read_ts(&self) -> u64 {
    let read_ts = {
      let inner = self.inner.lock();

      let read_ts = inner.next_txn_ts - 1;
      self.read_mark.begin(read_ts).unwrap();
      read_ts
    };

    // Wait for all txns which have no conflicts, have been assigned a commit
    // timestamp and are going through the write to value log and LSM tree
    // process. Not waiting here could mean that some txns which have been
    // committed would not be read.
    if let Err(e) = self.txn_mark.wait_for_mark(read_ts) {
      panic!("{e}");
    }
    read_ts
  }

  #[inline]
  pub(super) fn increment_next_ts(&self) {
    self.inner.lock().next_txn_ts.add_assign(1);
  }

  #[inline]
  pub(super) fn discard_at_or_below(&self) -> u64 {
    self.read_mark.done_until().unwrap()
  }

  #[inline]
  pub(super) fn done_read(&self, read_ts: u64) {
    self.read_mark.done(read_ts).unwrap();
  }

  #[inline]
  pub(super) fn done_commit(&self, cts: u64) {
    self.txn_mark.done(cts).unwrap();
  }

  #[inline]
  fn stop(&self) {
    self.closer.signal_and_wait();
  }
}

impl<S> Drop for Oracle<S> {
  fn drop(&mut self) {
    self.stop();
  }
}

#[derive(Debug)]
pub(super) struct CommittedTxn<C> {
  ts: u64,
  /// Keeps track of the entries written at timestamp ts.
  conflict_manager: Option<C>,
}

#[cfg(test)]
mod tests {
  use std::collections::hash_map::RandomState;

  use txn_core::sync::{Cm, HashCm, HashCmOptions};

  use super::*;

  fn make_cm(hasher: &RandomState, reads: &[u64], writes: &[u64]) -> HashCm<u64> {
    let mut cm = HashCm::new(HashCmOptions::new(hasher.clone())).unwrap();
    for k in reads {
      cm.mark_read(k);
    }
    for k in writes {
      cm.mark_conflict(k);
    }
    cm
  }

  #[test]
  fn oracle_partition_point_and_prefix_cleanup() {
    let hasher = RandomState::new();
    let orc = Oracle::<HashCm<u64>>::new("test.read".into(), "test.txn".into(), 0);
    orc.read_mark.done(0).unwrap();
    orc.txn_mark.done(0).unwrap();
    orc.increment_next_ts();

    // Hold a long-lived reader at read_ts = 0 so committed_txns accumulates.
    let held_read_ts = orc.read_ts();
    assert_eq!(held_read_ts, 0);

    // Commit 16 sequential transactions (ts = 1..=16), writing key = ts.
    for i in 1..=16u64 {
      let rts = orc.read_ts();
      let mut done_read = false;
      let cm = make_cm(&hasher, &[i + 1000], &[i]);
      match orc.new_commit_ts(&mut done_read, rts, Some(cm)) {
        CreateCommitTimestampResult::Timestamp(ts) => {
          assert_eq!(ts, i);
          orc.done_commit(ts);
        }
        CreateCommitTimestampResult::Conflict(_) => panic!("unexpected conflict at {i}"),
      }
    }
    assert_eq!(orc.inner.lock().committed_txns.len(), 16);

    // A transaction reading key 8 at read_ts = 8 must NOT conflict with ts = 8 (ts <= read_ts).
    {
      let mut done_read = true;
      let cm = make_cm(&hasher, &[8], &[99]);
      match orc.new_commit_ts(&mut done_read, 8, Some(cm)) {
        CreateCommitTimestampResult::Timestamp(ts) => {
          assert_eq!(ts, 17);
          orc.done_commit(ts);
        }
        CreateCommitTimestampResult::Conflict(_) => panic!("ts <= read_ts must not conflict"),
      }
    }

    // A transaction reading key 9 at read_ts = 8 MUST conflict with ts = 9 (ts > read_ts).
    {
      let mut done_read = true;
      let cm = make_cm(&hasher, &[9], &[100]);
      assert!(matches!(
        orc.new_commit_ts(&mut done_read, 8, Some(cm)),
        CreateCommitTimestampResult::Conflict(Some(_))
      ));
    }

    // Release the held reader; next commit cleans up all entries with ts <= max_read_ts.
    orc.done_read(held_read_ts);
    let rts = orc.read_ts();
    let mut done_read = false;
    let cm = make_cm(&hasher, &[], &[200]);
    match orc.new_commit_ts(&mut done_read, rts, Some(cm)) {
      CreateCommitTimestampResult::Timestamp(ts) => {
        assert_eq!(ts, 18);
        orc.done_commit(ts);
      }
      CreateCommitTimestampResult::Conflict(_) => panic!("unexpected conflict on cleanup commit"),
    }
    assert_eq!(orc.inner.lock().committed_txns.len(), 1);
  }
}
