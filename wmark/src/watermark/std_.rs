use crossbeam_channel::{bounded, select, Receiver, Sender};
use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use smallvec_wrapper::MediumVec;
use std::{
  borrow::Cow,
  cmp::Reverse,
  collections::{hash_map::Entry, BinaryHeap, HashMap},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
};

use crate::{Closer, WaterMarkError};

type Result<T> = std::result::Result<T, WaterMarkError>;

#[derive(Debug)]
struct State {
  indices: BinaryHeap<Reverse<u64>>,
  // pending maps index to the number of pending mutations for this index.
  pending: HashMap<u64, i64>,
  waiters: HashMap<u64, MediumVec<Sender<()>>>,
  closer: Option<Receiver<()>>,
}

#[derive(Debug)]
struct Inner {
  done_until: CachePadded<AtomicU64>,
  last_index: CachePadded<AtomicU64>,
  name: Cow<'static, str>,
  state: Mutex<State>,
}

impl Inner {
  #[inline]
  fn process_one(&self, state: &mut State, idx: u64, done: bool) {
    let delta = if done { -1 } else { 1 };
    match state.pending.entry(idx) {
      Entry::Occupied(mut ent) => *ent.get_mut() += delta,
      Entry::Vacant(ent) => {
        ent.insert(delta);
        state.indices.push(Reverse(idx));
      }
    }

    // Update mark by going through all indices in order; and checking if they have
    // been done. Stop at the first index, which isn't done.
    let done_until = self.done_until.load(Ordering::SeqCst);
    assert!(
      done_until <= idx,
      "name: {}, done_until: {}, idx: {}",
      self.name,
      done_until,
      idx
    );

    let mut until = done_until;

    while let Some(&Reverse(min)) = state.indices.peek() {
      if let Some(&count) = state.pending.get(&min) {
        if count > 0 {
          break;
        }
      }
      // Even if done is called multiple times causing it to become
      // negative, we should still pop the index.
      state.indices.pop();
      state.pending.remove(&min);
      until = min;
    }

    if until != done_until {
      self.done_until.store(until, Ordering::SeqCst);

      if !state.waiters.is_empty() {
        if until - done_until <= state.waiters.len() as u64 {
          // Close channel and remove from waiters.
          for idx in done_until + 1..=until {
            let _ = state.waiters.remove(&idx);
          }
        } else {
          // Close and drop idx <= until channels.
          state.waiters.retain(|idx, _| *idx > until);
        }
      }
    }
  }
}

/// WaterMark is used to keep track of the minimum un-finished index. Typically, an index k becomes
/// finished or "done" according to a WaterMark once `done(k)` has been called
///  1. as many times as `begin(k)` has, AND
///  2. a positive number of times.
///
/// An index may also become "done" by calling `set_done_until` at a time such that it is not
/// inter-mingled with `begin/done` calls.
///
/// Since `done_until` and `last_index` addresses are passed to sync/atomic packages, we ensure that they
/// are 64-bit aligned by putting them at the beginning of the structure.
#[derive(Debug)]
pub struct WaterMark {
  inner: Arc<Inner>,
  initialized: bool,
}

impl WaterMark {
  /// Create a new WaterMark with the given name.
  ///
  /// **Note**: Before using the watermark, you must call `init` to initialize the watermark.
  #[inline]
  pub fn new(name: Cow<'static, str>) -> Self {
    Self {
      inner: Arc::new(Inner {
        done_until: CachePadded::new(AtomicU64::new(0)),
        last_index: CachePadded::new(AtomicU64::new(0)),
        name,
        state: Mutex::new(State {
          indices: BinaryHeap::new(),
          pending: HashMap::new(),
          waiters: HashMap::new(),
          closer: None,
        }),
      }),
      initialized: false,
    }
  }

  /// Returns the name of the watermark.
  #[inline(always)]
  pub fn name(&self) -> &str {
    self.inner.name.as_ref()
  }

  /// Initializes a WaterMark struct. MUST be called before using it.
  #[inline]
  pub fn init(&mut self, closer: Closer) {
    if self.initialized {
      return;
    }

    self.initialized = true;
    self.inner.state.lock().closer = Some(closer.listen());
    closer.done();
  }

  /// Sets the last index to the given value.
  #[inline]
  pub fn begin(&self, index: u64) -> Result<()> {
    self.check().map(|_| {
      self.inner.last_index.store(index, Ordering::SeqCst);
      let mut state = self.inner.state.lock();
      self.inner.process_one(&mut state, index, false);
    })
  }

  /// Works like [`begin`] but accepts multiple indices.
  #[inline]
  pub fn begin_many(&self, indices: MediumVec<u64>) -> Result<()> {
    if indices.is_empty() {
      return Ok(());
    }

    self.check().map(|_| {
      let last_index = *indices.last().unwrap();
      self.inner.last_index.store(last_index, Ordering::SeqCst);
      let mut state = self.inner.state.lock();
      for idx in indices {
        self.inner.process_one(&mut state, idx, false);
      }
    })
  }

  /// Sets a single index as done.
  #[inline]
  pub fn done(&self, index: u64) -> Result<()> {
    self.check().map(|_| {
      let mut state = self.inner.state.lock();
      self.inner.process_one(&mut state, index, true);
    })
  }

  /// Sets multiple indices as done.
  #[inline]
  pub fn done_many(&self, indices: MediumVec<u64>) -> Result<()> {
    if indices.is_empty() {
      return Ok(());
    }

    self.check().map(|_| {
      let mut state = self.inner.state.lock();
      for idx in indices {
        self.inner.process_one(&mut state, idx, true);
      }
    })
  }

  /// Returns the maximum index that has the property that all indices
  /// less than or equal to it are done.
  #[inline]
  pub fn done_until(&self) -> Result<u64> {
    self
      .check()
      .map(|_| self.inner.done_until.load(Ordering::SeqCst))
  }

  /// Sets the maximum index that has the property that all indices
  /// less than or equal to it are done.
  #[inline]
  pub fn set_done_util(&self, val: u64) -> Result<()> {
    self.check().map(|_| {
      let mut state = self.inner.state.lock();
      self.inner.done_until.store(val, Ordering::SeqCst);
      if !state.waiters.is_empty() {
        state.waiters.retain(|idx, _| *idx > val);
      }
    })
  }

  /// Returns the last index for which `begin` has been called.
  #[inline]
  pub fn last_index(&self) -> Result<u64> {
    self
      .check()
      .map(|_| self.inner.last_index.load(Ordering::SeqCst))
  }

  /// Waits until the given index is marked as done.
  #[inline]
  pub fn wait_for_mark(&self, index: u64) -> Result<()> {
    self.check()?;
    if self.inner.done_until.load(Ordering::SeqCst) >= index {
      return Ok(());
    }

    let (wait_rx, closer_rx) = {
      let mut state = self.inner.state.lock();
      if self.inner.done_until.load(Ordering::SeqCst) >= index {
        return Ok(());
      }
      let (wait_tx, wait_rx) = bounded(1);
      state.waiters.entry(index).or_default().push(wait_tx);
      (wait_rx, state.closer.clone())
    };

    if let Some(closer_rx) = closer_rx {
      select! {
        recv(wait_rx) -> _ => {},
        recv(closer_rx) -> _ => {},
      }
    } else {
      let _ = wait_rx.recv();
    }
    Ok(())
  }

  #[inline]
  fn check(&self) -> Result<()> {
    if !self.initialized {
      return Err(WaterMarkError::Uninitialized);
    }
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn init_and_close<F>(f: F)
  where
    F: FnOnce(&WaterMark),
  {
    let closer = Closer::new(1);

    let mut watermark = WaterMark::new("watermark".into());
    watermark.init(closer.clone());
    assert_eq!(watermark.name(), "watermark");

    f(&watermark);

    closer.signal_and_wait();
  }

  #[test]
  fn test_basic() {
    init_and_close(|_| {});
  }

  #[test]
  fn test_begin_done() {
    init_and_close(|watermark| {
      watermark.begin(1).unwrap();
      watermark.begin_many([2, 3].into_iter().collect()).unwrap();

      watermark.done(1).unwrap();
      watermark.done_many([2, 3].into_iter().collect()).unwrap();
    });
  }

  #[test]
  fn test_wait_for_mark() {
    init_and_close(|watermark| {
      watermark
        .begin_many([1, 2, 3].into_iter().collect())
        .unwrap();
      watermark.done_many([2, 3].into_iter().collect()).unwrap();

      assert_eq!(watermark.done_until().unwrap(), 0);

      watermark.done(1).unwrap();
      watermark.wait_for_mark(1).unwrap();
      watermark.wait_for_mark(3).unwrap();
      assert_eq!(watermark.done_until().unwrap(), 3);
    });
  }

  #[test]
  fn test_last_index() {
    init_and_close(|watermark| {
      watermark
        .begin_many([1, 2, 3].into_iter().collect())
        .unwrap();
      watermark.done_many([2, 3].into_iter().collect()).unwrap();

      assert_eq!(watermark.last_index().unwrap(), 3);
    });
  }

  #[test]
  fn test_done_until() {
    init_and_close(|watermark| {
      watermark.set_done_util(1).unwrap();
      assert_eq!(watermark.done_until().unwrap(), 1);
    });
  }

  #[test]
  fn test_multiple_singles() {
    let closer = Closer::default();
    closer.signal();
    closer.signal();
    closer.signal_and_wait();

    let closer = Closer::new(1);
    closer.done();
    closer.signal_and_wait();
    closer.signal_and_wait();
    closer.signal();
  }

  #[test]
  fn test_closer() {
    let closer = Closer::new(1);
    let tc = closer.clone();
    std::thread::spawn(move || {
      if let Err(err) = tc.listen().recv() {
        eprintln!("err: {}", err);
      }
      tc.done();
    });
    closer.signal_and_wait();
  }

  #[test]
  fn test_closer_() {
    use core::time::Duration;
    use crossbeam_channel::unbounded;

    let (tx, rx) = unbounded();

    let c = Closer::default();

    for _ in 0..10 {
      let c = c.clone();
      let tx = tx.clone();
      std::thread::spawn(move || {
        assert!(c.listen().recv().is_err());
        tx.send(()).unwrap();
      });
    }
    c.signal();
    for _ in 0..10 {
      rx.recv_timeout(Duration::from_millis(1000)).unwrap();
    }
  }

  #[test]
  fn test_wait_for_mark_unblocks_on_done() {
    use core::time::Duration;
    use std::sync::mpsc;

    let closer = Closer::new(1);
    let mut wm = WaterMark::new("wait-done".into());
    wm.init(closer.clone());
    wm.begin(1).unwrap();

    let inner = wm.inner.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
      let waiter_wm = WaterMark {
        inner,
        initialized: true,
      };
      started_tx.send(()).unwrap();
      waiter_wm.wait_for_mark(1).unwrap();
      done_tx.send(()).unwrap();
    });

    started_rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(10));
    assert!(done_rx.try_recv().is_err());

    wm.done(1).unwrap();
    done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert_eq!(wm.done_until().unwrap(), 1);

    handle.join().unwrap();
    closer.signal_and_wait();
  }

  #[test]
  fn test_wait_for_mark_unblocks_on_closer_signal() {
    use core::time::Duration;
    use std::sync::mpsc;

    let closer = Closer::new(1);
    let mut wm = WaterMark::new("wait-close".into());
    wm.init(closer.clone());
    wm.begin(1).unwrap();

    let inner = wm.inner.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
      let waiter_wm = WaterMark {
        inner,
        initialized: true,
      };
      started_tx.send(()).unwrap();
      waiter_wm.wait_for_mark(1).unwrap();
      done_tx.send(()).unwrap();
    });

    started_rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(10));
    assert!(done_rx.try_recv().is_err());

    closer.signal();
    done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    handle.join().unwrap();
    closer.wait();
  }

  #[test]
  fn test_set_done_util_wakes_waiters() {
    use core::time::Duration;
    use std::sync::mpsc;

    let closer = Closer::new(1);
    let mut wm = WaterMark::new("set-done-util".into());
    wm.init(closer.clone());
    wm.begin(5).unwrap();

    let inner = wm.inner.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
      let waiter_wm = WaterMark {
        inner,
        initialized: true,
      };
      started_tx.send(()).unwrap();
      waiter_wm.wait_for_mark(5).unwrap();
      done_tx.send(()).unwrap();
    });

    started_rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(10));
    assert!(done_rx.try_recv().is_err());

    wm.set_done_util(5).unwrap();
    done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert_eq!(wm.done_until().unwrap(), 5);

    handle.join().unwrap();
    closer.signal_and_wait();
  }

  #[test]
  fn test_out_of_order_and_duplicate_done() {
    init_and_close(|watermark| {
      watermark
        .begin_many([1, 2, 3, 4].into_iter().collect())
        .unwrap();
      watermark.done(2).unwrap();
      watermark.done(2).unwrap();
      watermark.done(4).unwrap();
      watermark.done(3).unwrap();
      assert_eq!(watermark.done_until().unwrap(), 0);

      watermark.done(1).unwrap();
      assert_eq!(watermark.done_until().unwrap(), 4);
    });
  }

  #[test]
  fn test_uninitialized_returns_err() {
    let wm = WaterMark::new("uninit".into());
    assert!(wm.begin(1).is_err());
    assert!(wm.done(1).is_err());
    assert!(wm.done_until().is_err());
    assert!(wm.wait_for_mark(1).is_err());
    assert!(wm.set_done_util(1).is_err());
  }
}
