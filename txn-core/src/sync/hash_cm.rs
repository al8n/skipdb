use core::hash::{BuildHasher, BuildHasherDefault, Hasher};
use smallvec_wrapper::MediumVec;

use crate::DefaultHasher;

use super::*;

use indexmap::IndexSet;

const INLINE_CONFLICT_CAP: usize = 8;

/// Bijective 64-bit golden-ratio constant `floor(2^64 / phi)` (odd, coprime to 2^64).
const GOLDEN_RATIO_64: u64 = 0x9e37_79b9_7f4a_7c15;

#[derive(Clone, Default)]
struct FingerprintHasher(u64);

impl Hasher for FingerprintHasher {
  #[inline]
  fn finish(&self) -> u64 {
    // Bijective 64-bit mix so high bits (used by hashbrown control tags) and
    // low bits are well-distributed even if the caller's BuildHasher produces
    // low-entropy sequential fingerprints.
    let mut x = self.0.wrapping_mul(GOLDEN_RATIO_64);
    x ^= x >> 32;
    x
  }

  #[inline]
  fn write(&mut self, bytes: &[u8]) {
    let mut acc = self.0;
    for &b in bytes {
      acc = acc.wrapping_mul(0x1000_0000_01b3) ^ (b as u64);
    }
    self.0 = acc;
  }

  #[inline]
  fn write_u64(&mut self, i: u64) {
    self.0 = i;
  }
}

type FingerprintBuildHasher = BuildHasherDefault<FingerprintHasher>;

#[derive(Clone)]
enum ConflictKeys {
  Inline {
    len: u8,
    buf: [u64; INLINE_CONFLICT_CAP],
  },
  Spilled(IndexSet<u64, FingerprintBuildHasher>),
}

impl ConflictKeys {
  #[inline]
  fn new(capacity: Option<usize>) -> Self {
    match capacity {
      Some(cap) if cap > INLINE_CONFLICT_CAP => Self::Spilled(IndexSet::with_capacity_and_hasher(
        cap,
        FingerprintBuildHasher::default(),
      )),
      _ => Self::Inline {
        len: 0,
        buf: [0; INLINE_CONFLICT_CAP],
      },
    }
  }

  #[inline]
  fn is_empty(&self) -> bool {
    match self {
      Self::Inline { len, .. } => *len == 0,
      Self::Spilled(set) => set.is_empty(),
    }
  }

  #[inline]
  fn insert(&mut self, fp: u64) {
    match self {
      Self::Inline { len, buf } => {
        let count = *len as usize;
        if buf[..count].contains(&fp) {
          return;
        }
        if count < INLINE_CONFLICT_CAP {
          buf[count] = fp;
          *len = (count + 1) as u8;
          return;
        }
        let mut set = IndexSet::with_capacity_and_hasher(
          INLINE_CONFLICT_CAP * 2,
          FingerprintBuildHasher::default(),
        );
        for &existing in buf.iter() {
          set.insert(existing);
        }
        set.insert(fp);
        *self = Self::Spilled(set);
      }
      Self::Spilled(set) => {
        set.insert(fp);
      }
    }
  }

  #[inline]
  fn contains(&self, fp: u64) -> bool {
    match self {
      Self::Inline { len, buf } => buf[..*len as usize].contains(&fp),
      Self::Spilled(set) => set.contains(&fp),
    }
  }

  #[inline]
  fn clear(&mut self) {
    match self {
      Self::Inline { len, .. } => *len = 0,
      Self::Spilled(set) => set.clear(),
    }
  }
}

/// Options for the [`HashCm`].
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct HashCmOptions<S = DefaultHasher> {
  /// The hasher used by the conflict manager.
  pub hasher: S,
  /// The initialized capacity of the conflict manager.
  pub capacity: Option<usize>,
}

impl<S> HashCmOptions<S> {
  /// Creates a new `HashCmOptions` with the given hasher.
  #[inline]
  pub const fn new(hasher: S) -> Self {
    Self {
      hasher,
      capacity: None,
    }
  }

  /// Creates a new `HashCmOptions` with the given hasher and capacity.
  #[inline]
  pub const fn with_capacity(hasher: S, capacity: usize) -> Self {
    Self {
      hasher,
      capacity: Some(capacity),
    }
  }
}

/// A [`Cm`] conflict manager implementation that based on the [`Hash`](Hash).
pub struct HashCm<K, S = DefaultHasher> {
  hasher: S,
  reads: MediumVec<u64>,
  read_all: bool,
  conflict_keys: ConflictKeys,
  _k: core::marker::PhantomData<K>,
}

impl<K, S: Clone> Clone for HashCm<K, S> {
  fn clone(&self) -> Self {
    Self {
      hasher: self.hasher.clone(),
      reads: self.reads.clone(),
      read_all: self.read_all,
      conflict_keys: self.conflict_keys.clone(),
      _k: core::marker::PhantomData,
    }
  }
}

impl<K, S> Cm for HashCm<K, S>
where
  S: BuildHasher,
  K: Hash + Eq,
{
  type Error = core::convert::Infallible;
  type Key = K;
  type Options = HashCmOptions<S>;

  #[inline]
  fn new(options: Self::Options) -> Result<Self, Self::Error> {
    let reads = match options.capacity {
      Some(capacity) => MediumVec::with_capacity(capacity),
      None => MediumVec::new(),
    };
    Ok(Self {
      hasher: options.hasher,
      reads,
      read_all: false,
      conflict_keys: ConflictKeys::new(options.capacity),
      _k: core::marker::PhantomData,
    })
  }

  #[inline]
  fn mark_read(&mut self, key: &K) {
    if !self.read_all {
      let fp = self.hasher.hash_one(key);
      self.reads.push(fp);
    }
  }

  #[inline]
  fn mark_conflict(&mut self, key: &Self::Key) {
    let fp = self.hasher.hash_one(key);
    self.conflict_keys.insert(fp);
  }

  #[inline]
  fn has_conflict(&self, other: &Self) -> bool {
    if other.conflict_keys.is_empty() {
      return false;
    }

    if self.read_all {
      return true;
    }

    for &ro in self.reads.iter() {
      if other.conflict_keys.contains(ro) {
        return true;
      }
    }

    false
  }

  #[inline]
  fn rollback(&mut self) -> Result<(), Self::Error> {
    self.reads.clear();
    self.read_all = false;
    self.conflict_keys.clear();
    Ok(())
  }
}

impl<K, S> CmIter for HashCm<K, S>
where
  S: BuildHasher,
  K: Hash + Eq,
{
  fn mark_iter(&mut self) {
    self.read_all = true;
  }
}

impl<K, S> CmEquivalent for HashCm<K, S>
where
  S: BuildHasher,
  K: Hash + Eq,
{
  #[inline]
  fn mark_read_equivalent<Q>(&mut self, key: &Q)
  where
    Self::Key: core::borrow::Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    if !self.read_all {
      let fp = self.hasher.hash_one(key);
      self.reads.push(fp);
    }
  }

  #[inline]
  fn mark_conflict_equivalent<Q>(&mut self, key: &Q)
  where
    Self::Key: core::borrow::Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let fp = self.hasher.hash_one(key);
    self.conflict_keys.insert(fp);
  }
}

#[cfg(test)]
mod test {
  use std::collections::HashSet;

  use crate::sync::{CmEquivalent, CmIter};

  use super::{BuildHasher, Cm, HashCm, HashCmOptions, Hasher, INLINE_CONFLICT_CAP};

  #[derive(Clone, Copy, Default)]
  struct IdentityBuildHasher;

  #[derive(Default)]
  struct IdentityHasher(u64);

  impl Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
      self.0
    }

    fn write(&mut self, bytes: &[u8]) {
      let mut acc = self.0;
      for &b in bytes {
        acc = acc.wrapping_mul(257).wrapping_add(b as u64);
      }
      self.0 = acc;
    }

    fn write_u64(&mut self, i: u64) {
      self.0 = i;
    }
  }

  impl BuildHasher for IdentityBuildHasher {
    type Hasher = IdentityHasher;

    fn build_hasher(&self) -> Self::Hasher {
      IdentityHasher::default()
    }
  }

  #[test]
  fn test_hash_cm() {
    let mut cm = HashCm::<u64>::new(HashCmOptions::new(
      std::collections::hash_map::RandomState::new(),
    ))
    .unwrap();
    cm.mark_read(&1);
    cm.mark_read(&2);
    cm.mark_conflict(&3);
    let mut cm2 = cm.clone();
    cm2.mark_conflict_equivalent(&2);
    assert!(cm.has_conflict(&cm2));
  }

  #[test]
  fn test_hash_cm_inline_spill_duplicates_and_rollback() {
    let hasher = std::collections::hash_map::RandomState::new();
    let mut writer = HashCm::<u64>::new(HashCmOptions::with_capacity(
      hasher.clone(),
      INLINE_CONFLICT_CAP,
    ))
    .unwrap();

    // Fill inline buffer to capacity and re-insert duplicates.
    for k in 0..INLINE_CONFLICT_CAP as u64 {
      writer.mark_conflict(&k);
    }
    for k in 0..INLINE_CONFLICT_CAP as u64 {
      writer.mark_conflict(&k);
    }

    // Spill past inline capacity and verify all inline and spilled keys remain present.
    for k in INLINE_CONFLICT_CAP as u64..32 {
      writer.mark_conflict(&k);
    }

    let writer_clone = writer.clone();
    for k in 0..32u64 {
      let mut reader = HashCm::<u64>::new(HashCmOptions::new(hasher.clone())).unwrap();
      reader.mark_read(&k);
      assert!(reader.has_conflict(&writer));
      assert!(reader.has_conflict(&writer_clone));
    }

    let mut disjoint_reader = HashCm::<u64>::new(HashCmOptions::new(hasher.clone())).unwrap();
    disjoint_reader.mark_read(&999);
    assert!(!disjoint_reader.has_conflict(&writer));

    // Rollback clears spilled conflict keys and allows reuse.
    writer.rollback().unwrap();
    let mut reader = HashCm::<u64>::new(HashCmOptions::new(hasher)).unwrap();
    reader.mark_read(&0);
    assert!(!reader.has_conflict(&writer));
    writer.mark_conflict(&0);
    assert!(reader.has_conflict(&writer));
  }

  #[test]
  fn test_hash_cm_read_all_and_empty_peer() {
    let hasher = std::collections::hash_map::RandomState::new();
    let mut reader = HashCm::<u64>::new(HashCmOptions::new(hasher.clone())).unwrap();
    let mut empty_writer = HashCm::<u64>::new(HashCmOptions::new(hasher.clone())).unwrap();
    let mut non_empty_writer =
      HashCm::<u64>::new(HashCmOptions::with_capacity(hasher, 16)).unwrap();
    non_empty_writer.mark_conflict(&42);

    reader.mark_iter();
    reader.mark_read(&99);
    assert!(!reader.has_conflict(&empty_writer));
    assert!(reader.has_conflict(&non_empty_writer));

    // Rollback must reset read_all.
    reader.rollback().unwrap();
    assert!(!reader.has_conflict(&non_empty_writer));

    // Non-empty peer check after inserting into empty_writer.
    empty_writer.mark_conflict(&7);
    reader.mark_read(&7);
    assert!(reader.has_conflict(&empty_writer));
  }

  #[test]
  fn test_hash_cm_identity_hasher_parity() {
    for &n_writes in &[0u64, 1, 7, 8, 9, 32, 128] {
      let mut writer =
        HashCm::<u64, IdentityBuildHasher>::new(HashCmOptions::new(IdentityBuildHasher)).unwrap();
      let mut expected_writes = HashSet::new();
      for k in 0..n_writes {
        writer.mark_conflict(&k);
        expected_writes.insert(k);
      }

      for probe in [0u64, 7, 8, 9, 31, 127, 128, 255] {
        let mut reader =
          HashCm::<u64, IdentityBuildHasher>::new(HashCmOptions::new(IdentityBuildHasher)).unwrap();
        reader.mark_read_equivalent(&probe);
        assert_eq!(
          reader.has_conflict(&writer),
          expected_writes.contains(&probe),
          "mismatch for n_writes={n_writes} probe={probe}"
        );
      }
    }
  }
}
