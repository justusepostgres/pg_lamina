//! Flat open-addressing hash tables for integer keys.
//!
//! One contiguous `Vec<(key, value)>` with power-of-two capacity, linear probing and a
//! load factor of at most 65%. The slot is the top bits of `key * φ` (one multiply).
//! Each key type reserves one value as the "empty slot" marker; that key itself is still
//! valid and lives in a separate side slot, so every key can be stored.
//!
//! Callers that radix-partition keys before filling one table per partition must use
//! [`radix_256`] for the partition: it uses a different multiplier, so the partition bits
//! do not correlate with the table's slot bits (which would cluster every key of a
//! partition into a fraction of the table).

/// Golden-ratio multiplier of the slot hash.
const MIX: u64 = 0x9E37_79B9_7F4A_7C15;
/// Independent multiplier for [`radix_256`].
const RADIX_MIX: u64 = 0xBF58_476D_1CE4_E5B9;
/// Smallest table.
const MIN_CAP: usize = 16;
/// How many keys ahead the batched operations prefetch their home slot.
const PREFETCH_AHEAD: usize = 16;

/// Radix partition (0..256) of a 64-bit key, independent of the tables' slot hash.
#[inline]
pub(crate) fn radix_256(bits: u64) -> usize {
    (bits.wrapping_mul(RADIX_MIX) >> 56) as usize
}

/// A key with a reserved empty-slot marker.
pub(crate) trait FlatKey: Copy + Eq {
    /// The value that marks an empty slot (stored out of line when used as a key).
    const EMPTY: Self;
    /// 64 bits that identify the key for hashing.
    fn bits(self) -> u64;
}

impl FlatKey for i64 {
    const EMPTY: Self = i64::MIN;
    #[inline]
    fn bits(self) -> u64 {
        self as u64
    }
}

impl FlatKey for u64 {
    const EMPTY: Self = u64::MAX;
    #[inline]
    fn bits(self) -> u64 {
        self
    }
}

/// `(i64, i32)` pair key (16 bytes with padding, e.g. `(value, group key)`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct PairKey(pub(crate) i64, pub(crate) i32);

impl FlatKey for PairKey {
    const EMPTY: Self = PairKey(i64::MIN, i32::MIN);
    #[inline]
    fn bits(self) -> u64 {
        // The rotation keeps `(a, b)` and `(b, a)`-like patterns apart; the slot hash
        // multiplies afterwards.
        (self.0 as u64) ^ (self.1 as u32 as u64).rotate_left(29)
    }
}

/// Open-addressing map from `K` to `V`.
pub(crate) struct FlatMap<K: FlatKey, V: Copy + Default> {
    slots: Vec<(K, V)>,
    /// Occupied slots (the side slot not included).
    len: usize,
    /// `64 - log2(slots.len())`.
    shift: u32,
    /// Value of the key `K::EMPTY`, when present.
    side: Option<V>,
}

impl<K: FlatKey, V: Copy + Default> Default for FlatMap<K, V> {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

impl<K: FlatKey, V: Copy + Default> FlatMap<K, V> {
    /// A table that holds `n` keys without growing.
    pub(crate) fn with_capacity(n: usize) -> Self {
        let cap = (n * 20 / 13 + 1).next_power_of_two().max(MIN_CAP);
        Self {
            slots: vec![(K::EMPTY, V::default()); cap],
            len: 0,
            shift: 64 - cap.trailing_zeros(),
            side: None,
        }
    }

    /// Number of keys.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len + usize::from(self.side.is_some())
    }

    #[inline]
    fn home(&self, k: K) -> usize {
        (k.bits().wrapping_mul(MIX) >> self.shift) as usize
    }

    /// Hint the CPU to load `k`'s home slot (no effect on the table's contents).
    #[inline(always)]
    fn prefetch(&self, k: K) {
        #[cfg(target_arch = "x86_64")]
        {
            use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
            let p = self.slots.as_ptr().wrapping_add(self.home(k));
            // SAFETY: SSE is part of the x86_64 baseline, and a prefetch is only a hint: it
            // never dereferences `p` architecturally (it is in bounds anyway).
            unsafe { _mm_prefetch::<_MM_HINT_T0>(p.cast::<i8>()) };
        }
        #[cfg(not(target_arch = "x86_64"))]
        let _ = k;
    }

    /// The value slot of `k`, inserting `V::default()` first when absent; `true` when
    /// it was inserted.
    #[inline]
    pub(crate) fn entry(&mut self, k: K) -> (&mut V, bool) {
        if k == K::EMPTY {
            let new = self.side.is_none();
            return (self.side.get_or_insert_with(V::default), new);
        }
        if (self.len + 1) * 20 > self.slots.len() * 13 {
            self.grow();
        }
        let mask = self.slots.len() - 1;
        let mut i = self.home(k);
        loop {
            let s = self.slots[i].0;
            if s == k {
                return (&mut self.slots[i].1, false);
            }
            if s == K::EMPTY {
                self.slots[i].0 = k;
                self.len += 1;
                return (&mut self.slots[i].1, true);
            }
            i = (i + 1) & mask;
        }
    }

    /// The value of `k`.
    #[inline]
    pub(crate) fn get(&self, k: K) -> Option<V> {
        if k == K::EMPTY {
            return self.side;
        }
        let mask = self.slots.len() - 1;
        let mut i = self.home(k);
        loop {
            let (s, v) = self.slots[i];
            if s == k {
                return Some(v);
            }
            if s == K::EMPTY {
                return None;
            }
            i = (i + 1) & mask;
        }
    }

    #[inline]
    pub(crate) fn contains_key(&self, k: K) -> bool {
        self.get(k).is_some()
    }

    /// All `(key, value)` pairs, in no particular order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (K, V)> + '_ {
        self.slots
            .iter()
            .filter(|(k, _)| *k != K::EMPTY)
            .copied()
            .chain(self.side.map(|v| (K::EMPTY, v)))
    }

    /// Remove every key, keeping the allocation.
    pub(crate) fn clear(&mut self) {
        self.slots.fill((K::EMPTY, V::default()));
        self.len = 0;
        self.side = None;
    }

    fn grow(&mut self) {
        let cap = self.slots.len() * 2;
        let old = std::mem::replace(&mut self.slots, vec![(K::EMPTY, V::default()); cap]);
        self.shift = 64 - cap.trailing_zeros();
        let mask = cap - 1;
        for (k, v) in old {
            if k == K::EMPTY {
                continue;
            }
            let mut i = self.home(k);
            while self.slots[i].0 != K::EMPTY {
                i = (i + 1) & mask;
            }
            self.slots[i] = (k, v);
        }
    }
}

impl<K: FlatKey, V: Copy + Default + std::ops::AddAssign> FlatMap<K, V> {
    /// `map[k] += n` (from 0 when absent).
    #[inline]
    pub(crate) fn add(&mut self, k: K, n: V) {
        *self.entry(k).0 += n;
    }
}

impl<K: FlatKey, V: Copy + Default> FlatMap<K, V> {
    /// `update(value of key(item), item)` for every item in order (the value starts at
    /// `V::default()`), prefetching the slot of the item [`PREFETCH_AHEAD`] positions ahead
    /// so tables larger than the cache overlap their misses.
    #[inline]
    pub(crate) fn update_each<T: Copy>(
        &mut self,
        items: &[T],
        key: impl Fn(T) -> K,
        mut update: impl FnMut(&mut V, T),
    ) {
        for (i, &t) in items.iter().enumerate() {
            if let Some(&ahead) = items.get(i + PREFETCH_AHEAD) {
                self.prefetch(key(ahead));
            }
            update(self.entry(key(t)).0, t);
        }
    }
}

impl<K: FlatKey, V: Copy + Default + std::ops::AddAssign> FlatMap<K, V> {
    /// `map[k] += v` for every `(k, v) = kv(item)` in order, prefetching like
    /// [`Self::update_each`].
    #[inline]
    pub(crate) fn add_each<T: Copy>(&mut self, items: &[T], kv: impl Fn(T) -> (K, V)) {
        self.update_each(items, |t| kv(t).0, |v, t| *v += kv(t).1);
    }
}

/// `i64 -> u64` counter (`COUNT(*)` per key).
pub(crate) type FlatI64CountMap = FlatMap<i64, u64>;

/// Set of keys `K` (8 bytes per slot for `i64`).
pub(crate) struct FlatSet<K: FlatKey>(FlatMap<K, ()>);

impl<K: FlatKey> Default for FlatSet<K> {
    fn default() -> Self {
        Self(FlatMap::default())
    }
}

impl<K: FlatKey> FlatSet<K> {
    pub(crate) fn with_capacity(n: usize) -> Self {
        Self(FlatMap::with_capacity(n))
    }

    /// Insert `k`; `true` when it was not present.
    #[inline]
    pub(crate) fn insert(&mut self, k: K) -> bool {
        self.0.entry(k).1
    }

    /// `f(k, inserted)` for every key of `keys` in order (`inserted` = it was new),
    /// prefetching ahead like [`FlatMap::add_each`].
    #[inline]
    pub(crate) fn insert_each(&mut self, keys: &[K], mut f: impl FnMut(K, bool)) {
        for (i, &k) in keys.iter().enumerate() {
            if let Some(&ahead) = keys.get(i + PREFETCH_AHEAD) {
                self.0.prefetch(ahead);
            }
            f(k, self.insert(k));
        }
    }

    #[inline]
    pub(crate) fn contains(&self, k: K) -> bool {
        self.0.contains_key(k)
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// All keys, in no particular order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = K> + '_ {
        self.0.iter().map(|(k, ())| k)
    }

    pub(crate) fn clear(&mut self) {
        self.0.clear()
    }
}

impl<K: FlatKey> FromIterator<K> for FlatSet<K> {
    fn from_iter<I: IntoIterator<Item = K>>(iter: I) -> Self {
        let iter = iter.into_iter();
        let mut s = Self::with_capacity(iter.size_hint().0);
        for k in iter {
            s.insert(k);
        }
        s
    }
}

/// Set of `i64`s.
pub(crate) type FlatI64Set = FlatSet<i64>;

/// Independent multiplier for the sub-partitions of [`for_each_marking_first`].
const SUB_MIX: u64 = 0x94D0_49BB_1331_11EB;
/// Keys per sub-partition: its set (about 32K slots) stays in L2.
const SUB_KEYS: usize = 16 * 1024;

/// `f(key, first)` for every key of `slices`, where `first` is `true` on the key's first
/// occurrence. Keys are visited in no particular order.
///
/// Meant for one radix bucket (see [`radix_256`]) of a large input: the keys are first
/// split into pieces of about [`SUB_KEYS`], so each piece's set stays cache resident
/// instead of one large table missing to DRAM on every probe.
pub(crate) fn for_each_marking_first<K: FlatKey>(slices: &[Vec<K>], mut f: impl FnMut(K, bool)) {
    let total: usize = slices.iter().map(Vec::len).sum();
    let subs = (total / SUB_KEYS).next_power_of_two().clamp(1, 64);
    let per_sub = total / subs;
    let mut set = FlatSet::<K>::with_capacity(per_sub + per_sub / 8 + 16);
    if subs == 1 {
        for slice in slices {
            set.insert_each(slice, &mut f);
        }
        return;
    }
    let shift = 64 - subs.trailing_zeros();
    let mut pieces: Vec<Vec<K>> = (0..subs)
        .map(|_| Vec::with_capacity(per_sub + per_sub / 8 + 16))
        .collect();
    for &k in slices.iter().flatten() {
        pieces[(k.bits().wrapping_mul(SUB_MIX) >> shift) as usize].push(k);
    }
    for piece in &pieces {
        set.clear();
        set.insert_each(piece, &mut f);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::*;

    const EDGE: [i64; 7] = [0, -1, 1, i64::MIN, i64::MAX, i64::MIN + 1, i64::MAX - 1];

    #[test]
    fn count_map_edge_values_and_growth() {
        let mut m = FlatI64CountMap::default();
        let mut want: HashMap<i64, u64> = HashMap::new();
        for round in 0..3u64 {
            for &k in &EDGE {
                m.add(k, round + 1);
                *want.entry(k).or_default() += round + 1;
            }
            // Growth / rehash: many keys, including clustered ones.
            for i in 0..50_000i64 {
                let k = if i % 2 == 0 { i } else { i << 32 };
                m.add(k, 1);
                *want.entry(k).or_default() += 1;
            }
        }
        assert_eq!(m.len(), want.len());
        for (&k, &v) in &want {
            assert_eq!(m.get(k), Some(v), "key {k}");
        }
        assert_eq!(m.get(12_345_678_901), None);
        let got: HashMap<i64, u64> = m.iter().collect();
        assert_eq!(got, want);
        m.clear();
        assert_eq!(m.len(), 0);
        assert_eq!(m.get(i64::MIN), None);
        assert_eq!(m.get(0), None);
    }

    #[test]
    fn count_map_collisions_at_high_load() {
        // Keys that share the slot hash's top bits (multiples of a large power of two
        // still differ after the multiply, but stress probing with a full table).
        let mut m = FlatI64CountMap::with_capacity(1000);
        let cap = m.slots.len();
        let keys: Vec<i64> = (0..(cap * 13 / 20) as i64).map(|i| i << 40).collect();
        for &k in &keys {
            m.add(k, 2);
        }
        assert_eq!(m.slots.len(), cap, "65% load fits without growing");
        for &k in &keys {
            assert_eq!(m.get(k), Some(2));
        }
        m.add(-7, 1);
        assert!(m.slots.len() > cap, "grows past 65%");
        for &k in &keys {
            assert_eq!(m.get(k), Some(2));
        }
        assert_eq!(m.get(-7), Some(1));
    }

    #[test]
    fn i64_set_insert_contains() {
        let mut s = FlatI64Set::default();
        let mut want = HashSet::new();
        for &k in EDGE.iter().chain(EDGE.iter()) {
            assert_eq!(s.insert(k), want.insert(k), "key {k}");
        }
        for i in -20_000i64..20_000 {
            let k = i.wrapping_mul(0x1234_5678_9);
            assert_eq!(s.insert(k), want.insert(k));
        }
        assert_eq!(s.len(), want.len());
        for &k in &want {
            assert!(s.contains(k));
        }
        assert!(!s.contains(777_777_777_777));
        let all: HashSet<i64> = s.0.iter().map(|(k, _)| k).collect();
        assert_eq!(all, want);
        let from: FlatI64Set = [i64::MIN, 3, 3].into_iter().collect();
        assert_eq!(from.len(), 2);
        assert!(from.contains(i64::MIN) && from.contains(3) && !from.contains(0));
    }

    #[test]
    fn u64_map_and_pair_set() {
        let mut m = FlatMap::<u64, u32>::default();
        for k in [u64::MAX, 0, 1, u64::MAX, u64::MAX - 1, 0] {
            m.add(k, 1);
        }
        assert_eq!(m.get(u64::MAX), Some(2));
        assert_eq!(m.get(0), Some(2));
        assert_eq!(m.get(u64::MAX - 1), Some(1));
        assert_eq!(m.len(), 4);

        let mut p = FlatSet::<PairKey>::default();
        assert!(p.insert(PairKey(i64::MIN, i32::MIN)));
        assert!(!p.insert(PairKey(i64::MIN, i32::MIN)));
        assert!(p.insert(PairKey(i64::MIN, 0)));
        assert!(p.insert(PairKey(0, i32::MIN)));
        let mut want = HashSet::new();
        for a in -100i64..100 {
            for b in -50i32..50 {
                want.insert((a, b));
                assert!(p.insert(PairKey(a, b)));
            }
        }
        for a in -100i64..100 {
            assert!(!p.insert(PairKey(a, 0)));
        }
        assert_eq!(p.len(), want.len() + 3);
    }

    #[test]
    fn marking_first_flags_each_key_once() {
        for n in [0usize, 10, 100_000] {
            let slices: Vec<Vec<i64>> = (0..3)
                .map(|s| {
                    (0..n as i64)
                        .map(|i| (i * 7 + s) % (n as i64 / 2 + 1))
                        .collect()
                })
                .collect();
            let mut firsts = HashSet::new();
            let mut seen = 0usize;
            for_each_marking_first(&slices, |k, first| {
                seen += 1;
                if first {
                    assert!(firsts.insert(k), "{k} flagged first twice");
                } else {
                    assert!(firsts.contains(&k), "{k} repeated before its first");
                }
            });
            assert_eq!(seen, 3 * n);
            let want: HashSet<i64> = slices.iter().flatten().copied().collect();
            assert_eq!(firsts, want);
        }
    }

    #[test]
    fn radix_is_independent_of_slot_bits() {
        // Keys of one radix partition must spread over the whole table.
        let keys: Vec<i64> = (0..2_000_000i64)
            .filter(|&k| radix_256(k as u64) == 17)
            .collect();
        let mut m = FlatI64CountMap::with_capacity(keys.len());
        let slots = m.slots.len();
        let mut used = vec![false; 256];
        for &k in &keys {
            used[m.home(k) * 256 / slots] = true;
            m.add(k, 1);
        }
        assert!(used.iter().filter(|&&u| u).count() > 250);
    }

    /// SplitMix64 stream for the tests below.
    fn mix(mut z: u64) -> u64 {
        z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    #[test]
    fn prefetching_batches_match_one_at_a_time() {
        // Growth mid-batch, the empty-marker key, duplicates and batches shorter than the
        // prefetch distance.
        for n in [0usize, 1, 5, PREFETCH_AHEAD, PREFETCH_AHEAD + 1, 20_000] {
            let items: Vec<(i64, u32)> = (0..n as u64)
                .map(|i| {
                    let k = match i % 97 {
                        0 => i64::MIN,
                        1 => i64::MAX,
                        _ => (mix(i) % (n as u64 / 3 + 1)) as i64,
                    };
                    (k, (i % 5) as u32 + 1)
                })
                .collect();
            let mut batched = FlatI64CountMap::default();
            batched.add_each(&items, |(k, c)| (k, c as u64));
            let mut want: HashMap<i64, u64> = HashMap::new();
            for &(k, c) in &items {
                *want.entry(k).or_insert(0) += c as u64;
            }
            assert_eq!(batched.len(), want.len());
            for (k, c) in &want {
                assert_eq!(batched.get(*k), Some(*c), "{k}");
            }

            let keys: Vec<PairKey> = items
                .iter()
                .map(|&(k, c)| PairKey(k, (c % 2) as i32 - 1))
                .collect();
            let mut set = FlatSet::<PairKey>::with_capacity(4);
            let mut seen = HashSet::new();
            set.insert_each(&keys, |k, new| {
                assert_eq!(new, seen.insert((k.0, k.1)), "{k:?}")
            });
            assert_eq!(set.len(), seen.len());
        }
    }
}
