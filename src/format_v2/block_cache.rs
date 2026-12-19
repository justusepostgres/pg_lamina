//! Bounded, sharded in-memory cache of decompressed Format v2 blocks.
//!
//! The columnar equivalent of PostgreSQL `shared_buffers`: holds decompressed `.bin` /
//! `.lbin` blocks so repeated scans skip `pread` + LZ4/Zstd decompression entirely.
//!
//! - Keyed by `(FileStamp, block_offset)`. `FileStamp` carries `dev`, `ino`, `size` and
//!   `mtime`, so a part file replaced at the same path misses the cache unless the new file
//!   matches all four (parts are written once and replaced via rename, which changes `ino`).
//! - Values are `Arc<Vec<u8>>`: readers slice cached blocks with zero copies.
//! - 64 independently locked shards keep lock contention negligible at 100+ threads.
//! - Each shard evicts with CLOCK (second chance) under a strict byte budget.
//! - Scan-resistant admission (2Q-style ghost list) for granule `.bin` / `.lbin` blocks: a
//!   block's first read only records its key in a small bounded per-shard ghost FIFO and the
//!   caller decodes into its own reusable scratch buffer; only a block seen again while still
//!   in the ghost list is admitted. A one-shot cold scan therefore allocates nothing and
//!   cannot flush the hot set. Dictionary / token-index metadata blocks are admitted directly
//!   on first read (they are small and re-read by nearly every query).
//! - `lamina.block_cache_mb` bounds cached payload bytes only. The ghost lists (~32 MiB
//!   max), resident part metadata, and blocks pinned by point lookups live outside it.
//! - Process-local RAM only (lives in the native engine bgworker): nothing persists across
//!   a PostgreSQL restart, and no query results are ever cached.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, OnceLock},
};

use ahash::AHashMap;

use crate::format_v2::raw::FileStamp;

const SHARDS: usize = 64;
/// Bookkeeping overhead charged per cached block on top of its payload bytes.
const ENTRY_OVERHEAD_BYTES: usize = 128;
/// Most ghost (recently seen, not cached) keys remembered per shard: 64 shards x 4096 keys
/// tracks the last ~262k first-time blocks. Each ghost costs ~130 bytes (key + seq in a
/// map and a FIFO), so the full ring is ~32 MiB, allocated lazily as blocks are seen.
/// Caches under 2 GiB remember proportionally fewer (see [`ghost_cap`]).
const MAX_GHOST_PER_SHARD: usize = 4096;
/// Fewest ghost keys per shard.
const MIN_GHOST_PER_SHARD: usize = 256;

/// Ghost keys per shard for a cache of `budget_bytes`: one per 8 KiB of a shard's budget,
/// between [`MIN_GHOST_PER_SHARD`] and [`MAX_GHOST_PER_SHARD`] (the full ring from 2 GiB).
fn ghost_cap(budget_bytes: usize) -> usize {
    (budget_bytes as u64 / (SHARDS as u64 * 8192))
        .clamp(MIN_GHOST_PER_SHARD as u64, MAX_GHOST_PER_SHARD as u64) as usize
}

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
/// Hosts below this much RAM get no block cache (avoids OOM on tiny instances).
const AUTO_MIN_HOST_RAM: u64 = 3 * GIB;
/// Hosts below this much RAM (nominal 4 GiB machines and pods included) get the smaller
/// [`AUTO_SMALL_RAM_PERCENT`].
const AUTO_FULL_HOST_RAM: u64 = 6 * GIB;
const AUTO_MIN_BUDGET: u64 = 256 * MIB;
const AUTO_MAX_BUDGET: u64 = 128 * GIB;
const AUTO_RAM_PERCENT: u64 = 35;
const AUTO_SMALL_RAM_PERCENT: u64 = 20;
const NON_LINUX_FALLBACK_BUDGET: u64 = 256 * MIB;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BlockKey {
    stamp: FileStamp,
    block_offset: u64,
}

impl BlockKey {
    pub(crate) fn new(stamp: FileStamp, block_offset: u64) -> Self {
        Self {
            stamp,
            block_offset,
        }
    }

    #[inline]
    fn shard_index(&self) -> usize {
        let h = (self.stamp.ino() ^ self.stamp.dev().rotate_left(32))
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ self.block_offset.wrapping_mul(0xC2B2_AE3D_27D4_EB4F);
        ((h ^ (h >> 29)).wrapping_mul(0x1656_67B1_9E37_79F9) >> 58) as usize % SHARDS
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BlockCacheStats {
    pub(crate) hits: u64,
    pub(crate) misses: u64,
    pub(crate) inserts: u64,
    pub(crate) evictions: u64,
    /// First-time misses served from the caller's scratch buffer (not admitted).
    pub(crate) bypasses: u64,
    pub(crate) bytes: usize,
    pub(crate) entries: usize,
}

/// Outcome of [`BlockCache::get_or_admit`].
#[derive(Debug)]
pub(crate) enum CacheLookup {
    /// Cached: read the shared buffer.
    Hit(Arc<Vec<u8>>),
    /// Seen recently (ghost hit): decode into a fresh buffer and [`BlockCache::insert`] it.
    MissAdmit,
    /// First sighting: decode into a reusable scratch buffer; do not insert.
    MissBypass,
}

/// Bounded FIFO of recently seen keys. Each entry carries a sequence number so a stale
/// queue entry (key admitted, then re-recorded) never evicts the newer record.
#[derive(Default)]
struct Ghosts {
    members: AHashMap<BlockKey, u64>,
    fifo: VecDeque<(BlockKey, u64)>,
    seq: u64,
}

impl Ghosts {
    /// Remove `key` if present; returns whether it was a ghost.
    fn take(&mut self, key: &BlockKey) -> bool {
        self.members.remove(key).is_some()
    }

    fn record(&mut self, key: BlockKey, cap: usize) {
        while self.fifo.len() >= cap {
            let Some((old, seq)) = self.fifo.pop_front() else {
                break;
            };
            if self.members.get(&old) == Some(&seq) {
                self.members.remove(&old);
            }
        }
        self.seq += 1;
        self.members.insert(key, self.seq);
        self.fifo.push_back((key, self.seq));
    }
}

struct Slot {
    key: BlockKey,
    data: Arc<Vec<u8>>,
    charge: usize,
    referenced: bool,
}

#[derive(Default)]
struct Shard {
    index: HashMap<BlockKey, usize>,
    /// CLOCK ring. `None` marks a free slot (reused via `free`).
    ring: Vec<Option<Slot>>,
    free: Vec<usize>,
    hand: usize,
    bytes: usize,
    ghosts: Ghosts,
    hits: u64,
    misses: u64,
    inserts: u64,
    evictions: u64,
    bypasses: u64,
}

impl Shard {
    fn get_or_admit(
        &mut self,
        key: &BlockKey,
        expected_len: Option<usize>,
        ghost_cap: usize,
    ) -> CacheLookup {
        if let Some(data) = self.get(key, expected_len) {
            return CacheLookup::Hit(data);
        }
        if self.ghosts.take(key) {
            CacheLookup::MissAdmit
        } else {
            self.ghosts.record(*key, ghost_cap);
            self.bypasses += 1;
            CacheLookup::MissBypass
        }
    }

    fn get(&mut self, key: &BlockKey, expected_len: Option<usize>) -> Option<Arc<Vec<u8>>> {
        let hit = self.index.get(key).and_then(|&i| self.ring[i].as_mut());
        match hit {
            Some(slot) if expected_len.is_none_or(|l| slot.data.len() == l) => {
                slot.referenced = true;
                self.hits += 1;
                Some(slot.data.clone())
            }
            _ => {
                self.misses += 1;
                None
            }
        }
    }

    /// Insert `data` under `key`, evicting until it fits in `budget`. Returns the cached
    /// value (an existing one if another thread inserted the same block first).
    fn insert(&mut self, key: BlockKey, data: Arc<Vec<u8>>, budget: usize) -> Arc<Vec<u8>> {
        if let Some(slot) = self.index.get(&key).and_then(|&i| self.ring[i].as_ref()) {
            if slot.data.len() == data.len() {
                return slot.data.clone();
            }
        }
        if let Some(i) = self.index.remove(&key) {
            self.remove_slot(i);
        }
        let charge = data.capacity().saturating_add(ENTRY_OVERHEAD_BYTES);
        // Reject before evicting: an entry that can never fit must not flush the shard.
        if charge > budget {
            return data;
        }
        while self.bytes + charge > budget && self.evict_one() {}
        if self.bytes + charge > budget {
            return data;
        }
        let slot = Slot {
            key,
            data: data.clone(),
            charge,
            referenced: false,
        };
        let i = match self.free.pop() {
            Some(i) => {
                self.ring[i] = Some(slot);
                i
            }
            None => {
                self.ring.push(Some(slot));
                self.ring.len() - 1
            }
        };
        self.index.insert(key, i);
        self.bytes += charge;
        self.inserts += 1;
        data
    }

    fn remove_slot(&mut self, i: usize) {
        if let Some(slot) = self.ring[i].take() {
            self.bytes -= slot.charge;
            self.free.push(i);
        }
    }

    /// Advance the CLOCK hand and evict the first unreferenced block.
    fn evict_one(&mut self) -> bool {
        if self.index.is_empty() {
            return false;
        }
        // Two full sweeps always find a victim: the first clears every reference bit.
        for _ in 0..2 * self.ring.len() {
            let i = self.hand;
            self.hand = (self.hand + 1) % self.ring.len();
            let Some(slot) = self.ring[i].as_mut() else {
                continue;
            };
            if slot.referenced {
                slot.referenced = false;
                continue;
            }
            let key = slot.key;
            self.index.remove(&key);
            self.remove_slot(i);
            self.evictions += 1;
            return true;
        }
        false
    }
}

pub(crate) struct BlockCache {
    shards: Box<[Mutex<Shard>]>,
    shard_budget: usize,
    /// Ghost keys remembered per shard.
    ghost_cap: usize,
}

impl BlockCache {
    /// Create a cache holding at most `budget_bytes` (0 disables caching entirely).
    pub(crate) fn new(budget_bytes: usize) -> Self {
        Self {
            shards: (0..SHARDS).map(|_| Mutex::new(Shard::default())).collect(),
            shard_budget: budget_bytes / SHARDS,
            ghost_cap: ghost_cap(budget_bytes),
        }
    }

    /// Whether a block of `len` bytes is eligible for caching. Oversized blocks (more
    /// than half a shard) bypass the cache so one block can't flush a whole shard.
    #[inline]
    pub(crate) fn admits(&self, len: usize) -> bool {
        self.shard_budget > 0 && len.saturating_add(ENTRY_OVERHEAD_BYTES) <= self.shard_budget / 2
    }

    #[inline]
    fn shard(&self, key: &BlockKey) -> &Mutex<Shard> {
        &self.shards[key.shard_index()]
    }

    /// Look up a block whose decompressed size must equal `expected_len`.
    pub(crate) fn get(&self, key: &BlockKey, expected_len: usize) -> Option<Arc<Vec<u8>>> {
        if !self.admits(expected_len) {
            return None;
        }
        self.shard(key)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key, Some(expected_len))
    }

    /// Scan-resistant lookup: `Hit` on a cached block, `MissAdmit` if the block was seen
    /// recently (caller should decode into a fresh buffer and [`Self::insert`] it), else
    /// `MissBypass` (first sighting is recorded; caller decodes into its own scratch).
    /// Blocks the cache can never hold (see [`Self::admits`]) always bypass.
    pub(crate) fn get_or_admit(&self, key: BlockKey, expected_len: usize) -> CacheLookup {
        if !self.admits(expected_len) {
            return CacheLookup::MissBypass;
        }
        self.shard(&key)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_admit(&key, Some(expected_len), self.ghost_cap)
    }

    /// [`Self::get_or_admit`] for derived entries whose exact size is only known after
    /// decoding (e.g. expanded frame-of-reference granules). `max_len` bounds the entry
    /// size for the admission check; any cached length is accepted (the key's
    /// [`FileStamp`] already pins the file contents).
    pub(crate) fn get_or_admit_derived(&self, key: BlockKey, max_len: usize) -> CacheLookup {
        if !self.admits(max_len) {
            return CacheLookup::MissBypass;
        }
        self.shard(&key)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_admit(&key, None, self.ghost_cap)
    }

    /// Insert a decompressed block and return the shared buffer to read from.
    pub(crate) fn insert(&self, key: BlockKey, data: Arc<Vec<u8>>) -> Arc<Vec<u8>> {
        // Gate on capacity, not len: the shard charges capacity.
        if !self.admits(data.capacity()) {
            return data;
        }
        self.shard(&key)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, data, self.shard_budget)
    }

    pub(crate) fn stats(&self) -> BlockCacheStats {
        let mut s = BlockCacheStats::default();
        for shard in self.shards.iter() {
            let g = shard.lock().unwrap_or_else(|e| e.into_inner());
            s.hits += g.hits;
            s.misses += g.misses;
            s.inserts += g.inserts;
            s.evictions += g.evictions;
            s.bypasses += g.bypasses;
            s.bytes += g.bytes;
            s.entries += g.index.len();
        }
        s
    }
}

static GLOBAL: OnceLock<BlockCache> = OnceLock::new();

/// Install the process-wide block cache. Called once at native-engine bgworker startup;
/// processes that never call it (regular backends) run uncached. Returns `false` if a cache
/// was already installed.
pub(crate) fn init_global(budget_bytes: usize) -> bool {
    GLOBAL.set(BlockCache::new(budget_bytes)).is_ok()
}

/// The process-wide block cache, if one was installed with a non-zero budget.
#[inline]
pub(crate) fn global() -> Option<&'static BlockCache> {
    GLOBAL.get().filter(|c| c.shard_budget > 0)
}

/// Resolve the cache budget from `lamina.block_cache_mb`:
/// `> 0` = explicit MiB, `0` = auto-size from host RAM, `< 0` = disabled.
pub(crate) fn resolve_budget_bytes(configured_mb: i32) -> u64 {
    match configured_mb {
        mb if mb > 0 => mb as u64 * MIB,
        0 => auto_budget_bytes(effective_ram_bytes()),
        _ => 0,
    }
}

/// Auto-size rule: disabled below 3 GiB of host RAM, 20% of RAM from 3 to 6 GiB, otherwise
/// 35% of RAM clamped to `[256 MiB, 128 GiB]`. `None` (RAM unknown) falls back to 256 MiB.
pub(crate) fn auto_budget_bytes(host_ram: Option<u64>) -> u64 {
    match host_ram {
        None => NON_LINUX_FALLBACK_BUDGET,
        Some(ram) if ram < AUTO_MIN_HOST_RAM => 0,
        Some(ram) if ram < AUTO_FULL_HOST_RAM => ram / 100 * AUTO_SMALL_RAM_PERCENT,
        Some(ram) => (ram / 100 * AUTO_RAM_PERCENT).clamp(AUTO_MIN_BUDGET, AUTO_MAX_BUDGET),
    }
}

/// RAM this process can actually use: `MemTotal` clamped by the cgroup memory limit
/// (v2 `memory.max`, else v1 `memory.limit_in_bytes`), so containers with `--memory` or a
/// Kubernetes pod limit size caches from their limit, not the host's RAM. Read once per
/// process.
pub(crate) fn effective_ram_bytes() -> Option<u64> {
    static EFFECTIVE_RAM: OnceLock<Option<u64>> = OnceLock::new();
    *EFFECTIVE_RAM.get_or_init(read_effective_ram_bytes)
}

fn read_effective_ram_bytes() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    let mem_total = parse_meminfo_total(&text)?;
    let read = |p: &str| std::fs::read_to_string(p).ok();
    let limit = read("/sys/fs/cgroup/memory.max")
        .and_then(|t| parse_cgroup_memory_limit(&t, mem_total))
        .or_else(|| {
            read("/sys/fs/cgroup/memory/memory.limit_in_bytes")
                .and_then(|t| parse_cgroup_memory_limit(&t, mem_total))
        });
    Some(limit.map_or(mem_total, |l| l.min(mem_total)))
}

/// Parse a cgroup memory limit file. Returns `None` for "no limit": v2 `max`, the v1
/// unlimited sentinel (any value `>= 2^60`, e.g. `9223372036854771712`), a value
/// `>= mem_total`, zero, or garbage.
fn parse_cgroup_memory_limit(text: &str, mem_total: u64) -> Option<u64> {
    let t = text.trim();
    if t == "max" {
        return None;
    }
    let v: u64 = t.parse().ok()?;
    (v > 0 && v < (1u64 << 60) && v < mem_total).then_some(v)
}

fn parse_meminfo_total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stamp(ino: u64, size: u64, mtime: i64) -> FileStamp {
        FileStamp::for_test(1, ino, size, mtime, 0)
    }

    fn block(fill: u8, len: usize) -> Arc<Vec<u8>> {
        Arc::new(vec![fill; len])
    }

    #[test]
    fn hit_and_miss() {
        let cache = BlockCache::new(64 * MIB as usize);
        let key = BlockKey::new(stamp(7, 100, 1), 0);
        assert!(cache.get(&key, 1000).is_none());
        let inserted = cache.insert(key, block(3, 1000));
        let got = cache.get(&key, 1000).expect("hit");
        assert!(Arc::ptr_eq(&inserted, &got));
        assert_eq!(got[999], 3);
        // A length mismatch is treated as a miss.
        assert!(cache.get(&key, 999).is_none());
        let s = cache.stats();
        assert_eq!((s.hits, s.misses, s.inserts, s.entries), (1, 2, 1, 1));
    }

    #[test]
    fn duplicate_insert_returns_existing_buffer() {
        let cache = BlockCache::new(64 * MIB as usize);
        let key = BlockKey::new(stamp(7, 100, 1), 4096);
        let first = cache.insert(key, block(1, 512));
        let second = cache.insert(key, block(2, 512));
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(second[0], 1);
        assert_eq!(cache.stats().entries, 1);
    }

    #[test]
    fn replaced_file_stamp_never_serves_stale_bytes() {
        let cache = BlockCache::new(64 * MIB as usize);
        let old = BlockKey::new(stamp(7, 100, 1), 0);
        cache.insert(old, block(0xAA, 256));
        // Same path rewritten: new inode, or same inode with a new mtime / size.
        for new_stamp in [stamp(8, 100, 1), stamp(7, 100, 2), stamp(7, 101, 1)] {
            assert!(cache.get(&BlockKey::new(new_stamp, 0), 256).is_none());
        }
        assert_eq!(cache.get(&old, 256).unwrap()[0], 0xAA);
    }

    #[test]
    fn zero_budget_bypasses_cache() {
        let cache = BlockCache::new(0);
        let key = BlockKey::new(stamp(1, 1, 1), 0);
        assert!(!cache.admits(1));
        let data = block(5, 64);
        let back = cache.insert(key, data.clone());
        assert!(Arc::ptr_eq(&data, &back));
        assert!(cache.get(&key, 64).is_none());
        assert_eq!(cache.stats(), BlockCacheStats::default());
    }

    #[test]
    fn oversized_block_bypasses_cache() {
        let cache = BlockCache::new(SHARDS * 4096);
        let key = BlockKey::new(stamp(1, 1, 1), 0);
        assert!(!cache.admits(4096));
        cache.insert(key, block(1, 4096));
        assert_eq!(cache.stats().entries, 0);
        assert!(cache.admits(1024));
    }

    #[test]
    fn byte_budget_is_never_exceeded() {
        let shard_budget = 64 * 1024;
        let cache = BlockCache::new(SHARDS * shard_budget);
        let len = 8 * 1024;
        for off in 0..4096u64 {
            cache.insert(BlockKey::new(stamp(9, 1, 1), off * 65_536), block(1, len));
            let s = cache.stats();
            assert!(s.bytes <= SHARDS * shard_budget);
        }
        for shard in cache.shards.iter() {
            assert!(shard.lock().unwrap_or_else(|e| e.into_inner()).bytes <= shard_budget);
        }
        let s = cache.stats();
        assert!(s.evictions > 0);
        assert_eq!(s.inserts - s.evictions, s.entries as u64);
    }

    #[test]
    fn clock_gives_referenced_blocks_a_second_chance() {
        let mut shard = Shard::default();
        let charge = 1000 + ENTRY_OVERHEAD_BYTES;
        let budget = 3 * charge;
        let key = |o| BlockKey::new(stamp(1, 1, 1), o);
        for o in 0..3 {
            shard.insert(key(o), block(o as u8, 1000), budget);
        }
        // Touch block 0, then insert a 4th: the unreferenced block 1 is the victim.
        assert!(shard.get(&key(0), Some(1000)).is_some());
        shard.insert(key(3), block(3, 1000), budget);
        assert!(shard.get(&key(0), Some(1000)).is_some());
        assert!(shard.get(&key(1), Some(1000)).is_none());
        assert!(shard.get(&key(2), Some(1000)).is_some());
        assert!(shard.get(&key(3), Some(1000)).is_some());
        assert!(shard.bytes <= budget);
        assert_eq!(shard.evictions, 1);
    }

    #[test]
    fn concurrent_reads_and_inserts() {
        let cache = Arc::new(BlockCache::new(SHARDS * 256 * 1024));
        let handles: Vec<_> = (0..16u64)
            .map(|t| {
                let cache = cache.clone();
                std::thread::spawn(move || {
                    for i in 0..2_000u64 {
                        let off = (i * 7 + t) % 512;
                        let key = BlockKey::new(stamp(42, 1, 1), off * 4096);
                        let fill = (off % 251) as u8;
                        let buf = match cache.get(&key, 2048) {
                            Some(b) => b,
                            None => cache.insert(key, block(fill, 2048)),
                        };
                        assert!(buf.iter().all(|&b| b == fill));
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let s = cache.stats();
        assert!(s.hits > 0);
        assert!(s.bytes <= SHARDS * 256 * 1024);
    }

    #[test]
    fn first_read_bypasses_second_admits_third_hits() {
        let cache = BlockCache::new(64 * MIB as usize);
        let key = BlockKey::new(stamp(7, 100, 1), 0);
        assert!(matches!(
            cache.get_or_admit(key, 1000),
            CacheLookup::MissBypass
        ));
        let s = cache.stats();
        assert_eq!((s.bypasses, s.inserts, s.entries, s.bytes), (1, 0, 0, 0));
        assert!(matches!(
            cache.get_or_admit(key, 1000),
            CacheLookup::MissAdmit
        ));
        let inserted = cache.insert(key, block(4, 1000));
        match cache.get_or_admit(key, 1000) {
            CacheLookup::Hit(got) => assert!(Arc::ptr_eq(&inserted, &got)),
            other => panic!("expected hit, got {other:?}"),
        }
        let s = cache.stats();
        assert_eq!((s.hits, s.bypasses, s.inserts, s.entries), (1, 1, 1, 1));
    }

    #[test]
    fn admit_consumes_ghost_entry() {
        let mut shard = Shard::default();
        let key = BlockKey::new(stamp(1, 1, 1), 0);
        assert!(matches!(
            shard.get_or_admit(&key, Some(10), MAX_GHOST_PER_SHARD),
            CacheLookup::MissBypass
        ));
        assert!(matches!(
            shard.get_or_admit(&key, Some(10), MAX_GHOST_PER_SHARD),
            CacheLookup::MissAdmit
        ));
        // Not inserted by the caller: the ghost was consumed, so it starts over.
        assert!(matches!(
            shard.get_or_admit(&key, Some(10), MAX_GHOST_PER_SHARD),
            CacheLookup::MissBypass
        ));
    }

    #[test]
    fn ghost_ring_is_bounded() {
        let mut shard = Shard::default();
        let key = |o: u64| BlockKey::new(stamp(1, 1, 1), o);
        let n = 3 * MAX_GHOST_PER_SHARD as u64;
        for o in 0..n {
            assert!(matches!(
                shard.get_or_admit(&key(o), Some(10), MAX_GHOST_PER_SHARD),
                CacheLookup::MissBypass
            ));
            assert!(shard.ghosts.fifo.len() <= MAX_GHOST_PER_SHARD);
            assert!(shard.ghosts.members.len() <= MAX_GHOST_PER_SHARD);
        }
        // The oldest keys aged out; the most recent ones are still remembered.
        assert!(matches!(
            shard.get_or_admit(&key(0), Some(10), MAX_GHOST_PER_SHARD),
            CacheLookup::MissBypass
        ));
        assert!(matches!(
            shard.get_or_admit(&key(n - 1), Some(10), MAX_GHOST_PER_SHARD),
            CacheLookup::MissAdmit
        ));
    }

    #[test]
    fn stale_ghost_queue_entry_does_not_drop_newer_record() {
        let mut g = Ghosts::default();
        let a = BlockKey::new(stamp(1, 1, 1), 0);
        let b = BlockKey::new(stamp(1, 1, 1), 1);
        g.record(a, 2);
        assert!(g.take(&a));
        g.record(a, 2); // fifo: [a(stale), a]
        g.record(b, 2); // pops stale a: must keep the newer record
        assert!(g.take(&a));
        assert!(g.take(&b));
    }

    #[test]
    fn ghost_admission_never_serves_stale_bytes_after_replacement() {
        let cache = BlockCache::new(64 * MIB as usize);
        let old = BlockKey::new(stamp(7, 100, 1), 0);
        cache.get_or_admit(old, 256);
        cache.get_or_admit(old, 256);
        cache.insert(old, block(0xAA, 256));
        for new_stamp in [stamp(8, 100, 1), stamp(7, 100, 2), stamp(7, 101, 1)] {
            let new = BlockKey::new(new_stamp, 0);
            // A replaced file starts cold: neither cached nor a ghost.
            assert!(matches!(
                cache.get_or_admit(new, 256),
                CacheLookup::MissBypass
            ));
        }
        assert!(matches!(cache.get_or_admit(old, 256), CacheLookup::Hit(b) if b[0] == 0xAA));
    }

    #[test]
    fn oversized_blocks_always_bypass_without_ghost_growth() {
        let cache = BlockCache::new(SHARDS * 4096);
        let key = BlockKey::new(stamp(1, 1, 1), 0);
        for _ in 0..3 {
            assert!(matches!(
                cache.get_or_admit(key, 4096),
                CacheLookup::MissBypass
            ));
        }
        assert_eq!(cache.stats(), BlockCacheStats::default());
    }

    #[test]
    fn auto_sizing_rule() {
        assert_eq!(auto_budget_bytes(Some(2 * GIB)), 0);
        assert_eq!(auto_budget_bytes(Some(3 * GIB - 1)), 0);
        // A nominal 4 GiB instance reporting ~3.7 GiB gets 20% (~750 MiB).
        let small = auto_budget_bytes(Some(37 * GIB / 10));
        assert_eq!(small, 37 * GIB / 10 / 100 * 20);
        assert!((740 * MIB..770 * MIB).contains(&small), "{small}");
        assert_eq!(auto_budget_bytes(Some(3 * GIB)), 3 * GIB / 100 * 20);
        // A full 4 GiB pod limit stays at 20% (~819 MiB), up to just under 6 GiB.
        assert_eq!(auto_budget_bytes(Some(4 * GIB)), 4 * GIB / 100 * 20);
        assert_eq!(
            auto_budget_bytes(Some(6 * GIB - 1)),
            (6 * GIB - 1) / 100 * 20
        );
        assert_eq!(auto_budget_bytes(Some(6 * GIB)), 6 * GIB / 100 * 35);
        assert_eq!(auto_budget_bytes(Some(24 * GIB)), 24 * GIB / 100 * 35);
        assert_eq!(auto_budget_bytes(Some(32 * GIB)), 32 * GIB / 100 * 35);
        assert_eq!(auto_budget_bytes(Some(1024 * GIB)), 128 * GIB);
        assert_eq!(auto_budget_bytes(None), 256 * MIB);
        assert_eq!(resolve_budget_bytes(-1), 0);
        assert_eq!(resolve_budget_bytes(512), 512 * MIB);
    }

    #[test]
    fn ghost_cap_scales_with_budget() {
        assert_eq!(ghost_cap(0), MIN_GHOST_PER_SHARD);
        assert_eq!(ghost_cap(64 * MIB as usize), MIN_GHOST_PER_SHARD);
        // ~4 GiB pod: 819 MiB cache -> ~1.6k ghosts per shard.
        let pod = ghost_cap((4 * GIB / 100 * 20) as usize);
        assert!((1024..2048).contains(&pod), "{pod}");
        assert_eq!(ghost_cap(2 * GIB as usize), MAX_GHOST_PER_SHARD);
        assert_eq!(
            ghost_cap((24 * GIB / 100 * 35) as usize),
            MAX_GHOST_PER_SHARD
        );
        assert_eq!(BlockCache::new(512 * MIB as usize).ghost_cap, 1024);
        // The ring honours the configured cap.
        let mut shard = Shard::default();
        for o in 0..1000u64 {
            shard.get_or_admit(&BlockKey::new(stamp(9, 1, 1), o), Some(10), 300);
        }
        assert_eq!(shard.ghosts.fifo.len(), 300);
        // The process-wide RAM probe is stable (read once).
        assert_eq!(effective_ram_bytes(), effective_ram_bytes());
    }

    #[test]
    fn parses_cgroup_memory_limit() {
        let total = 32 * GIB;
        // v2 numeric (2 GiB pod limit) and v2 unlimited.
        assert_eq!(
            parse_cgroup_memory_limit("2147483648\n", total),
            Some(2 * GIB)
        );
        assert_eq!(parse_cgroup_memory_limit("max\n", total), None);
        // v1 numeric and v1 unlimited sentinel.
        assert_eq!(
            parse_cgroup_memory_limit("4294967296\n", total),
            Some(4 * GIB)
        );
        assert_eq!(
            parse_cgroup_memory_limit("9223372036854771712\n", total),
            None
        );
        // A limit at or above MemTotal does not clamp.
        assert_eq!(parse_cgroup_memory_limit("68719476736", total), None);
        assert_eq!(parse_cgroup_memory_limit(&total.to_string(), total), None);
        assert_eq!(parse_cgroup_memory_limit("garbage", total), None);
        assert_eq!(parse_cgroup_memory_limit("0", total), None);
    }

    #[test]
    fn over_allocated_vec_does_not_evict_existing_entries() {
        let shard_budget = 64 * 1024;
        let cache = BlockCache::new(SHARDS * shard_budget);
        let key = |o| BlockKey::new(stamp(3, 1, 1), o);
        // Fill one shard via direct shard inserts so the keys share a shard.
        let mut shard = Shard::default();
        for o in 0..4 {
            shard.insert(key(o), block(1, 8 * 1024), shard_budget);
        }
        let before = shard.index.len();
        // len fits under half a shard, but capacity exceeds the whole shard budget.
        let mut big = Vec::with_capacity(shard_budget + 1);
        big.resize(shard_budget / 4, 7u8);
        let big = Arc::new(big);
        assert!(big.len() <= shard_budget / 2 && big.capacity() > shard_budget);
        let back = shard.insert(key(99), big.clone(), shard_budget);
        assert!(Arc::ptr_eq(&back, &big));
        assert_eq!(shard.index.len(), before);
        assert_eq!(shard.evictions, 0);
        // The cache-level gate rejects it too (no shard touched).
        assert!(!cache.admits(big.capacity()));
        cache.insert(key(99), big);
        assert_eq!(cache.stats().entries, 0);
    }

    #[test]
    fn parses_meminfo() {
        let text = "MemTotal:       32649576 kB\nMemFree:         1000 kB\n";
        assert_eq!(parse_meminfo_total(text), Some(32_649_576 * 1024));
        assert_eq!(parse_meminfo_total("garbage"), None);
    }
}
