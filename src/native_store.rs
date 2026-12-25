//! Direct columnar storage path management (`$PGDATA/pg_lamina/<db_oid>/<table_id>/<part_id>`)
//! and transaction/subtransaction-aware filesystem cleanup via PostgreSQL
//! `RegisterXactCallback` and `RegisterSubXactCallback`.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    ffi::CStr,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use pgrx::pg_sys;

static NEXT_SEQ: AtomicU64 = AtomicU64::new(1);
static NEXT_PIN_ID: AtomicU64 = AtomicU64::new(1);
const LAMINA_QUERY_LOCK_TAG: u16 = 0x4C4D; // "LM"

fn next_seq() -> u64 {
    NEXT_SEQ.fetch_add(1, Ordering::Relaxed)
}

unsafe fn table_lock_tag(db_oid: u32, table_id: i64) -> pg_sys::LOCKTAG {
    let tid_u64 = table_id as u64;
    pg_sys::LOCKTAG {
        locktag_field1: db_oid,
        locktag_field2: (tid_u64 >> 32) as u32,
        locktag_field3: (tid_u64 & 0xFFFF_FFFF) as u32,
        locktag_field4: LAMINA_QUERY_LOCK_TAG,
        locktag_type: pg_sys::LockTagType::LOCKTAG_ADVISORY as u8,
        locktag_lockmethodid: pg_sys::USER_LOCKMETHOD as u8,
    }
}

/// Session-level shared advisory lock pin held across `[lookup_v2_table .. query execution]`
/// so concurrent `compact_table` / `reconcile_table` / `DELETE FROM lamina.tables` commits
/// defer unlinking part files until all active readers finish.
pub(crate) struct QueryTablePin {
    pin_id: u64,
    db_oid: u32,
    table_id: i64,
    active: bool,
}

fn register_active_query_pin(pin_id: u64, subid: u32, db_oid: u32, table_id: i64) {
    ACTIVE_QUERY_PINS.with(|cell| cell.borrow_mut().push((pin_id, subid, db_oid, table_id)));
}

fn take_active_query_pin(pin_id: u64) -> bool {
    ACTIVE_QUERY_PINS.with(|cell| {
        let mut pins = cell.borrow_mut();
        if let Some(pos) = pins.iter().rposition(|&(pid, _, _, _)| pid == pin_id) {
            pins.remove(pos);
            true
        } else {
            false
        }
    })
}

#[cfg(test)]
fn active_query_pin_count(db_oid: u32, table_id: i64) -> usize {
    ACTIVE_QUERY_PINS.with(|cell| {
        cell.borrow()
            .iter()
            .filter(|&&(_, _, d, t)| d == db_oid && t == table_id)
            .count()
    })
}

impl QueryTablePin {
    pub(crate) fn acquire(table_id: i64) -> Result<Self, String> {
        ensure_xact_callback();
        let pin_id = NEXT_PIN_ID.fetch_add(1, Ordering::Relaxed);
        let db_oid = current_db_oid();
        let subid = current_subid();
        if !unsafe { pg_sys::MyProc.is_null() } {
            let tag = unsafe { table_lock_tag(db_oid, table_id) };
            let res = unsafe {
                pg_sys::LockAcquire(&tag, pg_sys::ShareLock as pg_sys::LOCKMODE, true, false)
            };
            if !matches!(
                res,
                pg_sys::LockAcquireResult::LOCKACQUIRE_OK
                    | pg_sys::LockAcquireResult::LOCKACQUIRE_ALREADY_HELD
            ) {
                return Err(format!(
                    "failed to acquire shared query pin for table_id {table_id}"
                ));
            }
            register_active_query_pin(pin_id, subid, db_oid, table_id);
        }
        Ok(Self {
            pin_id,
            db_oid,
            table_id,
            active: true,
        })
    }

    #[cfg(test)]
    fn acquire_test(subid: u32, db_oid: u32, table_id: i64) -> Self {
        let pin_id = NEXT_PIN_ID.fetch_add(1, Ordering::Relaxed);
        register_active_query_pin(pin_id, subid, db_oid, table_id);
        Self {
            pin_id,
            db_oid,
            table_id,
            active: true,
        }
    }
}

impl Drop for QueryTablePin {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let removed = take_active_query_pin(self.pin_id);
        if removed {
            #[cfg(not(test))]
            if !unsafe { pg_sys::MyProc.is_null() } {
                unsafe {
                    let tag = table_lock_tag(self.db_oid, self.table_id);
                    pg_sys::LockRelease(&tag, pg_sys::ShareLock as pg_sys::LOCKMODE, true);
                }
            }
            #[cfg(test)]
            TEST_PIN_RELEASES.with(|cell| cell.borrow_mut().push((self.db_oid, self.table_id)));
        }
    }
}

fn drain_leaked_query_pins(only_subid: Option<u32>) -> Vec<(u32, i64)> {
    ACTIVE_QUERY_PINS.with(|cell| {
        let mut pins = cell.borrow_mut();
        match only_subid {
            None => pins.drain(..).map(|(_, _, d, t)| (d, t)).collect(),
            Some(target_sub) => {
                let mut out = Vec::new();
                let mut i = 0;
                while i < pins.len() {
                    if pins[i].1 == target_sub {
                        let (_, _, d, t) = pins.remove(i);
                        out.push((d, t));
                    } else {
                        i += 1;
                    }
                }
                out
            }
        }
    })
}

fn release_leaked_query_pins(only_subid: Option<u32>) {
    if unsafe { pg_sys::MyProc.is_null() } {
        return;
    }
    let drained = drain_leaked_query_pins(only_subid);
    for (db_oid, table_id) in drained {
        unsafe {
            let tag = table_lock_tag(db_oid, table_id);
            pg_sys::LockRelease(&tag, pg_sys::ShareLock as pg_sys::LOCKMODE, true);
        }
    }
}

fn promote_leaked_query_pins(my_subid: u32, parent_subid: u32) {
    ACTIVE_QUERY_PINS.with(|cell| {
        for entry in cell.borrow_mut().iter_mut() {
            if entry.1 == my_subid {
                entry.1 = parent_subid;
            }
        }
    });
}

fn try_acquire_table_exclusive(db_oid: u32, table_id: i64) -> bool {
    if unsafe { pg_sys::MyProc.is_null() } {
        return true;
    }
    if ACTIVE_QUERY_PINS.with(|cell| {
        cell.borrow()
            .iter()
            .any(|&(_, _, d, t)| d == db_oid && t == table_id)
    }) {
        return false;
    }
    let tag = unsafe { table_lock_tag(db_oid, table_id) };
    #[cfg(feature = "pg17")]
    let res = unsafe {
        pg_sys::LockAcquireExtended(
            &tag,
            pg_sys::ExclusiveLock as pg_sys::LOCKMODE,
            true,
            true,
            false,
            std::ptr::null_mut(),
        )
    };
    #[cfg(not(feature = "pg17"))]
    let res = unsafe {
        pg_sys::LockAcquireExtended(
            &tag,
            pg_sys::ExclusiveLock as pg_sys::LOCKMODE,
            true,
            true,
            false,
            std::ptr::null_mut(),
            false,
        )
    };
    matches!(
        res,
        pg_sys::LockAcquireResult::LOCKACQUIRE_OK
            | pg_sys::LockAcquireResult::LOCKACQUIRE_ALREADY_HELD
    )
}

fn acquire_table_exclusive_blocking(db_oid: u32, table_id: i64) {
    if unsafe { pg_sys::MyProc.is_null() } {
        return;
    }
    let tag = unsafe { table_lock_tag(db_oid, table_id) };
    unsafe {
        pg_sys::LockAcquire(&tag, pg_sys::ExclusiveLock as pg_sys::LOCKMODE, true, false);
    }
}

fn release_table_exclusive(db_oid: u32, table_id: i64) {
    if unsafe { pg_sys::MyProc.is_null() } {
        return;
    }
    let tag = unsafe { table_lock_tag(db_oid, table_id) };
    unsafe {
        pg_sys::LockRelease(&tag, pg_sys::ExclusiveLock as pg_sys::LOCKMODE, true);
    }
}

pub(crate) struct TableExclusiveGuard {
    db_oid: u32,
    table_id: i64,
}

impl Drop for TableExclusiveGuard {
    fn drop(&mut self) {
        release_table_exclusive(self.db_oid, self.table_id);
    }
}

pub(crate) fn try_acquire_table_exclusive_guard(table_id: i64) -> Option<TableExclusiveGuard> {
    let db_oid = current_db_oid();
    if try_acquire_table_exclusive(db_oid, table_id) {
        Some(TableExclusiveGuard { db_oid, table_id })
    } else {
        None
    }
}

struct ExclusiveTableLockGuard<F: Fn(u32, i64)> {
    db_oid: u32,
    table_id: i64,
    unlock: F,
}

impl<F: Fn(u32, i64)> Drop for ExclusiveTableLockGuard<F> {
    fn drop(&mut self) {
        (self.unlock)(self.db_oid, self.table_id);
    }
}

#[cfg(unix)]
fn path_inode_stamp(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    fs::symlink_metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn path_inode_stamp(_path: &Path) -> Option<(u64, u64)> {
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingPath {
    seq: u64,
    subid: u32,
    path: PathBuf,
    retire_key: Option<(u32, i64)>,
    retire_stamp: Option<(u64, u64)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TaggedDb {
    seq: u64,
    subid: u32,
    db_oid: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PendingDetach {
    subid: u32,
    db_oid: u32,
    relid: u32,
    table_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StashedDir {
    seq: u64,
    subid: u32,
    stash_path: PathBuf,
    original_path: PathBuf,
}

#[derive(Debug, Default)]
struct TxCleanupState {
    on_commit_remove: Vec<PendingPath>,
    on_abort_remove: Vec<PendingPath>,
    on_commit_remove_if_empty: Vec<PendingPath>,
    stashed_dirs: Vec<StashedDir>,
    on_commit_dirty_db: Vec<TaggedDb>,
    on_commit_clear_dirty_db: Vec<TaggedDb>,
    on_commit_detach: Vec<PendingDetach>,
    precommit_exclusive_locks: Vec<(u32, i64)>,
    xact_exclusive_locks: Vec<(u32, u32, i64)>,
}

impl TxCleanupState {
    fn schedule_remove_on_commit(&mut self, subid: u32, path: PathBuf) {
        let seq = next_seq();
        self.schedule_remove_on_commit_with_seq_and_key(subid, path, seq, None, None);
    }

    fn schedule_retire_on_commit(&mut self, subid: u32, db_oid: u32, table_id: i64, path: PathBuf) {
        let seq = next_seq();
        let retire_stamp = path_inode_stamp(&path);
        self.schedule_remove_on_commit_with_seq_and_key(
            subid,
            path,
            seq,
            Some((db_oid, table_id)),
            retire_stamp,
        );
    }

    fn schedule_remove_on_commit_with_seq(&mut self, subid: u32, path: PathBuf, seq: u64) {
        self.schedule_remove_on_commit_with_seq_and_key(subid, path, seq, None, None);
    }

    fn schedule_remove_on_commit_with_seq_and_key(
        &mut self,
        subid: u32,
        path: PathBuf,
        seq: u64,
        retire_key: Option<(u32, i64)>,
        retire_stamp: Option<(u64, u64)>,
    ) {
        if let Some(existing) = self
            .on_commit_remove
            .iter_mut()
            .find(|e| e.subid == subid && e.path == path)
        {
            existing.seq = existing.seq.max(seq);
            if retire_key.is_some() {
                existing.retire_key = retire_key;
                existing.retire_stamp = retire_stamp;
            }
        } else {
            self.on_commit_remove.push(PendingPath {
                seq,
                subid,
                path,
                retire_key,
                retire_stamp,
            });
        }
    }

    fn schedule_remove_if_empty_on_commit(&mut self, subid: u32, path: PathBuf) {
        if !self
            .on_commit_remove_if_empty
            .iter()
            .any(|e| e.subid == subid && e.path == path)
        {
            self.on_commit_remove_if_empty.push(PendingPath {
                seq: next_seq(),
                subid,
                path,
                retire_key: None,
                retire_stamp: None,
            });
        }
    }

    fn schedule_remove_on_abort(&mut self, subid: u32, path: PathBuf) {
        if !self
            .on_abort_remove
            .iter()
            .any(|e| e.subid == subid && e.path == path)
        {
            self.on_abort_remove.push(PendingPath {
                seq: next_seq(),
                subid,
                path,
                retire_key: None,
                retire_stamp: None,
            });
        }
    }

    fn schedule_mark_db_dirty_on_commit(&mut self, subid: u32, db_oid: u32) {
        let seq = next_seq();
        if let Some(existing) = self
            .on_commit_dirty_db
            .iter_mut()
            .find(|e| e.subid == subid && e.db_oid == db_oid)
        {
            existing.seq = existing.seq.max(seq);
        } else {
            self.on_commit_dirty_db
                .push(TaggedDb { seq, subid, db_oid });
        }
    }

    fn schedule_clear_dirty_db_on_commit(&mut self, subid: u32, db_oid: u32) {
        let seq = next_seq();
        if let Some(existing) = self
            .on_commit_clear_dirty_db
            .iter_mut()
            .find(|e| e.subid == subid && e.db_oid == db_oid)
        {
            existing.seq = existing.seq.max(seq);
        } else {
            self.on_commit_clear_dirty_db
                .push(TaggedDb { seq, subid, db_oid });
        }
    }

    fn schedule_detach_on_commit(&mut self, subid: u32, db_oid: u32, relid: u32, table_id: i64) {
        if !self.on_commit_detach.iter().any(|e| {
            e.subid == subid && e.db_oid == db_oid && e.relid == relid && e.table_id == table_id
        }) {
            self.on_commit_detach.push(PendingDetach {
                subid,
                db_oid,
                relid,
                table_id,
            });
        }
    }

    fn holds_xact_exclusive_lock(&self, db_oid: u32, table_id: i64) -> bool {
        self.xact_exclusive_locks
            .iter()
            .any(|&(_, d, t)| d == db_oid && t == table_id)
    }

    fn is_covered_by_on_commit_remove(&self, tdir: &Path) -> bool {
        self.on_commit_remove
            .iter()
            .any(|e| e.path == tdir || tdir.starts_with(&e.path))
    }

    fn max_stash_seq_by_path(&self) -> HashMap<PathBuf, u64> {
        let mut max_stash_seq: HashMap<PathBuf, u64> = HashMap::new();
        for s in &self.stashed_dirs {
            max_stash_seq
                .entry(s.original_path.clone())
                .and_modify(|m| *m = (*m).max(s.seq))
                .or_insert(s.seq);
        }
        max_stash_seq
    }

    fn pending_retire_keys(&self) -> Vec<(u32, i64)> {
        let max_stash_seq = self.max_stash_seq_by_path();
        let mut keys: Vec<(u32, i64)> = self
            .on_commit_remove
            .iter()
            .filter_map(|entry| {
                let superseded_by_stash = max_stash_seq.iter().any(|(orig, &stash_seq)| {
                    (entry.path == *orig || entry.path.starts_with(orig)) && entry.seq < stash_seq
                });
                if superseded_by_stash {
                    None
                } else {
                    entry
                        .retire_key
                        .filter(|&(db_oid, tid)| !self.holds_xact_exclusive_lock(db_oid, tid))
                }
            })
            .collect();
        keys.sort_unstable();
        keys.dedup();
        keys
    }

    fn promote_pending(entries: &mut Vec<PendingPath>, my_subid: u32, parent_subid: u32) {
        for entry in entries.iter_mut() {
            if entry.subid == my_subid {
                entry.subid = parent_subid;
            }
        }
        let mut i = 0;
        while i < entries.len() {
            if let Some(prev_idx) = entries[..i]
                .iter()
                .position(|prev| prev.subid == entries[i].subid && prev.path == entries[i].path)
            {
                let dup = entries.remove(i);
                entries[prev_idx].seq = entries[prev_idx].seq.max(dup.seq);
                if dup.retire_key.is_some() {
                    entries[prev_idx].retire_key = dup.retire_key;
                    entries[prev_idx].retire_stamp = dup.retire_stamp;
                }
            } else {
                i += 1;
            }
        }
    }

    fn promote_tagged_dbs(entries: &mut Vec<TaggedDb>, my_subid: u32, parent_subid: u32) {
        for entry in entries.iter_mut() {
            if entry.subid == my_subid {
                entry.subid = parent_subid;
            }
        }
        let mut i = 0;
        while i < entries.len() {
            if let Some(prev_idx) = entries[..i]
                .iter()
                .position(|prev| prev.subid == entries[i].subid && prev.db_oid == entries[i].db_oid)
            {
                let dup = entries.remove(i);
                entries[prev_idx].seq = entries[prev_idx].seq.max(dup.seq);
            } else {
                i += 1;
            }
        }
    }

    fn on_subxact_commit(&mut self, my_subid: u32, parent_subid: u32) {
        Self::promote_pending(&mut self.on_commit_remove, my_subid, parent_subid);
        Self::promote_pending(&mut self.on_abort_remove, my_subid, parent_subid);
        Self::promote_pending(&mut self.on_commit_remove_if_empty, my_subid, parent_subid);

        let mut i = 0;
        while i < self.stashed_dirs.len() {
            if self.stashed_dirs[i].subid == my_subid {
                let original_path = self.stashed_dirs[i].original_path.clone();
                let seq = self.stashed_dirs[i].seq;
                if let Some(parent_stash) = self
                    .stashed_dirs
                    .iter_mut()
                    .find(|s| s.subid == parent_subid && s.original_path == original_path)
                {
                    // `parent_subid` already holds the earlier pre-subxact stash for this path.
                    // Bump its seq to cover this inner stash, and clean up the intermediate stash
                    // on either commit or abort.
                    parent_stash.seq = parent_stash.seq.max(seq);
                    let intermediate = self.stashed_dirs.remove(i);
                    self.schedule_remove_on_abort(parent_subid, intermediate.stash_path);
                    continue;
                }
                self.stashed_dirs[i].subid = parent_subid;
            }
            i += 1;
        }

        Self::promote_tagged_dbs(&mut self.on_commit_dirty_db, my_subid, parent_subid);
        Self::promote_tagged_dbs(&mut self.on_commit_clear_dirty_db, my_subid, parent_subid);

        for entry in self.on_commit_detach.iter_mut() {
            if entry.subid == my_subid {
                entry.subid = parent_subid;
            }
        }
        let mut i = 0;
        while i < self.on_commit_detach.len() {
            let cur = self.on_commit_detach[i];
            if self.on_commit_detach[..i].contains(&cur) {
                self.on_commit_detach.remove(i);
            } else {
                i += 1;
            }
        }

        for entry in self.xact_exclusive_locks.iter_mut() {
            if entry.0 == my_subid {
                entry.0 = parent_subid;
            }
        }
        let mut i = 0;
        while i < self.xact_exclusive_locks.len() {
            let cur = self.xact_exclusive_locks[i];
            if self.xact_exclusive_locks[..i].contains(&cur) {
                self.xact_exclusive_locks.remove(i);
            } else {
                i += 1;
            }
        }
    }

    fn on_subxact_abort(
        &mut self,
        my_subid: u32,
    ) -> (Vec<PathBuf>, Vec<(PathBuf, PathBuf)>, Vec<(u32, i64)>) {
        self.on_commit_remove.retain(|e| e.subid != my_subid);
        self.on_commit_remove_if_empty
            .retain(|e| e.subid != my_subid);
        self.on_commit_dirty_db.retain(|e| e.subid != my_subid);
        self.on_commit_clear_dirty_db
            .retain(|e| e.subid != my_subid);
        self.on_commit_detach.retain(|e| e.subid != my_subid);

        let mut abort_paths = Vec::new();
        let mut i = 0;
        while i < self.on_abort_remove.len() {
            if self.on_abort_remove[i].subid == my_subid {
                abort_paths.push(self.on_abort_remove.remove(i).path);
            } else {
                i += 1;
            }
        }

        let mut restores = Vec::new();
        let mut idx = self.stashed_dirs.len();
        while idx > 0 {
            idx -= 1;
            if self.stashed_dirs[idx].subid == my_subid {
                let s = self.stashed_dirs.remove(idx);
                restores.push((s.stash_path, s.original_path));
            }
        }

        let mut abort_locks = Vec::new();
        let mut i = 0;
        while i < self.xact_exclusive_locks.len() {
            if self.xact_exclusive_locks[i].0 == my_subid {
                let (_, db_oid, tid) = self.xact_exclusive_locks.remove(i);
                abort_locks.push((db_oid, tid));
            } else {
                i += 1;
            }
        }

        (abort_paths, restores, abort_locks)
    }

    fn on_xact_commit(&mut self) -> CommitActions {
        self.on_abort_remove.clear();

        let mut max_stash_seq: HashMap<PathBuf, u64> = HashMap::new();
        let mut stash_paths = Vec::with_capacity(self.stashed_dirs.len());
        for s in self.stashed_dirs.drain(..) {
            max_stash_seq
                .entry(s.original_path)
                .and_modify(|m| *m = (*m).max(s.seq))
                .or_insert(s.seq);
            if !stash_paths.contains(&s.stash_path) {
                stash_paths.push(s.stash_path);
            }
        }

        let mut deduped: Vec<(PathBuf, Option<(u32, i64)>, Option<(u64, u64)>)> =
            Vec::with_capacity(self.on_commit_remove.len());
        for entry in self.on_commit_remove.drain(..) {
            let superseded_by_stash = max_stash_seq.iter().any(|(orig, &stash_seq)| {
                (entry.path == *orig || entry.path.starts_with(orig)) && entry.seq < stash_seq
            });
            if superseded_by_stash {
                continue;
            }
            if let Some(existing) = deduped.iter_mut().find(|(p, _, _)| *p == entry.path) {
                if entry.retire_key.is_some() {
                    existing.1 = entry.retire_key;
                    existing.2 = entry.retire_stamp;
                }
            } else {
                deduped.push((entry.path, entry.retire_key, entry.retire_stamp));
            }
        }

        let mut commit_remove_paths = Vec::new();
        let mut commit_retire_paths = Vec::new();
        for (path, retire_key, retire_stamp) in deduped {
            match retire_key {
                None => commit_remove_paths.push(path),
                Some((db_oid, table_id)) => {
                    commit_retire_paths.push((path, db_oid, table_id, retire_stamp))
                }
            }
        }

        let mut remove_if_empty_paths = Vec::with_capacity(self.on_commit_remove_if_empty.len());
        for entry in self.on_commit_remove_if_empty.drain(..) {
            if !remove_if_empty_paths.contains(&entry.path) {
                remove_if_empty_paths.push(entry.path);
            }
        }

        let mut max_clear_seq: HashMap<u32, u64> = HashMap::new();
        for entry in self.on_commit_clear_dirty_db.drain(..) {
            max_clear_seq
                .entry(entry.db_oid)
                .and_modify(|m| *m = (*m).max(entry.seq))
                .or_insert(entry.seq);
        }

        let mut dirty_dbs = Vec::with_capacity(self.on_commit_dirty_db.len());
        for entry in self.on_commit_dirty_db.drain(..) {
            let cleared_after = max_clear_seq
                .get(&entry.db_oid)
                .is_some_and(|&clear_seq| entry.seq < clear_seq);
            if !cleared_after && !dirty_dbs.contains(&entry.db_oid) {
                dirty_dbs.push(entry.db_oid);
            }
        }

        let mut detach_markers = Vec::with_capacity(self.on_commit_detach.len());
        for entry in self.on_commit_detach.drain(..) {
            let key = (entry.db_oid, entry.relid, entry.table_id);
            if !detach_markers.contains(&key) {
                detach_markers.push(key);
            }
        }

        let precommit_exclusive_locks = std::mem::take(&mut self.precommit_exclusive_locks);
        let mut xact_exclusive_locks: Vec<(u32, i64)> = self
            .xact_exclusive_locks
            .drain(..)
            .map(|(_, d, t)| (d, t))
            .collect();
        xact_exclusive_locks.sort_unstable();
        xact_exclusive_locks.dedup();

        CommitActions {
            stash_paths,
            commit_remove_paths,
            commit_retire_paths,
            remove_if_empty_paths,
            dirty_dbs,
            detach_markers,
            precommit_exclusive_locks,
            xact_exclusive_locks,
        }
    }

    fn on_xact_abort(&mut self) -> (Vec<PathBuf>, Vec<(PathBuf, PathBuf)>, Vec<(u32, i64)>) {
        self.on_commit_remove.clear();
        self.on_commit_remove_if_empty.clear();
        self.on_commit_dirty_db.clear();
        self.on_commit_clear_dirty_db.clear();
        self.on_commit_detach.clear();
        let mut precommit_locks = std::mem::take(&mut self.precommit_exclusive_locks);
        for (_, d, t) in self.xact_exclusive_locks.drain(..) {
            if !precommit_locks.contains(&(d, t)) {
                precommit_locks.push((d, t));
            }
        }
        let abort_paths = self.on_abort_remove.drain(..).map(|e| e.path).collect();
        let restores = self
            .stashed_dirs
            .drain(..)
            .rev()
            .map(|s| (s.stash_path, s.original_path))
            .collect();
        (abort_paths, restores, precommit_locks)
    }
}

#[derive(Debug, Default)]
struct CommitActions {
    stash_paths: Vec<PathBuf>,
    commit_remove_paths: Vec<PathBuf>,
    commit_retire_paths: Vec<(PathBuf, u32, i64, Option<(u64, u64)>)>,
    remove_if_empty_paths: Vec<PathBuf>,
    dirty_dbs: Vec<u32>,
    detach_markers: Vec<(u32, u32, i64)>,
    precommit_exclusive_locks: Vec<(u32, i64)>,
    xact_exclusive_locks: Vec<(u32, i64)>,
}

thread_local! {
    static TX_CLEANUP: RefCell<TxCleanupState> = RefCell::new(TxCleanupState::default());
    static ACTIVE_QUERY_PINS: RefCell<Vec<(u64, u32, u32, i64)>> = const { RefCell::new(Vec::new()) };
    #[cfg(test)]
    static TEST_PIN_RELEASES: RefCell<Vec<(u32, i64)>> = const { RefCell::new(Vec::new()) };
}

static CALLBACK_REGISTERED: AtomicBool = AtomicBool::new(false);

fn current_subid() -> u32 {
    unsafe { pg_sys::GetCurrentSubTransactionId() }
}

fn remove_path(path: &Path) {
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.is_dir() {
            let _ = fs::remove_dir_all(path);
        } else {
            let _ = fs::remove_file(path);
        }
    }
}

fn remove_path_and_empty_table_parent(path: &Path) {
    remove_path(path);
    if let Some(parent) = path.parent() {
        let is_table_dir = parent
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.parse::<i64>().is_ok())
            && parent
                .parent()
                .and_then(|gp| gp.parent())
                .and_then(|ggp| ggp.file_name())
                .and_then(|n| n.to_str())
                == Some("pg_lamina");
        if is_table_dir {
            let _ = fs::remove_dir(parent);
        }
    }
}

fn restore_stashed_dir(stash_path: &Path, original_path: &Path) {
    if stash_path.exists() {
        let _ = fs::remove_dir(original_path);
        let _ = fs::rename(stash_path, original_path);
    }
}

fn is_transient_rmdir_race(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput
    )
}

fn write_retire_manifest(
    pgdata: &Path,
    db_oid: u32,
    table_id: i64,
    paths: &[PathBuf],
) -> Result<(), String> {
    if paths.is_empty() {
        return Ok(());
    }
    let trash_dir = pgdata
        .join("pg_lamina")
        .join(db_oid.to_string())
        .join("_trash");
    let seq = next_seq();
    let pid = std::process::id();
    let tmp_path = trash_dir.join(format!("retire_{table_id}_{pid}_{seq}.list.tmp"));
    let final_path = trash_dir.join(format!("retire_{table_id}_{pid}_{seq}.list"));

    let mut content = format!("{table_id}\n");
    for p in paths {
        let rel_or_abs = p.strip_prefix(pgdata).unwrap_or(p);
        content.push_str(&rel_or_abs.to_string_lossy());
        content.push('\n');
    }

    for attempt in 0..4 {
        match fs::create_dir_all(&trash_dir) {
            Ok(()) => {}
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => return Err(format!("create trash dir {}: {e}", trash_dir.display())),
        }
        match fs::write(&tmp_path, content.as_bytes()) {
            Ok(()) => {}
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => {
                return Err(format!("write trash manifest {}: {e}", tmp_path.display()));
            }
        }
        match fs::rename(&tmp_path, &final_path) {
            Ok(()) => return Ok(()),
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => {
                return Err(format!(
                    "rename trash manifest {} -> {}: {e}",
                    tmp_path.display(),
                    final_path.display()
                ));
            }
        }
    }
    Ok(())
}

fn write_detach_marker(
    pgdata: &Path,
    db_oid: u32,
    relid: u32,
    table_id: i64,
) -> Result<(), String> {
    let dir = pgdata.join("pg_lamina").join("_detach");
    let path = dir.join(format!("{db_oid}_{relid}_{table_id}"));
    for attempt in 0..4 {
        match fs::create_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => return Err(format!("create detach dir {}: {e}", dir.display())),
        }
        match fs::write(&path, b"") {
            Ok(()) => return Ok(()),
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => return Err(format!("write detach marker {}: {e}", path.display())),
        }
    }
    Ok(())
}

fn execute_commit_removals_at(actions: &CommitActions, pgdata: Option<&Path>) -> Vec<PathBuf> {
    let mut evict_paths = Vec::new();
    for path in &actions.stash_paths {
        remove_path(path);
        evict_paths.push(path.clone());
    }
    for path in &actions.commit_remove_paths {
        remove_path(path);
        evict_paths.push(path.clone());
    }

    let mut deferred_by_key: HashMap<(u32, i64), Vec<PathBuf>> = HashMap::new();
    for (path, db_oid, table_id, retire_stamp) in &actions.commit_retire_paths {
        let can_unlink_now = pgdata.is_none()
            || actions
                .precommit_exclusive_locks
                .contains(&(*db_oid, *table_id))
            || actions.xact_exclusive_locks.contains(&(*db_oid, *table_id));
        if can_unlink_now {
            remove_path(path);
            evict_paths.push(path.clone());
        } else {
            let still_same_inode = retire_stamp.map_or_else(
                || fs::symlink_metadata(path).is_ok(),
                |exp| path_inode_stamp(path) == Some(exp),
            );
            if still_same_inode {
                deferred_by_key
                    .entry((*db_oid, *table_id))
                    .or_default()
                    .push(path.clone());
            }
        }
    }

    if let Some(pgd) = pgdata {
        for ((db_oid, table_id), paths) in deferred_by_key {
            let _ = write_retire_manifest(pgd, db_oid, table_id, &paths);
        }
        for &(db_oid, relid, table_id) in &actions.detach_markers {
            let _ = write_detach_marker(pgd, db_oid, relid, table_id);
        }
    }

    for path in &actions.remove_if_empty_paths {
        let _ = fs::remove_dir(path);
    }

    evict_paths
}

#[cfg(test)]
fn execute_commit_removals(actions: &CommitActions) {
    let _ = execute_commit_removals_at(actions, None);
}

fn execute_commit_actions(actions: CommitActions) {
    let pgdata = pg_data_dir().ok();
    let evict_paths = execute_commit_removals_at(&actions, pgdata.as_deref());
    for (db_oid, table_id) in actions.precommit_exclusive_locks {
        release_table_exclusive(db_oid, table_id);
    }
    for (db_oid, table_id) in actions.xact_exclusive_locks {
        release_table_exclusive(db_oid, table_id);
    }
    if !evict_paths.is_empty() {
        crate::format_v2::raw::evict_cached_bin_files_for_prefixes(&evict_paths);
        crate::bgworker::try_evict_prefixes(&evict_paths);
    }
    crate::format_v2::raw::prune_unlinked_bin_files();
    for db_oid in actions.dirty_dbs {
        let _ = mark_db_dirty_now(db_oid);
    }
}

fn execute_abort_actions_local(
    abort_paths: Vec<PathBuf>,
    restores: Vec<(PathBuf, PathBuf)>,
) -> Vec<PathBuf> {
    let mut evict_paths = Vec::with_capacity(abort_paths.len() + restores.len() * 2);
    for path in abort_paths {
        evict_paths.push(path.clone());
        remove_path_and_empty_table_parent(&path);
    }
    for (stash_path, original_path) in restores {
        evict_paths.push(stash_path.clone());
        evict_paths.push(original_path.clone());
        restore_stashed_dir(&stash_path, &original_path);
    }
    if !evict_paths.is_empty() {
        crate::format_v2::raw::evict_cached_bin_files_for_prefixes(&evict_paths);
    }
    crate::format_v2::raw::prune_unlinked_bin_files();
    evict_paths
}

fn execute_abort_actions(abort_paths: Vec<PathBuf>, restores: Vec<(PathBuf, PathBuf)>) {
    let evict_paths = execute_abort_actions_local(abort_paths, restores);
    if !evict_paths.is_empty() && !crate::bgworker::is_native_engine_process() {
        crate::bgworker::try_evict_prefixes(&evict_paths);
    }
}

/// Immediately remove uncommitted part directories and evict their cache entries.
/// Used on `Result::Err` paths before returning to callers such as `BackgroundWorker::transaction`,
/// which commits the PG transaction even when the closure returns `Err(...)`.
pub(crate) fn cleanup_uncommitted_dirs_now(dirs: &[PathBuf]) {
    if dirs.is_empty() {
        return;
    }
    execute_abort_actions(dirs.to_vec(), Vec::new());
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn lamina_xact_callback(
    event: pg_sys::XactEvent::Type,
    _arg: *mut std::ffi::c_void,
) {
    match event {
        pg_sys::XactEvent::XACT_EVENT_PRE_COMMIT
        | pg_sys::XactEvent::XACT_EVENT_PARALLEL_PRE_COMMIT => {
            let keys = TX_CLEANUP.with(|cell| cell.borrow().pending_retire_keys());
            for (db_oid, tid) in keys {
                if try_acquire_table_exclusive(db_oid, tid) {
                    TX_CLEANUP.with(|cell| {
                        let mut st = cell.borrow_mut();
                        if !st.precommit_exclusive_locks.contains(&(db_oid, tid)) {
                            st.precommit_exclusive_locks.push((db_oid, tid));
                        }
                    });
                }
            }
        }
        pg_sys::XactEvent::XACT_EVENT_PRE_PREPARE => {
            let has_pending_fs = TX_CLEANUP.with(|cell| {
                let st = cell.borrow();
                !st.on_commit_remove.is_empty()
                    || !st.on_abort_remove.is_empty()
                    || !st.on_commit_remove_if_empty.is_empty()
                    || !st.stashed_dirs.is_empty()
            });
            if has_pending_fs {
                pgrx::error!(
                    "cannot PREPARE TRANSACTION with pending pg_lamina filesystem operations"
                );
            }
        }
        pg_sys::XactEvent::XACT_EVENT_COMMIT | pg_sys::XactEvent::XACT_EVENT_PARALLEL_COMMIT => {
            release_leaked_query_pins(None);
            let actions = TX_CLEANUP.with(|cell| cell.borrow_mut().on_xact_commit());
            execute_commit_actions(actions);
        }
        pg_sys::XactEvent::XACT_EVENT_ABORT | pg_sys::XactEvent::XACT_EVENT_PARALLEL_ABORT => {
            release_leaked_query_pins(None);
            let (abort_paths, restores, precommit_locks) =
                TX_CLEANUP.with(|cell| cell.borrow_mut().on_xact_abort());
            execute_abort_actions(abort_paths, restores);
            for (db_oid, tid) in precommit_locks {
                release_table_exclusive(db_oid, tid);
            }
            crate::format_v2::raw::prune_unlinked_bin_files();
        }
        _ => {}
    }
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn lamina_subxact_callback(
    event: pg_sys::SubXactEvent::Type,
    my_subid: pg_sys::SubTransactionId,
    parent_subid: pg_sys::SubTransactionId,
    _arg: *mut std::ffi::c_void,
) {
    match event {
        pg_sys::SubXactEvent::SUBXACT_EVENT_COMMIT_SUB => {
            promote_leaked_query_pins(my_subid, parent_subid);
            TX_CLEANUP.with(|cell| cell.borrow_mut().on_subxact_commit(my_subid, parent_subid));
        }
        pg_sys::SubXactEvent::SUBXACT_EVENT_ABORT_SUB => {
            release_leaked_query_pins(Some(my_subid));
            let (abort_paths, restores, abort_locks) =
                TX_CLEANUP.with(|cell| cell.borrow_mut().on_subxact_abort(my_subid));
            execute_abort_actions(abort_paths, restores);
            for (db_oid, tid) in abort_locks {
                release_table_exclusive(db_oid, tid);
            }
        }
        _ => {}
    }
}

pub(crate) fn ensure_xact_callback() {
    if !CALLBACK_REGISTERED.swap(true, Ordering::SeqCst) {
        unsafe {
            pg_sys::RegisterXactCallback(Some(lamina_xact_callback), std::ptr::null_mut());
            pg_sys::RegisterSubXactCallback(Some(lamina_subxact_callback), std::ptr::null_mut());
        }
    }
}

/// Schedule `path` to be removed only if the current PostgreSQL transaction commits.
#[allow(dead_code)]
pub(crate) fn schedule_remove_on_commit(path: PathBuf) {
    ensure_xact_callback();
    let subid = current_subid();
    TX_CLEANUP.with(|cell| cell.borrow_mut().schedule_remove_on_commit(subid, path));
}

/// Schedule `path` belonging to `table_id` to be retired on commit: unlinked immediately if
/// no concurrent `lamina.query` reader pin is active at `PRE_COMMIT`, or deferred to `_trash/`
/// until active readers finish.
pub(crate) fn schedule_retire_on_commit(table_id: i64, path: PathBuf) {
    ensure_xact_callback();
    let subid = current_subid();
    let db_oid = current_db_oid();
    if let Ok(pgdata) = pg_data_dir() {
        if let Ok(rel) = path.strip_prefix(&pgdata) {
            if let Some(rel_str) = rel.to_str() {
                if let Some(path_db) = parse_part_rel_db_oid(rel_str) {
                    if db_oid != 0 && path_db != db_oid {
                        return;
                    }
                }
            }
        }
    }
    TX_CLEANUP.with(|cell| {
        cell.borrow_mut()
            .schedule_retire_on_commit(subid, db_oid, table_id, path)
    });
}

/// Schedule `path` to be removed on commit only if it is empty.
#[allow(dead_code)]
pub(crate) fn schedule_remove_if_empty_on_commit(path: PathBuf) {
    ensure_xact_callback();
    let subid = current_subid();
    TX_CLEANUP.with(|cell| {
        cell.borrow_mut()
            .schedule_remove_if_empty_on_commit(subid, path)
    });
}

/// Schedule `path` to be removed only if the current PostgreSQL transaction or savepoint aborts
/// (used for newly published v2 part directories and staging directories during ingest).
pub(crate) fn schedule_remove_on_abort(path: PathBuf) {
    ensure_xact_callback();
    let subid = current_subid();
    TX_CLEANUP.with(|cell| cell.borrow_mut().schedule_remove_on_abort(subid, path));
}

pub(crate) fn dirty_dir() -> Result<PathBuf, String> {
    Ok(pg_data_dir()?.join("pg_lamina").join("_dirty"))
}

pub(crate) fn detach_dir() -> Result<PathBuf, String> {
    Ok(pg_data_dir()?.join("pg_lamina").join("_detach"))
}

pub(crate) fn schedule_detach_on_commit(relid: u32, table_id: i64) {
    ensure_xact_callback();
    let subid = current_subid();
    let db_oid = current_db_oid();
    TX_CLEANUP.with(|cell| {
        cell.borrow_mut()
            .schedule_detach_on_commit(subid, db_oid, relid, table_id)
    });
}

/// Immediately write a marker file signaling the reconciler launcher that `db_oid`
/// has dirty tables to reconcile.
pub(crate) fn mark_db_dirty_now_in(dirty_dir: &Path, db_oid: u32) -> Result<(), String> {
    fs::create_dir_all(dirty_dir)
        .map_err(|e| format!("create dirty dir {}: {e}", dirty_dir.display()))?;
    let path = dirty_dir.join(db_oid.to_string());
    fs::write(&path, b"").map_err(|e| format!("write dirty marker {}: {e}", path.display()))?;
    Ok(())
}

/// Immediately write a marker file signaling the reconciler launcher that `db_oid`
/// has dirty tables to reconcile.
pub(crate) fn mark_db_dirty_now(db_oid: u32) -> Result<(), String> {
    let dir = dirty_dir()?;
    mark_db_dirty_now_in(&dir, db_oid)
}

const INFLIGHT_PREFIX: &str = ".inflight_";

pub(crate) fn inflight_marker_path_in(dirty_dir: &Path, db_oid: u32) -> PathBuf {
    dirty_dir.join(format!("{INFLIGHT_PREFIX}{db_oid}"))
}

pub(crate) fn parse_inflight_db_oid(name: &str) -> Option<u32> {
    name.strip_prefix(INFLIGHT_PREFIX)
        .and_then(|rest| rest.parse::<u32>().ok())
}

pub(crate) fn create_inflight_marker_in(dirty_dir: &Path, db_oid: u32) -> Result<PathBuf, String> {
    fs::create_dir_all(dirty_dir)
        .map_err(|e| format!("create dirty dir {}: {e}", dirty_dir.display()))?;
    let path = inflight_marker_path_in(dirty_dir, db_oid);
    fs::write(&path, b"").map_err(|e| format!("write inflight marker {}: {e}", path.display()))?;
    Ok(path)
}

pub(crate) fn create_inflight_marker(db_oid: u32) -> Result<PathBuf, String> {
    let dir = dirty_dir()?;
    create_inflight_marker_in(&dir, db_oid)
}

pub(crate) fn remove_inflight_marker_in(dirty_dir: &Path, db_oid: u32) {
    let path = inflight_marker_path_in(dirty_dir, db_oid);
    let _ = fs::remove_file(&path);
}

pub(crate) fn remove_inflight_marker(db_oid: u32) {
    if let Ok(dir) = dirty_dir() {
        remove_inflight_marker_in(&dir, db_oid);
    }
}

/// Reconcile `<dirty_dir>/.inflight_<db_oid>` after `pg_lamina_reconcile_db_main` exits:
/// if `.inflight_<db_oid>` still exists (abnormal exit / early return / SIGTERM / SkippedLocked)
/// or `wait_failed` is true, remove `.inflight_<db_oid>` and, when `had_dirty_marker`,
/// restore `<dirty_dir>/<db_oid>`. Returns `true` if the dirty marker was restored.
pub(crate) fn finalize_inflight_marker_in(
    dirty_dir: &Path,
    db_oid: u32,
    had_dirty_marker: bool,
    wait_failed: bool,
) -> bool {
    let inflight = inflight_marker_path_in(dirty_dir, db_oid);
    let still_inflight = fs::symlink_metadata(&inflight).is_ok();
    if still_inflight {
        let _ = fs::remove_file(&inflight);
    }
    if had_dirty_marker && (still_inflight || wait_failed) {
        let _ = mark_db_dirty_now_in(dirty_dir, db_oid);
        return true;
    }
    false
}

pub(crate) fn sweep_stale_inflight_markers_in(dirty_dir: &Path) {
    if let Ok(entries) = fs::read_dir(dirty_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if let Some(name) = entry.file_name().to_str() {
                if parse_inflight_db_oid(name).is_some() {
                    let _ = fs::remove_file(&path);
                }
            }
        }
    }
}

pub(crate) fn cleanup_dropped_dirty_dir_in(dirty_dir: &Path, live_dbs: &HashMap<u32, bool>) {
    if let Ok(entries) = fs::read_dir(dirty_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if let Some(name) = entry.file_name().to_str() {
                let db_oid = name
                    .parse::<u32>()
                    .ok()
                    .or_else(|| parse_inflight_db_oid(name));
                if let Some(db_oid) = db_oid {
                    if !live_dbs.contains_key(&db_oid) {
                        let _ = fs::remove_file(&path);
                    }
                }
            }
        }
    }
}

/// Schedule a dirty-DB marker to be written once the current PostgreSQL transaction commits,
/// ensuring the reconciler only wakes up after DML changes and row locks are committed.
pub(crate) fn schedule_mark_db_dirty_on_commit(db_oid: u32) {
    ensure_xact_callback();
    let subid = current_subid();
    TX_CLEANUP.with(|cell| {
        cell.borrow_mut()
            .schedule_mark_db_dirty_on_commit(subid, db_oid)
    });
}

fn schedule_db_cleanup_on_commit_at(
    state: &mut TxCleanupState,
    subid: u32,
    pg_lamina_root: &Path,
    db_oid: u32,
) {
    let db_dir = pg_lamina_root.join(db_oid.to_string());
    if let Ok(entries) = fs::read_dir(&db_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name();
            if let Some(tid) = name.to_str().and_then(|s| s.parse::<i64>().ok()) {
                state.schedule_retire_on_commit(subid, db_oid, tid, path);
            } else if name.to_str() != Some("_trash") {
                state.schedule_remove_on_commit(subid, path);
            }
        }
    }
    let trash_dir = db_dir.join("_trash");
    if trash_dir.exists() {
        state.schedule_remove_if_empty_on_commit(subid, trash_dir);
    }
    if db_dir.exists() {
        state.schedule_remove_if_empty_on_commit(subid, db_dir);
    }
    let dirty_marker = pg_lamina_root.join("_dirty").join(db_oid.to_string());
    if fs::symlink_metadata(&dirty_marker).is_ok() {
        state.schedule_remove_on_commit(subid, dirty_marker);
    }
    state.schedule_clear_dirty_db_on_commit(subid, db_oid);
}

/// Schedule cleanup of all Format v2 files and dirty markers for `db_oid` on transaction commit
/// (savepoint-safe; used when dropping `lamina.tables` or `DROP EXTENSION pg_lamina`).
pub(crate) fn schedule_db_cleanup_on_commit(db_oid: u32) {
    let Ok(pgdata) = pg_data_dir() else {
        return;
    };
    ensure_xact_callback();
    let subid = current_subid();
    let pg_lamina_root = pgdata.join("pg_lamina");
    TX_CLEANUP.with(|cell| {
        schedule_db_cleanup_on_commit_at(&mut cell.borrow_mut(), subid, &pg_lamina_root, db_oid);
    });
}

fn schedule_empty_db_cleanup_on_commit_at(
    state: &mut TxCleanupState,
    subid: u32,
    pg_lamina_root: &Path,
    db_oid: u32,
) {
    let db_dir = pg_lamina_root.join(db_oid.to_string());
    state.schedule_remove_if_empty_on_commit(subid, db_dir.join("_tmp"));
    state.schedule_remove_if_empty_on_commit(subid, db_dir.join("_trash"));
    state.schedule_remove_if_empty_on_commit(subid, db_dir);
    let dirty_marker = pg_lamina_root.join("_dirty").join(db_oid.to_string());
    if fs::symlink_metadata(&dirty_marker).is_ok() {
        state.schedule_remove_on_commit(subid, dirty_marker);
    }
    state.schedule_clear_dirty_db_on_commit(subid, db_oid);
}

/// Schedule cleanup of empty `<db_oid>/_tmp`, `<db_oid>/_trash`, `<db_oid>`, and `_dirty/<db_oid>`
/// on commit when `lamina.tables` becomes empty (savepoint-safe).
pub(crate) fn schedule_empty_db_cleanup_on_commit() {
    let Ok(pgdata) = pg_data_dir() else {
        return;
    };
    ensure_xact_callback();
    let subid = current_subid();
    let db_oid = current_db_oid();
    let pg_lamina_root = pgdata.join("pg_lamina");
    TX_CLEANUP.with(|cell| {
        schedule_empty_db_cleanup_on_commit_at(
            &mut cell.borrow_mut(),
            subid,
            &pg_lamina_root,
            db_oid,
        );
    });
}

fn schedule_prune_empty_db_dirs_on_commit_at(
    state: &mut TxCleanupState,
    subid: u32,
    pg_lamina_root: &Path,
    db_oid: u32,
) {
    let db_dir = pg_lamina_root.join(db_oid.to_string());
    state.schedule_remove_if_empty_on_commit(subid, db_dir.join("_tmp"));
    state.schedule_remove_if_empty_on_commit(subid, db_dir.join("_trash"));
    state.schedule_remove_if_empty_on_commit(subid, db_dir);
}

/// Schedule pruning of empty `<db_oid>/_tmp`, `<db_oid>/_trash`, and `<db_oid>` on commit
/// without clearing `_dirty/<db_oid>`, preventing concurrent last-table `DELETE`s from leaving
/// an empty `_tmp` directory behind.
pub(crate) fn schedule_prune_empty_db_dirs_on_commit() {
    let Ok(pgdata) = pg_data_dir() else {
        return;
    };
    ensure_xact_callback();
    let subid = current_subid();
    let db_oid = current_db_oid();
    let pg_lamina_root = pgdata.join("pg_lamina");
    TX_CLEANUP.with(|cell| {
        schedule_prune_empty_db_dirs_on_commit_at(
            &mut cell.borrow_mut(),
            subid,
            &pg_lamina_root,
            db_oid,
        );
    });
}

fn list_trash_manifests_for_table(
    pg_lamina_root: &Path,
    db_oid: u32,
    table_id: i64,
) -> Vec<PathBuf> {
    let trash_dir = pg_lamina_root.join(db_oid.to_string()).join("_trash");
    let Ok(entries) = fs::read_dir(&trash_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("list") {
            continue;
        }
        let Ok(content) = fs::read_to_string(&path) else {
            continue;
        };
        if content
            .lines()
            .next()
            .and_then(|s| s.trim().parse::<i64>().ok())
            == Some(table_id)
        {
            out.push(path);
        }
    }
    out
}

fn purge_trash_manifests_for_table_at(
    pg_lamina_root: &Path,
    db_oid: u32,
    table_id: i64,
    skip_path: Option<&Path>,
) -> Vec<PathBuf> {
    let pgdata = pg_lamina_root.parent().unwrap_or(pg_lamina_root);
    let manifests = list_trash_manifests_for_table(pg_lamina_root, db_oid, table_id);
    let mut evicted = Vec::new();
    for manifest_path in manifests {
        let Ok(content) = fs::read_to_string(&manifest_path) else {
            continue;
        };
        let mut lines = content.lines();
        if lines.next().and_then(|s| s.trim().parse::<i64>().ok()) != Some(table_id) {
            continue;
        }
        for line in lines {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let p = Path::new(trimmed);
            let abs = if p.is_absolute() {
                p.to_path_buf()
            } else {
                pgdata.join(p)
            };
            if skip_path.is_some_and(|sp| abs == sp) {
                continue;
            }
            remove_path(&abs);
            evicted.push(abs);
        }
        let _ = fs::remove_file(&manifest_path);
    }
    let trash_dir = pg_lamina_root.join(db_oid.to_string()).join("_trash");
    let _ = fs::remove_dir(&trash_dir);
    evicted
}

fn prepare_table_dir_with(
    state: &mut TxCleanupState,
    subid: u32,
    pg_lamina_root: &Path,
    db_oid: u32,
    table_id: i64,
    acquire_excl: impl Fn(u32, i64),
    release_excl: impl Fn(u32, i64),
    on_evict: impl Fn(&[PathBuf]),
) -> Result<(), String> {
    let db_dir = pg_lamina_root.join(db_oid.to_string());
    let tdir = db_dir.join(table_id.to_string());
    let tdir_exists = tdir.exists();
    let has_trash = !list_trash_manifests_for_table(pg_lamina_root, db_oid, table_id).is_empty();
    if !tdir_exists && !has_trash {
        return Ok(());
    }

    let covered = tdir_exists && state.is_covered_by_on_commit_remove(&tdir);
    if !covered {
        let need_temp_lock = !state.holds_xact_exclusive_lock(db_oid, table_id);
        if need_temp_lock {
            acquire_excl(db_oid, table_id);
        }
        let _guard = need_temp_lock.then(|| ExclusiveTableLockGuard {
            db_oid,
            table_id,
            unlock: &release_excl,
        });
        let mut evicted =
            purge_trash_manifests_for_table_at(pg_lamina_root, db_oid, table_id, None);
        if tdir.exists() {
            fs::remove_dir_all(&tdir)
                .map_err(|e| format!("remove stale table dir {}: {e}", tdir.display()))?;
            evicted.push(tdir);
        }
        if !evicted.is_empty() {
            on_evict(&evicted);
        }
        return Ok(());
    }

    if !state.holds_xact_exclusive_lock(db_oid, table_id) {
        acquire_excl(db_oid, table_id);
        state.xact_exclusive_locks.push((subid, db_oid, table_id));
    }
    let mut evicted =
        purge_trash_manifests_for_table_at(pg_lamina_root, db_oid, table_id, Some(&tdir));

    if let Some(existing) = state
        .stashed_dirs
        .iter_mut()
        .find(|s| s.subid == subid && s.original_path == tdir)
    {
        existing.seq = next_seq();
        fs::remove_dir_all(&tdir)
            .map_err(|e| format!("remove replaced table dir {}: {e}", tdir.display()))?;
        evicted.push(tdir);
        on_evict(&evicted);
        return Ok(());
    }

    let seq = next_seq();
    let tmp_dir = db_dir.join("_tmp");
    let stash_path = tmp_dir.join(format!("_stash_t{table_id}_{}_{seq}", std::process::id()));
    for attempt in 0..4 {
        match fs::create_dir_all(&tmp_dir) {
            Ok(()) => {}
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => return Err(format!("create tmp dir {}: {e}", tmp_dir.display())),
        }
        match fs::rename(&tdir, &stash_path) {
            Ok(()) => break,
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) && tdir.exists() => {
                continue;
            }
            Err(e) => {
                return Err(format!(
                    "stash table dir {} -> {}: {e}",
                    tdir.display(),
                    stash_path.display()
                ));
            }
        }
    }
    evicted.push(tdir.clone());
    on_evict(&evicted);
    state.stashed_dirs.push(StashedDir {
        seq,
        subid,
        stash_path: stash_path.clone(),
        original_path: tdir,
    });
    state.schedule_remove_on_commit_with_seq(subid, stash_path, seq);
    Ok(())
}

#[cfg(test)]
fn prepare_table_dir_at(
    state: &mut TxCleanupState,
    subid: u32,
    pg_lamina_root: &Path,
    db_oid: u32,
    table_id: i64,
) -> Result<(), String> {
    prepare_table_dir_with(
        state,
        subid,
        pg_lamina_root,
        db_oid,
        table_id,
        |_, _| {},
        |_, _| {},
        |_| {},
    )
}

/// Prepare `table_dir(table_id)` before writing parts for a newly allocated `table_id`:
/// - If an unscheduled orphan directory or deferred `_trash` manifest exists on disk, removes
///   and purges them immediately (under exclusive pin).
/// - If `table_dir(table_id)` is pending commit removal from an earlier `TRUNCATE`, `DELETE`, or
///   `DROP EXTENSION` in the same transaction, acquires & holds exclusive pin until subxact/xact end,
///   purges matching `_trash` manifests, and stashes `tdir` savepoint-safely in `_tmp/`.
pub(crate) fn prepare_table_dir(table_id: i64) -> Result<(), String> {
    let pg_lamina_root = pg_data_dir()?.join("pg_lamina");
    let db_oid = current_db_oid();
    ensure_xact_callback();
    let subid = current_subid();
    TX_CLEANUP.with(|cell| {
        prepare_table_dir_with(
            &mut cell.borrow_mut(),
            subid,
            &pg_lamina_root,
            db_oid,
            table_id,
            acquire_table_exclusive_blocking,
            release_table_exclusive,
            |evicted| {
                crate::format_v2::raw::evict_cached_bin_files_for_prefixes(evicted);
                crate::bgworker::try_evict_prefixes(evicted);
            },
        )
    })
}

pub(crate) fn pg_start_system_time() -> Option<SystemTime> {
    const PG_TO_UNIX_USECS: i64 = (pg_sys::POSTGRES_EPOCH_JDATE as i64
        - pg_sys::UNIX_EPOCH_JDATE as i64)
        * pg_sys::USECS_PER_DAY;
    let pg_start = unsafe { pg_sys::PgStartTime };
    if pg_start <= 0 {
        return None;
    }
    let unix_usecs = pg_start.checked_add(PG_TO_UNIX_USECS)?;
    if unix_usecs <= 0 {
        return None;
    }
    Some(UNIX_EPOCH + Duration::from_micros(unix_usecs as u64))
}

pub(crate) fn is_pg_backend_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    if pid as u32 == std::process::id() {
        return true;
    }
    if unsafe { pg_sys::MyProc.is_null() } {
        return false;
    }
    unsafe { !pg_sys::BackendPidGetProc(pid).is_null() }
}

fn parse_tmp_entry_os_pid(name: &str) -> Option<i32> {
    if let Some(rest) = name.strip_prefix("_stash_t") {
        let mut parts = rest.split('_');
        let _tid = parts.next()?;
        let pid_str = parts.next()?;
        let _seq = parts.next()?;
        return pid_str.parse::<i32>().ok();
    }
    if name.starts_with('t') {
        let mut parts = name.split('_');
        let _tid = parts.next()?;
        let _pid = parts.next()?;
        let os_pid_str = parts.next()?;
        return os_pid_str.parse::<i32>().ok();
    }
    None
}

fn sweep_stale_tmp_dir_with(
    db_dir: &Path,
    pg_start: Option<SystemTime>,
    is_pid_alive: impl Fn(i32) -> bool,
) -> Result<(), String> {
    let tmp_dir = db_dir.join("_tmp");
    if !tmp_dir.exists() {
        return Ok(());
    }
    let entries =
        fs::read_dir(&tmp_dir).map_err(|e| format!("read tmp dir {}: {e}", tmp_dir.display()))?;
    for entry in entries.flatten() {
        let path = entry.path();
        let pre_crash = pg_start.is_some_and(|start| {
            entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .is_some_and(|mtime| mtime < start)
        });
        let dead_pid = entry
            .file_name()
            .to_str()
            .and_then(parse_tmp_entry_os_pid)
            .is_some_and(|pid| !is_pid_alive(pid));
        if pre_crash || dead_pid {
            remove_path(&path);
        }
    }
    Ok(())
}

/// Remove stale staging or stash entries in `<db_dir>/_tmp` that predate `pg_start`
/// or belong to dead PostgreSQL backends.
pub(crate) fn sweep_stale_tmp_dir(
    db_dir: &Path,
    pg_start: Option<SystemTime>,
) -> Result<(), String> {
    sweep_stale_tmp_dir_with(db_dir, pg_start, is_pg_backend_alive)
}

fn cleanup_uncommitted_parts_in_dir(
    tdir: &Path,
    next_part_id: i64,
    committed_parts: &HashSet<i64>,
) -> Result<(), String> {
    if !tdir.exists() {
        return Ok(());
    }
    let entries =
        fs::read_dir(tdir).map_err(|e| format!("read table dir {}: {e}", tdir.display()))?;
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(part_id) = entry.file_name().to_str().and_then(parse_part_dir_id) else {
            continue;
        };
        if part_id >= next_part_id && !committed_parts.contains(&part_id) {
            fs::remove_dir_all(&path)
                .map_err(|e| format!("remove uncommitted part dir {}: {e}", path.display()))?;
        }
    }
    Ok(())
}

/// Remove uncommitted numeric `<part_id>` directories inside `table_dir(table_id)` with
/// `part_id >= next_part_id && !committed_parts.contains(&part_id)`.
/// Never touches `_trash` or retired parts `< next_part_id`.
pub(crate) fn cleanup_uncommitted_parts_in_table_dir(
    table_id: i64,
    next_part_id: i64,
    committed_parts: &HashSet<i64>,
) -> Result<(), String> {
    let tdir = table_dir(table_id)?;
    cleanup_uncommitted_parts_in_dir(&tdir, next_part_id, committed_parts)
}

fn try_reap_trash_for_db_at(
    pgdata: &Path,
    db_oid: u32,
    try_lock: impl Fn(u32, i64) -> bool,
    unlock: impl Fn(u32, i64),
) -> Vec<PathBuf> {
    let db_dir = pgdata.join("pg_lamina").join(db_oid.to_string());
    let trash_dir = db_dir.join("_trash");
    if !trash_dir.exists() {
        return Vec::new();
    }

    let mut evicted = Vec::new();
    if let Ok(entries) = fs::read_dir(&trash_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("list") {
                continue;
            }
            let Ok(content) = fs::read_to_string(&path) else {
                continue;
            };
            let mut lines = content.lines();
            let Some(tid) = lines.next().and_then(|s| s.trim().parse::<i64>().ok()) else {
                let _ = fs::remove_file(&path);
                continue;
            };
            if !try_lock(db_oid, tid) {
                continue;
            }
            let _guard = ExclusiveTableLockGuard {
                db_oid,
                table_id: tid,
                unlock: &unlock,
            };
            let Ok(fresh_content) = fs::read_to_string(&path) else {
                continue;
            };
            let mut fresh_lines = fresh_content.lines();
            let Some(fresh_tid) = fresh_lines
                .next()
                .and_then(|s| s.trim().parse::<i64>().ok())
            else {
                let _ = fs::remove_file(&path);
                continue;
            };
            if fresh_tid != tid {
                continue;
            }
            for line in fresh_lines {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let p = Path::new(trimmed);
                let abs = if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    pgdata.join(p)
                };
                remove_path(&abs);
                evicted.push(abs);
            }
            let _ = fs::remove_file(&path);
        }
    }

    let _ = fs::remove_dir(&trash_dir);
    let _ = fs::remove_dir(db_dir.join("_tmp"));
    let _ = fs::remove_dir(&db_dir);
    evicted
}

/// Reap deferred `_trash/*.list` retirements for `db_oid` once no `QueryTablePin` reader is active,
/// and evict any cached FDs/metadata for the unlinked prefixes.
pub(crate) fn try_reap_trash_for_db(db_oid: u32) {
    let Ok(pgdata) = pg_data_dir() else {
        return;
    };
    let evicted = try_reap_trash_for_db_at(
        &pgdata,
        db_oid,
        try_acquire_table_exclusive,
        release_table_exclusive,
    );
    if !evicted.is_empty() {
        crate::format_v2::raw::evict_cached_bin_files_for_prefixes(&evicted);
        crate::bgworker::try_evict_prefixes(&evicted);
    }
    crate::format_v2::raw::prune_unlinked_bin_files();
}

/// Reap deferred `_trash/*.list` retirements across all `<db_oid>` directories under `$PGDATA/pg_lamina`.
pub(crate) fn try_reap_all_dbs_trash() {
    let Ok(pgdata) = pg_data_dir() else {
        return;
    };
    let root = pgdata.join("pg_lamina");
    let Ok(entries) = fs::read_dir(&root) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(db_oid) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        if entry.path().join("_trash").exists() {
            try_reap_trash_for_db(db_oid);
        }
    }
}

pub(crate) fn pg_data_dir() -> Result<PathBuf, String> {
    let ptr = unsafe { pg_sys::DataDir };
    if ptr.is_null() {
        return Err("PostgreSQL DataDir is null".into());
    }
    let s = unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|e| format!("non-UTF8 DataDir: {e}"))?;
    Ok(PathBuf::from(s))
}

pub(crate) fn current_db_oid() -> u32 {
    unsafe { pg_sys::MyDatabaseId.to_u32() }
}

/// Parse a part directory name (`<part_id>` legacy or `<part_id>_g<gen>`) into its `part_id`.
pub(crate) fn parse_part_dir_id(name: &str) -> Option<i64> {
    let id_part = match name.split_once("_g") {
        Some((id, gen_str)) => {
            if gen_str.is_empty()
                || !gen_str
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                return None;
            }
            id
        }
        None => name,
    };
    if id_part.is_empty() || !id_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    id_part.parse::<i64>().ok()
}

/// Relative path stored in `lamina.parts.rel_path` (portable across `pg_basebackup` / relocated PGDATA).
pub(crate) fn part_rel_path(db_oid: u32, table_id: i64, part_id: i64) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = std::process::id();
    let seq = next_seq();
    format!("pg_lamina/{db_oid}/{table_id}/{part_id}_g{nanos:x}_{pid}_{seq}")
}

pub(crate) fn projection_rel_path(
    db_oid: u32,
    table_id: i64,
    proj_id: i64,
    part_id: i64,
) -> String {
    format!("pg_lamina/{db_oid}/{table_id}/_projections/{proj_id}/{part_id}")
}

pub(crate) fn table_dir(table_id: i64) -> Result<PathBuf, String> {
    Ok(pg_data_dir()?
        .join("pg_lamina")
        .join(current_db_oid().to_string())
        .join(table_id.to_string()))
}

pub(crate) fn projections_root_dir(table_id: i64) -> Result<PathBuf, String> {
    Ok(table_dir(table_id)?.join("_projections"))
}

pub(crate) fn projection_dir(table_id: i64, proj_id: i64) -> Result<PathBuf, String> {
    Ok(projections_root_dir(table_id)?.join(proj_id.to_string()))
}

/// Parse `<db_oid>` from a Format v2 relative part path (`pg_lamina/<db_oid>/<table_id>/<part_id>...`).
pub(crate) fn parse_part_rel_db_oid(rel_path: &str) -> Option<u32> {
    let mut comps = Path::new(rel_path)
        .components()
        .filter(|c| !matches!(c, std::path::Component::CurDir));
    match comps.next()? {
        std::path::Component::Normal(s) if s == "pg_lamina" => {}
        _ => return None,
    }
    let db_str = match comps.next()? {
        std::path::Component::Normal(s) => s.to_str()?,
        _ => return None,
    };
    if db_str.is_empty() || !db_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    db_str.parse::<u32>().ok()
}

/// Resolve a relative part path to an absolute path strictly for error/diagnostic formatting
/// (without verifying database OID ownership). Returns `None` for invalid paths.
pub(crate) fn part_dir_for_diagnostic(rel_path: &str) -> Option<PathBuf> {
    let p = Path::new(rel_path);
    if p.is_absolute() || rel_path.contains("..") {
        return None;
    }
    pg_data_dir().ok().map(|pgd| pgd.join(p))
}

fn resolve_part_dir_in(
    pgdata: &Path,
    rel_path: &str,
    expected_db_oid: Option<u32>,
) -> Result<PathBuf, String> {
    let p = Path::new(rel_path);
    if p.is_absolute() || rel_path.contains("..") {
        return Err(format!("invalid part rel_path: {rel_path}"));
    }
    if let Some(cur_db) = expected_db_oid {
        if let Some(rel_db) = parse_part_rel_db_oid(rel_path) {
            if rel_db != cur_db {
                return Err(format!(
                    "Format v2 part path '{rel_path}' belongs to database OID {rel_db}, not current database OID {cur_db} (common after pg_dump/pg_restore; Format v2 part files under $PGDATA/pg_lamina/ are not included in pg_dump)"
                ));
            }
        }
    }
    Ok(pgdata.join(p))
}

pub(crate) fn resolve_part_dir(rel_path: &str) -> Result<PathBuf, String> {
    #[cfg(not(test))]
    let expected_db = if unsafe { pg_sys::MyDatabaseId } != pg_sys::InvalidOid {
        Some(current_db_oid())
    } else {
        None
    };
    #[cfg(test)]
    let expected_db = None;
    resolve_part_dir_in(&pg_data_dir()?, rel_path, expected_db)
}

pub(crate) fn staging_part_dir(table_id: i64, part_id: i64) -> Result<PathBuf, String> {
    let pid = std::process::id();
    let dir = pg_data_dir()?
        .join("pg_lamina")
        .join(current_db_oid().to_string())
        .join("_tmp")
        .join(format!("t{table_id}_p{part_id}_{pid}"));
    for attempt in 0..4 {
        if dir.exists() {
            let _ = fs::remove_dir_all(&dir);
        }
        match fs::create_dir_all(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => return Err(format!("create staging dir {}: {e}", dir.display())),
        }
    }
    Ok(dir)
}

pub(crate) fn staging_projection_part_dir(
    table_id: i64,
    proj_id: i64,
    part_id: i64,
) -> Result<PathBuf, String> {
    let pid = std::process::id();
    let dir = pg_data_dir()?
        .join("pg_lamina")
        .join(current_db_oid().to_string())
        .join("_tmp")
        .join(format!("t{table_id}_j{proj_id}p{part_id}_{pid}"));
    for attempt in 0..4 {
        if dir.exists() {
            let _ = fs::remove_dir_all(&dir);
        }
        match fs::create_dir_all(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
            Err(e) => {
                return Err(format!(
                    "create projection staging dir {}: {e}",
                    dir.display()
                ))
            }
        }
    }
    Ok(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestRoot {
        root: PathBuf,
    }

    impl TestRoot {
        fn new(label: &str) -> Self {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(".local")
                .join(format!(
                    "unit_native_store_{label}_{}_{}",
                    std::process::id(),
                    next_seq()
                ));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root).unwrap();
            Self { root }
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn subxact_abort_discards_commit_remove_and_preserves_outer_dirty_db() {
        let mut state = TxCleanupState::default();
        let live_keep = PathBuf::from("pg_lamina/1/10/0");
        let live_sp = PathBuf::from("pg_lamina/1/11/0");
        let new_part = PathBuf::from("pg_lamina/1/11/1");

        state.schedule_remove_on_commit(1, live_keep.clone());
        state.schedule_mark_db_dirty_on_commit(1, 42);

        state.schedule_remove_on_commit(2, live_sp);
        state.schedule_remove_on_abort(2, new_part.clone());
        state.schedule_mark_db_dirty_on_commit(2, 42);

        let (abort_paths, restores, abort_locks) = state.on_subxact_abort(2);
        assert_eq!(abort_paths, vec![new_part]);
        assert!(restores.is_empty());
        assert!(abort_locks.is_empty());

        let actions = state.on_xact_commit();
        assert_eq!(actions.commit_remove_paths, vec![live_keep]);
        assert_eq!(actions.dirty_dbs, vec![42]);
    }

    #[test]
    fn subxact_commit_promotes_and_outer_abort_cleans_up() {
        let mut state = TxCleanupState::default();
        let live_sp = PathBuf::from("pg_lamina/1/20/0");
        let new_part = PathBuf::from("pg_lamina/1/20/1");

        state.schedule_remove_on_commit(2, live_sp);
        state.schedule_remove_on_abort(2, new_part.clone());
        state.schedule_mark_db_dirty_on_commit(2, 77);

        state.on_subxact_commit(2, 1);

        let (abort_paths, restores, _) = state.on_xact_abort();
        assert_eq!(abort_paths, vec![new_part]);
        assert!(restores.is_empty());
        assert!(state.on_commit_remove.is_empty());
        assert!(state.on_commit_dirty_db.is_empty());
    }

    #[test]
    fn nested_savepoints_release_then_outer_savepoint_abort() {
        let mut state = TxCleanupState::default();
        let outer_part = PathBuf::from("pg_lamina/1/30/0");
        let inner_old = PathBuf::from("pg_lamina/1/31/0");
        let inner_new = PathBuf::from("pg_lamina/1/31/1");

        state.schedule_remove_on_commit(1, outer_part.clone());
        state.schedule_remove_on_commit(3, inner_old);
        state.schedule_remove_on_abort(3, inner_new.clone());

        // RELEASE SAVEPOINT s2 (3 -> 2), then ROLLBACK TO SAVEPOINT s1 (abort 2).
        state.on_subxact_commit(3, 2);
        let (abort_paths, _, _) = state.on_subxact_abort(2);
        assert_eq!(abort_paths, vec![inner_new]);

        let actions = state.on_xact_commit();
        assert_eq!(actions.commit_remove_paths, vec![outer_part]);
    }

    #[test]
    fn rollback_to_savepoint_then_retry_with_new_subid() {
        let mut state = TxCleanupState::default();
        let old_dir = PathBuf::from("pg_lamina/1/40/0");
        let new_dir = PathBuf::from("pg_lamina/1/40/1");

        state.schedule_remove_on_commit(2, old_dir.clone());
        state.schedule_remove_on_abort(2, new_dir.clone());
        let (abort_paths, _, _) = state.on_subxact_abort(2);
        assert_eq!(abort_paths, vec![new_dir.clone()]);

        // Retry under fresh SubTransactionId = 4, then release and commit.
        state.schedule_remove_on_commit(4, old_dir.clone());
        state.schedule_remove_on_abort(4, new_dir);
        state.on_subxact_commit(4, 1);

        let actions = state.on_xact_commit();
        assert_eq!(actions.commit_remove_paths, vec![old_dir]);
    }

    #[test]
    fn schedule_db_cleanup_on_commit_handles_files_and_dirs() {
        let tr = TestRoot::new("db_cleanup");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 12345u32;
        let db_dir = pg_lamina.join(db_oid.to_string());
        let t1_part0 = db_dir.join("1").join("0");
        let tmp_dir = db_dir.join("_tmp");
        let dirty_file = pg_lamina.join("_dirty").join(db_oid.to_string());

        fs::create_dir_all(&t1_part0).unwrap();
        fs::write(t1_part0.join("part.meta"), b"meta").unwrap();
        fs::create_dir_all(&tmp_dir).unwrap();
        fs::create_dir_all(dirty_file.parent().unwrap()).unwrap();
        fs::write(&dirty_file, b"").unwrap();

        let mut state = TxCleanupState::default();
        schedule_db_cleanup_on_commit_at(&mut state, 2, &pg_lamina, db_oid);

        // Savepoint rollback must preserve all files on disk.
        let (abort_paths, restores, _) = state.on_subxact_abort(2);
        execute_abort_actions_local(abort_paths, restores);
        assert!(t1_part0.join("part.meta").exists());
        assert!(dirty_file.exists());

        // Top-level schedule + commit must remove table dirs, _tmp, _dirty/<db_oid> file, and empty db_dir.
        schedule_db_cleanup_on_commit_at(&mut state, 1, &pg_lamina, db_oid);
        let actions = state.on_xact_commit();
        execute_commit_removals(&actions);
        assert!(!dirty_file.exists());
        assert!(!db_dir.exists());
    }

    #[test]
    fn prepare_table_dir_stashes_restores_and_respects_later_delete_seq() {
        let tr = TestRoot::new("stash_seq");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 99u32;
        let db_dir = pg_lamina.join(db_oid.to_string());
        let tdir = db_dir.join("1");
        let old_part = tdir.join("0");
        fs::create_dir_all(&old_part).unwrap();
        fs::write(old_part.join("part.meta"), b"old_v1").unwrap();

        let mut state = TxCleanupState::default();
        // Outer subid=1 runs TRUNCATE (schedules table 1 dir for commit removal).
        state.schedule_remove_on_commit(1, tdir.clone());

        // Inner savepoint subid=2 runs convert_table reusing id=1, then rolls back.
        prepare_table_dir_at(&mut state, 2, &pg_lamina, db_oid, 1).unwrap();
        assert!(!tdir.exists());
        let new_part_sp = tdir.join("0");
        fs::create_dir_all(&new_part_sp).unwrap();
        fs::write(new_part_sp.join("part.meta"), b"sp_v2").unwrap();
        state.schedule_remove_on_abort(2, new_part_sp);

        let (abort_paths, restores, _) = state.on_subxact_abort(2);
        execute_abort_actions_local(abort_paths, restores);
        // Original old_v1 directory must be restored!
        assert_eq!(fs::read(old_part.join("part.meta")).unwrap(), b"old_v1");

        // Now retry convert_table under subid=3, commit to 1, then commit outer tx.
        prepare_table_dir_at(&mut state, 3, &pg_lamina, db_oid, 1).unwrap();
        let new_part_ok = tdir.join("0");
        fs::create_dir_all(&new_part_ok).unwrap();
        fs::write(new_part_ok.join("part.meta"), b"new_v3").unwrap();
        state.schedule_remove_on_abort(3, new_part_ok.clone());
        state.on_subxact_commit(3, 1);

        let actions = state.on_xact_commit();
        execute_commit_removals(&actions);
        // Outer TRUNCATE's earlier seq < stash seq, so new_v3 survives!
        assert_eq!(fs::read(new_part_ok.join("part.meta")).unwrap(), b"new_v3");

        // Now test same-tx TRUNCATE -> convert -> DELETE (later seq MUST still delete tdir).
        state.schedule_remove_on_commit(1, tdir.clone());
        prepare_table_dir_at(&mut state, 1, &pg_lamina, db_oid, 1).unwrap();
        let recreated = tdir.join("0");
        fs::create_dir_all(&recreated).unwrap();
        fs::write(recreated.join("part.meta"), b"temp_v4").unwrap();
        state.schedule_remove_on_abort(1, recreated);
        // Later DELETE in same tx updates seq > stash seq:
        state.schedule_remove_on_commit(1, tdir.clone());

        let actions = state.on_xact_commit();
        execute_commit_removals(&actions);
        assert!(!tdir.exists());
    }

    #[test]
    fn nested_stash_commit_then_outer_abort_restores_earliest_stash() {
        let tr = TestRoot::new("nested_stash");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 77u32;
        let db_dir = pg_lamina.join(db_oid.to_string());
        let tdir = db_dir.join("1");
        fs::create_dir_all(tdir.join("0")).unwrap();
        fs::write(tdir.join("0").join("part.meta"), b"orig_v0").unwrap();

        let mut state = TxCleanupState::default();
        // subid=1: TRUNCATE + convert -> v1
        state.schedule_remove_on_commit(1, tdir.clone());
        prepare_table_dir_at(&mut state, 1, &pg_lamina, db_oid, 1).unwrap();
        fs::create_dir_all(tdir.join("0")).unwrap();
        fs::write(tdir.join("0").join("part.meta"), b"v1").unwrap();
        state.schedule_remove_on_abort(1, tdir.join("0"));

        // subid=2: TRUNCATE + convert -> v2, then RELEASE SAVEPOINT (2 -> 1)
        state.schedule_remove_on_commit(2, tdir.clone());
        prepare_table_dir_at(&mut state, 2, &pg_lamina, db_oid, 1).unwrap();
        fs::create_dir_all(tdir.join("0")).unwrap();
        fs::write(tdir.join("0").join("part.meta"), b"v2").unwrap();
        state.schedule_remove_on_abort(2, tdir.join("0"));
        state.on_subxact_commit(2, 1);

        // Outer ROLLBACK must restore orig_v0 cleanly!
        let (abort_paths, restores, _) = state.on_xact_abort();
        execute_abort_actions_local(abort_paths, restores);
        assert_eq!(
            fs::read(tdir.join("0").join("part.meta")).unwrap(),
            b"orig_v0"
        );
    }

    #[test]
    fn empty_db_cleanup_handles_savepoint_commit_and_nonempty_db() {
        let tr = TestRoot::new("empty_db_cleanup");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 555u32;
        let db_dir = pg_lamina.join(db_oid.to_string());
        let tmp_dir = db_dir.join("_tmp");
        let trash_dir = db_dir.join("_trash");
        let dirty_file = pg_lamina.join("_dirty").join(db_oid.to_string());

        fs::create_dir_all(&tmp_dir).unwrap();
        fs::create_dir_all(&trash_dir).unwrap();
        fs::create_dir_all(dirty_file.parent().unwrap()).unwrap();
        fs::write(&dirty_file, b"").unwrap();

        let mut state = TxCleanupState::default();
        schedule_empty_db_cleanup_on_commit_at(&mut state, 2, &pg_lamina, db_oid);

        // Savepoint rollback must preserve _tmp, _trash, db_dir, and _dirty/<db_oid>.
        let (abort_paths, restores, _) = state.on_subxact_abort(2);
        execute_abort_actions_local(abort_paths, restores);
        assert!(tmp_dir.exists());
        assert!(trash_dir.exists());
        assert!(dirty_file.exists());

        // If a concurrent table dir exists, db_dir must NOT be removed even on commit.
        let concurrent_table = db_dir.join("99");
        fs::create_dir_all(&concurrent_table).unwrap();
        schedule_empty_db_cleanup_on_commit_at(&mut state, 1, &pg_lamina, db_oid);
        let actions = state.on_xact_commit();
        execute_commit_removals_at(&actions, Some(&tr.root));
        assert!(!tmp_dir.exists());
        assert!(!trash_dir.exists());
        assert!(concurrent_table.exists());
        assert!(db_dir.exists());

        // Once empty, commit removes _tmp, _trash, db_dir, and _dirty/<db_oid>.
        fs::remove_dir_all(&concurrent_table).unwrap();
        fs::create_dir_all(&tmp_dir).unwrap();
        fs::create_dir_all(&trash_dir).unwrap();
        fs::write(&dirty_file, b"").unwrap();
        schedule_empty_db_cleanup_on_commit_at(&mut state, 1, &pg_lamina, db_oid);
        let actions = state.on_xact_commit();
        execute_commit_removals_at(&actions, Some(&tr.root));
        assert!(!dirty_file.exists());
        assert!(!db_dir.exists());
    }

    #[test]
    fn sweep_stale_tmp_dir_cleans_precrash_and_dead_pid_but_keeps_live_postcrash() {
        let tr = TestRoot::new("sweep_tmp");
        let db_dir = tr.root.join("pg_lamina/10");
        let tmp_dir = db_dir.join("_tmp");
        let pre_crash_entry = tmp_dir.join("t1_p0_1111");
        let dead_pid_entry = tmp_dir.join("_stash_t2_2222_1");
        let live_entry = tmp_dir.join("t3_p0_3333");

        fs::create_dir_all(&pre_crash_entry).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let pg_start = SystemTime::now();
        std::thread::sleep(Duration::from_millis(20));
        fs::create_dir_all(&dead_pid_entry).unwrap();
        fs::create_dir_all(&live_entry).unwrap();

        sweep_stale_tmp_dir_with(&db_dir, Some(pg_start), |pid| pid == 1111 || pid == 3333)
            .unwrap();

        assert!(!pre_crash_entry.exists(), "pre-crash mtime must be swept");
        assert!(!dead_pid_entry.exists(), "dead PID entry must be swept");
        assert!(live_entry.exists(), "live post-crash entry must stay");
    }

    #[test]
    fn cleanup_uncommitted_parts_only_removes_ge_next_part_id_and_uncommitted() {
        let tr = TestRoot::new("cleanup_parts");
        let tdir = tr.root.join("pg_lamina/10/5");
        let retired_lt = tdir.join("0");
        let committed_ge = tdir.join("2");
        let orphan_eq = tdir.join("2");
        let orphan_gt = tdir.join("3");
        let trash = tdir.join("_trash");

        fs::create_dir_all(&retired_lt).unwrap();
        fs::create_dir_all(&orphan_eq).unwrap();
        fs::create_dir_all(&orphan_gt).unwrap();
        fs::create_dir_all(&trash).unwrap();

        let committed: HashSet<i64> = [2].into_iter().collect();
        cleanup_uncommitted_parts_in_dir(&tdir, 2, &committed).unwrap();

        assert!(retired_lt.exists(), "part < next_part_id must be preserved");
        assert!(committed_ge.exists(), "committed part must be preserved");
        assert!(
            !orphan_gt.exists(),
            "uncommitted part >= next_part_id must be removed"
        );
        assert!(trash.exists(), "non-numeric dir must never be touched");
    }

    #[test]
    fn deferred_retire_preserves_parts_while_reader_active_and_reaps_after_release() {
        let tr = TestRoot::new("deferred_retire");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 88u32;
        let db_dir = pg_lamina.join(db_oid.to_string());
        let p0 = db_dir.join("7/0");
        let p1 = db_dir.join("7/1");
        fs::create_dir_all(&p0).unwrap();
        fs::write(p0.join("part.meta"), b"p0").unwrap();
        fs::create_dir_all(&p1).unwrap();
        fs::write(p1.join("part.meta"), b"p1").unwrap();

        // Case 1: Reader active -> PRE_COMMIT did NOT get exclusive lock -> files stay on disk, manifest written.
        let mut state = TxCleanupState::default();
        state.schedule_retire_on_commit(1, db_oid, 7, p0.clone());
        assert_eq!(state.pending_retire_keys(), vec![(db_oid, 7)]);
        let actions = state.on_xact_commit();
        execute_commit_removals_at(&actions, Some(&tr.root));
        assert!(
            p0.join("part.meta").exists(),
            "active reader part must remain"
        );
        assert!(db_dir.join("_trash").exists());

        // Reaper skips while reader still holds lock.
        let evicted_busy = try_reap_trash_for_db_at(&tr.root, db_oid, |_, _| false, |_, _| {});
        assert!(evicted_busy.is_empty());
        assert!(p0.join("part.meta").exists());

        // Once reader releases lock, reaper unlinks p0 and cleans _trash (leaving live p1 and db_dir).
        let evicted_done = try_reap_trash_for_db_at(&tr.root, db_oid, |_, _| true, |_, _| {});
        assert_eq!(evicted_done, vec![p0.clone()]);
        assert!(!p0.exists());
        assert!(!db_dir.join("_trash").exists());
        assert!(p1.join("part.meta").exists());

        // Case 2: No active reader -> precommit_exclusive_locks contains (db_oid, 7) -> immediate unlink, no _trash.
        let mut state2 = TxCleanupState::default();
        state2.schedule_retire_on_commit(1, db_oid, 7, p1.clone());
        state2.precommit_exclusive_locks.push((db_oid, 7));
        let actions2 = state2.on_xact_commit();
        execute_commit_removals_at(&actions2, Some(&tr.root));
        assert!(!p1.exists());
        assert!(!db_dir.join("_trash").exists());
    }

    #[test]
    fn remove_path_and_empty_table_parent_ignores_non_numeric_dirs() {
        let tr = TestRoot::new("numeric_parent");
        let trash_child = tr.root.join("pg_lamina/10/_trash/retire_1.list");
        fs::create_dir_all(trash_child.parent().unwrap()).unwrap();
        fs::write(&trash_child, b"1\n").unwrap();
        remove_path_and_empty_table_parent(&trash_child);
        assert!(
            trash_child.parent().unwrap().exists(),
            "_trash must not be treated as numeric table_id dir"
        );

        let part_dir = tr.root.join("pg_lamina/10/42/0");
        fs::create_dir_all(&part_dir).unwrap();
        remove_path_and_empty_table_parent(&part_dir);
        assert!(
            !part_dir.parent().unwrap().exists(),
            "empty numeric table_id dir should be removed"
        );
    }

    #[test]
    fn empty_db_cleanup_cancels_earlier_dirty_marker_but_preserves_savepoint_and_later_dirty() {
        let tr = TestRoot::new("dirty_clear_seq");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 321u32;

        // 1. Insert (subid=1) -> Savepoint Delete (subid=2) -> Rollback Savepoint -> Commit: dirty_dbs keeps db_oid.
        let mut s1 = TxCleanupState::default();
        s1.schedule_mark_db_dirty_on_commit(1, db_oid);
        schedule_empty_db_cleanup_on_commit_at(&mut s1, 2, &pg_lamina, db_oid);
        let _ = s1.on_subxact_abort(2);
        let a1 = s1.on_xact_commit();
        assert_eq!(a1.dirty_dbs, vec![db_oid]);

        // 2. Insert (subid=1) -> Delete last table (subid=2, released) -> Commit: dirty_dbs is empty!
        let mut s2 = TxCleanupState::default();
        s2.schedule_mark_db_dirty_on_commit(1, db_oid);
        schedule_empty_db_cleanup_on_commit_at(&mut s2, 2, &pg_lamina, db_oid);
        s2.on_subxact_commit(2, 1);
        let a2 = s2.on_xact_commit();
        assert!(a2.dirty_dbs.is_empty());

        // 3. Insert -> Delete last table -> Recreate & Insert -> Commit: dirty_dbs includes db_oid!
        let mut s3 = TxCleanupState::default();
        s3.schedule_mark_db_dirty_on_commit(1, db_oid);
        schedule_empty_db_cleanup_on_commit_at(&mut s3, 1, &pg_lamina, db_oid);
        s3.schedule_mark_db_dirty_on_commit(1, db_oid);
        let a3 = s3.on_xact_commit();
        assert_eq!(a3.dirty_dbs, vec![db_oid]);
    }

    #[test]
    fn prepare_table_dir_purges_trash_even_when_tdir_missing() {
        let tr = TestRoot::new("purge_trash_missing_tdir");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 42u32;
        let db_dir = pg_lamina.join(db_oid.to_string());
        let tdir = db_dir.join("1");
        let new_part = tdir.join("0");
        let other_tdir = db_dir.join("10");
        let other_part = other_tdir.join("0");

        // Prior compact_table deferred retirement of table 1's part 0 into _trash/retire_1_*.list,
        // and later DELETE unlinked pg_lamina/42/1 so `!tdir.exists()`, while _trash still holds
        // the manifest pointing at pg_lamina/42/1/0. Also ensure table 10's manifest stays intact.
        write_retire_manifest(&tr.root, db_oid, 1, &[new_part.clone()]).unwrap();
        write_retire_manifest(&tr.root, db_oid, 10, &[other_part.clone()]).unwrap();
        assert!(!tdir.exists());

        let mut state = TxCleanupState::default();
        let locked = std::cell::RefCell::new(Vec::new());
        let evicted = std::cell::RefCell::new(Vec::new());
        prepare_table_dir_with(
            &mut state,
            1,
            &pg_lamina,
            db_oid,
            1,
            |d, t| locked.borrow_mut().push((d, t, true)),
            |d, t| locked.borrow_mut().push((d, t, false)),
            |paths| evicted.borrow_mut().extend_from_slice(paths),
        )
        .unwrap();

        assert_eq!(
            *locked.borrow(),
            vec![(db_oid, 1, true), (db_oid, 1, false)]
        );
        assert_eq!(*evicted.borrow(), vec![new_part.clone()]);
        assert!(list_trash_manifests_for_table(&pg_lamina, db_oid, 1).is_empty());
        assert_eq!(
            list_trash_manifests_for_table(&pg_lamina, db_oid, 10).len(),
            1
        );

        // Now table 1 creates new_part and later reaper runs: new_part must survive!
        fs::create_dir_all(&new_part).unwrap();
        fs::write(new_part.join("part.meta"), b"fresh").unwrap();
        let _ = try_reap_trash_for_db_at(&tr.root, db_oid, |_, _| true, |_, _| {});
        assert_eq!(fs::read(new_part.join("part.meta")).unwrap(), b"fresh");
    }

    #[test]
    fn prepare_table_dir_covered_acquires_and_holds_xact_exclusive_lock_until_subxact_or_xact_end()
    {
        let tr = TestRoot::new("covered_xact_lock");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 55u32;
        let tdir = pg_lamina.join(db_oid.to_string()).join("1");
        let old_part = tdir.join("0");
        fs::create_dir_all(&old_part).unwrap();
        fs::write(old_part.join("part.meta"), b"old").unwrap();

        let mut state = TxCleanupState::default();
        // Case 1: Outer DELETE (subid=1), savepoint reuse (subid=2), then subxact abort -> lock released on abort.
        state.schedule_retire_on_commit(1, db_oid, 1, tdir.clone());
        let lock_events = std::cell::RefCell::new(Vec::new());
        prepare_table_dir_with(
            &mut state,
            2,
            &pg_lamina,
            db_oid,
            1,
            |d, t| lock_events.borrow_mut().push((d, t, true)),
            |d, t| lock_events.borrow_mut().push((d, t, false)),
            |_| {},
        )
        .unwrap();
        assert_eq!(*lock_events.borrow(), vec![(db_oid, 1, true)]);
        assert!(state.holds_xact_exclusive_lock(db_oid, 1));
        assert!(state.pending_retire_keys().is_empty());

        let (abort_paths, restores, abort_locks) = state.on_subxact_abort(2);
        execute_abort_actions_local(abort_paths, restores);
        assert_eq!(abort_locks, vec![(db_oid, 1)]);
        assert!(!state.holds_xact_exclusive_lock(db_oid, 1));
        assert_eq!(fs::read(old_part.join("part.meta")).unwrap(), b"old");

        // Case 2: Savepoint reuse (subid=3), promoted to outer (1), committed -> CommitActions holds xact_exclusive_locks.
        prepare_table_dir_with(
            &mut state,
            3,
            &pg_lamina,
            db_oid,
            1,
            |d, t| lock_events.borrow_mut().push((d, t, true)),
            |d, t| lock_events.borrow_mut().push((d, t, false)),
            |_| {},
        )
        .unwrap();
        state.on_subxact_commit(3, 1);
        assert!(state.holds_xact_exclusive_lock(db_oid, 1));
        assert!(state.pending_retire_keys().is_empty());
        let actions = state.on_xact_commit();
        assert_eq!(actions.xact_exclusive_locks, vec![(db_oid, 1)]);
    }

    #[test]
    fn same_tx_compact_then_delete_then_stash_supersedes_child_part_retire() {
        let tr = TestRoot::new("child_supersede");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 66u32;
        let tdir = pg_lamina.join(db_oid.to_string()).join("1");
        let child_part = tdir.join("0");
        let sibling_tdir = pg_lamina.join(db_oid.to_string()).join("10");
        let sibling_part = sibling_tdir.join("0");
        fs::create_dir_all(&child_part).unwrap();
        fs::write(child_part.join("part.meta"), b"old_p0").unwrap();
        fs::create_dir_all(&sibling_part).unwrap();
        fs::write(sibling_part.join("part.meta"), b"sib_p0").unwrap();

        let mut state = TxCleanupState::default();
        // 1. Same-tx compact_table retires child pg_lamina/66/1/0 (seq=1)
        state.schedule_retire_on_commit(1, db_oid, 1, child_part.clone());
        // Sibling table 10 also retired (must NOT be superseded by stash of table 1!)
        state.schedule_retire_on_commit(1, db_oid, 10, sibling_part.clone());
        // 2. Same-tx DELETE retires pg_lamina/66/1 (seq=2)
        state.schedule_retire_on_commit(1, db_oid, 1, tdir.clone());
        // 3. Same-tx setval + convert_table stashes pg_lamina/66/1 (seq=3 > seq 1 & 2)
        prepare_table_dir_at(&mut state, 1, &pg_lamina, db_oid, 1).unwrap();
        fs::create_dir_all(&child_part).unwrap();
        fs::write(child_part.join("part.meta"), b"new_table_p0").unwrap();

        // Only sibling table 10 should remain in pending_retire_keys!
        assert_eq!(state.pending_retire_keys(), vec![(db_oid, 10)]);
        let mut actions = state.on_xact_commit();
        actions.precommit_exclusive_locks.push((db_oid, 10));
        execute_commit_removals_at(&actions, Some(&tr.root));
        assert_eq!(
            fs::read(child_part.join("part.meta")).unwrap(),
            b"new_table_p0"
        );
        assert!(!sibling_part.exists());
        assert!(list_trash_manifests_for_table(&pg_lamina, db_oid, 1).is_empty());
    }

    #[test]
    fn prune_empty_db_dirs_cleans_tmp_without_clearing_dirty_marker() {
        let tr = TestRoot::new("prune_empty_dirs");
        let pg_lamina = tr.root.join("pg_lamina");
        let db_oid = 777u32;
        let db_dir = pg_lamina.join(db_oid.to_string());
        let tmp_dir = db_dir.join("_tmp");
        let dirty_file = pg_lamina.join("_dirty").join(db_oid.to_string());

        fs::create_dir_all(&tmp_dir).unwrap();
        fs::create_dir_all(dirty_file.parent().unwrap()).unwrap();
        fs::write(&dirty_file, b"").unwrap();

        let mut state = TxCleanupState::default();
        schedule_prune_empty_db_dirs_on_commit_at(&mut state, 1, &pg_lamina, db_oid);
        let actions = state.on_xact_commit();
        execute_commit_removals_at(&actions, Some(&tr.root));
        assert!(!tmp_dir.exists());
        assert!(!db_dir.exists());
        assert!(dirty_file.exists());
    }

    #[test]
    fn inflight_sentinel_lifecycle_clean_completion_vs_abnormal_exit() {
        let tr = TestRoot::new("inflight_lifecycle");
        let dirty_dir = tr.root.join("pg_lamina/_dirty");
        let db_oid = 16384u32;

        // 1. Creation: `.inflight_<db_oid>` parses via `parse_inflight_db_oid`, not `parse::<u32>()`.
        let inflight = create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        let fname = inflight.file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_inflight_db_oid(fname), Some(db_oid));
        assert!(fname.parse::<u32>().is_err());
        assert!(inflight.exists());

        // 2. Clean completion: worker removes `.inflight_<db_oid>` before exit ->
        //    launcher `finalize_inflight_marker_in` does NOT restore `_dirty/<db_oid>`.
        remove_inflight_marker_in(&dirty_dir, db_oid);
        assert!(!inflight.exists());
        let restored_clean = finalize_inflight_marker_in(&dirty_dir, db_oid, true, false);
        assert!(!restored_clean);
        assert!(!dirty_dir.join(db_oid.to_string()).exists());

        // 3. Concurrent commit during clean completion: `_dirty/<db_oid>` written during run stays intact.
        create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        mark_db_dirty_now_in(&dirty_dir, db_oid).unwrap();
        remove_inflight_marker_in(&dirty_dir, db_oid);
        assert!(!finalize_inflight_marker_in(
            &dirty_dir, db_oid, true, false
        ));
        assert!(dirty_dir.join(db_oid.to_string()).exists());
        fs::remove_file(dirty_dir.join(db_oid.to_string())).unwrap();

        // 4. Abnormal exit (`BGWH_STOPPED` -> `wait_failed = false`, e.g. lock_timeout / ERROR / early return):
        //    `.inflight_<db_oid>` remains -> launcher removes `.inflight_<db_oid>` and restores `_dirty/<db_oid>`.
        let inflight = create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        let restored_abnormal = finalize_inflight_marker_in(&dirty_dir, db_oid, true, false);
        assert!(restored_abnormal);
        assert!(!inflight.exists());
        assert!(dirty_dir.join(db_oid.to_string()).exists());
        fs::remove_file(dirty_dir.join(db_oid.to_string())).unwrap();

        // 5. Wait failure (`wait_failed = true`) even without inflight file restores `_dirty/<db_oid>` if had_dirty_marker.
        assert!(finalize_inflight_marker_in(&dirty_dir, db_oid, true, true));
        assert!(dirty_dir.join(db_oid.to_string()).exists());
        fs::remove_file(dirty_dir.join(db_oid.to_string())).unwrap();

        // 6. Detach-only launch (`had_dirty_marker = false`) never creates `_dirty/<db_oid>`,
        //    and removes any stray `.inflight_<db_oid>`.
        let stray = create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        assert!(!finalize_inflight_marker_in(
            &dirty_dir, db_oid, false, false
        ));
        assert!(!stray.exists());
        assert!(!dirty_dir.join(db_oid.to_string()).exists());
    }

    #[test]
    fn inflight_cleanup_on_dropped_db_and_startup_sweep() {
        let tr = TestRoot::new("inflight_cleanup");
        let dirty_dir = tr.root.join("pg_lamina/_dirty");
        let live_oid = 16384u32;
        let dead_oid = 16385u32;

        mark_db_dirty_now_in(&dirty_dir, live_oid).unwrap();
        create_inflight_marker_in(&dirty_dir, live_oid).unwrap();
        mark_db_dirty_now_in(&dirty_dir, dead_oid).unwrap();
        create_inflight_marker_in(&dirty_dir, dead_oid).unwrap();

        // Dropped DB cleanup removes both `_dirty/<dead_oid>` and `.inflight_<dead_oid>`, keeping live DB files.
        let mut live_dbs = HashMap::new();
        live_dbs.insert(live_oid, true);
        cleanup_dropped_dirty_dir_in(&dirty_dir, &live_dbs);

        assert!(dirty_dir.join(live_oid.to_string()).exists());
        assert!(inflight_marker_path_in(&dirty_dir, live_oid).exists());
        assert!(!dirty_dir.join(dead_oid.to_string()).exists());
        assert!(!inflight_marker_path_in(&dirty_dir, dead_oid).exists());

        // Startup crash recovery sweep removes stale `.inflight_*` files while keeping numeric `_dirty/<live_oid>`.
        sweep_stale_inflight_markers_in(&dirty_dir);
        assert!(!inflight_marker_path_in(&dirty_dir, live_oid).exists());
        assert!(dirty_dir.join(live_oid.to_string()).exists());
    }

    #[test]
    fn query_table_pin_drop_uses_unique_pin_id_across_subtransactions() {
        let db_oid = 16384u32;
        let table_id = 10i64;
        // Clear any leftover thread-local state on this test thread.
        let _ = drain_leaked_query_pins(None);
        TEST_PIN_RELEASES.with(|cell| cell.borrow_mut().clear());

        // Case 1: Subxact abort drains inner pin (subid=2); subsequent drop(pin2) must NOT
        // steal outer pin (subid=1) for the same (db_oid, table_id).
        let pin1 = QueryTablePin::acquire_test(1, db_oid, table_id);
        let pin2 = QueryTablePin::acquire_test(2, db_oid, table_id);
        assert_eq!(active_query_pin_count(db_oid, table_id), 2);

        let drained = drain_leaked_query_pins(Some(2));
        assert_eq!(drained, vec![(db_oid, table_id)]);
        assert_eq!(active_query_pin_count(db_oid, table_id), 1);

        drop(pin2);
        assert_eq!(
            active_query_pin_count(db_oid, table_id),
            1,
            "dropping aborted inner pin must not release outer pin"
        );
        assert!(
            TEST_PIN_RELEASES.with(|cell| cell.borrow().is_empty()),
            "dropping already-drained inner pin must not trigger LockRelease"
        );

        drop(pin1);
        assert_eq!(active_query_pin_count(db_oid, table_id), 0);
        assert_eq!(
            TEST_PIN_RELEASES.with(|cell| cell.borrow().clone()),
            vec![(db_oid, table_id)]
        );

        // Case 2: Subxact commit promotes inner pin (subid=2 -> 1), and out-of-order drops
        // each remove only their own pin_id.
        TEST_PIN_RELEASES.with(|cell| cell.borrow_mut().clear());
        let outer = QueryTablePin::acquire_test(1, db_oid, table_id);
        let inner = QueryTablePin::acquire_test(2, db_oid, table_id);
        promote_leaked_query_pins(2, 1);
        assert_eq!(active_query_pin_count(db_oid, table_id), 2);

        drop(outer);
        assert_eq!(
            active_query_pin_count(db_oid, table_id),
            1,
            "dropping outer pin must keep inner pin active"
        );
        assert_eq!(
            TEST_PIN_RELEASES.with(|cell| cell.borrow().clone()),
            vec![(db_oid, table_id)]
        );

        drop(inner);
        assert_eq!(active_query_pin_count(db_oid, table_id), 0);
        assert_eq!(
            TEST_PIN_RELEASES.with(|cell| cell.borrow().clone()),
            vec![(db_oid, table_id), (db_oid, table_id)]
        );
    }

    #[test]
    fn parse_tmp_entry_os_pid_handles_projection_staging_names() {
        assert_eq!(parse_tmp_entry_os_pid("t12_p4_9876"), Some(9876));
        assert_eq!(parse_tmp_entry_os_pid("t12_j3p4_9876"), Some(9876));
        assert_eq!(parse_tmp_entry_os_pid("_stash_t12_9876_1"), Some(9876));
    }

    #[test]
    fn part_rel_path_generates_unique_generation_suffixes() {
        let p1 = part_rel_path(42, 7, 0);
        let p2 = part_rel_path(42, 7, 0);
        assert!(p1.starts_with("pg_lamina/42/7/0_g"), "{p1}");
        assert!(p2.starts_with("pg_lamina/42/7/0_g"), "{p2}");
        assert_ne!(p1, p2);
        let leaf1 = Path::new(&p1).file_name().unwrap().to_str().unwrap();
        let leaf2 = Path::new(&p2).file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_part_dir_id(leaf1), Some(0));
        assert_eq!(parse_part_dir_id(leaf2), Some(0));
    }

    #[test]
    fn parse_part_dir_id_handles_legacy_gen_and_invalid_names() {
        assert_eq!(parse_part_dir_id("0"), Some(0));
        assert_eq!(parse_part_dir_id("42"), Some(42));
        assert_eq!(parse_part_dir_id("0_g18d3a_123_1"), Some(0));
        assert_eq!(parse_part_dir_id("17_gabc-1"), Some(17));

        for bad in ["", "_trash", "_tmp", "0_g", "-1", "1_bad", "abc_g1", "0_g!"] {
            assert_eq!(parse_part_dir_id(bad), None, "expected None for {bad:?}");
        }
    }

    #[test]
    fn cleanup_uncommitted_parts_handles_gen_suffixed_dirs() {
        let tr = TestRoot::new("cleanup_gen_parts");
        let tdir = tr.root.join("7");
        let p0 = tdir.join("0_g111");
        let p2 = tdir.join("2_g222");
        let p3 = tdir.join("3_g333");
        let p4 = tdir.join("4");
        let trash = tdir.join("_trash");

        for d in [&p0, &p2, &p3, &p4, &trash] {
            fs::create_dir_all(d).unwrap();
        }
        let committed = HashSet::from([0i64, 2i64]);
        cleanup_uncommitted_parts_in_dir(&tdir, 3, &committed).unwrap();

        assert!(p0.exists());
        assert!(p2.exists());
        assert!(!p3.exists());
        assert!(!p4.exists());
        assert!(trash.exists());
    }

    #[test]
    fn execute_abort_actions_evicts_bin_file_cache_for_abort_and_restore_paths() {
        let tr = TestRoot::new("abort_evict_cache");
        let abort_part = tr.root.join("abort_t/0_g1");
        let abort_bin = abort_part.join("col_0.bin");
        fs::create_dir_all(&abort_part).unwrap();
        fs::write(&abort_bin, b"abort_data").unwrap();

        let restored_tdir = tr.root.join("restored_t");
        let stash_dir = tr.root.join("_tmp_stash");
        let stash_part = stash_dir.join("0_g1");
        let stash_bin = stash_part.join("col_0.bin");
        let sp_part = restored_tdir.join("0_g2");
        let sp_bin = sp_part.join("col_0.bin");
        let restored_bin = restored_tdir.join("0_g1/col_0.bin");
        fs::create_dir_all(&stash_part).unwrap();
        fs::write(&stash_bin, b"original_data").unwrap();
        fs::create_dir_all(&sp_part).unwrap();
        fs::write(&sp_bin, b"sp_overwrite_data").unwrap();

        let _ = crate::format_v2::raw::open_cached_bin_file(abort_bin.clone()).unwrap();
        let _ = crate::format_v2::raw::open_cached_bin_file(sp_bin.clone()).unwrap();
        let _ = crate::format_v2::raw::open_cached_bin_file(stash_bin.clone()).unwrap();
        assert!(crate::format_v2::raw::is_bin_file_cached(&abort_bin));
        assert!(crate::format_v2::raw::is_bin_file_cached(&sp_bin));
        assert!(crate::format_v2::raw::is_bin_file_cached(&stash_bin));

        let evict_paths = execute_abort_actions_local(
            vec![abort_part.clone(), sp_part.clone()],
            vec![(stash_dir.clone(), restored_tdir.clone())],
        );
        assert_eq!(
            evict_paths,
            vec![
                abort_part.clone(),
                sp_part.clone(),
                stash_dir,
                restored_tdir
            ]
        );

        assert!(!abort_part.exists());
        assert!(!sp_part.exists());
        assert_eq!(fs::read(&restored_bin).unwrap(), b"original_data");
        assert!(!crate::format_v2::raw::is_bin_file_cached(&abort_bin));
        assert!(!crate::format_v2::raw::is_bin_file_cached(&sp_bin));
        assert!(!crate::format_v2::raw::is_bin_file_cached(&stash_bin));
    }

    #[test]
    fn parse_part_rel_db_oid_and_cross_db_resolve_guard() {
        assert_eq!(
            parse_part_rel_db_oid("pg_lamina/16384/1/0_g123_4_5"),
            Some(16384)
        );
        assert_eq!(parse_part_rel_db_oid("./pg_lamina/42/7/0"), Some(42));
        assert_eq!(parse_part_rel_db_oid("pg_lamina/0/1/0"), Some(0));
        for bad in [
            "",
            "1/1/0",
            "pg_lamina/_tmp/t1",
            "pg_lamina/abc/1/0",
            "/abs/pg_lamina/16384/1/0",
        ] {
            assert_eq!(parse_part_rel_db_oid(bad), None, "{bad:?}");
        }

        let pgdata = Path::new("/var/lib/postgresql/data");
        let same = resolve_part_dir_in(pgdata, "pg_lamina/16384/1/0_g1", Some(16384)).unwrap();
        assert_eq!(same, pgdata.join("pg_lamina/16384/1/0_g1"));

        let err = resolve_part_dir_in(pgdata, "pg_lamina/16384/1/0_g1", Some(16478)).unwrap_err();
        assert!(err.contains("database OID 16384"), "{err}");
        assert!(err.contains("current database OID 16478"), "{err}");
        assert!(err.contains("pg_dump/pg_restore"), "{err}");

        let traversal =
            resolve_part_dir_in(pgdata, "pg_lamina/16384/../16478/1/0", Some(16478)).unwrap_err();
        assert!(traversal.contains("invalid part rel_path"), "{traversal}");
    }
}
