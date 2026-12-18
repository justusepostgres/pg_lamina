//! Direct columnar storage path management (`$PGDATA/pg_lamina/<db_oid>/<table_id>/<part_id>`)
//! and transaction/subtransaction-aware filesystem cleanup via PostgreSQL
//! `RegisterXactCallback` and `RegisterSubXactCallback`.

use std::{
    cell::RefCell,
    collections::HashMap,
    ffi::CStr,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use pgrx::pg_sys;

static NEXT_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_seq() -> u64 {
    NEXT_SEQ.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingPath {
    seq: u64,
    subid: u32,
    path: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TaggedDb {
    subid: u32,
    db_oid: u32,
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
}

impl TxCleanupState {
    fn schedule_remove_on_commit(&mut self, subid: u32, path: PathBuf) {
        let seq = next_seq();
        self.schedule_remove_on_commit_with_seq(subid, path, seq);
    }

    fn schedule_remove_on_commit_with_seq(&mut self, subid: u32, path: PathBuf, seq: u64) {
        if let Some(existing) = self
            .on_commit_remove
            .iter_mut()
            .find(|e| e.subid == subid && e.path == path)
        {
            existing.seq = existing.seq.max(seq);
        } else {
            self.on_commit_remove.push(PendingPath { seq, subid, path });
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
            });
        }
    }

    fn schedule_mark_db_dirty_on_commit(&mut self, subid: u32, db_oid: u32) {
        if !self
            .on_commit_dirty_db
            .iter()
            .any(|e| e.subid == subid && e.db_oid == db_oid)
        {
            self.on_commit_dirty_db.push(TaggedDb { subid, db_oid });
        }
    }

    fn is_covered_by_on_commit_remove(&self, tdir: &Path) -> bool {
        self.on_commit_remove
            .iter()
            .any(|e| e.path == tdir || tdir.starts_with(&e.path))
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

        for entry in &mut self.on_commit_dirty_db {
            if entry.subid == my_subid {
                entry.subid = parent_subid;
            }
        }
        let mut seen_db = Vec::new();
        self.on_commit_dirty_db.retain(|e| {
            if seen_db.contains(e) {
                false
            } else {
                seen_db.push(*e);
                true
            }
        });
    }

    fn on_subxact_abort(&mut self, my_subid: u32) -> (Vec<PathBuf>, Vec<(PathBuf, PathBuf)>) {
        self.on_commit_remove.retain(|e| e.subid != my_subid);
        self.on_commit_remove_if_empty
            .retain(|e| e.subid != my_subid);
        self.on_commit_dirty_db.retain(|e| e.subid != my_subid);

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

        (abort_paths, restores)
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

        let mut commit_remove_paths = Vec::with_capacity(self.on_commit_remove.len());
        for entry in self.on_commit_remove.drain(..) {
            let superseded_by_stash = max_stash_seq
                .get(&entry.path)
                .is_some_and(|&stash_seq| entry.seq < stash_seq);
            if !superseded_by_stash && !commit_remove_paths.contains(&entry.path) {
                commit_remove_paths.push(entry.path);
            }
        }

        let mut remove_if_empty_paths = Vec::with_capacity(self.on_commit_remove_if_empty.len());
        for entry in self.on_commit_remove_if_empty.drain(..) {
            if !remove_if_empty_paths.contains(&entry.path) {
                remove_if_empty_paths.push(entry.path);
            }
        }

        let mut dirty_dbs = Vec::with_capacity(self.on_commit_dirty_db.len());
        for entry in self.on_commit_dirty_db.drain(..) {
            if !dirty_dbs.contains(&entry.db_oid) {
                dirty_dbs.push(entry.db_oid);
            }
        }

        CommitActions {
            stash_paths,
            commit_remove_paths,
            remove_if_empty_paths,
            dirty_dbs,
        }
    }

    fn on_xact_abort(&mut self) -> (Vec<PathBuf>, Vec<(PathBuf, PathBuf)>) {
        self.on_commit_remove.clear();
        self.on_commit_remove_if_empty.clear();
        self.on_commit_dirty_db.clear();
        let abort_paths = self.on_abort_remove.drain(..).map(|e| e.path).collect();
        let restores = self
            .stashed_dirs
            .drain(..)
            .rev()
            .map(|s| (s.stash_path, s.original_path))
            .collect();
        (abort_paths, restores)
    }
}

#[derive(Debug, Default)]
struct CommitActions {
    stash_paths: Vec<PathBuf>,
    commit_remove_paths: Vec<PathBuf>,
    remove_if_empty_paths: Vec<PathBuf>,
    dirty_dbs: Vec<u32>,
}

thread_local! {
    static TX_CLEANUP: RefCell<TxCleanupState> = RefCell::new(TxCleanupState::default());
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
            .is_some_and(|n| n != "_tmp" && n != "pg_lamina" && n != "_dirty")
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

fn execute_commit_removals(actions: &CommitActions) {
    for path in &actions.stash_paths {
        remove_path(path);
    }
    for path in &actions.commit_remove_paths {
        remove_path(path);
    }
    for path in &actions.remove_if_empty_paths {
        let _ = fs::remove_dir(path);
    }
}

fn execute_commit_actions(actions: CommitActions) {
    execute_commit_removals(&actions);
    for db_oid in actions.dirty_dbs {
        let _ = mark_db_dirty_now(db_oid);
    }
}

fn execute_abort_actions(abort_paths: Vec<PathBuf>, restores: Vec<(PathBuf, PathBuf)>) {
    for path in abort_paths {
        remove_path_and_empty_table_parent(&path);
    }
    for (stash_path, original_path) in restores {
        restore_stashed_dir(&stash_path, &original_path);
    }
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn lamina_xact_callback(
    event: pg_sys::XactEvent::Type,
    _arg: *mut std::ffi::c_void,
) {
    match event {
        pg_sys::XactEvent::XACT_EVENT_COMMIT | pg_sys::XactEvent::XACT_EVENT_PARALLEL_COMMIT => {
            let actions = TX_CLEANUP.with(|cell| cell.borrow_mut().on_xact_commit());
            execute_commit_actions(actions);
        }
        pg_sys::XactEvent::XACT_EVENT_ABORT | pg_sys::XactEvent::XACT_EVENT_PARALLEL_ABORT => {
            let (abort_paths, restores) = TX_CLEANUP.with(|cell| cell.borrow_mut().on_xact_abort());
            execute_abort_actions(abort_paths, restores);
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
            TX_CLEANUP.with(|cell| cell.borrow_mut().on_subxact_commit(my_subid, parent_subid));
        }
        pg_sys::SubXactEvent::SUBXACT_EVENT_ABORT_SUB => {
            let (abort_paths, restores) =
                TX_CLEANUP.with(|cell| cell.borrow_mut().on_subxact_abort(my_subid));
            execute_abort_actions(abort_paths, restores);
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

/// Schedule `path` to be removed only if the current PostgreSQL transaction commits
/// (used when deleting a `lamina.tables` row or truncating `lamina.tables`).
pub(crate) fn schedule_remove_on_commit(path: PathBuf) {
    ensure_xact_callback();
    let subid = current_subid();
    TX_CLEANUP.with(|cell| cell.borrow_mut().schedule_remove_on_commit(subid, path));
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

/// Immediately write a marker file signaling the reconciler launcher that `db_oid`
/// has dirty tables to reconcile.
pub(crate) fn mark_db_dirty_now(db_oid: u32) -> Result<(), String> {
    let dir = dirty_dir()?;
    fs::create_dir_all(&dir).map_err(|e| format!("create dirty dir {}: {e}", dir.display()))?;
    let path = dir.join(db_oid.to_string());
    fs::write(&path, b"").map_err(|e| format!("write dirty marker {}: {e}", path.display()))?;
    Ok(())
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
            state.schedule_remove_on_commit(subid, entry.path());
        }
    }
    if db_dir.exists() {
        state.schedule_remove_if_empty_on_commit(subid, db_dir);
    }
    let dirty_marker = pg_lamina_root.join("_dirty").join(db_oid.to_string());
    if fs::symlink_metadata(&dirty_marker).is_ok() {
        state.schedule_remove_on_commit(subid, dirty_marker);
    }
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

fn prepare_table_dir_at(
    state: &mut TxCleanupState,
    subid: u32,
    pg_lamina_root: &Path,
    db_oid: u32,
    table_id: i64,
) -> Result<(), String> {
    let db_dir = pg_lamina_root.join(db_oid.to_string());
    let tdir = db_dir.join(table_id.to_string());
    if !tdir.exists() {
        return Ok(());
    }

    if !state.is_covered_by_on_commit_remove(&tdir) {
        fs::remove_dir_all(&tdir)
            .map_err(|e| format!("remove stale table dir {}: {e}", tdir.display()))?;
        return Ok(());
    }

    if let Some(existing) = state
        .stashed_dirs
        .iter_mut()
        .find(|s| s.subid == subid && s.original_path == tdir)
    {
        existing.seq = next_seq();
        fs::remove_dir_all(&tdir)
            .map_err(|e| format!("remove replaced table dir {}: {e}", tdir.display()))?;
        return Ok(());
    }

    let seq = next_seq();
    let tmp_dir = db_dir.join("_tmp");
    fs::create_dir_all(&tmp_dir)
        .map_err(|e| format!("create tmp dir {}: {e}", tmp_dir.display()))?;
    let stash_path = tmp_dir.join(format!("_stash_t{table_id}_{}_{seq}", std::process::id()));
    fs::rename(&tdir, &stash_path).map_err(|e| {
        format!(
            "stash table dir {} -> {}: {e}",
            tdir.display(),
            stash_path.display()
        )
    })?;
    state.stashed_dirs.push(StashedDir {
        seq,
        subid,
        stash_path: stash_path.clone(),
        original_path: tdir,
    });
    state.schedule_remove_on_commit_with_seq(subid, stash_path, seq);
    Ok(())
}

/// Prepare `table_dir(table_id)` before writing parts for a newly allocated `table_id`:
/// - If an unscheduled orphan directory exists on disk, removes it immediately.
/// - If `table_dir(table_id)` is pending commit removal from an earlier `TRUNCATE` or
///   `DROP EXTENSION` in the same transaction, stashes it savepoint-safely in `_tmp/` so
///   rolling back restores the original directory while committing keeps the new table intact.
pub(crate) fn prepare_table_dir(table_id: i64) -> Result<(), String> {
    let pg_lamina_root = pg_data_dir()?.join("pg_lamina");
    let db_oid = current_db_oid();
    ensure_xact_callback();
    let subid = current_subid();
    TX_CLEANUP.with(|cell| {
        prepare_table_dir_at(
            &mut cell.borrow_mut(),
            subid,
            &pg_lamina_root,
            db_oid,
            table_id,
        )
    })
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

/// Relative path stored in `lamina.parts.rel_path` (portable across `pg_basebackup` / relocated PGDATA).
pub(crate) fn part_rel_path(db_oid: u32, table_id: i64, part_id: i64) -> String {
    format!("pg_lamina/{db_oid}/{table_id}/{part_id}")
}

pub(crate) fn table_dir(table_id: i64) -> Result<PathBuf, String> {
    Ok(pg_data_dir()?
        .join("pg_lamina")
        .join(current_db_oid().to_string())
        .join(table_id.to_string()))
}

pub(crate) fn resolve_part_dir(rel_path: &str) -> Result<PathBuf, String> {
    let p = Path::new(rel_path);
    if p.is_absolute() || rel_path.contains("..") {
        return Err(format!("invalid part rel_path: {rel_path}"));
    }
    Ok(pg_data_dir()?.join(p))
}

pub(crate) fn staging_part_dir(table_id: i64, part_id: i64) -> Result<PathBuf, String> {
    let pid = std::process::id();
    let dir = pg_data_dir()?
        .join("pg_lamina")
        .join(current_db_oid().to_string())
        .join("_tmp")
        .join(format!("t{table_id}_p{part_id}_{pid}"));
    if dir.exists() {
        let _ = fs::remove_dir_all(&dir);
    }
    fs::create_dir_all(&dir).map_err(|e| format!("create staging dir {}: {e}", dir.display()))?;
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

        let (abort_paths, restores) = state.on_subxact_abort(2);
        assert_eq!(abort_paths, vec![new_part]);
        assert!(restores.is_empty());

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

        let (abort_paths, restores) = state.on_xact_abort();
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
        let (abort_paths, _) = state.on_subxact_abort(2);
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
        let (abort_paths, _) = state.on_subxact_abort(2);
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
        let (abort_paths, restores) = state.on_subxact_abort(2);
        execute_abort_actions(abort_paths, restores);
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

        let (abort_paths, restores) = state.on_subxact_abort(2);
        execute_abort_actions(abort_paths, restores);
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
        let (abort_paths, restores) = state.on_xact_abort();
        execute_abort_actions(abort_paths, restores);
        assert_eq!(
            fs::read(tdir.join("0").join("part.meta")).unwrap(),
            b"orig_v0"
        );
    }
}
