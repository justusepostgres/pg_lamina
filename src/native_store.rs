//! Direct columnar storage path management (`$PGDATA/pg_lamina/<db_oid>/<table_id>/<part_id>`)
//! and transaction-aware filesystem cleanup via PostgreSQL `RegisterXactCallback`.

use std::{
    cell::RefCell,
    ffi::CStr,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use pgrx::pg_sys;

thread_local! {
    static ON_COMMIT_REMOVE: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
    static ON_ABORT_REMOVE: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
}

static CALLBACK_REGISTERED: AtomicBool = AtomicBool::new(false);

unsafe extern "C-unwind" fn lamina_xact_callback(
    event: pg_sys::XactEvent::Type,
    _arg: *mut std::ffi::c_void,
) {
    match event {
        pg_sys::XactEvent::XACT_EVENT_COMMIT | pg_sys::XactEvent::XACT_EVENT_PARALLEL_COMMIT => {
            ON_ABORT_REMOVE.with(|cell| cell.borrow_mut().clear());
            ON_COMMIT_REMOVE.with(|cell| {
                for path in cell.borrow_mut().drain(..) {
                    let _ = fs::remove_dir_all(&path);
                }
            });
        }
        pg_sys::XactEvent::XACT_EVENT_ABORT | pg_sys::XactEvent::XACT_EVENT_PARALLEL_ABORT => {
            ON_COMMIT_REMOVE.with(|cell| cell.borrow_mut().clear());
            ON_ABORT_REMOVE.with(|cell| {
                for path in cell.borrow_mut().drain(..) {
                    let _ = fs::remove_dir_all(&path);
                }
            });
        }
        _ => {}
    }
}

pub(crate) fn ensure_xact_callback() {
    if !CALLBACK_REGISTERED.swap(true, Ordering::SeqCst) {
        unsafe {
            pg_sys::RegisterXactCallback(Some(lamina_xact_callback), std::ptr::null_mut());
        }
    }
}

/// Schedule `path` to be removed only if the current PostgreSQL transaction commits
/// (used when deleting a `lamina.tables` row).
pub(crate) fn schedule_remove_on_commit(path: PathBuf) {
    ensure_xact_callback();
    ON_COMMIT_REMOVE.with(|cell| cell.borrow_mut().push(path));
}

/// Schedule `path` to be removed only if the current PostgreSQL transaction aborts
/// (used for newly published v2 part directories during ingest).
pub(crate) fn schedule_remove_on_abort(path: PathBuf) {
    ensure_xact_callback();
    ON_ABORT_REMOVE.with(|cell| cell.borrow_mut().push(path));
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
