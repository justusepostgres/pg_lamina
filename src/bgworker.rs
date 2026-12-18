//! Persistent PostgreSQL background worker holding warm Format v2 metadata
//! (`part.meta`, `primary.idx`, `.mrk`, `.mm`, `.dict`) across fresh `psql` connections.
//!
//! Strictly untuned-compliant: caches ONLY immutable file metadata/indexes (never query
//! results or filter bitmasks). Gracefully falls back to in-process execution when
//! `pg_lamina` is not in `shared_preload_libraries`.

use std::{
    collections::HashMap,
    fs,
    io::{ErrorKind, Read, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        io::AsRawFd,
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    ptr,
    sync::{Arc, Mutex},
    time::Duration,
};

use pgrx::{bgworkers::*, pg_sys, prelude::*};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    exec_v2,
    format_v2::{raw::FileStamp, reader::PartReader},
    native_store,
    provider_v2::V2TableDesc,
};

const MAX_CACHED_PARTS: usize = 256;
const MAX_DIRECT_SOCKET_BYTES: usize = 96;

#[derive(Serialize, Deserialize)]
struct WorkerRequest {
    sql: String,
    table_name: String,
    part_dirs: Vec<String>,
    workers: usize,
}

#[derive(Serialize, Deserialize)]
enum WorkerResponse {
    Ok(Vec<Value>),
    Fallback,
    Err(String),
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn normalize_path(path: &Path) -> PathBuf {
    path.components().collect()
}

fn socket_path_for_pgdata_with_uid(pgdata: &Path, uid: u32) -> (PathBuf, Option<u32>) {
    let direct = pgdata.join("pg_lamina").join("engine.sock");
    if direct.as_os_str().as_encoded_bytes().len() < MAX_DIRECT_SOCKET_BYTES {
        return (direct, None);
    }
    let canonical = fs::canonicalize(pgdata).unwrap_or_else(|_| normalize_path(pgdata));
    let hash = fnv1a_64(canonical.as_os_str().as_encoded_bytes());
    (
        PathBuf::from(format!("/tmp/pgl_{uid}/{hash:016x}.sock")),
        Some(uid),
    )
}

fn socket_path_with_pgdata(pgdata: &Path) -> Result<(PathBuf, Option<u32>), String> {
    let direct = pgdata.join("pg_lamina").join("engine.sock");
    if direct.as_os_str().as_encoded_bytes().len() < MAX_DIRECT_SOCKET_BYTES {
        return Ok((direct, None));
    }
    let meta =
        fs::metadata(pgdata).map_err(|e| format!("stat PGDATA {}: {e}", pgdata.display()))?;
    Ok(socket_path_for_pgdata_with_uid(pgdata, meta.uid()))
}

fn socket_path() -> Result<PathBuf, String> {
    let pgdata = native_store::pg_data_dir()?;
    socket_path_with_pgdata(&pgdata).map(|(p, _)| p)
}

fn ensure_socket_parent(
    sock_path: &Path,
    expected_fallback_uid: Option<u32>,
) -> Result<(), String> {
    let Some(parent) = sock_path.parent() else {
        return Ok(());
    };
    match expected_fallback_uid {
        None => {
            fs::create_dir_all(parent)
                .map_err(|e| format!("create socket dir {}: {e}", parent.display()))?;
            let meta = fs::symlink_metadata(parent)
                .map_err(|e| format!("stat socket dir {}: {e}", parent.display()))?;
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(format!(
                    "unsafe socket parent {} (not a regular directory)",
                    parent.display()
                ));
            }
            Ok(())
        }
        Some(expected_uid) => {
            match fs::symlink_metadata(parent) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    fs::create_dir_all(parent)
                        .map_err(|e| format!("create socket dir {}: {e}", parent.display()))?;
                    fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                        .map_err(|e| format!("chmod socket dir {}: {e}", parent.display()))?;
                    let meta = fs::symlink_metadata(parent)
                        .map_err(|e| format!("stat socket dir {}: {e}", parent.display()))?;
                    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                        return Err(format!(
                            "unsafe socket parent {} (not a regular directory)",
                            parent.display()
                        ));
                    }
                    if meta.uid() != expected_uid {
                        return Err(format!(
                            "socket parent {} owned by uid {}, expected {}",
                            parent.display(),
                            meta.uid(),
                            expected_uid
                        ));
                    }
                }
                Ok(meta) => {
                    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                        return Err(format!(
                            "unsafe socket parent {} (not a regular directory)",
                            parent.display()
                        ));
                    }
                    if meta.uid() != expected_uid {
                        return Err(format!(
                            "socket parent {} owned by uid {}, expected {}",
                            parent.display(),
                            meta.uid(),
                            expected_uid
                        ));
                    }
                    if (meta.mode() & 0o777) != 0o700 {
                        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                            .map_err(|e| format!("chmod socket dir {}: {e}", parent.display()))?;
                    }
                }
                Err(e) => {
                    return Err(format!("stat socket dir {}: {e}", parent.display()));
                }
            }
            Ok(())
        }
    }
}

pub(crate) fn register_bgworker_if_preloaded() {
    if unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        BackgroundWorkerBuilder::new("pg_lamina native engine")
            .set_type("pg_lamina native engine")
            .set_function("pg_lamina_bgworker_main")
            .set_library("pg_lamina")
            .enable_spi_access()
            .set_restart_time(Some(Duration::from_secs(1)))
            .load();

        BackgroundWorkerBuilder::new("pg_lamina reconciler")
            .set_type("pg_lamina reconciler launcher")
            .set_function("pg_lamina_reconcile_launcher_main")
            .set_library("pg_lamina")
            .enable_spi_access()
            .set_start_time(BgWorkerStartTime::RecoveryFinished)
            .set_restart_time(Some(Duration::from_secs(2)))
            .load();
    }
}

pub(crate) fn is_available() -> bool {
    socket_path()
        .map(|p| fs::symlink_metadata(&p).is_ok())
        .unwrap_or(false)
}

/// Dispatch directly to the persistent background worker using resolved part directory paths,
/// avoiding `PartReader::open()` in the backend process. Returns `Ok(None)` if the worker
/// is unavailable or declines the query (caller should fall back).
pub(crate) fn try_dispatch_native_paths(
    sql: &str,
    table_name: &str,
    part_dirs: Vec<String>,
    workers: usize,
) -> Result<Option<Vec<Value>>, String> {
    if part_dirs.is_empty() {
        return Ok(None);
    }
    let Ok(sock) = socket_path() else {
        return Ok(None);
    };
    let Ok(mut stream) = UnixStream::connect(&sock) else {
        return Ok(None);
    };
    let req = WorkerRequest {
        sql: sql.to_string(),
        table_name: table_name.to_string(),
        part_dirs,
        workers,
    };
    let Ok(payload) = serde_json::to_vec(&req) else {
        return Ok(None);
    };
    let len_bytes = (payload.len() as u32).to_le_bytes();
    if stream.write_all(&len_bytes).is_err() || stream.write_all(&payload).is_err() {
        return Ok(None);
    }
    let mut resp_len_buf = [0u8; 4];
    if stream.read_exact(&mut resp_len_buf).is_err() {
        return Ok(None);
    }
    let resp_len = u32::from_le_bytes(resp_len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    if stream.read_exact(&mut resp_buf).is_err() {
        return Ok(None);
    }
    let Ok(resp) = serde_json::from_slice::<WorkerResponse>(&resp_buf) else {
        return Ok(None);
    };
    match resp {
        WorkerResponse::Ok(rows) => Ok(Some(rows)),
        WorkerResponse::Fallback => Ok(None),
        WorkerResponse::Err(e) => Err(e),
    }
}

/// Try executing `sql` against a single v2 table via the persistent background worker.
/// Falls back cleanly to in-process `exec_v2::try_execute_native` if the worker socket
/// is unavailable (e.g., `shared_preload_libraries` not configured).
pub(crate) fn try_dispatch_native(
    sql: &str,
    desc: &V2TableDesc,
    workers: usize,
) -> Result<Option<Vec<Value>>, String> {
    if desc.parts.is_empty() {
        return exec_v2::try_execute_native(sql, desc, workers);
    }

    let part_dirs: Vec<String> = desc
        .parts
        .iter()
        .map(|p| p.dir().to_string_lossy().into_owned())
        .collect();
    if let Some(rows) = try_dispatch_native_paths(sql, &desc.name, part_dirs, workers)? {
        return Ok(Some(rows));
    }

    // Fallback: execute natively in-process (only if worker was unreachable; if worker
    // returned Fallback, in-process exec_v2 will also return None quickly).
    exec_v2::try_execute_native(sql, desc, workers)
}

struct CachedPart {
    reader: Arc<PartReader>,
    stamp: FileStamp,
}

fn get_or_open_part(
    cache: &Mutex<HashMap<PathBuf, CachedPart>>,
    path: PathBuf,
) -> Result<Arc<PartReader>, String> {
    let meta_path = path.join("part.meta");
    for attempt in 0..2 {
        let disk_meta = match fs::metadata(&meta_path) {
            Ok(m) => m,
            Err(e) => {
                let mut g = cache.lock().unwrap();
                g.remove(&path);
                return Err(format!("read {}: {e}", meta_path.display()));
            }
        };
        let disk_stamp = FileStamp::from_meta(&disk_meta);

        {
            let mut g = cache.lock().unwrap();
            if let Some(entry) = g.get(&path) {
                if entry.stamp == disk_stamp {
                    return Ok(entry.reader.clone());
                }
                g.remove(&path);
            }
        }

        let (opened, opened_stamp) = PartReader::open_stamped(&path)?;
        let opened = Arc::new(opened);

        if attempt == 0 && opened_stamp != disk_stamp {
            if let Ok(fresh_meta) = fs::metadata(&meta_path) {
                if FileStamp::from_meta(&fresh_meta) != opened_stamp {
                    continue;
                }
            }
        }

        let mut g = cache.lock().unwrap();
        if let Some(existing) = g.get(&path) {
            if existing.stamp == opened_stamp {
                return Ok(existing.reader.clone());
            }
            drop(g);
            if let Ok(fresh_meta) = fs::metadata(&meta_path) {
                let fresh_stamp = FileStamp::from_meta(&fresh_meta);
                let mut g = cache.lock().unwrap();
                if let Some(cur) = g.get(&path) {
                    if cur.stamp == fresh_stamp {
                        return Ok(cur.reader.clone());
                    }
                }
                if opened_stamp == fresh_stamp {
                    if g.len() >= MAX_CACHED_PARTS && !g.contains_key(&path) {
                        g.clear();
                    }
                    g.insert(
                        path,
                        CachedPart {
                            reader: opened.clone(),
                            stamp: opened_stamp,
                        },
                    );
                    return Ok(opened);
                }
                continue;
            }
            return Ok(opened);
        }

        if g.len() >= MAX_CACHED_PARTS {
            g.clear();
        }
        g.insert(
            path,
            CachedPart {
                reader: opened.clone(),
                stamp: opened_stamp,
            },
        );
        return Ok(opened);
    }

    PartReader::open_stamped(&path).map(|(r, _)| Arc::new(r))
}

fn handle_client(mut stream: UnixStream, part_cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>>) {
    let mut len_buf = [0u8; 4];
    if stream.read_exact(&mut len_buf).is_err() {
        return;
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > 16 * 1024 * 1024 {
        return;
    }
    let mut buf = vec![0u8; len];
    if stream.read_exact(&mut buf).is_err() {
        return;
    }
    let resp = match serde_json::from_slice::<WorkerRequest>(&buf) {
        Err(e) => WorkerResponse::Err(format!("decode worker request: {e}")),
        Ok(req) => {
            let parts_res: Result<Vec<Arc<PartReader>>, String> = req
                .part_dirs
                .into_iter()
                .map(|p| get_or_open_part(&part_cache, PathBuf::from(p)))
                .collect();
            match parts_res {
                Err(e) => WorkerResponse::Err(e),
                Ok(parts) => {
                    if let Some(first) = parts.first() {
                        let desc = V2TableDesc {
                            table_id: 0,
                            name: req.table_name,
                            schema: first.meta().arrow_schema(),
                            sort_keys: first.meta().sort_keys.clone(),
                            row_count: parts.iter().map(|p| p.meta().row_count).sum(),
                            parts,
                        };
                        match exec_v2::try_execute_native(&req.sql, &desc, req.workers) {
                            Ok(Some(rows)) => WorkerResponse::Ok(rows),
                            Ok(None) => WorkerResponse::Fallback,
                            Err(e) => WorkerResponse::Err(e),
                        }
                    } else {
                        WorkerResponse::Fallback
                    }
                }
            }
        }
    };

    if let Ok(encoded) = serde_json::to_vec(&resp) {
        let _ = stream.write_all(&(encoded.len() as u32).to_le_bytes());
        let _ = stream.write_all(&encoded);
    }
}

static ACTIVE_SOCKET_PATH: Mutex<Option<PathBuf>> = Mutex::new(None);

unsafe extern "C-unwind" fn cleanup_socket_on_proc_exit(
    _code: std::ffi::c_int,
    _arg: pg_sys::Datum,
) {
    if let Ok(mut guard) = ACTIVE_SOCKET_PATH.lock() {
        if let Some(path) = guard.take() {
            let _ = fs::remove_file(path);
        }
    }
}

struct SocketCleanupGuard(PathBuf);

impl SocketCleanupGuard {
    fn new(path: PathBuf) -> Self {
        if let Ok(mut guard) = ACTIVE_SOCKET_PATH.lock() {
            *guard = Some(path.clone());
        }
        unsafe {
            pg_sys::on_proc_exit(
                Some(cleanup_socket_on_proc_exit),
                pg_sys::Datum::from(0usize),
            );
        }
        Self(path)
    }
}

impl Drop for SocketCleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = ACTIVE_SOCKET_PATH.lock() {
            *guard = None;
        }
        let _ = fs::remove_file(&self.0);
    }
}

struct WaitEventSetGuard(*mut pg_sys::WaitEventSet);

impl Drop for WaitEventSetGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                pg_sys::FreeWaitEventSet(self.0);
            }
        }
    }
}

#[inline]
unsafe fn service_bgworker_interrupts() {
    if pg_sys::ProcSignalBarrierPending != 0 {
        pg_sys::ProcessProcSignalBarrier();
    }
    pg_sys::CHECK_FOR_INTERRUPTS!();
}

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_lamina_bgworker_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM | SignalWakeFlags::SIGHUP);
    BackgroundWorker::connect_worker_to_spi(None, None);
    exec_v2::pool::warm_up();

    let (sock_path, fallback_uid) =
        match native_store::pg_data_dir().and_then(|pgdata| socket_path_with_pgdata(&pgdata)) {
            Ok(res) => res,
            Err(e) => {
                pgrx::warning!("pg_lamina bgworker failed to resolve socket path: {e}");
                return;
            }
        };
    if let Err(e) = ensure_socket_parent(&sock_path, fallback_uid) {
        pgrx::warning!("pg_lamina bgworker socket parent check failed: {e}");
        return;
    }
    let _ = fs::remove_file(&sock_path);

    let listener = match UnixListener::bind(&sock_path) {
        Ok(l) => l,
        Err(e) => {
            pgrx::warning!(
                "pg_lamina bgworker bind {} failed: {e}",
                sock_path.display()
            );
            return;
        }
    };
    let _sock_guard = SocketCleanupGuard::new(sock_path.clone());
    let _ = fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600));
    let _ = listener.set_nonblocking(true);

    let wes = unsafe {
        let set = pg_sys::CreateWaitEventSet(ptr::null_mut(), 3);
        let guard = WaitEventSetGuard(set);
        pg_sys::AddWaitEventToSet(
            guard.0,
            pg_sys::WL_LATCH_SET,
            -1,
            pg_sys::MyLatch,
            ptr::null_mut(),
        );
        pg_sys::AddWaitEventToSet(
            guard.0,
            pg_sys::WL_POSTMASTER_DEATH,
            -1,
            ptr::null_mut(),
            ptr::null_mut(),
        );
        pg_sys::AddWaitEventToSet(
            guard.0,
            pg_sys::WL_SOCKET_ACCEPT,
            listener.as_raw_fd() as pg_sys::pgsocket,
            ptr::null_mut(),
            ptr::null_mut(),
        );
        guard
    };

    let part_cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>> = Arc::new(Mutex::new(HashMap::new()));
    let mut occurred = [pg_sys::WaitEvent::default(); 3];

    loop {
        unsafe {
            pg_sys::ResetLatch(pg_sys::MyLatch);
            service_bgworker_interrupts();
        }
        if BackgroundWorker::sigterm_received() {
            break;
        }

        let mut accept_err_backoff = false;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let cache_clone = part_cache.clone();
                    std::thread::spawn(move || handle_client(stream, cache_clone));
                }
                Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => {
                    accept_err_backoff = true;
                    break;
                }
            }
        }

        if BackgroundWorker::sigterm_received() {
            break;
        }
        unsafe {
            service_bgworker_interrupts();
        }

        let timeout_ms: std::ffi::c_long = if accept_err_backoff { 10 } else { -1 };
        let n = unsafe {
            pg_sys::WaitEventSetWait(
                wes.0,
                timeout_ms,
                occurred.as_mut_ptr(),
                occurred.len() as std::ffi::c_int,
                pg_sys::PG_WAIT_EXTENSION,
            )
        };
        if n > 0
            && occurred[..n as usize]
                .iter()
                .any(|ev| (ev.events & pg_sys::WL_POSTMASTER_DEATH) != 0)
        {
            break;
        }
    }

    drop(wes);
    drop(_sock_guard);
    drop(listener);
}

/// Persistent reconciler launcher: polls `$PGDATA/pg_lamina/_dirty/` every
/// `lamina.reconcile_interval_ms` and spawns a short-lived dynamic SPI worker
/// for each database with pending heap changes.
#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_lamina_reconcile_launcher_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM | SignalWakeFlags::SIGHUP);
    BackgroundWorker::connect_worker_to_spi(None, None);

    loop {
        let interval_ms = crate::reconcile_interval_ms();
        let sleep_ms = if interval_ms <= 0 {
            1000u64
        } else {
            interval_ms as u64
        };
        if !BackgroundWorker::wait_latch(Some(Duration::from_millis(sleep_ms))) {
            break;
        }
        if interval_ms <= 0 {
            continue;
        }

        let Ok(dirty_dir) = native_store::dirty_dir() else {
            continue;
        };
        let Ok(entries) = fs::read_dir(&dirty_dir) else {
            continue;
        };

        let mut dirty_dbs: Vec<(u32, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
                if let Ok(db_oid) = name.parse::<u32>() {
                    dirty_dbs.push((db_oid, path));
                }
            }
        }
        dirty_dbs.sort_by_key(|(oid, _)| *oid);

        for (db_oid, marker_path) in dirty_dbs {
            if BackgroundWorker::sigterm_received() {
                break;
            }
            // Remove marker BEFORE spawning worker: any commit occurring while the worker
            // runs will recreate the marker so no update is ever missed.
            let _ = fs::remove_file(&marker_path);

            let worker_name = format!("pg_lamina reconcile db {db_oid}");
            let handle = BackgroundWorkerBuilder::new(&worker_name)
                .set_type("pg_lamina reconciler worker")
                .set_library("pg_lamina")
                .set_function("pg_lamina_reconcile_db_main")
                .enable_spi_access()
                .set_restart_time(None)
                .set_argument(Some(pg_sys::Datum::from(db_oid as usize)))
                .load_dynamic();

            if handle.is_err() {
                // Worker slots temporarily exhausted; re-mark dirty to retry next tick.
                let _ = native_store::mark_db_dirty_now(db_oid);
            }
        }
    }
}

/// Short-lived dynamic SPI worker that reconciles all dirty `lamina` tables in a single database.
#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_lamina_reconcile_db_main(arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM);

    let db_oid_u32 = arg.value() as u32;
    if db_oid_u32 == 0 {
        return;
    }
    let db_oid = pg_sys::Oid::from(db_oid_u32);
    BackgroundWorker::connect_worker_to_spi_by_oid(Some(db_oid), None);

    let dirty_ids: Vec<i64> = BackgroundWorker::transaction(|| {
        let has_sync =
            Spi::get_one::<bool>("SELECT pg_catalog.to_regclass('lamina.sync_state') IS NOT NULL")
                .ok()
                .flatten()
                .unwrap_or(false);
        if !has_sync {
            return Vec::new();
        }
        crate::reconcile::list_dirty_table_ids().unwrap_or_default()
    });

    let mut needs_retry = false;
    for table_id in dirty_ids {
        if BackgroundWorker::sigterm_received() {
            needs_retry = true;
            break;
        }
        let outcome = BackgroundWorker::transaction(|| {
            crate::reconcile::reconcile_table_by_id(table_id, false, true)
                .map_err(|e| e.to_string())
        });
        match outcome {
            Ok(crate::reconcile::ReconcileOutcome::SkippedLocked) => {
                needs_retry = true;
            }
            Ok(_) => {}
            Err(err_msg) => {
                pgrx::warning!(
                    "pg_lamina auto-reconcile failed for table_id {table_id} in db {db_oid_u32}: {err_msg}"
                );
                BackgroundWorker::transaction(|| {
                    crate::reconcile::record_reconcile_error(table_id, &err_msg);
                });
            }
        }
    }

    if needs_retry {
        let _ = native_store::mark_db_dirty_now(db_oid_u32);
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;
    use crate::format_v2::{
        writer::{finalize_part_dir, write_i32_column},
        ColType, ColumnMeta, CompressionCodec,
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TestRoot {
        root: PathBuf,
    }

    impl TestRoot {
        fn new(label: &str) -> Self {
            let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(".local")
                .join(format!("unit_bgw_{label}_{}_{}", std::process::id(), seq));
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

    fn write_i32_part(part_dir: &Path, values: &[i32]) {
        fs::create_dir_all(part_dir).unwrap();
        let written = write_i32_column(part_dir, 0, values, None, CompressionCodec::Zstd).unwrap();
        let col_meta = ColumnMeta {
            name: "id".to_string(),
            col_type: ColType::I32,
            pg_oid: ColType::I32.default_pg_oid(),
            nullable: false,
            encoding: written.encoding,
            codec: written.codec,
            has_nulls: written.has_nulls,
            data_bytes: written.data_bytes,
        };
        finalize_part_dir(part_dir, values.len() as u64, vec![], vec![col_meta], None).unwrap();
    }

    fn read_part_ids(part: Arc<PartReader>) -> Vec<i32> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let desc = V2TableDesc {
            table_id: 1,
            name: "t".to_string(),
            schema,
            sort_keys: vec![],
            row_count: part.meta().row_count,
            parts: vec![part],
        };
        let rows = exec_v2::try_execute_native("SELECT id FROM t", &desc, 2)
            .unwrap()
            .unwrap();
        rows.iter()
            .map(|v| v["id"].as_i64().unwrap() as i32)
            .collect()
    }

    #[test]
    fn socket_path_uses_direct_when_under_96_bytes() {
        let pgdata = PathBuf::from("/tmp/pgd");
        let (sock, uid) = socket_path_for_pgdata_with_uid(&pgdata, 501);
        assert_eq!(uid, None);
        assert_eq!(sock, PathBuf::from("/tmp/pgd/pg_lamina/engine.sock"));

        // "/pg_lamina/engine.sock" is 22 bytes; 73 + 22 = 95 bytes (< 96).
        let boundary = format!("/{}", "a".repeat(72));
        assert_eq!(boundary.len(), 73);
        let (sock_95, uid_95) = socket_path_for_pgdata_with_uid(Path::new(&boundary), 501);
        assert_eq!(uid_95, None);
        assert_eq!(sock_95.as_os_str().as_encoded_bytes().len(), 95);
        assert_eq!(
            sock_95,
            PathBuf::from(&boundary).join("pg_lamina/engine.sock")
        );
    }

    #[test]
    fn socket_path_uses_tmp_fallback_at_96_and_above() {
        // 74 + 22 = 96 bytes (>= 96 -> fallback).
        let at_96 = format!("/{}", "b".repeat(73));
        assert_eq!(at_96.len(), 74);
        let (sock_96, uid_96) = socket_path_for_pgdata_with_uid(Path::new(&at_96), 1000);
        assert_eq!(uid_96, Some(1000));
        let s96 = sock_96.to_string_lossy();
        assert!(s96.starts_with("/tmp/pgl_1000/"), "got {s96}");
        assert!(s96.len() < 96 && s96.len() < 104, "len={}", s96.len());
        let fname = sock_96.file_name().unwrap().to_str().unwrap();
        assert_eq!(fname.len(), 21); // 16 hex + ".sock"
        assert!(fname.ends_with(".sock"));
        assert!(fname[..16].bytes().all(|b| b.is_ascii_hexdigit()));

        let long = format!("/{}", "c".repeat(120));
        let (sock_long, uid_long) = socket_path_for_pgdata_with_uid(Path::new(&long), 501);
        assert_eq!(uid_long, Some(501));
        assert!(sock_long.to_string_lossy().starts_with("/tmp/pgl_501/"));
        assert!(sock_long.as_os_str().as_encoded_bytes().len() < 96);
    }

    #[test]
    fn socket_path_is_deterministic_across_trailing_slashes_and_symlinks() {
        let tr = TestRoot::new("sock_det");
        let real_pgdata = tr
            .root
            .join(format!("very_long_pgdata_directory_{}", "x".repeat(40)));
        fs::create_dir_all(&real_pgdata).unwrap();
        let sym_pgdata = tr.root.join(format!("sym_pgdata_{}", "y".repeat(40)));
        symlink(&real_pgdata, &sym_pgdata).unwrap();

        let (p_real, u_real) = socket_path_with_pgdata(&real_pgdata).unwrap();
        let (p_real_slash, u_real_slash) =
            socket_path_with_pgdata(Path::new(&format!("{}/", real_pgdata.display()))).unwrap();
        let (p_sym, u_sym) = socket_path_with_pgdata(&sym_pgdata).unwrap();
        let (p_sym_dot, u_sym_dot) = socket_path_with_pgdata(&sym_pgdata.join(".")).unwrap();

        assert!(u_real.is_some());
        assert_eq!(p_real, p_real_slash);
        assert_eq!(p_real, p_sym);
        assert_eq!(p_real, p_sym_dot);
        assert_eq!(u_real, u_real_slash);
        assert_eq!(u_real, u_sym);
        assert_eq!(u_real, u_sym_dot);
    }

    #[test]
    fn ensure_socket_parent_enforces_0700_and_rejects_symlink() {
        let tr = TestRoot::new("sock_parent");
        let uid = fs::metadata(&tr.root).unwrap().uid();

        let parent_dir = tr.root.join("pgl_dir");
        fs::create_dir_all(&parent_dir).unwrap();
        fs::set_permissions(&parent_dir, fs::Permissions::from_mode(0o755)).unwrap();
        let sock = parent_dir.join("0123456789abcdef.sock");
        ensure_socket_parent(&sock, Some(uid)).unwrap();
        let mode = fs::symlink_metadata(&parent_dir).unwrap().mode() & 0o777;
        assert_eq!(mode, 0o700);

        // New directory creation sets 0o700.
        let fresh_parent = tr.root.join("fresh_pgl_dir");
        let fresh_sock = fresh_parent.join("0123456789abcdef.sock");
        ensure_socket_parent(&fresh_sock, Some(uid)).unwrap();
        let fresh_mode = fs::symlink_metadata(&fresh_parent).unwrap().mode() & 0o777;
        assert_eq!(fresh_mode, 0o700);

        // Symlink parent must be rejected.
        let sym_parent = tr.root.join("sym_pgl_dir");
        symlink(&parent_dir, &sym_parent).unwrap();
        let sym_sock = sym_parent.join("0123456789abcdef.sock");
        assert!(ensure_socket_parent(&sym_sock, Some(uid)).is_err());

        // Foreign UID must be rejected.
        assert!(ensure_socket_parent(&sock, Some(uid.wrapping_add(1))).is_err());

        // Regular file parent must be rejected.
        let file_parent = tr.root.join("file_pgl_dir");
        fs::write(&file_parent, b"not a dir").unwrap();
        let file_sock = file_parent.join("0123456789abcdef.sock");
        assert!(ensure_socket_parent(&file_sock, Some(uid)).is_err());
    }

    #[test]
    fn part_cache_hits_when_unchanged_and_invalidates_on_replace() {
        let tr = TestRoot::new("part_cache");
        let cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>> = Arc::new(Mutex::new(HashMap::new()));
        let tdir = tr.root.join("1");
        let part_dir = tdir.join("0");

        // 1. Cache hit returns exact same Arc<PartReader>.
        write_i32_part(&part_dir, &[10, 20, 30]);
        let r1 = get_or_open_part(&cache, part_dir.clone()).unwrap();
        let r2 = get_or_open_part(&cache, part_dir.clone()).unwrap();
        assert!(Arc::ptr_eq(&r1, &r2));
        assert_eq!(read_part_ids(r1.clone()), vec![10, 20, 30]);

        // 2. Replacement with different row count / size invalidates cache.
        fs::remove_dir_all(&part_dir).unwrap();
        write_i32_part(&part_dir, &[100, 200, 300, 400]);
        let r3 = get_or_open_part(&cache, part_dir.clone()).unwrap();
        assert!(!Arc::ptr_eq(&r1, &r3));
        assert_eq!(r3.meta().row_count, 4);
        assert_eq!(read_part_ids(r3.clone()), vec![100, 200, 300, 400]);

        // 3. Replacement with identical row count / part.meta size invalidates cache.
        fs::remove_dir_all(&part_dir).unwrap();
        write_i32_part(&part_dir, &[111, 222, 333, 444]);
        let r4 = get_or_open_part(&cache, part_dir.clone()).unwrap();
        assert!(!Arc::ptr_eq(&r3, &r4));
        assert_eq!(read_part_ids(r4.clone()), vec![111, 222, 333, 444]);

        // 4. Savepoint stash/restore restores original part contents.
        let stash = tr.root.join("_tmp_stash_1");
        fs::rename(&tdir, &stash).unwrap();
        write_i32_part(&part_dir, &[901, 902]);
        let r_sp = get_or_open_part(&cache, part_dir.clone()).unwrap();
        assert_eq!(read_part_ids(r_sp), vec![901, 902]);
        fs::remove_dir_all(&tdir).unwrap();
        fs::rename(&stash, &tdir).unwrap();
        let r_restored = get_or_open_part(&cache, part_dir.clone()).unwrap();
        assert_eq!(read_part_ids(r_restored), vec![111, 222, 333, 444]);

        // 5. Missing part.meta evicts entry and returns Err.
        fs::remove_file(part_dir.join("part.meta")).unwrap();
        assert!(get_or_open_part(&cache, part_dir.clone()).is_err());
        assert!(!cache.lock().unwrap().contains_key(&part_dir));

        // 6. Concurrent readers observe fresh data without panics.
        fs::remove_dir_all(&part_dir).unwrap();
        write_i32_part(&part_dir, &[7, 8, 9]);
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let c = cache.clone();
                let p = part_dir.clone();
                std::thread::spawn(move || {
                    let r = get_or_open_part(&c, p).unwrap();
                    read_part_ids(r)
                })
            })
            .collect();
        for h in handles {
            assert_eq!(h.join().unwrap(), vec![7, 8, 9]);
        }
    }
}
