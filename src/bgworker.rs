//! Persistent PostgreSQL background worker holding warm Format v2 metadata
//! (`part.meta`, `primary.idx`, `.mrk`, `.mm`, `.dict`) across fresh `psql` connections.
//!
//! Strictly untuned-compliant: caches ONLY immutable file metadata/indexes (never query
//! results or filter bitmasks). Gracefully falls back to in-process execution when
//! `pg_lamina` is not in `shared_preload_libraries`.

use std::{
    cell::RefCell,
    collections::HashMap,
    fs,
    io::{self, ErrorKind, Read, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        io::AsRawFd,
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    ptr,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering as AtomOrd, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use pgrx::{bgworkers::*, pg_sys, prelude::*};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    dialect::SqlDialect,
    exec_v2,
    format_v2::{block_cache, raw::FileStamp, reader::PartReader},
    native_store,
    provider_v2::V2TableDesc,
};

const MAX_CACHED_PARTS: usize = 256;
const MAX_DIRECT_SOCKET_BYTES: usize = 96;
/// Largest request frame the worker accepts.
const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Largest response frame a backend accepts.
const MAX_RESPONSE_BYTES: usize = 512 << 20;
/// Read timeout of an idle client connection: how often its worker thread checks for
/// shutdown between requests.
const CLIENT_IDLE_POLL: Duration = Duration::from_millis(250);
/// A client connection with no request for this long is closed by the worker (the
/// backend reconnects transparently on its next query).
const CLIENT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Read timeout of a backend waiting for a response: how often it checks for query
/// cancellation.
const BACKEND_READ_POLL: Duration = Duration::from_millis(250);
/// Most client connections the worker serves at once; further connections are closed
/// and their backends execute in-process.
const MAX_IPC_CLIENTS: usize = 64;

/// Set when the worker's main loop exits, so client connection threads stop.
static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);
/// Client connection threads currently running.
static ACTIVE_CLIENTS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// This backend's connection to the worker, kept across queries. It is taken out for
    /// the duration of a request, so a request that does not complete never leaves a
    /// half-read connection behind.
    static BG_STREAM: RefCell<Option<(PathBuf, UnixStream)>> = const { RefCell::new(None) };
}

/// Fill `buf`, retrying reads that time out until `stop()` holds. `Ok(false)` on a clean
/// end of stream before the first byte when `eof_ok`.
fn read_full(
    r: &mut impl Read,
    buf: &mut [u8],
    eof_ok: bool,
    stop: &dyn Fn() -> bool,
) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        match r.read(&mut buf[filled..]) {
            Ok(0) if filled == 0 && eof_ok => return Ok(false),
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) => filled += n,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::Interrupted | ErrorKind::WouldBlock | ErrorKind::TimedOut
                ) =>
            {
                if stop() {
                    return Err(e);
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

/// Read one `len: u32 LE` + payload frame of at most `max` bytes. `Ok(None)` when the
/// peer closed the connection cleanly between frames.
fn read_frame(
    r: &mut impl Read,
    max: usize,
    stop: &dyn Fn() -> bool,
) -> io::Result<Option<Vec<u8>>> {
    let mut len = [0u8; 4];
    if !read_full(r, &mut len, true, stop)? {
        return Ok(None);
    }
    let len = u32::from_le_bytes(len) as usize;
    if len > max {
        return Err(io::Error::new(ErrorKind::InvalidData, "frame too large"));
    }
    let mut buf = vec![0u8; len];
    read_full(r, &mut buf, false, stop)?;
    Ok(Some(buf))
}

fn write_frame(w: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "frame too large"))?;
    w.write_all(&len.to_le_bytes())?;
    w.write_all(payload)?;
    w.flush()
}

/// A failed [`round_trip`].
#[derive(Debug)]
struct RoundTripError {
    /// The underlying failure (for `Debug` output and tests).
    #[cfg_attr(not(test), allow(dead_code))]
    err: io::Error,
    /// Whether any byte of the response arrived before the failure.
    started: bool,
}

/// One request / response exchange on `stream`; reads retry on timeouts until `stop()`.
fn round_trip(
    stream: &mut UnixStream,
    payload: &[u8],
    stop: &dyn Fn() -> bool,
) -> Result<Vec<u8>, RoundTripError> {
    let before = |err| RoundTripError {
        err,
        started: false,
    };
    let after = |err| RoundTripError { err, started: true };
    write_frame(stream, payload).map_err(before)?;
    // The first length byte on its own: it marks whether the response has started.
    let mut len = [0u8; 4];
    match read_full(stream, &mut len[..1], true, stop) {
        Ok(true) => {}
        Ok(false) => return Err(before(ErrorKind::UnexpectedEof.into())),
        Err(e) => return Err(before(e)),
    }
    read_full(stream, &mut len[1..], false, stop).map_err(after)?;
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX_RESPONSE_BYTES {
        return Err(after(io::Error::new(
            ErrorKind::InvalidData,
            "response frame too large",
        )));
    }
    let mut buf = vec![0u8; len];
    read_full(stream, &mut buf, false, stop).map_err(after)?;
    Ok(buf)
}

/// Why [`call_worker`] returned no response.
#[derive(Debug, PartialEq, Eq)]
enum CallError {
    /// The worker cannot be reached or did not answer: execute in-process.
    Unreachable,
    /// The query was cancelled (or the backend told to exit) while waiting.
    Cancelled,
}

fn connect_worker(sock: &Path) -> Result<UnixStream, CallError> {
    let s = UnixStream::connect(sock).map_err(|_| CallError::Unreachable)?;
    let _ = s.set_read_timeout(Some(BACKEND_READ_POLL));
    Ok(s)
}

/// Send `payload` to the worker at `sock` over this thread's persistent connection and
/// return the response. Waiting stops with [`CallError::Cancelled`] once `cancel()`
/// holds. A reused connection that fails before any response byte arrives (the worker
/// restarted, or closed it as idle) reconnects and retries once: requests are read-only
/// queries, so re-sending one the worker never answered cannot duplicate any effect. A
/// failure after the response started is never retried.
fn call_worker(
    sock: &Path,
    payload: &[u8],
    cancel: &dyn Fn() -> bool,
) -> Result<Vec<u8>, CallError> {
    BG_STREAM.with(|slot| {
        let cached = slot
            .borrow_mut()
            .take()
            .and_then(|(path, s)| (path == sock).then_some(s));
        let reused = cached.is_some();
        let mut stream = match cached {
            Some(s) => s,
            None => connect_worker(sock)?,
        };
        let failed = |_| {
            if cancel() {
                CallError::Cancelled
            } else {
                CallError::Unreachable
            }
        };
        let resp = match round_trip(&mut stream, payload, cancel) {
            Ok(resp) => resp,
            Err(_) if cancel() => return Err(CallError::Cancelled),
            Err(e) if reused && !e.started => {
                stream = connect_worker(sock)?;
                round_trip(&mut stream, payload, cancel).map_err(failed)?
            }
            Err(e) => return Err(failed(e)),
        };
        *slot.borrow_mut() = Some((sock.to_path_buf(), stream));
        Ok(resp)
    })
}

/// Whether PostgreSQL asked this backend to cancel its query or to exit.
fn backend_interrupt_pending() -> bool {
    #[cfg(not(test))]
    {
        // SAFETY: plain reads of `sig_atomic_t` flags that signal handlers set; volatile
        // so every poll sees the current value.
        unsafe {
            std::ptr::read_volatile(&raw const pg_sys::QueryCancelPending) != 0
                || std::ptr::read_volatile(&raw const pg_sys::ProcDiePending) != 0
        }
    }
    #[cfg(test)]
    false
}

static IS_NATIVE_ENGINE_BGWORKER: AtomicBool = AtomicBool::new(false);

pub(crate) fn is_native_engine_process() -> bool {
    IS_NATIVE_ENGINE_BGWORKER.load(Ordering::Relaxed)
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct WorkerTableInput {
    pub(crate) table_name: String,
    pub(crate) part_dirs: Vec<String>,
    #[serde(default)]
    pub(crate) table_id: i64,
    #[serde(default)]
    pub(crate) pruned_parts: usize,
    #[serde(default)]
    pub(crate) pruned_granules: usize,
    #[serde(default)]
    pub(crate) pg_oids: Vec<u32>,
}

fn default_generic_max_memory_mb() -> usize {
    256
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum WorkerRequest {
    Evict {
        evict_prefixes: Vec<String>,
    },
    Query {
        sql: String,
        #[serde(default)]
        table_name: String,
        #[serde(default)]
        part_dirs: Vec<String>,
        #[serde(default)]
        tables: Vec<WorkerTableInput>,
        workers: usize,
        #[serde(default)]
        dialect: SqlDialect,
        #[serde(default = "default_generic_max_memory_mb")]
        generic_max_memory_mb: usize,
        #[serde(default)]
        explain_only: bool,
    },
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireExecStats {
    pub(crate) execution_path: exec_v2::ExecPath,
    pub(crate) mode: String,
    pub(crate) parts_total: usize,
    pub(crate) parts_pruned: usize,
    pub(crate) granules_total: usize,
    pub(crate) granules_scanned: usize,
    pub(crate) granules_pruned: usize,
    pub(crate) rows_scanned: u64,
    pub(crate) peak_memory_bytes: usize,
}

fn mode_to_static(mode: &str) -> &'static str {
    match mode {
        "metadata_only" => "metadata_only",
        "dict_fast_count" => "dict_fast_count",
        "dict_distinct" => "dict_distinct",
        "ungrouped_agg" => "ungrouped_agg",
        "dict_header_topk" => "dict_header_topk",
        "group_by" => "group_by",
        "scan_limit_zero" => "scan_limit_zero",
        "dict_eq_lookup" => "dict_eq_lookup",
        "dict_order_by" => "dict_order_by",
        "scan_select" => "scan_select",
        "generic" => "generic",
        "fast_path" => "fast_path",
        _ => "unknown",
    }
}

impl From<exec_v2::ExecStats> for WireExecStats {
    fn from(s: exec_v2::ExecStats) -> Self {
        Self {
            execution_path: s.execution_path,
            mode: s.mode.to_string(),
            parts_total: s.parts_total,
            parts_pruned: s.parts_pruned,
            granules_total: s.granules_total,
            granules_scanned: s.granules_scanned,
            granules_pruned: s.granules_pruned,
            rows_scanned: s.rows_scanned,
            peak_memory_bytes: s.peak_memory_bytes,
        }
    }
}

impl From<WireExecStats> for exec_v2::ExecStats {
    fn from(w: WireExecStats) -> Self {
        let granules_scanned = w.granules_scanned.min(w.granules_total);
        Self {
            execution_path: w.execution_path,
            mode: mode_to_static(&w.mode),
            parts_total: w.parts_total,
            parts_pruned: w.parts_pruned.min(w.parts_total),
            granules_total: w.granules_total,
            granules_scanned,
            granules_pruned: w.granules_total.saturating_sub(granules_scanned),
            rows_scanned: w.rows_scanned,
            peak_memory_bytes: w.peak_memory_bytes,
            projection_used: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
enum WorkerResponse {
    Ok(Vec<Value>),
    OkWithStats {
        rows: Vec<Value>,
        stats: WireExecStats,
    },
    Explain(WireExecStats),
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
    dialect: SqlDialect,
) -> Result<Option<Vec<Value>>, String> {
    if part_dirs.is_empty() {
        return Ok(None);
    }
    try_dispatch_native_multi_paths(
        sql,
        vec![WorkerTableInput {
            table_name: table_name.to_string(),
            part_dirs,
            table_id: 0,
            ..Default::default()
        }],
        workers,
        dialect,
    )
}

/// Dispatch a multi-table query directly to the persistent background worker using resolved
/// part directory paths for each referenced table. Returns `Ok(None)` if any table is empty,
/// the worker is unavailable, or the worker returns `Fallback`.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn try_dispatch_native_multi_paths(
    sql: &str,
    tables: Vec<WorkerTableInput>,
    workers: usize,
    dialect: SqlDialect,
) -> Result<Option<Vec<Value>>, String> {
    try_dispatch_native_multi_paths_with_stats(sql, tables, workers, dialect, 256)
        .map(|opt| opt.map(|(rows, _)| rows))
}

pub(crate) fn try_dispatch_native_multi_paths_with_stats(
    sql: &str,
    tables: Vec<WorkerTableInput>,
    workers: usize,
    dialect: SqlDialect,
    generic_max_memory_mb: usize,
) -> Result<Option<(Vec<Value>, exec_v2::ExecStats)>, String> {
    if tables.is_empty() || tables.iter().any(|t| t.part_dirs.is_empty()) {
        return Ok(None);
    }
    let Ok(sock) = socket_path() else {
        return Ok(None);
    };
    let req = WorkerRequest::Query {
        sql: sql.to_string(),
        table_name: String::new(),
        part_dirs: Vec::new(),
        tables,
        workers,
        dialect,
        generic_max_memory_mb,
        explain_only: false,
    };
    let Ok(payload) = serde_json::to_vec(&req) else {
        return Ok(None);
    };
    let resp_buf = match call_worker(&sock, &payload, &backend_interrupt_pending) {
        Ok(buf) => buf,
        Err(CallError::Unreachable) => return Ok(None),
        Err(CallError::Cancelled) => {
            // Raise PostgreSQL's own cancel / terminate error; never fall back to running
            // the cancelled query in-process.
            #[cfg(not(test))]
            pgrx::check_for_interrupts();
            return Err("canceling statement due to user request".into());
        }
    };
    let Ok(resp) = serde_json::from_slice::<WorkerResponse>(&resp_buf) else {
        return Ok(None);
    };
    match resp {
        WorkerResponse::Ok(rows) => Ok(Some((rows, exec_v2::ExecStats::default()))),
        WorkerResponse::OkWithStats { rows, stats } => Ok(Some((rows, stats.into()))),
        WorkerResponse::Explain(_) => Ok(None),
        WorkerResponse::Fallback => Ok(None),
        WorkerResponse::Err(e) => Err(e),
    }
}

pub(crate) fn try_dispatch_explain_multi_paths(
    sql: &str,
    tables: Vec<WorkerTableInput>,
    dialect: SqlDialect,
) -> Result<Option<exec_v2::ExecStats>, String> {
    if tables.is_empty() || tables.iter().any(|t| t.part_dirs.is_empty()) {
        return Ok(None);
    }
    let Ok(sock) = socket_path() else {
        return Ok(None);
    };
    let req = WorkerRequest::Query {
        sql: sql.to_string(),
        table_name: String::new(),
        part_dirs: Vec::new(),
        tables,
        workers: 1,
        dialect,
        generic_max_memory_mb: 256,
        explain_only: true,
    };
    let Ok(payload) = serde_json::to_vec(&req) else {
        return Ok(None);
    };
    let resp_buf = match call_worker(&sock, &payload, &backend_interrupt_pending) {
        Ok(buf) => buf,
        Err(CallError::Unreachable) => return Ok(None),
        Err(CallError::Cancelled) => {
            #[cfg(not(test))]
            pgrx::check_for_interrupts();
            return Err("canceling statement due to user request".into());
        }
    };
    let Ok(resp) = serde_json::from_slice::<WorkerResponse>(&resp_buf) else {
        return Ok(None);
    };
    match resp {
        WorkerResponse::Explain(stats) => Ok(Some(stats.into())),
        WorkerResponse::Fallback => Ok(None),
        WorkerResponse::Err(e) => Err(e),
        WorkerResponse::Ok(_) | WorkerResponse::OkWithStats { .. } => Ok(None),
    }
}

/// Synchronously ask the persistent native engine background worker (if running) to evict
/// any cached `PartReader` and `.bin` file descriptors matching `prefixes`.
/// Best-effort: silently returns if the worker socket is unavailable.
pub(crate) fn try_evict_prefixes(prefixes: &[PathBuf]) {
    if prefixes.is_empty() || !is_available() {
        return;
    }
    let Ok(sock) = socket_path() else {
        return;
    };
    let Ok(mut stream) = UnixStream::connect(&sock) else {
        return;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(250)));
    let req = WorkerRequest::Evict {
        evict_prefixes: prefixes
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect(),
    };
    let Ok(payload) = serde_json::to_vec(&req) else {
        return;
    };
    let len_bytes = (payload.len() as u32).to_le_bytes();
    if stream.write_all(&len_bytes).is_err() || stream.write_all(&payload).is_err() {
        return;
    }
    let mut resp_len_buf = [0u8; 4];
    if stream.read_exact(&mut resp_len_buf).is_err() {
        return;
    }
    let resp_len = u32::from_le_bytes(resp_len_buf) as usize;
    if resp_len > 1024 * 1024 {
        return;
    }
    let mut resp_buf = vec![0u8; resp_len];
    let _ = stream.read_exact(&mut resp_buf);
}

/// Try executing `sql` against a single v2 table via the persistent background worker.
/// Falls back cleanly to in-process `exec_v2::try_execute_native` if the worker socket
/// is unavailable (e.g., `shared_preload_libraries` not configured).
pub(crate) fn try_dispatch_native(
    sql: &str,
    desc: &V2TableDesc,
    workers: usize,
    dialect: SqlDialect,
) -> Result<Option<Vec<Value>>, String> {
    if desc.parts.is_empty() {
        return exec_v2::try_execute_native(sql, desc, workers, dialect);
    }

    let part_dirs: Vec<String> = desc
        .parts
        .iter()
        .map(|p| p.dir().to_string_lossy().into_owned())
        .collect();
    if let Some(rows) = try_dispatch_native_paths(sql, &desc.name, part_dirs, workers, dialect)? {
        return Ok(Some(rows));
    }

    // Fallback: execute natively in-process (only if worker was unreachable; if worker
    // returned Fallback, in-process exec_v2 will also return None quickly).
    exec_v2::try_execute_native(sql, desc, workers, dialect)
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
                let mut g = cache.lock().unwrap_or_else(|e| e.into_inner());
                g.remove(&path);
                return Err(crate::format_v2::reader::format_part_meta_open_error(
                    &path, &e,
                ));
            }
        };
        let disk_stamp = FileStamp::from_meta(&disk_meta);

        {
            let mut g = cache.lock().unwrap_or_else(|e| e.into_inner());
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

        let mut g = cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = g.get(&path) {
            if existing.stamp == opened_stamp {
                return Ok(existing.reader.clone());
            }
            drop(g);
            if let Ok(fresh_meta) = fs::metadata(&meta_path) {
                let fresh_stamp = FileStamp::from_meta(&fresh_meta);
                let mut g = cache.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(cur) = g.get(&path) {
                    if cur.stamp == fresh_stamp {
                        return Ok(cur.reader.clone());
                    }
                }
                if opened_stamp == fresh_stamp {
                    if g.len() >= MAX_CACHED_PARTS && !g.contains_key(&path) {
                        g.retain(|p, _| p.join("part.meta").exists());
                        if g.len() >= MAX_CACHED_PARTS {
                            g.clear();
                        }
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

        if g.len() >= MAX_CACHED_PARTS && !g.contains_key(&path) {
            g.retain(|p, _| p.join("part.meta").exists());
            if g.len() >= MAX_CACHED_PARTS {
                g.clear();
            }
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

fn evict_part_cache_for_prefixes(
    cache: &Mutex<HashMap<PathBuf, CachedPart>>,
    prefixes: &[PathBuf],
) {
    let mut g = cache.lock().unwrap();
    g.retain(|p, _| {
        let hit = prefixes
            .iter()
            .any(|pref| p == pref || p.starts_with(pref as &Path));
        !hit && p.join("part.meta").exists()
    });
}

fn prune_missing_parts(cache: &Mutex<HashMap<PathBuf, CachedPart>>) {
    let mut g = cache.lock().unwrap();
    g.retain(|p, _| p.join("part.meta").exists());
}

/// Serve framed requests on one connection until the client closes it, an I/O error,
/// worker shutdown, or `idle_timeout` without a request.
fn serve_connection(
    mut stream: UnixStream,
    idle_timeout: Duration,
    mut handle: impl FnMut(&[u8]) -> Vec<u8>,
) {
    let _ = stream.set_read_timeout(Some(CLIENT_IDLE_POLL.min(idle_timeout)));
    let last = std::cell::Cell::new(Instant::now());
    let stop = || SHUTTING_DOWN.load(AtomOrd::Relaxed) || last.get().elapsed() >= idle_timeout;
    while let Ok(Some(req)) = read_frame(&mut stream, MAX_REQUEST_BYTES, &stop) {
        if write_frame(&mut stream, &handle(&req)).is_err() {
            return;
        }
        last.set(Instant::now());
    }
}

/// A running client connection thread, counted in [`ACTIVE_CLIENTS`] until dropped.
struct ClientSlot;

impl ClientSlot {
    /// A slot, or `None` when `max` connections are already being served.
    fn acquire(max: usize) -> Option<Self> {
        if ACTIVE_CLIENTS.fetch_add(1, AtomOrd::AcqRel) >= max {
            ACTIVE_CLIENTS.fetch_sub(1, AtomOrd::AcqRel);
            return None;
        }
        Some(Self)
    }
}

impl Drop for ClientSlot {
    fn drop(&mut self) {
        ACTIVE_CLIENTS.fetch_sub(1, AtomOrd::AcqRel);
    }
}

/// Serve `stream` on its own named thread. Past [`MAX_IPC_CLIENTS`] connections, or when
/// no thread can be spawned, the connection is closed (its backend executes in-process);
/// the worker's main loop never panics here.
fn spawn_client(stream: UnixStream, part_cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>>) {
    let Some(slot) = ClientSlot::acquire(MAX_IPC_CLIENTS) else {
        return;
    };
    // On a spawn error the closure, with its slot and stream, is dropped: the count is
    // released and the connection closed.
    let _ = std::thread::Builder::new()
        .name("lamina-ipc".into())
        .spawn(move || {
            let _slot = slot;
            handle_client(stream, part_cache);
        });
}

/// `f()`, with a panic turned into an error response instead of killing the thread.
fn catch_panic(f: impl FnOnce() -> WorkerResponse) -> WorkerResponse {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|p| {
        let msg = p
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".into());
        WorkerResponse::Err(format!("native engine panicked: {msg}"))
    })
}

fn handle_client(stream: UnixStream, part_cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>>) {
    serve_connection(stream, CLIENT_IDLE_TIMEOUT, |req| {
        let resp = catch_panic(|| execute_request(req, &part_cache));
        serde_json::to_vec(&resp).unwrap_or_else(|e| {
            serde_json::to_vec(&WorkerResponse::Err(format!("encode worker response: {e}")))
                .unwrap_or_default()
        })
    });
}

fn execute_request(
    buf: &[u8],
    part_cache: &Arc<Mutex<HashMap<PathBuf, CachedPart>>>,
) -> WorkerResponse {
    match serde_json::from_slice::<WorkerRequest>(buf) {
        Err(e) => WorkerResponse::Err(format!("decode worker request: {e}")),
        Ok(WorkerRequest::Evict { evict_prefixes }) => {
            let prefix_paths: Vec<PathBuf> =
                evict_prefixes.into_iter().map(PathBuf::from).collect();
            evict_part_cache_for_prefixes(&part_cache, &prefix_paths);
            crate::format_v2::raw::evict_cached_bin_files_for_prefixes(&prefix_paths);
            WorkerResponse::Ok(Vec::new())
        }
        Ok(WorkerRequest::Query {
            sql,
            table_name,
            part_dirs,
            tables,
            workers,
            dialect,
            generic_max_memory_mb,
            explain_only,
        }) => {
            let table_inputs = if !tables.is_empty() {
                tables
            } else if !table_name.is_empty() || !part_dirs.is_empty() {
                vec![WorkerTableInput {
                    table_name,
                    part_dirs,
                    table_id: 0,
                    ..Default::default()
                }]
            } else {
                Vec::new()
            };

            if table_inputs.iter().any(|t| t.part_dirs.is_empty()) {
                return WorkerResponse::Fallback;
            }

            let mut catalog = exec_v2::CatalogMap::with_capacity(table_inputs.len());
            for input in table_inputs {
                let parts_res: Result<Vec<Arc<PartReader>>, String> = input
                    .part_dirs
                    .into_iter()
                    .map(|p| get_or_open_part(part_cache, PathBuf::from(p)))
                    .collect();
                let parts = match parts_res {
                    Ok(p) => p,
                    Err(e) => return WorkerResponse::Err(e),
                };
                let Some(first) = parts.first() else {
                    return WorkerResponse::Fallback;
                };
                let desc = V2TableDesc {
                    table_id: input.table_id,
                    name: input.table_name.clone(),
                    schema: first.arrow_schema(),
                    sort_keys: first.meta().sort_keys.clone(),
                    row_count: parts.iter().map(|p| p.meta().row_count).sum(),
                    parts,
                    pg_oids: input.pg_oids,
                    pruned_parts: input.pruned_parts,
                    pruned_granules: input.pruned_granules,
                };
                catalog.insert(input.table_name.to_ascii_lowercase(), Arc::new(desc));
            }

            if explain_only {
                match exec_v2::plan_explain_multi(&sql, &catalog, dialect) {
                    Ok(stats) => WorkerResponse::Explain(stats.into()),
                    Err(e) => WorkerResponse::Err(e),
                }
            } else {
                match exec_v2::try_execute_native_multi_with_stats(
                    &sql,
                    &catalog,
                    workers,
                    dialect,
                    generic_max_memory_mb,
                ) {
                    Ok(Some((rows, stats))) => WorkerResponse::OkWithStats {
                        rows,
                        stats: stats.into(),
                    },
                    Ok(None) => WorkerResponse::Fallback,
                    Err(e) => WorkerResponse::Err(e),
                }
            }
        }
    }
}

static ACTIVE_SOCKET_PATH: Mutex<Option<PathBuf>> = Mutex::new(None);

/// `true` in the background worker process while it serves queries (a long-lived process
/// that amortizes retained scratch memory over many queries).
pub(crate) fn is_serving() -> bool {
    ACTIVE_SOCKET_PATH.lock().is_ok_and(|g| g.is_some())
}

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

#[inline]
unsafe fn process_sighup_if_pending() {
    let got_sighup = BackgroundWorker::sighup_received();
    let reload_pending = (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0;
    if got_sighup || reload_pending {
        (&raw mut pg_sys::ConfigReloadPending).write_volatile(0);
        pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
    }
}

/// Raise the soft `RLIMIT_NOFILE` toward the hard limit, capped at 65,536. Cached
/// `PartReader`s keep one fd per touched column file (`col_<n>.bin` / `.lbin`) per part,
/// which can exceed the common 1024 soft default on wide tables with many parts. The cap
/// keeps `RLIM_INFINITY` / 1B systemd hard limits from making fd-sized tables huge.
fn raise_open_file_limit() {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    const MAX_NOFILE: libc::rlim_t = 65_536;
    // SAFETY: `lim` is a valid, writable `rlimit` for the duration of both calls.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) != 0 {
            return;
        }
        let target = lim.rlim_max.min(MAX_NOFILE);
        if lim.rlim_cur < target {
            lim.rlim_cur = target;
            if libc::setrlimit(libc::RLIMIT_NOFILE, &lim) != 0 {
                pgrx::warning!("pg_lamina: could not raise RLIMIT_NOFILE");
            }
        }
    }
}

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_lamina_bgworker_main(_arg: pg_sys::Datum) {
    IS_NATIVE_ENGINE_BGWORKER.store(true, Ordering::Relaxed);
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM | SignalWakeFlags::SIGHUP);
    BackgroundWorker::connect_worker_to_spi(None, None);
    exec_v2::pool::warm_up();
    raise_open_file_limit();
    let cache_budget = crate::block_cache_budget_bytes();
    block_cache::init_global(usize::try_from(cache_budget).unwrap_or(usize::MAX));
    pgrx::log!(
        "pg_lamina native engine: block cache {} MiB",
        cache_budget / (1024 * 1024)
    );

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
            process_sighup_if_pending();
        }
        if BackgroundWorker::sigterm_received() {
            break;
        }

        let mut accept_err_backoff = false;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    spawn_client(stream, part_cache.clone());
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
            process_sighup_if_pending();
        }

        let has_cached =
            !part_cache.lock().unwrap().is_empty() || crate::format_v2::raw::bin_cache_len() > 0;
        let timeout_ms: std::ffi::c_long = if accept_err_backoff {
            10
        } else if has_cached {
            2000
        } else {
            -1
        };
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
        if n == 0 {
            prune_missing_parts(&part_cache);
            crate::format_v2::raw::prune_unlinked_bin_files();
        }
    }

    SHUTTING_DOWN.store(true, AtomOrd::Relaxed);
    if let Some(cache) = block_cache::global() {
        let s = cache.stats();
        pgrx::log!(
            "pg_lamina native engine: block cache hits={} misses={} inserts={} evictions={} entries={} bytes={}",
            s.hits,
            s.misses,
            s.inserts,
            s.evictions,
            s.entries,
            s.bytes
        );
    }
    drop(wes);
    drop(_sock_guard);
    drop(listener);
}

struct CatalogScanGuard {
    rel: pg_sys::Relation,
    scan: pg_sys::TableScanDesc,
}

impl Drop for CatalogScanGuard {
    fn drop(&mut self) {
        unsafe {
            if !self.scan.is_null() {
                pg_sys::table_endscan(self.scan);
            }
            if !self.rel.is_null() {
                pg_sys::table_close(self.rel, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
            }
        }
    }
}

/// Inspect `pg_database` without requiring a database connection (`MyDatabaseId == InvalidOid`).
/// Returns `db_oid -> datallowconn`.
fn inspect_cluster_databases() -> HashMap<u32, bool> {
    let mut dbs = HashMap::new();
    let rel = unsafe {
        pg_sys::table_open(
            pg_sys::DatabaseRelationId,
            pg_sys::AccessShareLock as pg_sys::LOCKMODE,
        )
    };
    if rel.is_null() {
        return dbs;
    }
    let scan = unsafe { pg_sys::table_beginscan_catalog(rel, 0, ptr::null_mut()) };
    let _guard = CatalogScanGuard { rel, scan };
    if scan.is_null() {
        return dbs;
    }
    loop {
        let tup =
            unsafe { pg_sys::heap_getnext(scan, pg_sys::ScanDirection::ForwardScanDirection) };
        if tup.is_null() {
            break;
        }
        unsafe {
            let hdr = (*tup).t_data;
            let form = (hdr as *const u8).add((*hdr).t_hoff as usize)
                as *const pg_sys::FormData_pg_database;
            dbs.insert((*form).oid.to_u32(), (*form).datallowconn);
        }
    }
    dbs
}

struct DatabaseSharedSessionLockGuard {
    db_oid: u32,
    lockmode: pg_sys::LOCKMODE,
}

impl DatabaseSharedSessionLockGuard {
    fn try_acquire(db_oid: u32) -> Option<Self> {
        Self::try_acquire_mode(db_oid, pg_sys::AccessShareLock as pg_sys::LOCKMODE)
    }

    fn try_acquire_mode(db_oid: u32, lockmode: pg_sys::LOCKMODE) -> Option<Self> {
        if db_oid == 0 || unsafe { pg_sys::MyProc.is_null() } {
            return None;
        }
        let tag = pg_sys::LOCKTAG {
            locktag_field1: 0,
            locktag_field2: pg_sys::DatabaseRelationId.to_u32(),
            locktag_field3: db_oid,
            locktag_field4: 0,
            locktag_type: pg_sys::LockTagType::LOCKTAG_OBJECT as u8,
            locktag_lockmethodid: pg_sys::DEFAULT_LOCKMETHOD as u8,
        };
        #[cfg(feature = "pg17")]
        let res = unsafe {
            pg_sys::LockAcquireExtended(&tag, lockmode, true, true, false, ptr::null_mut())
        };
        #[cfg(not(feature = "pg17"))]
        let res = unsafe {
            pg_sys::LockAcquireExtended(&tag, lockmode, true, true, false, ptr::null_mut(), false)
        };
        if matches!(
            res,
            pg_sys::LockAcquireResult::LOCKACQUIRE_OK
                | pg_sys::LockAcquireResult::LOCKACQUIRE_ALREADY_HELD
        ) {
            Some(Self { db_oid, lockmode })
        } else {
            None
        }
    }
}

impl Drop for DatabaseSharedSessionLockGuard {
    fn drop(&mut self) {
        if !unsafe { pg_sys::MyProc.is_null() } {
            unsafe {
                pg_sys::UnlockSharedObjectForSession(
                    pg_sys::DatabaseRelationId,
                    pg_sys::Oid::from(self.db_oid),
                    0,
                    self.lockmode,
                );
            }
        }
    }
}

fn has_numeric_table_dir(db_dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(db_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        if entry.path().is_dir()
            && entry
                .file_name()
                .to_str()
                .is_some_and(|s| s.parse::<i64>().is_ok())
        {
            return true;
        }
    }
    false
}

fn cleanup_dropped_db_dirs(live_dbs: &HashMap<u32, bool>) {
    let Ok(pgdata) = native_store::pg_data_dir() else {
        return;
    };
    let root = pgdata.join("pg_lamina");
    let mut evicted = Vec::new();
    if let Ok(entries) = fs::read_dir(&root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(db_oid) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<u32>().ok())
            else {
                continue;
            };
            if !live_dbs.contains_key(&db_oid) {
                let _ = fs::remove_dir_all(&path);
                evicted.push(path);
            }
        }
    }
    if let Ok(dirty_dir) = native_store::dirty_dir() {
        native_store::cleanup_dropped_dirty_dir_in(&dirty_dir, live_dbs);
    }
    if let Ok(detach_dir) = native_store::detach_dir() {
        if let Ok(entries) = fs::read_dir(&detach_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if let Some(db_oid) = entry
                    .file_name()
                    .to_str()
                    .and_then(|s| s.split('_').next())
                    .and_then(|s| s.parse::<u32>().ok())
                {
                    if !live_dbs.contains_key(&db_oid) {
                        let _ = fs::remove_file(&path);
                    }
                }
            }
        }
    }
    if !evicted.is_empty() {
        try_evict_prefixes(&evicted);
    }
}

fn run_startup_crash_recovery() {
    let pg_start = native_store::pg_start_system_time();
    let Ok(pgdata) = native_store::pg_data_dir() else {
        return;
    };
    let root = pgdata.join("pg_lamina");
    let Ok(entries) = fs::read_dir(&root) else {
        return;
    };
    let mut db_oids: Vec<u32> = entries
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            if !path.is_dir() {
                return None;
            }
            entry
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<u32>().ok())
        })
        .collect();
    db_oids.sort_unstable();

    let mut guards: HashMap<u32, DatabaseSharedSessionLockGuard> = HashMap::new();
    for &db_oid in &db_oids {
        if let Some(guard) = DatabaseSharedSessionLockGuard::try_acquire(db_oid) {
            guards.insert(db_oid, guard);
        }
    }

    let live_dbs = BackgroundWorker::transaction(inspect_cluster_databases);
    guards.retain(|db_oid, _| live_dbs.get(db_oid).copied().unwrap_or(false));
    cleanup_dropped_db_dirs(&live_dbs);
    if let Ok(dirty_dir) = native_store::dirty_dir() {
        native_store::sweep_stale_inflight_markers_in(&dirty_dir);
    }

    for db_oid in db_oids {
        if BackgroundWorker::sigterm_received() {
            break;
        }
        let Some(guard) = guards.remove(&db_oid) else {
            continue;
        };
        if !live_dbs.get(&db_oid).copied().unwrap_or(false) {
            drop(guard);
            continue;
        }

        let db_dir = root.join(db_oid.to_string());
        let _ = native_store::sweep_stale_tmp_dir(&db_dir, pg_start);
        BackgroundWorker::transaction(|| {
            native_store::try_reap_trash_for_db(db_oid);
        });
        if !has_numeric_table_dir(&db_dir) {
            let _ = fs::remove_dir(db_dir.join("_tmp"));
            let _ = fs::remove_dir(&db_dir);
            drop(guard);
            continue;
        }

        let worker_name = format!("pg_lamina recover db {db_oid}");
        let mut spawned = None;
        for attempt in 0..5 {
            if BackgroundWorker::sigterm_received() {
                break;
            }
            match BackgroundWorkerBuilder::new(&worker_name)
                .set_type("pg_lamina crash recovery worker")
                .set_library("pg_lamina")
                .set_function("pg_lamina_recover_db_main")
                .enable_spi_access()
                .set_restart_time(None)
                .set_notify_pid(unsafe { pg_sys::MyProcPid })
                .set_argument(Some(pg_sys::Datum::from(db_oid as usize)))
                .load_dynamic()
            {
                Ok(handle) => {
                    spawned = Some(handle);
                    break;
                }
                Err(_) if attempt < 4 => {
                    if !BackgroundWorker::wait_latch(Some(Duration::from_millis(100))) {
                        break;
                    }
                }
                Err(e) => {
                    pgrx::warning!(
                        "pg_lamina startup crash recovery failed to spawn worker for db {db_oid}: {e:?}"
                    );
                }
            }
        }
        if let Some(handle) = spawned {
            // Sequential/bounded recovery respects `max_worker_processes`.
            let _ = handle.wait_for_shutdown();
        }
        drop(guard);
    }
}

/// Persistent reconciler launcher: performs startup crash recovery (even when
/// `lamina.reconcile_interval_ms == 0`), reaps deferred `_trash`, cleans dropped DBs,
/// and polls `$PGDATA/pg_lamina/_dirty/` to spawn short-lived SPI workers.
#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_lamina_reconcile_launcher_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM | SignalWakeFlags::SIGHUP);
    BackgroundWorker::connect_worker_to_spi(None, None);

    run_startup_crash_recovery();
    unsafe {
        process_sighup_if_pending();
    }
    let mut last_db_sweep = Instant::now();

    loop {
        unsafe {
            process_sighup_if_pending();
        }
        let interval_ms = crate::reconcile_interval_ms();
        let sleep_ms = if interval_ms <= 0 {
            1000u64
        } else {
            interval_ms as u64
        };
        if !BackgroundWorker::wait_latch(Some(Duration::from_millis(sleep_ms))) {
            break;
        }
        unsafe {
            process_sighup_if_pending();
        }
        let interval_ms = crate::reconcile_interval_ms();

        BackgroundWorker::transaction(|| {
            native_store::try_reap_all_dbs_trash();
        });

        let mut dirty_markers: HashMap<u32, PathBuf> = HashMap::new();
        if interval_ms > 0 {
            if let Ok(dirty_dir) = native_store::dirty_dir() {
                if let Ok(entries) = fs::read_dir(&dirty_dir) {
                    for entry in entries.flatten() {
                        let path = entry.path();
                        if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
                            if let Ok(db_oid) = name.parse::<u32>() {
                                dirty_markers.insert(db_oid, path);
                            }
                        }
                    }
                }
            }
        }

        let mut detach_dbs: Vec<u32> = Vec::new();
        if let Ok(detach_dir) = native_store::detach_dir() {
            if let Ok(entries) = fs::read_dir(&detach_dir) {
                for entry in entries.flatten() {
                    if let Some(db_oid) = entry
                        .file_name()
                        .to_str()
                        .and_then(|s| s.split('_').next())
                        .and_then(|s| s.parse::<u32>().ok())
                    {
                        detach_dbs.push(db_oid);
                    }
                }
            }
        }

        let mut candidate_dbs: Vec<u32> = dirty_markers.keys().copied().collect();
        candidate_dbs.extend(detach_dbs);
        candidate_dbs.sort_unstable();
        candidate_dbs.dedup();

        if candidate_dbs.is_empty() {
            if last_db_sweep.elapsed() >= Duration::from_secs(5) {
                let live_dbs = BackgroundWorker::transaction(inspect_cluster_databases);
                cleanup_dropped_db_dirs(&live_dbs);
                last_db_sweep = Instant::now();
            }
            continue;
        }

        let mut guards: HashMap<u32, DatabaseSharedSessionLockGuard> = HashMap::new();
        for &db_oid in &candidate_dbs {
            if let Some(guard) = DatabaseSharedSessionLockGuard::try_acquire(db_oid) {
                guards.insert(db_oid, guard);
            }
        }

        let live_dbs = BackgroundWorker::transaction(inspect_cluster_databases);
        guards.retain(|db_oid, _| live_dbs.get(db_oid).copied().unwrap_or(false));
        cleanup_dropped_db_dirs(&live_dbs);
        last_db_sweep = Instant::now();

        let mut active_workers: Vec<(
            u32,
            DynamicBackgroundWorker,
            DatabaseSharedSessionLockGuard,
            bool,
        )> = Vec::new();
        for db_oid in candidate_dbs {
            if BackgroundWorker::sigterm_received() {
                break;
            }
            let marker_path = dirty_markers.remove(&db_oid);
            let Some(&allow_conn) = live_dbs.get(&db_oid) else {
                if let Some(path) = marker_path {
                    let _ = fs::remove_file(&path);
                }
                native_store::remove_inflight_marker(db_oid);
                guards.remove(&db_oid);
                continue;
            };
            if !allow_conn {
                if let Some(path) = marker_path {
                    let _ = fs::remove_file(&path);
                }
                native_store::remove_inflight_marker(db_oid);
                guards.remove(&db_oid);
                continue;
            }
            let Some(guard) = guards.remove(&db_oid) else {
                // `DROP DATABASE` holds AccessExclusiveLock; retry on next tick.
                continue;
            };

            // Create `.inflight_<db_oid>` BEFORE removing `_dirty/<db_oid>` and spawning
            // `pg_lamina_reconcile_db_main`: `WaitForBackgroundWorkerShutdown` returns
            // `BGWH_STOPPED` (`Ok(())`) on abnormal worker exits (`ERROR`/`FATAL`/`proc_exit(1)`),
            // so the launcher relies on `.inflight_<db_oid>` still being present after shutdown
            // to detect incomplete runs and restore `_dirty/<db_oid>`. Any backend commit during
            // the run recreates `_dirty/<db_oid>`, and holding `guard` prevents `DROP DATABASE`
            // TOCTOU `FATAL`s.
            let (had_dirty_marker, inflight_path) = if let Some(path) = marker_path {
                match native_store::create_inflight_marker(db_oid) {
                    Ok(inflight) => {
                        let _ = fs::remove_file(&path);
                        (true, Some(inflight))
                    }
                    Err(err_msg) => {
                        pgrx::warning!(
                            "pg_lamina failed to create inflight marker for db {db_oid}: {err_msg}"
                        );
                        drop(guard);
                        continue;
                    }
                }
            } else {
                (false, None)
            };

            let worker_name = format!("pg_lamina reconcile db {db_oid}");
            match BackgroundWorkerBuilder::new(&worker_name)
                .set_type("pg_lamina reconciler worker")
                .set_library("pg_lamina")
                .set_function("pg_lamina_reconcile_db_main")
                .enable_spi_access()
                .set_restart_time(None)
                .set_notify_pid(unsafe { pg_sys::MyProcPid })
                .set_argument(Some(pg_sys::Datum::from(db_oid as usize)))
                .load_dynamic()
            {
                Ok(handle) => active_workers.push((db_oid, handle, guard, had_dirty_marker)),
                Err(_) => {
                    drop(guard);
                    if let Some(inflight) = inflight_path {
                        let _ = fs::remove_file(&inflight);
                    }
                    if had_dirty_marker {
                        let _ = native_store::mark_db_dirty_now(db_oid);
                    }
                }
            }
        }
        drop(guards);
        for (db_oid, handle, guard, had_dirty_marker) in active_workers {
            let wait_res = handle.wait_for_shutdown();
            drop(guard);
            if let Ok(dirty_dir) = native_store::dirty_dir() {
                native_store::finalize_inflight_marker_in(
                    &dirty_dir,
                    db_oid,
                    had_dirty_marker,
                    wait_res.is_err(),
                );
            } else if wait_res.is_err() && had_dirty_marker {
                let _ = native_store::mark_db_dirty_now(db_oid);
            }
        }
    }
}

/// Short-lived dynamic SPI worker that cleans up post-crash uncommitted artifacts in one database.
#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_lamina_recover_db_main(arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM);

    let db_oid_u32 = arg.value() as u32;
    if db_oid_u32 == 0 {
        return;
    }
    let Some(_db_guard) = DatabaseSharedSessionLockGuard::try_acquire_mode(
        db_oid_u32,
        pg_sys::RowExclusiveLock as pg_sys::LOCKMODE,
    ) else {
        return;
    };
    let db_oid = pg_sys::Oid::from(db_oid_u32);
    BackgroundWorker::connect_worker_to_spi_by_oid(Some(db_oid), None);

    let pg_start = native_store::pg_start_system_time();
    let res = BackgroundWorker::transaction(|| {
        crate::reconcile::recover_db_crash_artifacts(pg_start).map_err(|e| e.to_string())
    });
    if let Err(err_msg) = res {
        pgrx::warning!("pg_lamina crash recovery failed for db {db_oid_u32}: {err_msg}");
    }
}

fn reconcile_dirty_tables_loop(
    dirty_ids: &[i64],
    mut sigterm_fn: impl FnMut() -> bool,
    mut reconcile_fn: impl FnMut(i64) -> Result<crate::reconcile::ReconcileOutcome, String>,
    mut record_error_fn: impl FnMut(i64, &str),
    mut warn_fn: impl FnMut(i64, &str),
) -> bool {
    let mut needs_retry = false;
    for &table_id in dirty_ids {
        if sigterm_fn() {
            needs_retry = true;
            break;
        }
        match reconcile_fn(table_id) {
            Ok(crate::reconcile::ReconcileOutcome::SkippedLocked) => {
                needs_retry = true;
            }
            Ok(_) => {}
            Err(err_msg) => {
                needs_retry = true;
                warn_fn(table_id, &err_msg);
                record_error_fn(table_id, &err_msg);
            }
        }
    }
    needs_retry
}

fn finish_reconcile_db_markers_in(
    dirty_dir: &Path,
    db_oid: u32,
    needs_retry: bool,
    sigterm_received: bool,
) {
    if needs_retry || sigterm_received {
        let _ = native_store::mark_db_dirty_now_in(dirty_dir, db_oid);
    } else {
        native_store::remove_inflight_marker_in(dirty_dir, db_oid);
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
    let Some(_db_guard) = DatabaseSharedSessionLockGuard::try_acquire_mode(
        db_oid_u32,
        pg_sys::RowExclusiveLock as pg_sys::LOCKMODE,
    ) else {
        return;
    };
    let db_oid = pg_sys::Oid::from(db_oid_u32);
    BackgroundWorker::connect_worker_to_spi_by_oid(Some(db_oid), None);

    if let Ok(pgdata) = native_store::pg_data_dir() {
        let db_dir = pgdata.join("pg_lamina").join(db_oid_u32.to_string());
        let _ = native_store::sweep_stale_tmp_dir(&db_dir, native_store::pg_start_system_time());
    }

    let dirty_ids_res: Result<Vec<i64>, String> = BackgroundWorker::transaction(|| {
        let has_sync =
            Spi::get_one::<bool>("SELECT pg_catalog.to_regclass('lamina.sync_state') IS NOT NULL")
                .map_err(|e| format!("check lamina.sync_state: {e}"))?
                .unwrap_or(false);
        if !has_sync {
            return Ok(Vec::new());
        }
        crate::reconcile::list_dirty_table_ids().map_err(|e| format!("list dirty tables: {e}"))
    });
    let dirty_ids = match dirty_ids_res {
        Ok(ids) => ids,
        Err(err_msg) => {
            pgrx::warning!(
                "pg_lamina auto-reconcile failed listing dirty tables in db {db_oid_u32}: {err_msg}"
            );
            return;
        }
    };

    let needs_retry = reconcile_dirty_tables_loop(
        &dirty_ids,
        BackgroundWorker::sigterm_received,
        |table_id| {
            BackgroundWorker::transaction(|| {
                crate::reconcile::reconcile_table_by_id(
                    table_id,
                    crate::reconcile::ReconcileMode::Reconcile,
                    crate::reconcile::LockWaitPolicy::SkipImmediate,
                )
                .map_err(|e| e.to_string())
            })
        },
        |table_id, err_msg| {
            BackgroundWorker::transaction(|| {
                crate::reconcile::record_reconcile_error(table_id, err_msg);
            });
        },
        |table_id, err_msg| {
            pgrx::warning!(
                "pg_lamina auto-reconcile failed for table_id {table_id} in db {db_oid_u32}: {err_msg}"
            );
        },
    );

    BackgroundWorker::transaction(|| {
        native_store::try_reap_trash_for_db(db_oid_u32);
        crate::reconcile::reap_pending_detaches_for_current_db();
    });

    if let Ok(dirty_dir) = native_store::dirty_dir() {
        finish_reconcile_db_markers_in(
            &dirty_dir,
            db_oid_u32,
            needs_retry,
            BackgroundWorker::sigterm_received(),
        );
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
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };
        let rows = exec_v2::try_execute_native("SELECT id FROM t", &desc, 2, SqlDialect::Postgres)
            .unwrap()
            .unwrap();
        rows.iter()
            .map(|v| v["id"].as_i64().unwrap() as i32)
            .collect()
    }

    /// Echo server on `sock`: each connection is served until the client closes it, or
    /// closed by the server after `per_conn` requests (a worker restart, as seen by the
    /// client). Returns the accepted connection counter.
    fn spawn_echo_server(sock: &Path, per_conn: usize) -> Arc<AtomicU64> {
        let listener = UnixListener::bind(sock).unwrap();
        let accepted = Arc::new(AtomicU64::new(0));
        let acc = accepted.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                acc.fetch_add(1, Ordering::SeqCst);
                std::thread::spawn(move || {
                    let served = std::cell::Cell::new(0usize);
                    let mut stream = stream;
                    let _ = stream.set_read_timeout(Some(CLIENT_IDLE_POLL));
                    while served.get() < per_conn {
                        match read_frame(&mut stream, MAX_REQUEST_BYTES, &|| false) {
                            Ok(Some(req)) => {
                                let mut resp = b"echo:".to_vec();
                                resp.extend_from_slice(&req);
                                if write_frame(&mut stream, &resp).is_err() {
                                    return;
                                }
                                served.set(served.get() + 1);
                            }
                            _ => return,
                        }
                    }
                });
            }
        });
        accepted
    }

    #[test]
    fn frames_round_trip_and_clean_eof() {
        let (mut a, b) = UnixStream::pair().unwrap();
        let server = std::thread::spawn(move || {
            let mut n = 0;
            serve_connection(b, CLIENT_IDLE_TIMEOUT, |req| {
                n += 1;
                let mut out = req.to_vec();
                out.reverse();
                out
            });
            n
        });
        for msg in [&b"abc"[..], b"", &[7u8; 100_000][..]] {
            let resp = round_trip(&mut a, msg, &|| false).unwrap();
            let mut want = msg.to_vec();
            want.reverse();
            assert_eq!(resp, want);
        }
        // Closing the client ends the server loop cleanly.
        drop(a);
        assert_eq!(server.join().unwrap(), 3);

        // Truncated header / payload are errors, not clean EOFs.
        let mut short: &[u8] = &[1, 0];
        assert!(read_frame(&mut short, 16, &|| false).is_err());
        let mut short: &[u8] = &[4, 0, 0, 0, 1];
        assert!(read_frame(&mut short, 16, &|| false).is_err());
        let mut empty: &[u8] = &[];
        assert_eq!(read_frame(&mut empty, 16, &|| false).unwrap(), None);
        let mut big: &[u8] = &[17, 0, 0, 0];
        assert!(read_frame(&mut big, 16, &|| false).is_err());
    }

    #[test]
    fn idle_connection_stops_on_shutdown_flag() {
        let (a, b) = UnixStream::pair().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s2 = stop.clone();
        let t = std::thread::spawn(move || {
            let mut b = b;
            b.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
            read_frame(&mut b, 16, &|| s2.load(AtomOrd::Relaxed)).is_err()
        });
        std::thread::sleep(Duration::from_millis(60));
        stop.store(true, AtomOrd::Relaxed);
        assert!(t.join().unwrap());
        drop(a);
    }

    #[test]
    fn persistent_client_reuses_and_reconnects() {
        // Socket paths are limited to ~100 bytes: use the short temp directory.
        let dir = std::env::temp_dir().join(format!(
            "lam_ipc_{}_{}",
            std::process::id(),
            TEST_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("e.sock");
        let accepted = spawn_echo_server(&sock, 2);
        // A fresh thread has its own (empty) connection slot.
        let sock2 = sock.clone();
        std::thread::spawn(move || {
            assert_eq!(
                call_worker(&sock2, b"1", &|| false).ok().as_deref(),
                Some(&b"echo:1"[..])
            );
            assert_eq!(
                call_worker(&sock2, b"2", &|| false).ok().as_deref(),
                Some(&b"echo:2"[..])
            );
            assert_eq!(accepted.load(Ordering::SeqCst), 1, "one connection reused");
            // The server closed the connection after two requests: the stale stream
            // fails and the call reconnects transparently.
            assert_eq!(
                call_worker(&sock2, b"3", &|| false).ok().as_deref(),
                Some(&b"echo:3"[..])
            );
            assert_eq!(accepted.load(Ordering::SeqCst), 2);
            assert_eq!(
                call_worker(&sock2, b"4", &|| false).ok().as_deref(),
                Some(&b"echo:4"[..])
            );
            assert_eq!(accepted.load(Ordering::SeqCst), 2);
            // No worker at all: `None`, no panic.
            assert_eq!(
                call_worker(&sock2.with_extension("missing"), b"x", &|| false),
                Err(CallError::Unreachable)
            );
        })
        .join()
        .unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    fn ipc_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lam_ipc_{}_{}",
            std::process::id(),
            TEST_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn idle_client_connection_is_closed_after_timeout() {
        let (mut a, b) = UnixStream::pair().unwrap();
        let server = std::thread::spawn(move || {
            let t = Instant::now();
            serve_connection(b, Duration::from_millis(150), |req| req.to_vec());
            t.elapsed()
        });
        // A request resets the idle clock; then silence closes the connection.
        assert_eq!(round_trip(&mut a, b"hi", &|| false).unwrap(), b"hi");
        let took = server.join().unwrap();
        assert!(took >= Duration::from_millis(150), "{took:?}");
        assert!(took < Duration::from_secs(5), "{took:?}");
        let mut buf = [0u8; 1];
        assert_eq!(a.read(&mut buf).unwrap(), 0, "server closed the stream");
    }

    #[test]
    fn panics_become_error_responses() {
        let resp = catch_panic(|| panic!("boom {}", 7));
        assert!(matches!(&resp, WorkerResponse::Err(m) if m == "native engine panicked: boom 7"));
        let resp = catch_panic(|| std::panic::panic_any(5u8));
        assert!(matches!(&resp, WorkerResponse::Err(m) if m.contains("unknown panic")));
        assert!(matches!(
            catch_panic(|| WorkerResponse::Fallback),
            WorkerResponse::Fallback
        ));
        // A poisoned part cache is still usable.
        let cache: Mutex<HashMap<PathBuf, CachedPart>> = Mutex::new(HashMap::new());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _g = cache.lock().unwrap();
            panic!("poison");
        }));
        assert!(cache.is_poisoned());
        assert!(get_or_open_part(&cache, PathBuf::from("/nonexistent/lamina/part")).is_err());
    }

    #[test]
    fn client_slots_are_capped_and_released() {
        let base = ACTIVE_CLIENTS.load(AtomOrd::SeqCst);
        let a = ClientSlot::acquire(base + 2).unwrap();
        let b = ClientSlot::acquire(base + 2).unwrap();
        assert!(ClientSlot::acquire(base + 2).is_none());
        assert_eq!(ACTIVE_CLIENTS.load(AtomOrd::SeqCst), base + 2);
        drop(a);
        let c = ClientSlot::acquire(base + 2).unwrap();
        drop((b, c));
        assert_eq!(ACTIVE_CLIENTS.load(AtomOrd::SeqCst), base);
    }

    /// A worker that accepts connections and never answers: the wait ends on cancel,
    /// without a retry on a second connection.
    #[test]
    fn cancel_stops_waiting_without_retry() {
        let dir = ipc_dir();
        let sock = dir.join("s.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let accepted = Arc::new(AtomicU64::new(0));
        let acc = accepted.clone();
        std::thread::spawn(move || {
            let mut keep = Vec::new();
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                acc.fetch_add(1, Ordering::SeqCst);
                keep.push(stream);
            }
        });
        let sock2 = sock.clone();
        std::thread::spawn(move || {
            let t = Instant::now();
            let cancel = move || t.elapsed() >= Duration::from_millis(300);
            assert_eq!(
                call_worker(&sock2, b"q", &cancel),
                Err(CallError::Cancelled)
            );
            assert!(t.elapsed() < Duration::from_secs(5));
            // The cancelled connection is not kept for reuse.
            BG_STREAM.with(|s| assert!(s.borrow().is_none()));
        })
        .join()
        .unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A reused connection that fails after the response started is not retried, and an
    /// oversized response frame is rejected before allocating it.
    #[test]
    fn partial_response_is_not_retried_and_size_is_capped() {
        let dir = ipc_dir();
        let sock = dir.join("p.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let accepted = Arc::new(AtomicU64::new(0));
        let acc = accepted.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                acc.fetch_add(1, Ordering::SeqCst);
                std::thread::spawn(move || {
                    // First request: a normal answer. Second: half a header, then close.
                    let req = read_frame(&mut stream, 64, &|| false).unwrap().unwrap();
                    write_frame(&mut stream, &req).unwrap();
                    let _ = read_frame(&mut stream, 64, &|| false);
                    let _ = stream.write_all(&[9, 0]);
                });
            }
        });
        let sock2 = sock.clone();
        std::thread::spawn(move || {
            assert_eq!(call_worker(&sock2, b"a", &|| false), Ok(b"a".to_vec()));
            assert_eq!(
                call_worker(&sock2, b"b", &|| false),
                Err(CallError::Unreachable)
            );
        })
        .join()
        .unwrap();
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "no retry after a partial response"
        );

        let (mut a, mut b) = UnixStream::pair().unwrap();
        let t = std::thread::spawn(move || {
            let _ = read_frame(&mut b, 64, &|| false);
            b.write_all(&u32::MAX.to_le_bytes()).unwrap();
            b
        });
        let err = round_trip(&mut a, b"x", &|| false).unwrap_err();
        assert!(err.started);
        assert_eq!(err.err.kind(), ErrorKind::InvalidData);
        drop(t.join().unwrap());
        let _ = fs::remove_dir_all(&dir);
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
        assert!(!cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&part_dir));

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

    #[test]
    fn worker_request_preserves_untagged_query_json_and_supports_evict() {
        let raw_query = r#"{"sql":"SELECT count(*) FROM t","table_name":"t","part_dirs":["/tmp/p0"],"workers":4}"#;
        match serde_json::from_str::<WorkerRequest>(raw_query).unwrap() {
            WorkerRequest::Query {
                sql,
                table_name,
                part_dirs,
                tables,
                workers,
                dialect,
                generic_max_memory_mb,
                explain_only,
            } => {
                assert_eq!(sql, "SELECT count(*) FROM t");
                assert_eq!(table_name, "t");
                assert_eq!(part_dirs, vec!["/tmp/p0".to_string()]);
                assert!(tables.is_empty());
                assert_eq!(workers, 4);
                assert_eq!(dialect, SqlDialect::ClickHouse);
                assert_eq!(generic_max_memory_mb, 256);
                assert!(!explain_only);
            }
            WorkerRequest::Evict { .. } => panic!("expected Query variant"),
        }

        let raw_multi = r#"{"sql":"SELECT a.id FROM a JOIN b ON a.id = b.id","tables":[{"table_name":"a","part_dirs":["/tmp/a0"],"table_id":10},{"table_name":"b","part_dirs":["/tmp/b0"],"table_id":20}],"workers":2,"dialect":"Postgres","generic_max_memory_mb":4,"explain_only":true}"#;
        match serde_json::from_str::<WorkerRequest>(raw_multi).unwrap() {
            WorkerRequest::Query {
                sql,
                table_name,
                part_dirs,
                tables,
                workers,
                dialect,
                generic_max_memory_mb,
                explain_only,
            } => {
                assert_eq!(sql, "SELECT a.id FROM a JOIN b ON a.id = b.id");
                assert!(table_name.is_empty());
                assert!(part_dirs.is_empty());
                assert_eq!(tables.len(), 2);
                assert_eq!(tables[0].table_name, "a");
                assert_eq!(tables[0].table_id, 10);
                assert_eq!(tables[1].table_name, "b");
                assert_eq!(tables[1].table_id, 20);
                assert_eq!(workers, 2);
                assert_eq!(dialect, SqlDialect::Postgres);
                assert_eq!(generic_max_memory_mb, 4);
                assert!(explain_only);
            }
            WorkerRequest::Evict { .. } => panic!("expected Query variant"),
        }

        let raw_evict = r#"{"evict_prefixes":["/tmp/pg_lamina/1/10"]}"#;
        match serde_json::from_str::<WorkerRequest>(raw_evict).unwrap() {
            WorkerRequest::Evict { evict_prefixes } => {
                assert_eq!(evict_prefixes, vec!["/tmp/pg_lamina/1/10".to_string()]);
            }
            WorkerRequest::Query { .. } => panic!("expected Evict variant"),
        }
    }

    #[test]
    fn execute_request_handles_multi_table_join_and_empty_fallback() {
        let tr = TestRoot::new("multi_join");
        let cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>> = Arc::new(Mutex::new(HashMap::new()));
        let a_p0 = tr.root.join("1/0");
        let b_p0 = tr.root.join("2/0");
        write_i32_part(&a_p0, &[1, 2, 3]);
        write_i32_part(&b_p0, &[2, 3, 4]);

        let req = WorkerRequest::Query {
            sql: "SELECT a.id AS id FROM a LEFT JOIN b ON a.id = b.id WHERE b.id IS NULL ORDER BY a.id".into(),
            table_name: String::new(),
            part_dirs: Vec::new(),
            tables: vec![
                WorkerTableInput {
                    table_name: "a".into(),
                    part_dirs: vec![a_p0.to_string_lossy().into_owned()],
                    table_id: 1,
                    ..Default::default()
                },
                WorkerTableInput {
                    table_name: "b".into(),
                    part_dirs: vec![b_p0.to_string_lossy().into_owned()],
                    table_id: 2,
                    ..Default::default()
                },
            ],
            workers: 2,
            dialect: SqlDialect::Postgres,
            generic_max_memory_mb: 256,
            explain_only: false,
        };
        let payload = serde_json::to_vec(&req).unwrap();
        match execute_request(&payload, &cache) {
            WorkerResponse::OkWithStats { rows, stats } => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["id"], 1);
                assert_eq!(stats.execution_path, exec_v2::ExecPath::Generic);
                assert_eq!(stats.parts_total, 2);
                assert_eq!(
                    stats.granules_scanned + stats.granules_pruned,
                    stats.granules_total
                );
            }
            WorkerResponse::Ok(_) => panic!("expected OkWithStats"),
            WorkerResponse::Explain(_) => panic!("expected OkWithStats"),
            WorkerResponse::Fallback => panic!("expected OkWithStats response"),
            WorkerResponse::Err(e) => panic!("unexpected error: {e}"),
        }

        // Dry-run explain_only returns Explain(stats) without scanning rows.
        let req_explain = WorkerRequest::Query {
            sql: "SELECT a.id AS id FROM a LEFT JOIN b ON a.id = b.id".into(),
            table_name: String::new(),
            part_dirs: Vec::new(),
            tables: vec![
                WorkerTableInput {
                    table_name: "a".into(),
                    part_dirs: vec![a_p0.to_string_lossy().into_owned()],
                    table_id: 1,
                    ..Default::default()
                },
                WorkerTableInput {
                    table_name: "b".into(),
                    part_dirs: vec![b_p0.to_string_lossy().into_owned()],
                    table_id: 2,
                    ..Default::default()
                },
            ],
            workers: 2,
            dialect: SqlDialect::Postgres,
            generic_max_memory_mb: 256,
            explain_only: true,
        };
        let payload_explain = serde_json::to_vec(&req_explain).unwrap();
        match execute_request(&payload_explain, &cache) {
            WorkerResponse::Explain(stats) => {
                assert_eq!(stats.execution_path, exec_v2::ExecPath::Generic);
                assert_eq!(stats.parts_total, 2);
                assert_eq!(stats.granules_scanned, 2);
                assert_eq!(stats.granules_pruned, 0);
            }
            _ => panic!("expected Explain response"),
        }

        // Empty part_dirs on any table triggers Fallback so backend resolves source_schema.
        let req_empty = WorkerRequest::Query {
            sql: "SELECT a.id FROM a LEFT JOIN b ON a.id = b.id".into(),
            table_name: String::new(),
            part_dirs: Vec::new(),
            tables: vec![
                WorkerTableInput {
                    table_name: "a".into(),
                    part_dirs: vec![a_p0.to_string_lossy().into_owned()],
                    table_id: 1,
                    ..Default::default()
                },
                WorkerTableInput {
                    table_name: "b".into(),
                    part_dirs: Vec::new(),
                    table_id: 2,
                    ..Default::default()
                },
            ],
            workers: 2,
            dialect: SqlDialect::Postgres,
            generic_max_memory_mb: 256,
            explain_only: false,
        };
        let payload_empty = serde_json::to_vec(&req_empty).unwrap();
        assert!(matches!(
            execute_request(&payload_empty, &cache),
            WorkerResponse::Fallback
        ));
    }

    #[test]
    fn part_cache_evict_prefixes_and_prune_missing_parts() {
        let tr = TestRoot::new("part_evict");
        let cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>> = Arc::new(Mutex::new(HashMap::new()));
        let t1_p0 = tr.root.join("1/0");
        let t10_p0 = tr.root.join("10/0");
        let t2_p0 = tr.root.join("2/0");

        write_i32_part(&t1_p0, &[1, 2]);
        write_i32_part(&t10_p0, &[3, 4]);
        write_i32_part(&t2_p0, &[5, 6]);

        let _ = get_or_open_part(&cache, t1_p0.clone()).unwrap();
        let _ = get_or_open_part(&cache, t10_p0.clone()).unwrap();
        let _ = get_or_open_part(&cache, t2_p0.clone()).unwrap();
        assert_eq!(cache.lock().unwrap().len(), 3);

        // Evicting table 1 prefix must remove 1/0 without touching 10/0 or 2/0.
        evict_part_cache_for_prefixes(&cache, &[tr.root.join("1")]);
        {
            let g = cache.lock().unwrap();
            assert!(!g.contains_key(&t1_p0));
            assert!(g.contains_key(&t10_p0));
            assert!(g.contains_key(&t2_p0));
        }

        // Removing 2/0 on disk and pruning drops 2/0 while keeping 10/0.
        fs::remove_dir_all(&t2_p0).unwrap();
        prune_missing_parts(&cache);
        {
            let g = cache.lock().unwrap();
            assert!(!g.contains_key(&t2_p0));
            assert!(g.contains_key(&t10_p0));
        }
    }

    #[test]
    fn evict_request_clears_gen_suffixed_part_cache_and_bin_cache() {
        let tr = TestRoot::new("evict_gen_part_bin");
        let cache: Arc<Mutex<HashMap<PathBuf, CachedPart>>> = Arc::new(Mutex::new(HashMap::new()));
        let part_dir = tr.root.join("7/0_g1");
        write_i32_part(&part_dir, &[10, 20, 30]);

        let part = get_or_open_part(&cache, part_dir.clone()).unwrap();
        assert_eq!(read_part_ids(part), vec![10, 20, 30]);
        let bin_path = part_dir.join("col_0.bin");
        let _ = crate::format_v2::raw::open_cached_bin_file(bin_path.clone()).unwrap();

        assert!(cache.lock().unwrap().contains_key(&part_dir));
        assert!(crate::format_v2::raw::is_bin_file_cached(&bin_path));

        let req = serde_json::to_vec(&WorkerRequest::Evict {
            evict_prefixes: vec![part_dir.to_string_lossy().into_owned()],
        })
        .unwrap();
        assert!(matches!(
            execute_request(&req, &cache),
            WorkerResponse::Ok(_)
        ));
        assert!(!cache.lock().unwrap().contains_key(&part_dir));
        assert!(!crate::format_v2::raw::is_bin_file_cached(&bin_path));
    }

    #[test]
    fn reconcile_db_loop_retries_and_preserves_dirty_marker_on_error() {
        use crate::reconcile::ReconcileOutcome;

        let tr = TestRoot::new("reconcile_db_loop");
        let dirty_dir = tr.root.join("_dirty");
        let db_oid = 55u32;

        // 1. Ok(Flushed) -> needs_retry == false, .inflight_<db> removed, _dirty/<db> absent
        native_store::create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        let mut errs = Vec::new();
        let retry1 = reconcile_dirty_tables_loop(
            &[1],
            || false,
            |_| Ok(ReconcileOutcome::Flushed { added: 1, total: 1 }),
            |tid, msg| errs.push((tid, msg.to_string())),
            |_, _| {},
        );
        assert!(!retry1);
        assert!(errs.is_empty());
        finish_reconcile_db_markers_in(&dirty_dir, db_oid, retry1, false);
        assert!(!native_store::inflight_marker_path_in(&dirty_dir, db_oid).exists());
        assert!(!dirty_dir.join(db_oid.to_string()).exists());

        // 2. Ok(SkippedLocked) -> needs_retry == true, _dirty/<db> created
        native_store::create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        let retry2 = reconcile_dirty_tables_loop(
            &[1],
            || false,
            |_| Ok(ReconcileOutcome::SkippedLocked),
            |tid, msg| errs.push((tid, msg.to_string())),
            |_, _| {},
        );
        assert!(retry2);
        finish_reconcile_db_markers_in(&dirty_dir, db_oid, retry2, false);
        assert!(dirty_dir.join(db_oid.to_string()).exists());
        fs::remove_file(dirty_dir.join(db_oid.to_string())).unwrap();
        native_store::remove_inflight_marker_in(&dirty_dir, db_oid);

        // 3. Err("transient io err") -> needs_retry == true, error recorded, _dirty/<db> created
        native_store::create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        errs.clear();
        let retry3 = reconcile_dirty_tables_loop(
            &[42],
            || false,
            |_| Err("transient io err".to_string()),
            |tid, msg| errs.push((tid, msg.to_string())),
            |_, _| {},
        );
        assert!(retry3);
        assert_eq!(errs, vec![(42, "transient io err".to_string())]);
        finish_reconcile_db_markers_in(&dirty_dir, db_oid, retry3, false);
        assert!(dirty_dir.join(db_oid.to_string()).exists());
        fs::remove_file(dirty_dir.join(db_oid.to_string())).unwrap();
        native_store::remove_inflight_marker_in(&dirty_dir, db_oid);

        // 4. [Err("boom"), Ok(Flushed)] -> needs_retry == true, first error recorded, second table STILL reconciled
        native_store::create_inflight_marker_in(&dirty_dir, db_oid).unwrap();
        errs.clear();
        let mut reconciled = Vec::new();
        let retry4 = reconcile_dirty_tables_loop(
            &[10, 20],
            || false,
            |tid| {
                if tid == 10 {
                    Err("boom".to_string())
                } else {
                    reconciled.push(tid);
                    Ok(ReconcileOutcome::Flushed { added: 2, total: 2 })
                }
            },
            |tid, msg| errs.push((tid, msg.to_string())),
            |_, _| {},
        );
        assert!(retry4);
        assert_eq!(errs, vec![(10, "boom".to_string())]);
        assert_eq!(reconciled, vec![20]);
        finish_reconcile_db_markers_in(&dirty_dir, db_oid, retry4, false);
        assert!(dirty_dir.join(db_oid.to_string()).exists());
    }
}
