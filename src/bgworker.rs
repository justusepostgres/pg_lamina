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
        atomic::{AtomicBool, AtomicUsize, Ordering as AtomOrd},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use pgrx::{bgworkers::*, pg_sys, prelude::*};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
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
    let req = WorkerRequest {
        sql: sql.to_string(),
        table_name: table_name.to_string(),
        part_dirs,
        workers,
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
                let mut g = cache.lock().unwrap_or_else(|e| e.into_inner());
                g.remove(&path);
                return Err(format!("read {}: {e}", meta_path.display()));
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
        Ok(req) => {
            let parts_res: Result<Vec<Arc<PartReader>>, String> = req
                .part_dirs
                .into_iter()
                .map(|p| get_or_open_part(part_cache, PathBuf::from(p)))
                .collect();
            match parts_res {
                Err(e) => WorkerResponse::Err(e),
                Ok(parts) => {
                    if let Some(first) = parts.first() {
                        let desc = V2TableDesc {
                            table_id: 0,
                            name: req.table_name,
                            schema: first.arrow_schema(),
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
}
