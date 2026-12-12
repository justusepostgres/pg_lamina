//! Persistent PostgreSQL background worker holding warm Format v2 metadata
//! (`part.meta`, `primary.idx`, `.mrk`, `.mm`, `.dict`) across fresh `psql` connections.
//!
//! Strictly untuned-compliant: caches ONLY immutable file metadata/indexes (never query
//! results or filter bitmasks). Gracefully falls back to in-process execution when
//! `pg_lamina` is not in `shared_preload_libraries`.

use std::{
    collections::HashMap,
    fs,
    io::{Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use pgrx::{bgworkers::*, pg_sys, prelude::*};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{exec_v2, format_v2::reader::PartReader, native_store, provider_v2::V2TableDesc};

const MAX_CACHED_PARTS: usize = 256;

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

fn socket_path() -> Result<PathBuf, String> {
    Ok(native_store::pg_data_dir()?
        .join("pg_lamina")
        .join("engine.sock"))
}

pub(crate) fn register_bgworker_if_preloaded() {
    if unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        BackgroundWorkerBuilder::new("pg_lamina native engine")
            .set_function("pg_lamina_bgworker_main")
            .set_library("pg_lamina")
            .set_restart_time(Some(Duration::from_secs(1)))
            .load();
    }
}

pub(crate) fn is_available() -> bool {
    socket_path().map(|p| p.exists()).unwrap_or(false)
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

fn get_or_open_part(
    cache: &Mutex<HashMap<PathBuf, Arc<PartReader>>>,
    path: PathBuf,
) -> Result<Arc<PartReader>, String> {
    {
        let g = cache.lock().unwrap();
        if let Some(p) = g.get(&path) {
            return Ok(p.clone());
        }
    }
    let opened = Arc::new(PartReader::open(&path)?);
    let mut g = cache.lock().unwrap();
    if g.len() >= MAX_CACHED_PARTS {
        g.clear();
    }
    g.insert(path, opened.clone());
    Ok(opened)
}

fn handle_client(
    mut stream: UnixStream,
    part_cache: Arc<Mutex<HashMap<PathBuf, Arc<PartReader>>>>,
) {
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

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_lamina_bgworker_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM | SignalWakeFlags::SIGHUP);
    exec_v2::pool::warm_up();

    let sock_path = match socket_path() {
        Ok(p) => p,
        Err(e) => {
            pgrx::warning!("pg_lamina bgworker failed to resolve socket path: {e}");
            return;
        }
    };
    if let Some(parent) = sock_path.parent() {
        let _ = fs::create_dir_all(parent);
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
    let _ = fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600));
    let _ = listener.set_nonblocking(true);

    let part_cache: Arc<Mutex<HashMap<PathBuf, Arc<PartReader>>>> =
        Arc::new(Mutex::new(HashMap::new()));

    while !BackgroundWorker::sigterm_received() {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_nonblocking(false);
                let cache_clone = part_cache.clone();
                std::thread::spawn(move || handle_client(stream, cache_clone));
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_micros(200));
            }
            Err(_) => {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    let _ = fs::remove_file(&sock_path);
}
