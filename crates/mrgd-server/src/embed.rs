// START_AI_HEADER
// MODULE: matrix-hs/src/embed.rs
// PURPOSE: Minimal in-process embedding API for the matrix-hs cdylib/staticlib.
//          Exposes extern "C" start/stop so a host process can dlopen the cdylib,
//          bring up an axum HTTP node on bind:port with a scratch data dir, and shut
//          it down again. start returns a numeric handle (0 on error, the error is a
//          return code, not a panic); stop is idempotent.
// NOTE:    The node writes its journals to data_dir and never replays them. Do not
//          add a replay for BareChat: the app does not link this crate, its hub is
//          runtime::embed::HubNode over a git folder and its chats are in its own
//          database, so it has no rooms here. The caller is scripts/embed-harness.c.
// DEPENDENCIES: tokio (rt-multi-thread, sync, time), axum, libc, std
// PUBLIC_API: mrgd_embed_start, mrgd_embed_stop
// END_AI_HEADER

use libc::c_char;
use std::collections::HashMap;
use std::ffi::CStr;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use mrgd_core::sync::Mutex;
use std::sync::{LazyLock, Arc};
use std::time::Duration;

static NEXT_HANDLE: AtomicU64 = AtomicU64::new(1);
static HANDLES: LazyLock<Mutex<HashMap<u64, EmbedHandle>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub struct EmbedHandle {
    _thread: std::thread::JoinHandle<()>,
    stopped: Arc<AtomicBool>,
}

fn next_handle() -> u64 {
    loop {
        let id = NEXT_HANDLE.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

// mrgd_embed_start:start
//   purpose: Start an in-process matrix-hs HTTP node on bind:port with the given
//            data directory. Returns a nonzero handle on success, 0 on any startup
//            error (bad address, bind failure, runtime creation). The error is
//            returned as a code, not a panic.
//   input:  data_dir — NUL-terminated path, NULL for in-memory only
//           bind     — NUL-terminated bind host (e.g. "127.0.0.1"), NULL → 127.0.0.1
//           port     — TCP port to listen on
//   output: u64 handle, 0 means start failed
//   sideEffects: binds a listening socket, spawns a tokio runtime on a thread
// mrgd_embed_start:end
///
/// # Safety
/// `data_dir` and `bind` are each NULL or point to a NUL-terminated string that
/// stays readable for the call.
#[no_mangle]
pub unsafe extern "C" fn mrgd_embed_start(
    data_dir: *const c_char,
    bind: *const c_char,
    port: u16,
) -> u64 {
    let bind_host = if bind.is_null() {
        "127.0.0.1".to_string()
    } else {
        match unsafe { CStr::from_ptr(bind) }.to_str() {
            Ok(s) => s.to_string(),
            Err(_) => return 0,
        }
    };
    let addr = match format!("{bind_host}:{port}").parse::<SocketAddr>() {
        Ok(a) => a,
        Err(_) => return 0,
    };
    // The same registration policy as the server binary: closed unless configured.
    let gate = match crate::state::RegistrationGate::for_server(&[addr.ip()]) {
        Ok(gate) => gate,
        Err(e) => {
            eprintln!("[embed] {e}");
            return 0;
        }
    };
    // Bind synchronously so start can report bind failure as a return code.
    let std_listener = match TcpListener::bind(addr) {
        Ok(l) => l,
        Err(_) => return 0,
    };
    if std_listener.set_nonblocking(true).is_err() {
        return 0;
    }
    let data_dir = if data_dir.is_null() {
        None
    } else {
        match unsafe { CStr::from_ptr(data_dir) }.to_str() {
            Ok(s) => Some(PathBuf::from(s)),
            Err(_) => return 0,
        }
    };
    if let Some(dir) = &data_dir {
        let server_name =
            std::env::var("MATRIX_HS_SERVER_NAME").unwrap_or_else(|_| "localhost".to_string());
        if let Err(e) = crate::state::ensure_node_key(dir, &server_name) {
            eprintln!("[embed] {e}");
            return 0;
        }
    }
    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(_) => return 0,
    };
    let state: std::sync::Arc<crate::AppState> = match &data_dir {
        Some(dir) => crate::AppState::with_data_dir(dir.clone()),
        None => crate::AppState::new(),
    };
    let app = crate::router(crate::AppState::with_registration_gate(state, gate));
    let stopped = Arc::new(AtomicBool::new(false));
    let stopped_fut = stopped.clone();
    let stopped_thread = stopped.clone();
    let thread = std::thread::spawn(move || {
        rt.spawn(async move {
            let listener = match tokio::net::TcpListener::from_std(std_listener) {
                Ok(l) => l,
                Err(_) => return,
            };
            let shutdown = async move {
                while !stopped_fut.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            };
            let serve = axum::serve(listener, app).with_graceful_shutdown(shutdown);
            if let Err(e) = serve.await {
                eprintln!("[embed] serve ended: {e}");
            }
        });
        // This thread keeps the runtime and waits outside it: the host's stop()
        // must not depend on a runtime whose workers may all be held. After the
        // flag, a bounded drain and a bounded teardown.
        while !stopped_thread.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(100));
        }
        std::thread::sleep(Duration::from_secs(2));
        rt.shutdown_timeout(Duration::from_secs(2));
    });
    let id = next_handle();
    HANDLES.lock().unwrap().insert(
        id,
        EmbedHandle { _thread: thread, stopped },
    );
    id
}

// mrgd_embed_stop:start
//   purpose: Stop the node started with mrgd_embed_start. Flags the shutdown flag,
//            waits for the serve thread to exit (which drops the tokio runtime), and
//            releases the handle. Calling stop on an unknown or already-stopped handle
//            is a no-op (idempotent).
//   input:  handle — value returned by mrgd_embed_start
//   output: none
//   sideEffects: stops the HTTP listener, joins the runtime thread
// mrgd_embed_stop:end
#[no_mangle]
pub extern "C" fn mrgd_embed_stop(handle: u64) {
    let entry = match HANDLES.lock().unwrap().remove(&handle) {
        Some(e) => e,
        None => return, // unknown or already stopped: idempotent no-op
    };
    entry.stopped.store(true, Ordering::SeqCst);
    let _ = entry._thread.join();
    // The tokio runtime (owned by the joined thread) is dropped here.
}
