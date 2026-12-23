// START_AI_HEADER
// MODULE: mrgd-server/src/lifecycle.rs
// PURPOSE: How the node's process runs and stops. A stop request starts a
//          deadline kept by an OS thread of its own, which needs neither the
//          node's runtime nor any of its locks; an orderly stop leaves through
//          main() before it without taking the node's state apart.
// PUBLIC_API: run, serve, hold_until, exit_within, shutdown_signal
// DEPENDENCIES: tokio (rt, signal), axum, libc, crate::state::AppState
// END_AI_HEADER

use crate::state::AppState;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::IntoResponse;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// How long the runtime's threads are given to finish once the node is done.
const TEARDOWN: Duration = Duration::from_secs(1);
/// How long a forced exit (and its exit hooks) may take before `_exit`.
const LAST_RESORT: Duration = Duration::from_secs(1);

/// main() has the answer of the node and is on its way out.
static LEAVING: AtomicBool = AtomicBool::new(false);

// run:start
//   purpose: Run the node on a multi-thread runtime and take the runtime down
//            within TEARDOWN: a plain drop waits for every blocking task for
//            as long as it takes, and one that never returns kept the process.
//   input:  the node's main future
//   output: its result, for main() to return
//   sideEffects: builds the runtime; blocking tasks still running are left
// run:end
// START_RUN
pub fn run<T>(node: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the async runtime");
    let out = runtime.block_on(node);
    LEAVING.store(true, Ordering::SeqCst);
    runtime.shutdown_timeout(TEARDOWN);
    out
}
// END_RUN

// exit_within:start
//   purpose: Bound a stop: `cap` after SIGTERM/SIGINT the process exits with
//            code 0, whatever its tasks, locks and runtime threads are doing.
//   input:  cap; report — what to say when the cap is reached, must not block
//   output: none
//   sideEffects: registers signal handlers, starts a thread
//   invariant: the thread has a runtime of its own and takes no lock of the
//              node; `_exit` follows if exit() and its hooks get stuck
// exit_within:end
// START_EXIT_WITHIN
pub fn exit_within(cap: Duration, report: impl FnOnce() -> String + Send + 'static) {
    let own = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the shutdown runtime");
    let asked = {
        let _in_it = own.enter();
        asked_to_stop()
    };
    let deadline = move || {
        own.block_on(asked);
        std::thread::sleep(cap);
        std::thread::spawn(|| {
            std::thread::sleep(LAST_RESORT);
            // SAFETY: ends the process without running anything else in it.
            unsafe { libc::_exit(0) }
        });
        if !LEAVING.load(Ordering::SeqCst) {
            mrgd_core::wall_eprintln!("[matrix-hs] shutdown: {}", report());
            std::process::exit(0);
        }
        // main() is already leaving: only the last resort is left to watch it.
        loop {
            std::thread::park();
        }
    };
    std::thread::Builder::new()
        .name("shutdown-deadline".into())
        .spawn(deadline)
        .expect("the shutdown thread");
}
// END_EXIT_WITHIN

// hold_until:start
//   purpose: Keep requests waiting until the node has read its rooms, so that none
//            is told a saved room does not exist. Discovery and /versions answer
//            at once: they say the node is up.
//   input:  router, a channel that turns true when the rooms are read
//   output: the router with the wait in front; 503 if the reader died
//   sideEffects: none
// hold_until:end
// START_HOLD_UNTIL
pub fn hold_until(app: axum::Router, ready: watch::Receiver<bool>) -> axum::Router {
    app.layer(axum::middleware::from_fn(move |request: Request, next: Next| {
        let mut ready = ready.clone();
        async move {
            let path = request.uri().path();
            let at_once = path == "/_matrix/client/versions" || path.starts_with("/.well-known/");
            if !at_once && ready.wait_for(|done| *done).await.is_err() {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            next.run(request).await
        }
    }))
}
// END_HOLD_UNTIL

// serve:start
//   purpose: Serve the router until a stop is asked for and the accepted
//            requests are answered, the whole stop bounded by `cap`.
//   input:  bound listener, router, the node's state, cap
//   output: Ok after the drain
//   sideEffects: keeps one reference to the state for good, so that leaving the
//                process never waits for the state to be taken apart; all it
//                acknowledged is on disk already
// serve:end
// START_SERVE
pub async fn serve(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    state: Arc<AppState>,
    cap: Duration,
) -> std::io::Result<()> {
    std::mem::forget(state.clone());
    exit_within(cap, move || {
        // A count behind a held lock is not waited for.
        let rooms = state.rooms.try_lock().map(|g| g.len().to_string());
        let room_state = state.room_state.try_lock().map(|g| g.len().to_string());
        format!(
            "drain cap {}s reached — forcing exit (pid={}, rooms={}, room_state={}, cluster={}); requests, blocking tasks or locks did not let go.",
            cap.as_secs(),
            std::process::id(),
            rooms.unwrap_or_else(|_| "locked".into()),
            room_state.unwrap_or_else(|_| "locked".into()),
            cfg!(feature = "cluster"),
        )
    });
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
}
// END_SERVE

// async_shutdown_signal:start
//   purpose: resolve when the operator asks the process to stop, so it leaves
//            through main() instead of being stopped at the signal.
//   why: a process that has no handler for SIGTERM/SIGINT is killed by the
//        kernel at the signal — nothing the process registered as an exit hook
//        runs, so MALLOC_CONF=stats_print printed no dump at all and a stopped
//        service could never show a final snapshot. This resolves on the first
//        TERM or INT and hands control back to serve(), which then finishes the
//        requests it already accepted.
//   kills: the first TERM or INT wins, so a second Ctrl-C is not a question an
//          unattended stop has to answer. How long the stop may take after it
//          is exit_within's business, not this future's.
//   exposes: nothing. asked_to_stop registers the handlers when it is called,
//            not at first poll: the deadline is armed before serve starts.
//   windows: no POSIX signals exist there; the same contract is served by
//            Ctrl-C alone (tokio::signal::ctrl_c) in a parallel function
//            selected by cfg, so the non-unix build sees no unix imports.
// async_shutdown_signal:end
// START_ASYNC_SHUTDOWN_SIGNAL
#[cfg(unix)]
fn asked_to_stop() -> impl Future<Output = &'static str> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut term = match signal(SignalKind::terminate()) {
        Ok(s) => Some(s),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] shutdown: SIGTERM handler unavailable: {e}");
            None
        }
    };
    let mut int = match signal(SignalKind::interrupt()) {
        Ok(s) => Some(s),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] shutdown: SIGINT handler unavailable: {e}");
            None
        }
    };

    async move {
        match (term.as_mut(), int.as_mut()) {
            (Some(t), Some(i)) => tokio::select! {
                _ = t.recv() => "SIGTERM",
                _ = i.recv() => "SIGINT",
            },
            (Some(t), None) => {
                t.recv().await;
                "SIGTERM"
            }
            (None, Some(i)) => {
                i.recv().await;
                "SIGINT"
            }
            // Neither signal can be caught: behave as before rather than
            // inventing a shutdown nobody asked for.
            (None, None) => std::future::pending().await,
        }
    }
}

#[cfg(not(unix))]
fn asked_to_stop() -> impl Future<Output = &'static str> {
    async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            mrgd_core::wall_eprintln!("[matrix-hs] shutdown: Ctrl-C handler unavailable: {e}");
            std::future::pending::<()>().await;
        }
        "Ctrl-C"
    }
}

pub async fn shutdown_signal() {
    let which = asked_to_stop().await;
    mrgd_core::wall_println!(
        "[matrix-hs] {which} received — draining accepted requests, then exiting through main()"
    );
}
// END_ASYNC_SHUTDOWN_SIGNAL
