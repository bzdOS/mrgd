// START_AI_HEADER
// MODULE: src/test_child.rs
// PURPOSE: One RAII owner for every matrix-hs child a test spawns. The child runs in its own
//          process group, and the guard terminates that whole group (SIGTERM, then SIGKILL)
//          and reaps it on Drop -- including while unwinding from a failed assertion -- so a
//          red test cannot leave a server or its descendants behind as orphans.
// DEPENDENCIES: std, libc
// PUBLIC_API: ChildGuard
// END_AI_HEADER

use std::io;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

// START_CHILD_GUARD
// CONTRACT: ChildGuard owns exactly one Child. spawn() puts it in a new process group
//           (pgid == child pid) so a single kill(-pgid) reaches it and anything it forked.
//           Drop never returns while the child is alive: SIGTERM to the group, up to
//           TERM_GRACE, then SIGKILL to the group and wait().
const TERM_GRACE: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(20);

pub(crate) struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    // Spawn `cmd` as the leader of a fresh process group and take ownership of it.
    pub(crate) fn spawn(cmd: &mut Command) -> ChildGuard {
        cmd.process_group(0);
        ChildGuard { child: Some(cmd.spawn().expect("spawn test child")) }
    }

    pub(crate) fn id(&self) -> u32 {
        self.child.as_ref().expect("child already taken").id()
    }

    // Raw access for stdin/stderr wiring; the guard keeps ownership.
    pub(crate) fn child(&mut self) -> &mut Child {
        self.child.as_mut().expect("child already taken")
    }

    pub(crate) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.as_mut().expect("child already taken").try_wait()
    }

    // Wait up to `limit`; on timeout terminate the group and return None.
    pub(crate) fn wait_timeout(&mut self, limit: Duration) -> Option<ExitStatus> {
        let t0 = Instant::now();
        loop {
            match self.try_wait().expect("try_wait on test child") {
                Some(status) => return Some(status),
                None if t0.elapsed() >= limit => {
                    self.terminate();
                    return None;
                }
                None => std::thread::sleep(POLL),
            }
        }
    }

    // Stop the group now and reap; a no-op when the child is already reaped.
    pub(crate) fn terminate(&mut self) {
        if let Some(child) = self.child.take() {
            terminate_group(child);
        }
    }

    // Hand the Child out (e.g. to wait_with_output); Drop then has nothing to kill.
    pub(crate) fn take(&mut self) -> Option<Child> {
        self.child.take()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.terminate();
    }
}

fn signal_group(child: &Child, signal: libc::c_int) {
    // Safe by construction: the child leads its own group (process_group(0) in spawn),
    // so the negated pid names that group and nothing else.
    unsafe {
        libc::kill(-(child.id() as libc::pid_t), signal);
    }
}

fn terminate_group(mut child: Child) {
    match child.try_wait() {
        Ok(Some(_)) => {
            let _ = child.wait();
            return;
        }
        _ => {}
    }
    signal_group(&child, libc::SIGTERM);
    let t0 = Instant::now();
    while t0.elapsed() < TERM_GRACE {
        match child.try_wait() {
            Ok(Some(_)) => return,
            _ => std::thread::sleep(POLL),
        }
    }
    signal_group(&child, libc::SIGKILL);
    let _ = child.wait();
}
// END_CHILD_GUARD
