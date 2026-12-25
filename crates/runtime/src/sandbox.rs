// START_AI_HEADER
// MODULE: crates/runtime/src/sandbox.rs
// PURPOSE: Locked-down Lua execution for untrusted plugin scripts (ADR section 2.2,
//          "Lua without io, os and network, with memory and time ceilings"). Dangerous
//          globals (io/os/package/module loaders/network) are removed, so are the
//          ways around the time ceiling (coroutines, finalizers, a protected call
//          that keeps the interrupt), the Lua state
//          memory allocator is capped, and an instruction hook interrupts runaway
//          loops. Every violation is returned to the host as an mlua error, never as a
//          panic. Also supplies new_sandboxed_lua, the persistent sandboxed state the
//          scripting host uses for production load_dir and its hot-reloaded hooks.
// DEPENDENCIES: mlua 0.10 (lua54, vendored, send), behind the runtime `scripting` feature.
// PUBLIC_API: SandboxLimits, SandboxClock, SANDBOX_MEMORY_LIMIT_BYTES,
//             SANDBOX_TIME_LIMIT, SANDBOX_HOOK_INSTRUCTIONS, new_sandboxed_lua,
//             run_sandboxed, run_sandboxed_with
// END_AI_HEADER

//! Locked Lua sandbox for untrusted plugin chunks.
//!
//! A fresh [`mlua::Lua`] state is created per execution (and per scripting load):
//! the standard libraries are loaded by mlua, then the file/process/module-loader/network
//! globals are removed, the allocator is given a hard memory ceiling, and a count hook
//! enforces a wall-clock budget. Disabled-global access, out-of-memory, time-budget and
//! ordinary Lua errors are all returned as [`mlua::Error`]; the host process is not
//! panicked. [`new_sandboxed_lua`] returns a state plus a resettable clock so a persistent
//! scripting host can re-arm the budget before each top-level Lua entry point.

use mrgd_core::sync::Mutex;
use std::sync::Arc;
use std::thread::ThreadId;
use std::time::Duration;

use mlua::{HookTriggers, Lua, VmState};

/// Default ceiling on the whole Lua state memory, in bytes. Plugin scripts are small
/// data/logic chunks; a table/string allocation past this is a misbehaving plugin.
pub const SANDBOX_MEMORY_LIMIT_BYTES: usize = 128 * 1024 * 1024; // 128 MiB

/// Default processor-time budget for one sandboxed chunk. A runaway loop is interrupted
/// shortly after this elapses by the instruction hook.
pub const SANDBOX_TIME_LIMIT: Duration = Duration::from_secs(5);

/// Instruction-hook cadence (VM instructions between deadline checks). Small enough
/// that a tight busy-loop is interrupted within the time budget; large enough to keep
/// hook overhead low for normal scripts.
pub const SANDBOX_HOOK_INSTRUCTIONS: u32 = 10_000;

/// Tunable ceilings for one sandbox run. Production uses the [`SANDBOX_*`] constants via
/// [`SandboxLimits::default`]; tests use smaller values to prove the barriers quickly.
#[derive(Clone, Copy, Debug)]
pub struct SandboxLimits {
    /// Hard cap on Lua state allocations, in bytes.
    pub memory_bytes: usize,
    /// Processor time of the running thread before the instruction hook aborts the chunk.
    pub time_limit: Duration,
    /// VM instructions between instruction-hook callbacks.
    pub hook_instructions: u32,
}

impl Default for SandboxLimits {
    fn default() -> Self {
        Self {
            memory_bytes: SANDBOX_MEMORY_LIMIT_BYTES,
            time_limit: SANDBOX_TIME_LIMIT,
            hook_instructions: SANDBOX_HOOK_INSTRUCTIONS,
        }
    }
}

/// Globals removed from untrusted scripts. `io`/`os` give file/process access,
/// `package`/`require`/`dofile`/`loadfile`/`load` load more code from disk, and the rest
/// are network/socket entry points (vanilla Lua loads no socket library, but clear the
/// common names defensively). Indexing or calling a removed global is a normal Lua
/// runtime error, which mlua returns to the host instead of panicking.
const DISABLED_GLOBALS: &[&str] = &[
    "io",
    "os",
    "package",
    "require",
    "dofile",
    "loadfile",
    "load",
    "loadstring",
    "socket",
    "http",
    "https",
    "network",
    "luasocket",
    // The instruction hook is per thread: a coroutine's loop is never interrupted.
    "coroutine",
];

// lock_down:start
//   purpose: Remove file/process/module-loader/network globals from a fresh Lua state.
//   input:   initialized Lua state with the standard libraries loaded.
//   output:  Ok(()) after every disabled global is set to nil; mlua error on table set failure.
//   sideEffects: mutates the Lua global table only; no host filesystem or network access.
// lock_down:end
fn lock_down(lua: &Lua) -> mlua::Result<()> {
    let globals = lua.globals();
    for name in DISABLED_GLOBALS {
        globals.set(*name, mlua::Value::Nil)?;
    }
    Ok(())
}

// CONTRACT: The interrupt is an ordinary Lua error and a finalizer runs with
// hooks off, so `pcall`/`xpcall` re-raise once the budget is spent and a
// metatable with `__gc` is refused.
const GUARD: &str = r#"
local check = ...
local pcall0, xpcall0, setmetatable0 = pcall, xpcall, setmetatable
local rawget, type, error = rawget, type, error
local function after(...) check() return ... end
function pcall(...) return after(pcall0(...)) end
function xpcall(...) return after(xpcall0(...)) end
function setmetatable(t, mt)
    if type(mt) == "table" and rawget(mt, "__gc") ~= nil then
        error("sandbox: __gc is not available", 2)
    end
    return setmetatable0(t, mt)
end
"#;

// sandbox_clock:start
//   purpose: Resettable budget of processor time shared with a sandboxed Lua
//            state's instruction hook: a busy device must not refuse a script
//            that did little. A persistent host arms it before each top-level
//            Lua entry (load, hook call) so a long-lived state does not stay
//            expired from the moment it was built.
//   input:  time budget from SandboxLimits; arm() takes no input.
//   output: arm() starts a fresh budget for the calling thread; expired()
//           reports whether it has used it up. A check on another thread starts
//           that thread's budget.
//   sideEffects: mutates only the shared mark; no host filesystem or network.
// sandbox_clock:end
#[derive(Clone)]
pub struct SandboxClock {
    started: Arc<Mutex<(ThreadId, Duration)>>,
    budget: Duration,
}

impl SandboxClock {
    fn new(budget: Duration) -> Self {
        Self {
            started: Arc::new(Mutex::new(Self::now())),
            budget,
        }
    }

    fn now() -> (ThreadId, Duration) {
        (std::thread::current().id(), crate::cpu_time::current())
    }

    /// Start a fresh processor-time budget for the next Lua execution.
    pub fn arm(&self) {
        *self.started.lock().expect("sandbox clock lock poisoned") = Self::now();
    }

    fn expired(&self) -> bool {
        let mut started = self.started.lock().expect("sandbox clock lock poisoned");
        let now = Self::now();
        if started.0 != now.0 {
            *started = now;
        }
        now.1.saturating_sub(started.1) > self.budget
    }

    fn check(&self) -> mlua::Result<()> {
        if self.expired() {
            return Err(mlua::Error::RuntimeError(
                "sandbox: script time limit exceeded".to_string(),
            ));
        }
        Ok(())
    }
}

// new_sandboxed_lua:start
//   purpose: Build one sandboxed Lua state: dangerous globals removed, memory ceiling
//            set, and an instruction hook that enforces the processor-time budget. The
//            returned clock re-arms that budget before each top-level Lua entry point.
//   input:  explicit memory/time/hook limits (SandboxLimits::default in production).
//   output: the locked-down Lua state and its resettable clock; mlua error on setup.
//   sideEffects: creates a private Lua state; no server, network or filesystem.
// new_sandboxed_lua:end
pub fn new_sandboxed_lua(limits: SandboxLimits) -> mlua::Result<(Lua, SandboxClock)> {
    let lua = Lua::new();
    lock_down(&lua)?;
    lua.set_memory_limit(limits.memory_bytes)?;

    let clock = SandboxClock::new(limits.time_limit);
    let hook_clock = clock.clone();
    lua.set_hook(
        HookTriggers::new().every_nth_instruction(limits.hook_instructions),
        move |_lua, _debug| {
            hook_clock.check()?;
            Ok(VmState::Continue)
        },
    );
    let guard_clock = clock.clone();
    let check = lua.create_function(move |_, ()| guard_clock.check())?;
    clock.arm();
    lua.load(GUARD).set_name("sandbox").call::<()>(check)?;
    Ok((lua, clock))
}

// run_sandboxed_with:start
//   purpose: Execute one untrusted Lua source chunk under all sandbox barriers.
//   input:  Lua source text and explicit memory/time/hook limits.
//   output: Ok(()) if the chunk ran within limits; mlua::Error for disabled-global
//           access, memory ceiling, time ceiling, or any Lua error (never a host panic).
//   sideEffects: creates and drops a private Lua state; no server, network or filesystem.
// run_sandboxed_with:end
pub fn run_sandboxed_with(src: &str, limits: SandboxLimits) -> mlua::Result<()> {
    let (lua, clock) = new_sandboxed_lua(limits)?;
    clock.arm();
    lua.load(src).exec()
}

// run_sandboxed:start
//   purpose: Execute a chunk under the production default sandbox limits.
//   input:  Lua source text.
//   output: see run_sandboxed_with.
//   sideEffects: see run_sandboxed_with.
// run_sandboxed:end
pub fn run_sandboxed(src: &str) -> mlua::Result<()> {
    run_sandboxed_with(src, SandboxLimits::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Small limits so the barriers trigger quickly without large real allocations or
    // long waits. Memory is above the baseline Lua+stdlib state but far below the test
    // allocation; the time budget is short and the instruction hook is frequent.
    fn test_limits() -> SandboxLimits {
        SandboxLimits {
            memory_bytes: 32 * 1024 * 1024, // 32 MiB ceiling
            time_limit: Duration::from_millis(500),
            hook_instructions: 1_000,
        }
    }

    // blocked_globals:start
    //   purpose: Dangerous globals (io/os/loaders/package) are unavailable; using one is
    //            a returned Lua runtime error, not a host panic.
    // blocked_globals:end
    #[test]
    fn blocked_globals_are_unavailable() {
        let bad_scripts = [
            "return io.open('/etc/hosts')",
            "return os.execute('echo no')",
            "return require('os')",
            "return dofile('/etc/hosts')",
            "return loadfile('/etc/hosts')",
            "return package.loaded",
        ];
        for src in bad_scripts {
            let res = run_sandboxed_with(src, test_limits());
            assert!(res.is_err(), "expected denied global to error: {src}");
        }
    }

    // memory_ceiling:start
    //   purpose: An allocation past the mlua memory limit is rejected with an error.
    // memory_ceiling:end
    #[test]
    fn allocation_over_memory_ceiling_is_rejected() {
        // Request a string far larger than the 32 MiB state ceiling. The capped
        // allocator fails the allocation; Lua raises a memory error instead of
        // consuming the requested size.
        let src = "local s = string.rep('a', 256 * 1024 * 1024); return #s";
        let err = run_sandboxed_with(src, test_limits())
            .expect_err("over-limit allocation must return an error, not run");
        assert!(!err.to_string().is_empty(), "memory error should carry a message");
    }

    // CONTRACT: One processor shared with eight spinning threads: the chunk
    // takes several times its budget by the wall clock and a third of it by its
    // own processor time, so it must finish.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_loaded_processor_does_not_run_out_the_time_ceiling() {
        use std::sync::atomic::{AtomicBool, Ordering};
        std::thread::spawn(|| {
            let chunk = "local x = 0 for i = 1, 20000000 do x = x + i end";
            let free = SandboxLimits {
                time_limit: Duration::from_secs(600),
                ..SandboxLimits::default()
            };
            let from = crate::cpu_time::current();
            run_sandboxed_with(chunk, free).expect("calibration");
            let own = crate::cpu_time::current() - from;
            // SAFETY: a zeroed set is empty; 0 means this thread.
            unsafe {
                let cpu = libc::sched_getcpu() as usize;
                let mut one: libc::cpu_set_t = std::mem::zeroed();
                libc::CPU_SET(cpu, &mut one);
                assert_eq!(libc::sched_setaffinity(0, std::mem::size_of_val(&one), &one), 0);
            }
            let stop = Arc::new(AtomicBool::new(false));
            let spinners: Vec<_> = (0..8)
                .map(|_| {
                    let stop = stop.clone();
                    std::thread::spawn(move || while !stop.load(Ordering::Relaxed) {})
                })
                .collect();
            let limits = SandboxLimits {
                time_limit: own * 3,
                ..SandboxLimits::default()
            };
            let from = std::time::Instant::now();
            let done = run_sandboxed_with(chunk, limits);
            let took = from.elapsed();
            stop.store(true, Ordering::Relaxed);
            spinners.into_iter().for_each(|s| s.join().expect("spinner"));
            done.expect("the processor was shared, not used up by the chunk");
            assert!(took > own * 3, "not loaded: {took:?} for {own:?}");
        })
        .join()
        .expect("loaded run");
    }

    // time_ceiling:start
    //   purpose: A busy infinite loop is interrupted by the instruction hook with a
    //            clear time-limit error.
    // time_ceiling:end
    #[test]
    fn busy_loop_is_interrupted_by_time_ceiling() {
        let src = "while true do end";
        let err = run_sandboxed_with(src, test_limits())
            .expect_err("runaway loop must be interrupted");
        let msg = err.to_string();
        assert!(
            msg.contains("time limit"),
            "expected clear time-limit error, got: {msg}"
        );
    }

    // safe_script:start
    //   purpose: A normal compute-only plugin script (math/string/table, loops) runs.
    // safe_script:end
    #[test]
    fn safe_compute_script_runs() {
        let src = r#"
            local sum = 0
            for i = 1, 1000 do sum = sum + i end
            assert(sum == 500500)
            local s = string.format("n=%d", sum)
            assert(s == "n=500500")
            return sum
        "#;
        run_sandboxed_with(src, test_limits()).expect("safe script should run within limits");
    }

    // CONTRACT: The script ends with an error within the budget; the run is on
    // its own thread so an escaped loop fails the test instead of hanging it.
    fn ends(src: &'static str) {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(run_sandboxed_with(src, test_limits()).is_err());
        });
        let refused = rx
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|_| panic!("escaped the time ceiling: {src}"));
        assert!(refused, "ran without an error: {src}");
    }

    #[test]
    fn a_loop_in_a_coroutine_is_interrupted() {
        ends("coroutine.wrap(function() while true do end end)()");
    }

    #[test]
    fn a_protected_call_cannot_swallow_the_time_ceiling() {
        ends("while true do pcall(function() while true do end end) end");
        ends(
            "while true do xpcall(function() while true do end end, function(e) return e end) end",
        );
        ends("while true do pcall(pcall, function() while true do end end) end");
    }

    #[test]
    fn a_finalizer_cannot_run_past_the_time_ceiling() {
        ends("setmetatable({}, { __gc = function() while true do end end }) collectgarbage()");
    }

    #[test]
    fn protected_calls_and_metatables_still_work() {
        let src = r#"
            local ok, a, b = pcall(function() return nil, 2 end)
            assert(ok and a == nil and b == 2)
            local no, why = pcall(error, "x", 0)
            assert(not no and why == "x")
            local t = setmetatable({}, { __index = function() return 7 end })
            assert(t.any == 7)
        "#;
        run_sandboxed_with(src, test_limits()).expect("ordinary use is untouched");
    }
}
