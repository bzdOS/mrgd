// START_AI_HEADER
// MODULE: crates/runtime/src/cpu_time.rs
// PURPOSE: The processor time a thread has used. Time limits on foreign code are
//          counted with it: a wall clock on a loaded device refuses work that
//          did nothing wrong.
// INTENT:  Where the system gives no such figure, `current` falls back to the
//          time since the process first asked and `of` answers None.
// DEPENDENCIES: libc (unix), kernel32 (windows)
// PUBLIC_API (crate): current, of
// END_AI_HEADER

use std::thread::JoinHandle;
use std::time::Duration;

// CONTRACT: Processor time the calling thread has used so far.
pub(crate) fn current() -> Duration {
    system::current().unwrap_or_else(|| {
        static EPOCH: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        EPOCH.get_or_init(std::time::Instant::now).elapsed()
    })
}

// CONTRACT: The same for a thread whose handle is still held; None if unknown,
// also once it has ended.
pub(crate) fn of<T>(thread: &JoinHandle<T>) -> Option<Duration> {
    system::of(thread)
}

#[cfg(unix)]
mod system {
    use super::*;
    use std::os::unix::thread::JoinHandleExt;

    fn read(clock: libc::clockid_t) -> Option<Duration> {
        // SAFETY: an all-zero timespec is valid and is only written to.
        unsafe {
            let mut at: libc::timespec = std::mem::zeroed();
            (libc::clock_gettime(clock, &mut at) == 0)
                .then(|| Duration::new(at.tv_sec as u64, at.tv_nsec as u32))
        }
    }

    pub(super) fn current() -> Option<Duration> {
        read(libc::CLOCK_THREAD_CPUTIME_ID)
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(super) fn of<T>(thread: &JoinHandle<T>) -> Option<Duration> {
        extern "C" {
            fn pthread_getcpuclockid(
                thread: libc::pthread_t,
                clock: *mut libc::clockid_t,
            ) -> libc::c_int;
        }
        let mut clock = 0;
        // SAFETY: the handle is held, so the thread id is not reused.
        let found = unsafe { pthread_getcpuclockid(thread.as_pthread_t() as _, &mut clock) };
        (found == 0).then(|| read(clock)).flatten()
    }

    #[cfg(target_vendor = "apple")]
    #[allow(deprecated)]
    pub(super) fn of<T>(thread: &JoinHandle<T>) -> Option<Duration> {
        // SAFETY: the handle is held; an all-zero info is valid and `count` is
        // its size in the units thread_info expects.
        unsafe {
            let port = libc::pthread_mach_thread_np(thread.as_pthread_t() as _);
            let mut info: libc::thread_basic_info = std::mem::zeroed();
            let mut count = (std::mem::size_of::<libc::thread_basic_info>()
                / std::mem::size_of::<libc::integer_t>()) as libc::mach_msg_type_number_t;
            let found = libc::thread_info(
                port,
                libc::THREAD_BASIC_INFO as _,
                &mut info as *mut _ as libc::thread_info_t,
                &mut count,
            );
            let time = |t: libc::time_value_t| {
                Duration::new(t.seconds as u64, t.microseconds as u32 * 1000)
            };
            (found == 0).then(|| time(info.user_time) + time(info.system_time))
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    pub(super) fn of<T>(_thread: &JoinHandle<T>) -> Option<Duration> {
        None
    }
}

#[cfg(windows)]
mod system {
    use super::*;
    use std::os::windows::io::{AsRawHandle, RawHandle};

    /// FILETIME: 100 ns units, in two halves.
    #[repr(C)]
    #[derive(Default)]
    struct Time {
        low: u32,
        high: u32,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentThread() -> RawHandle;
        fn GetThreadTimes(
            thread: RawHandle,
            created: *mut Time,
            exited: *mut Time,
            kernel: *mut Time,
            user: *mut Time,
        ) -> i32;
    }

    fn read(thread: RawHandle) -> Option<Duration> {
        let [mut created, mut exited, mut kernel, mut user]: [Time; 4] = Default::default();
        // SAFETY: a live thread handle and four valid places to write to.
        let found = unsafe {
            GetThreadTimes(
                thread,
                &mut created,
                &mut exited,
                &mut kernel,
                &mut user,
            )
        };
        let ticks = |t: &Time| u64::from(t.high) << 32 | u64::from(t.low);
        (found != 0).then(|| Duration::from_nanos((ticks(&kernel) + ticks(&user)) * 100))
    }

    pub(super) fn current() -> Option<Duration> {
        // SAFETY: returns a pseudo handle of the calling thread.
        read(unsafe { GetCurrentThread() })
    }

    pub(super) fn of<T>(thread: &JoinHandle<T>) -> Option<Duration> {
        read(thread.as_raw_handle())
    }
}

#[cfg(not(any(unix, windows)))]
mod system {
    use super::*;

    pub(super) fn current() -> Option<Duration> {
        None
    }

    pub(super) fn of<T>(_thread: &JoinHandle<T>) -> Option<Duration> {
        None
    }
}
