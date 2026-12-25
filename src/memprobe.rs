// START_AI_HEADER
// MODULE: matrix-hs/src/memprobe.rs
// PURPOSE: On-demand allocator statistics for a RUNNING server, sampled by signal.
//
// WHY THIS EXISTS, and why it is a signal and not a log line. The question it
// answers cannot be answered from outside the process: RSS conflates the live
// set with pages the allocator still holds, and the allocator's own view of the
// live set is not visible to any external tool. Asking the allocator means
// calling mallctl from inside, which means code in the server.
//
//   MATRIX_HS_MEMPROBE_LOG=<path>   enable; unset → this module does nothing
//   kill -USR2 <pid>                 append one sample line
//
// The line is CSV, one row per sample:
//   epoch_s,seq,trigger,allocated,resident,mapped,retained,
//   arenas,dirty_purged,dirty_npurge,muzzy_purged,muzzy_npurge,
//   dirty_decay_ms,muzzy_decay_ms,metadata,active,dirty,
//   td_seen,typing_outer,uia_sessions,
//   tl_len,tl_bytes,rl_len,rl_bytes,st_len,st_bytes,rd_len,tdq_len
// allocated/resident/mapped/retained are bytes, from the four top-level stats
// mallctls. The rest is per-arena, summed over the arenas that answer. trigger
// is "start" for the row written at install time and "usr2" afterwards, so a
// row can always be placed.
//
// THE LAST THREE, and why they exist. td_seen, typing_outer and uia_sessions
// are the sizes of the three structures the soak recorder's banner used to list
// as "not observable from outside the process" (to_device_seen, the typing
// map's OUTER room keys, uia_sessions). They are read from the AppState that
// main() registers with watch(); until watch() runs the cells are EMPTY, never
// 0 — an unregistered gauge is missing, not a measured zero. They are appended
// at the END so columns 1-17 keep the positions they have in every row already
// recorded in the field.
//
// THE LAST THREE COLUMNS, and why they are empty-able. metadata and active are
// the top-level stats mallctls of the same names; on this node both answer and
// both are BYTES, measured rather than assumed: a probe on this host read
// allocated 28672, active 32768, resident 7942144, mapped 8421376,
// metadata 7931888, which only orders correctly if active and metadata are
// bytes (active as pages would be 128 MiB against an 7.9 MiB resident, which is
// impossible). dirty is read as a top-level name on purpose even though this
// build does not have it -- the same probe returned ENOENT for stats.dirty, for
// stats.arenas.0.dirty and for stats.arenas.0.ndirty, while
// stats.arenas.0.pdirty does answer and is in PAGES. So the dirty cell is EMPTY
// here, never 0: a name this build lacks must not be indistinguishable from a
// real zero, which is the whole reason the per-arena walk above tolerates ENOENT.
// What the three columns are FOR: window #6 left a structural floor of roughly
// 0.9 MiB (mapped minus allocated, on a fresh room, with no replay) and spikes
// whose epochs are not periodic, and neither fact can be attributed to a part of
// the allocator from the four totals alone. metadata is what the allocator holds
// for its own bookkeeping, active is the extent set it is actively using, and
// dirty would be the pages awaiting decay -- the three candidates for a floor
// that does not shrink with the live set.
//
// These three are appended at the END, so columns 1-14 keep the positions they
// have in every row already recorded in the field; an older series file still
// lines up with a newer reader for those columns.
//
// THE MAP GAUGES, and why they come from the survey's own walk. tl_len/tl_bytes,
// rl_len/rl_bytes, st_len/st_bytes, rd_len and tdq_len are the entry counts and
// retained-byte estimates of room_timeline, RoomLog, room_state, redactions and
// the undelivered to-device queue. They are produced by src/map_gauges.rs, the
// exact rows `probe heap-survey` sums: a second formula would print a second
// number for one memory, and the difference between the two columns would be
// read as a change that never happened. Appended at the END for the same reason
// as the columns above, and EMPTY (never 0) until watch() registers a server.
//
// THE COUNTER THAT IS MISSING, and it matters. "How many dirty pages is the
// allocator holding right now" is what a decay change is supposed to move, and
// this build exposes no mallctl name for it: stats.arenas.N.dirty, .ndirty,
// .purge, .decaying and .decay.dirty.npages are all absent (ENOENT), while
// .dirty_purged, .dirty_npurge, .muzzy_purged, .muzzy_npurge, .dirty_decay_ms
// and .muzzy_decay_ms all answer. So the row carries the purge counters and the
// decay settings, which is what a decay decision can actually be argued from:
// with muzzy_decay_ms=0 the clean extents are handed back with MADV_FREE, and
// muzzy_purged counts how much of that the kernel has taken. A name that this
// build does not have reads as absent and contributes nothing -- never as a
// zero, which would be indistinguishable from a real zero.
//
// WHY THE WORK HAPPENS ON A THREAD AND NOT IN THE HANDLER. The handler does one
// atomic store and returns. mallctl() takes allocator-internal locks, and a
// signal delivered while another thread holds one of those locks would make the
// handler wait for a lock that cannot be released until the handler returns —
// a self-deadlock, not a slow path. A store is async-signal-safe; mallctl is not.
// The thread polls the flag, so a signal that arrives while it is mid-sample is
// not lost: the flag is still set and the next poll samples again.
//
// MEASUREMENT ONLY. Nothing here changes a request path, an allocation site, or
// a configuration default, and with the variable unset the module is a single
// environment lookup that returns. There is no code path in which installing it
// alters what the server does.
//
// jemalloc is linked into libc on the platforms this binary targets, so mallctl
// is reached as a plain libc symbol. Declaring it here rather than through a
// crate keeps the delta to this one file and adds no dependency; a wrong or
// absent mallctl would fail the asserts below loudly at first sample instead of
// writing a plausible-looking row of zeroes.
// DEPENDENCIES: libc (mallctl, signal)
// PUBLIC_API: install, watch
// END_AI_HEADER

use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::raw::c_void;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use mrgd_core::sync::Mutex;
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::map_gauges;
use mrgd::state::AppState;

const MALLCTL_EPOCH_RENEW: u64 = 1;
/// Per-arena extents are read for this many arenas; more than this and a single
/// sample stops being cheap. A server with more arenas than this still reports
/// the four top-level numbers, and `arenas` in the row says how many were read.
const MAX_ARENAS: usize = 64;

static TRIGGERED: AtomicBool = AtomicBool::new(false);
static SEQ: AtomicU64 = AtomicU64::new(0);
static LOG: OnceLock<Mutex<File>> = OnceLock::new();

/// The server whose maps the sampler reports. Registered by main() after
/// build_state(); unset leaves every gauge cell EMPTY, never 0 — a gauge nobody
/// registered is missing, not a measured zero.
static GAUGES: OnceLock<Arc<AppState>> = OnceLock::new();

/// A NUL-terminated name for mallctl. The names are compile-time constants in
/// this file, so an interior NUL is a bug here, not an input to handle.
fn ctl_name(name: &str) -> CString {
    CString::new(name).expect("mallctl name has no interior NUL")
}

/// Read one size_t-valued mallctl. `None` when the platform has no such counter,
/// which is a normal outcome for the per-arena names rather than a failure.
fn size_stat(name: &str) -> Option<u64> {
    let cn = ctl_name(name);
    unsafe {
        // stats.* is cached: the epoch has to be renewed for a read to see the
        // current numbers rather than the last refreshed snapshot.
        let epoch = MALLCTL_EPOCH_RENEW;
        let elen = std::mem::size_of::<u64>();
        if libc::mallctl(
            ctl_name("epoch").as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &epoch as *const u64 as *mut c_void,
            elen,
        ) != 0
        {
            return None;
        }
        let mut out: u64 = 0;
        let mut len = std::mem::size_of::<u64>();
        if libc::mallctl(
            cn.as_ptr(),
            &mut out as *mut u64 as *mut c_void,
            &mut len,
            std::ptr::null_mut(),
            0,
        ) != 0
        {
            return None;
        }
        Some(out)
    }
}

fn required(name: &str) -> u64 {
    size_stat(name).unwrap_or_else(|| panic!("mallctl {name} is required by memprobe but unavailable"))
}

/// One CSV field for a counter that this build may not have: the number, or an
/// EMPTY field when the name is absent. Empty and 0 are different facts — a
/// missing counter is missing, and writing 0 for it would put a number in the
/// data that no allocation ever produced.
fn opt_field(v: Option<u64>) -> String {
    match v {
        Some(n) => n.to_string(),
        None => String::new(),
    }
}

extern "C" fn on_sigusr2(_sig: i32) {
    // The only thing that happens in signal context.
    TRIGGERED.store(true, Ordering::SeqCst);
}

// map_gauge_fields:start
//   purpose: The eight map-gauge cells in CSV order: timeline (len, bytes),
//            RoomLog (len, bytes), room_state (len, bytes), redactions (len),
//            to-device queue (len). Every number comes from src/map_gauges.rs,
//            the same rows `probe heap-survey` sums, so the probe and the
//            profile cannot disagree about one memory.
//   input:  state
//   output: [tl_len, tl_bytes, rl_len, rl_bytes, st_len, st_bytes, rd_len, tdq_len]
//   sideEffects: locks each map in turn, briefly; clones one RoomLog delta per room
// map_gauge_fields:end
fn map_gauge_fields(state: &AppState) -> [u64; 8] {
    let (tl_len, tl_bytes) = map_gauges::totals(&map_gauges::timeline_rows(state));
    let (rl_len, rl_bytes) = map_gauges::totals(&map_gauges::roomlog_rows(state));
    let (st_len, st_bytes) = map_gauges::totals(&map_gauges::room_state_rows(state));
    let (rd_len, _rd_bytes) = map_gauges::totals(&map_gauges::redaction_rows(state));
    [
        tl_len as u64,
        tl_bytes as u64,
        rl_len as u64,
        rl_bytes as u64,
        st_len as u64,
        st_bytes as u64,
        rd_len as u64,
        map_gauges::to_device_queue_len(state) as u64,
    ]
}

// sample_line:start
//   purpose: Build ONE CSV row exactly as sample() appends it. Split out so the
//            gauge columns are checkable by a unit test without installing the
//            signal handler, spawning the sampler thread or writing the log:
//            the write is the only thing sample() adds.
//   input:  trigger — "start" or "usr2"; gauges — the registered server, None
//           when watch() has not run (every gauge cell then stays EMPTY)
//   output: the CSV line, ending in '\n'
//   sideEffects: reads allocator statistics (mallctl); locks each map briefly
// sample_line:end
fn sample_line(trigger: &str, gauges: Option<&AppState>) -> String {
    let allocated = required("stats.allocated");
    let resident = required("stats.resident");
    let mapped = required("stats.mapped");
    let retained = required("stats.retained");

    // Per-arena counters are summed over the arenas that answer; the first
    // arena that does not end the walk, because jemalloc numbers arenas
    // contiguously from zero.
    let (mut dirty_purged, mut dirty_npurge) = (0u64, 0u64);
    let (mut muzzy_purged, mut muzzy_npurge) = (0u64, 0u64);
    let (mut dirty_decay_ms, mut muzzy_decay_ms) = (0u64, 0u64);
    let mut arenas: u64 = 0;
    for i in 0..MAX_ARENAS {
        let probe = format!("stats.arenas.{i}.dirty_purged");
        if size_stat(&probe).is_none() {
            break;
        }
        arenas += 1;
        dirty_purged += size_stat(&format!("stats.arenas.{i}.dirty_purged")).unwrap_or(0);
        dirty_npurge += size_stat(&format!("stats.arenas.{i}.dirty_npurge")).unwrap_or(0);
        muzzy_purged += size_stat(&format!("stats.arenas.{i}.muzzy_purged")).unwrap_or(0);
        muzzy_npurge += size_stat(&format!("stats.arenas.{i}.muzzy_npurge")).unwrap_or(0);
        dirty_decay_ms = size_stat(&format!("stats.arenas.{i}.dirty_decay_ms")).unwrap_or(dirty_decay_ms);
        muzzy_decay_ms = size_stat(&format!("stats.arenas.{i}.muzzy_decay_ms")).unwrap_or(muzzy_decay_ms);
    }

    // The three top-level totals the four above cannot break down. Read through
    // size_stat (not `required`): each is a name this build may not carry, and
    // an absent one must reach the row as an empty cell rather than a zero or a
    // panic on a probe whose whole purpose is to keep running.
    let metadata = size_stat("stats.metadata");
    let active = size_stat("stats.active");
    let dirty = size_stat("stats.dirty");

    // Per-structure gauges: the maps the recorder's banner used to list as "not
    // observable from outside the process", plus the map gauges. Read from the
    // registered AppState; EMPTY when none was registered, so a missing gauge can
    // never be read as a flat zero.
    let (td_seen, typing_outer, uia_sessions) = match gauges {
        Some(state) => {
            let (td, ty, uia) = state.memprobe_struct_gauges();
            (Some(td as u64), Some(ty as u64), Some(uia as u64))
        }
        None => (None, None, None),
    };
    let maps: [Option<u64>; 8] = match gauges {
        Some(state) => map_gauge_fields(state).map(Some),
        None => [None; 8],
    };

    let epoch_s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let seq = SEQ.fetch_add(1, Ordering::SeqCst);
    format!(
        "{epoch_s},{seq},{trigger},{allocated},{resident},{mapped},{retained},\
{arenas},{dirty_purged},{dirty_npurge},{muzzy_purged},{muzzy_npurge},{dirty_decay_ms},{muzzy_decay_ms},\
{},{},{},{},{},{},\
{},{},{},{},{},{},{},{}\n",
        opt_field(metadata),
        opt_field(active),
        opt_field(dirty),
        opt_field(td_seen),
        opt_field(typing_outer),
        opt_field(uia_sessions),
        opt_field(maps[0]),
        opt_field(maps[1]),
        opt_field(maps[2]),
        opt_field(maps[3]),
        opt_field(maps[4]),
        opt_field(maps[5]),
        opt_field(maps[6]),
        opt_field(maps[7]),
    )
}

fn sample(trigger: &str) {
    let log = match LOG.get() {
        Some(f) => f,
        None => return,
    };
    let line = sample_line(trigger, GAUGES.get().map(|state| state.as_ref()));
    if let Ok(mut f) = log.lock() {
        let _ = f.write_all(line.as_bytes());
        let _ = f.flush();
    }
    eprintln!("[memprobe] {line}");
}

// install:start
//   purpose: Install the SIGUSR2 handler and sampler thread when MATRIX_HS_MEMPROBE_LOG names a
//            writable file.
//   input:  env MATRIX_HS_MEMPROBE_LOG
//   output: None when the probe is active (owns SIGUSR2), Some(reason) when inactive
//   sideEffects: opens the log file, installs a signal handler, spawns the memprobe thread
// install:end
/// Install the handler and the sampler thread. A no-op unless
/// MATRIX_HS_MEMPROBE_LOG names a writable file; that variable is the only
/// switch, so a deployment that does not set it runs exactly the code it ran
/// before this module existed.
///
/// Returns None when the probe is active (it owns SIGUSR2), or Some(reason) when
/// it is not, so the caller can still keep SIGUSR2 from killing the process.
pub fn install() -> Option<String> {
    let path = match std::env::var("MATRIX_HS_MEMPROBE_LOG") {
        Ok(p) if !p.is_empty() => p,
        _ => return Some("MATRIX_HS_MEMPROBE_LOG not set".to_string()),
    };
    let file = match OpenOptions::new().create(true).append(true).open(&path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("[memprobe] disabled: cannot open {path}: {e}");
            return Some(format!("cannot open probe log: {e}"));
        }
    };
    if LOG.set(Mutex::new(file)).is_err() {
        return None; // already installed
    }
    // SAFETY: on_sigusr2 performs one relaxed-ordered atomic store on a static,
    // which is async-signal-safe; signal() is called before any request is
    // served, from the main task, and its return value is only used to notice a
    // refusal to install.
    let prev = unsafe { libc::signal(libc::SIGUSR2, on_sigusr2 as *const () as libc::sighandler_t) };
    if prev == libc::SIG_ERR {
        eprintln!("[memprobe] disabled: cannot install SIGUSR2 handler");
        return Some("cannot install SIGUSR2 handler".to_string());
    }
    std::thread::Builder::new()
        .name("memprobe".into())
        .spawn(|| {
            sample("start");
            loop {
                std::thread::sleep(std::time::Duration::from_millis(500));
                if TRIGGERED.swap(false, Ordering::SeqCst) {
                    sample("usr2");
                }
            }
        })
        .map(|_| ())
        .unwrap_or_else(|e| eprintln!("[memprobe] disabled: cannot spawn sampler: {e}"));
    None
}

// watch:start
//   purpose: Register the server whose three blind maps the sampler reports.
//            Called from main() right after build_state(), before any traffic.
//            install() stays callable without it, and the three gauge cells stay
//            empty until this runs. Set-once: a second call is ignored.
//   input:  state — the Arc<AppState> the process serves from
//   output: none
//   sideEffects: stores the Arc in a OnceLock; it lives as long as the process,
//                the same lifetime as the server it points at
// watch:end
pub fn watch(state: Arc<AppState>) {
    let _ = GAUGES.set(state);
}

#[cfg(test)]
mod tests {
    use super::*;
    use mrgd::state::StateEvent;
    use mrgd::substrate::matrix_events::Pdu;
    use serde_json::json;

    // memprobe_gauges: the check behind the map columns. A fixture server with
    // traffic in every map the line reports, then sample_line() -- the exact row
    // sample() appends (sample() only writes it). Each gauge must be the
    // fixture's count and each byte gauge must be > 0: a column that always
    // reads 0 or empty would look like a flat structure in every soak row.
    #[test]
    fn memprobe_gauges() {
        let state = AppState::new();
        for i in 0..3 {
            state.append_room_timeline(
                "!gauges:test",
                json!({
                    "event_id": format!("$timeline{i}"),
                    "type": "m.room.message",
                    "sender": "@alice:test",
                    "origin_server_ts": 1_000 + i,
                    "content": { "body": format!("hello {i}") },
                }),
            );
        }
        state
            .room_state
            .lock()
            .expect("room_state lock")
            .entry("!gauges:test".to_string())
            .or_default()
            .push(StateEvent {
                event_type: "m.room.name".to_string(),
                state_key: String::new(),
                sender: "@alice:test".to_string(),
                content: json!({ "name": "gauges" }),
                event_id: "$state0".to_string(),
                room_id: "!gauges:test".to_string(),
                origin_server_ts: 1_001,
            });
        state
            .mark_redacted(
                "!gauges:test",
                "$timeline0",
                json!({ "type": "m.room.redaction", "content": {} }),
            )
            .expect("redaction record");
        state
            .lock_rooms()
            .entry("!gauges:test".to_string())
            .or_default()
            .add(Pdu {
                event_id: "$pdu0".to_string(),
                room_id: "!gauges:test".to_string(),
                sender: "@alice:test".to_string(),
                kind: "m.room.message".to_string(),
                content: br#"{"body":"pdu"}"#.to_vec(),
                prev_events: Vec::new(),
                depth: 0,
                ts: 1_002,
                sig: Vec::new(),
                signer_node: String::new(),
            });
        state
            .enqueue_to_device(
                "@bob:test",
                "BOBDEV",
                "@alice:test",
                "m.room_key",
                &json!({ "session_id": "gauge" }),
                "gauges/msg-0",
            )
            .expect("to-device enqueue");

        let line = sample_line("usr2", Some(&state));
        let cells: Vec<&str> = line.trim_end_matches('\n').split(',').collect();
        assert_eq!(cells.len(), 28, "column count in: {line}");
        let gauge = |i: usize| -> u64 {
            cells[20 + i]
                .parse()
                .unwrap_or_else(|_| panic!("gauge {i} is a number in: {line}"))
        };
        assert_eq!(gauge(0), 3, "tl_len counts the three timeline events");
        assert!(gauge(1) > 0, "tl_bytes is measured, not 0");
        assert_eq!(gauge(2), 1, "rl_len counts the one RoomLog PDU");
        assert!(gauge(3) > 0, "rl_bytes is measured, not 0");
        assert_eq!(gauge(4), 1, "st_len counts the one state event");
        assert!(gauge(5) > 0, "st_bytes is measured, not 0");
        assert_eq!(gauge(6), 1, "rd_len counts the one redaction record");
        assert_eq!(gauge(7), 1, "tdq_len counts the one queued to-device message");

        // An unregistered server leaves every gauge EMPTY, never 0: a missing
        // gauge and a measured zero must stay different facts.
        let bare = sample_line("usr2", None);
        let bare_cells: Vec<&str> = bare.trim_end_matches('\n').split(',').collect();
        assert_eq!(bare_cells.len(), 28);
        assert!(
            bare_cells[17..].iter().all(|c| c.is_empty()),
            "unregistered gauges are empty in: {bare}"
        );
    }
}
