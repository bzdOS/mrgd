// START_AI_HEADER
// MODULE: src/heap_survey.rs
// PURPOSE: Heap attribution for the "live hub mirror" node profile. Loads a real node
//          data-dir — the prod sudo-copy — through the SAME replay path the node runs
//          at start (`AppState::with_server_name`, which reads the retention caps from
//          the env, then `persist::replay_from_dir`), then walks every resident
//          structure and prints its retained-byte total: room_state, room_timeline,
//          RoomLog (the CRDT set), redactions, device/OTK keys, to_device, accounts,
//          aliases, room_secrets — next to the process peak RSS (getrusage) and an
//          alloc-overhead residual. This is the real-data counterpart of the synthetic
//          `leak_survey_test.rs`: that test counts ENTRIES per operation in an in-memory
//          state; this binary measures BYTES per structure after replaying an actual
//          data-dir. One profile per process: peak RSS is monotonic, so caps are swept
//          by re-running the binary with different env caps, never by re-replaying
//          inside one process (a second replay would inherit the first run's peak).
//          Order of operations matters and is deliberate: RSS is read AFTER replay
//          (+ optional RoomLog collection) but BEFORE the per-room `RoomLog::delta()`
//          clone the byte walk needs, so the tool's own measurement allocations do not
//          inflate the RSS figure it is reporting.
//          The per-map walks live in src/map_gauges.rs, shared with the SIGUSR2
//          memprobe line: the profile and the probe sum the same rows, so they cannot
//          report two different numbers for one memory.
// DEPENDENCIES: mrgd lib (state::AppState, persist::replay_from_dir), serde_json, libc, std
// PUBLIC_API: run() subcommand of matrix-hs (probe heap-survey)
// END_AI_HEADER

//! ```sh
//! # unlimited baseline (the 1.5 GB "live mirror" profile):
//! MATRIX_HS_TIMELINE_MAX_EVENTS=0 MATRIX_HS_ROOMLOG_MAX_EVENTS=0 \
//!   MATRIX_HS_REDACTIONS_MAX_ENTRIES=0 heap-survey /var/db/copy baseline
//!
//! # one capped profile:
//! MATRIX_HS_TIMELINE_MAX_EVENTS=1000 MATRIX_HS_ROOMLOG_MAX_EVENTS=10000 \
//!   MATRIX_HS_REDACTIONS_MAX_ENTRIES=2000 heap-survey /var/db/copy capped
//! ```
//!
//! Exit codes: 0 = surveyed, 2 = bad invocation (missing data-dir argument).

use std::path::PathBuf;

use crate::map_gauges::{self, value_bytes};
use mrgd::persist::replay_from_dir;
use mrgd::state::AppState;

// rss_bytes:start
//   purpose: Peak resident set size of this process in bytes, from getrusage(RUSAGE_SELF).
//            Covers every thread. Portable: /proc is absent on FreeBSD.
//            UNIT NOTE: this platform's `ru_maxrss` is reported in KILOBYTES (the raw
//            value for the unlimited baseline is 1_604_400 → 1.53 GB, matching the prod
//            procstat "anon 1.48 GB / start ~1.2 GB RSS" figure the survey must
//            reproduce; bytes would read 1.5 MB, which is impossible for a >1 GB load).
//            The repo's growset_converge notes the same kB unit. Multiplied by 1024 here
//            so every reported figure is bytes regardless of platform.
//   input:  none
//   output: Option<u64> — peak RSS in bytes, None if getrusage failed
//   sideEffects: none
// rss_bytes:end
#[cfg(unix)]
fn rss_bytes() -> Option<u64> {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: ru is a valid writable rusage; RUSAGE_SELF needs no other state.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    if rc == 0 {
        Some(ru.ru_maxrss.max(0) as u64 * 1024)
    } else {
        None
    }
}

// fmt_mb:start
//   purpose: Render a byte count as a fixed-width MB string (1 decimal) for the table.
//   input:  b — bytes
//   output: String like "1234.5"
//   sideEffects: none
// fmt_mb:end
fn fmt_mb(b: u64) -> String {
    format!("{:>10.1}", b as f64 / (1024.0 * 1024.0))
}

pub fn run(args: &[String]) {
    if args.is_empty() {
        eprintln!("usage: matrix-hs probe heap-survey <data_dir> [profile_label]");
        eprintln!("       caps read from MATRIX_HS_TIMELINE_MAX_EVENTS /");
        eprintln!("       MATRIX_HS_ROOMLOG_MAX_EVENTS / MATRIX_HS_REDACTIONS_MAX_ENTRIES");
        std::process::exit(2);
    }
    let data_dir = PathBuf::from(&args[0]);
    if !data_dir.is_dir() {
        eprintln!("heap-survey: data dir does not exist or is not a directory: {}", data_dir.display());
        std::process::exit(2);
    }
    let label = args.get(1).cloned().unwrap_or_else(|| "run".to_string());

    let cap_tl = env_usize("MATRIX_HS_TIMELINE_MAX_EVENTS");
    let cap_rl = env_usize("MATRIX_HS_ROOMLOG_MAX_EVENTS");
    let cap_rd = env_usize("MATRIX_HS_REDACTIONS_MAX_ENTRIES");
    let cap_rw = env_usize("MATRIX_HS_ROOMLOG_RAM_WINDOW");

    // Same construction the node uses at start: caps from env, then the real replay.
    let state = AppState::with_server_name("survey.local".to_string());
    match replay_from_dir(&state, &data_dir) {
        Ok(()) => {}
        Err(e) => {
            eprintln!("heap-survey: replay of {} failed: {e}", data_dir.display());
            std::process::exit(2);
        }
    }

    // The roomlog GC cap is applied by collect_room_log on live writes, NOT during
    // replay — replay re-adds everything the journal holds and only the on-disk GC
    // watermark prunes. So to report what ROOMLOG_MAX_EVENTS actually saves, run the
    // same collection the steady state would run, once per room, then read RSS.
    if state.roomlog_max_events > 0 {
        let ids: Vec<String> = state.lock_rooms().keys().cloned().collect();
        for id in ids {
            state.collect_room_log(&id);
        }
    }

    // RSS captured here: after replay + collection, before the clone-based byte walk,
    // so the walk's transient RoomLog::delta() clones do not pollute this figure.
    let peak_rss = rss_bytes();

    // ── byte walk (after RSS) ────────────────────────────────────────────────
    // The per-map walks live in src/map_gauges.rs, shared with the SIGUSR2
    // memprobe line: the probe and this profile must print the same number for
    // the same memory, so neither keeps its own formula.
    let tl_rows = map_gauges::timeline_rows(&state);
    let (tl_count, tl_bytes) = map_gauges::totals(&tl_rows);
    let mut top_rooms: Vec<(String, usize)> =
        tl_rows.into_iter().map(|r| (r.key, r.bytes)).collect();

    let (st_count, st_bytes) = map_gauges::totals(&map_gauges::room_state_rows(&state));

    // RoomLog (the rooms map): RoomLog.events is private; the shared walk sizes the
    // PDUs a delta materialises, per room, so the transient clone stays bounded.
    let (log_count, log_bytes) = map_gauges::totals(&map_gauges::roomlog_rows(&state));

    // redactions: keyed by target event_id.
    let (red_count, red_bytes) = map_gauges::totals(&map_gauges::redaction_rows(&state));

    // device / OTK keys + cross-signing: node-local, only populated by keys/upload and
    // the replayed key-backup journals (absent in this copy → expected 0).
    let (dk_count, dk_bytes) = {
        let m = state.e2ee.device_keys.lock().map(|g| g.len()).unwrap_or(0);
        let b: usize = state
            .e2ee
            .device_keys
            .lock()
            .map(|g| {
                g.iter()
                    .map(|(k, v)| k.0.capacity() + k.1.capacity() + value_bytes(v))
                    .sum()
            })
            .unwrap_or(0);
        (m, b)
    };
    let (otk_count, otk_bytes) = {
        match state.e2ee.device_otks.lock() {
            Ok(g) => {
                let mut n = 0usize;
                let mut b = 0usize;
                for ((u, d), inner) in g.iter() {
                    n += inner.len();
                    b += u.capacity() + d.capacity();
                    for (k, v) in inner.iter() {
                        b += k.capacity() + value_bytes(v) + 32;
                    }
                }
                (n, b)
            }
            Err(_) => (0, 0),
        }
    };

    // to_device queue (undelivered), accounts, aliases, room_secrets, pending_invites.
    let td_count = map_gauges::to_device_queue_len(&state);
    let acc_count = state.users.lock().map(|g| g.len()).unwrap_or(0);
    let alias_count = state.aliases.lock().map(|g| g.len()).unwrap_or(0);
    let secret_count = state.room_secrets.lock().map(|g| g.len()).unwrap_or(0);

    // intern cache: the Arc<str> intern cache is NOT part of the per-entry
    // byte walk above; report its total retained bytes explicitly.
    let intern_total = mrgd::state::intern_cache_total_bytes();

    let struct_total =
        tl_bytes + st_bytes + log_bytes + red_bytes + dk_bytes + otk_bytes + intern_total;

    let peak = peak_rss.unwrap_or(0);
    let overhead = if peak > struct_total as u64 {
        peak - struct_total as u64
    } else {
        0
    };

    top_rooms.sort_by(|a, b| b.1.cmp(&a.1));

    mrgd_core::wall_println!(
        "[matrix-hs] heap-survey profile=\"{label}\" dir={}",
        data_dir.display()
    );
    println!("  caps: timeline={cap_tl} roomlog={cap_rl} redactions={cap_rd} ram_window={cap_rw}");
    println!("  struct                     count        MB  (retained est.)");
    println!(
        "  room_timeline           {tl_count:>10}   {}",
        fmt_mb(tl_bytes as u64)
    );
    println!(
        "  RoomLog                 {log_count:>10}   {}",
        fmt_mb(log_bytes as u64)
    );
    println!(
        "  room_state              {st_count:>10}   {}",
        fmt_mb(st_bytes as u64)
    );
    println!(
        "  redactions              {red_count:>10}   {}",
        fmt_mb(red_bytes as u64)
    );
    println!(
        "  intern-cache:           n/a          {} total bytes",
        intern_total
    );
    println!(
        "  device_keys             {dk_count:>10}   {}",
        fmt_mb(dk_bytes as u64)
    );
    println!(
        "  device_otks             {otk_count:>10}   {}",
        fmt_mb(otk_bytes as u64)
    );
    println!("  to_device_queue         {td_count:>10}");
    println!("  accounts                {acc_count:>10}");
    println!("  aliases                 {alias_count:>10}");
    println!("  room_secrets            {secret_count:>10}");
    println!("  ---");
    println!(
        "  SUM_STRUCTURAL          (count n/a)   {}",
        fmt_mb(struct_total as u64)
    );
    println!("  PEAK_RSS_B              {}", peak);
    println!("  PEAK_RSS_MB             {}", fmt_mb(peak));
    println!("  ALLOC_OVERHEAD_MB       {}", fmt_mb(overhead));
    println!("  top rooms by timeline MB:");
    for (r, b) in top_rooms.iter().take(5) {
        println!("    {} {}", fmt_mb(*b as u64), r);
    }
}

// env_usize:start
//   purpose: Read an unsigned env var; 0 when unset/unparseable. Mirrors the lib's own
//            *_from_env helpers so the printed cap matches what the state actually used.
//   input:  name — env var
//   output: usize
//   sideEffects: reads an environment variable
// env_usize:end
fn env_usize(name: &str) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}
