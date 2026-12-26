// START_AI_HEADER
// MODULE: matrix-hs/src/persist.rs
// PURPOSE: Durable append-only journal for rooms, users, and aliases.
//          When MATRIX_HS_DATA_DIR is set, every admitted event is fsynced to a
//          per-room JSON-lines file; on startup the journals are replayed to restore
//          full state without any extra coordination.
//
//          Design: CRDT-native append-log + replay.
//            - RoomLog is a grow-only set of immutable PDUs → journal = one line per PDU.
//            - Restart = replay = re-merge: idempotent by event_id (RoomLog.add is no-op
//              for duplicates, users/aliases use last-wins).
//            - Durability model: best-effort-but-loud.  On any fs error we log to stderr
//              and CONTINUE — never crash or fail the client request over a disk hiccup.
//              Rationale: losing one write beats crashing the server; the admin can
//              inspect stderr, fix the fs issue, and replay from disk at the next restart.
//            - Data dir: MATRIX_HS_DATA_DIR env.  Unset → persistence disabled (no-ops).
//
//          Journal layout under <data_dir>:
//            rooms/<sanitized_room_id>.jsonl          — one JSON line per room event
//            rooms/<sanitized_room_id>.pdumeta.jsonl  — signed-PDU metadata (internal-task), keyed
//                                                        by event_id: sig/signer_node/
//                                                        prev_events/depth.  SEPARATE from
//                                                        the client-event journal above:
//                                                        that JSON feeds room_timeline/`/sync`
//                                                        directly and is rewritten from the
//                                                        clean timeline on compaction, so it
//                                                        must never carry these extra keys.
//                                                        Absent for journals written before
//                                                        internal-task — replay falls back to the
//                                                        unsigned synthetic Pdu in that case.
//            accounts.jsonl                     — user registrations
//            aliases.jsonl                      — alias → room_id mappings
//            media/<sanitized_media_id>         — raw uploaded media bytes
//            media/<sanitized_media_id>.ct      — sibling Content-Type sidecar
//            room_key_versions.jsonl            — E2EE key-backup version lifecycle
//                                                  ops (create/update/delete), one line
//                                                  per op, replayed IN ORDER at startup —
//                                                  see AppState::persist_room_key_version_*
//                                                  and replay_room_key_versions.
//            room_key_data.jsonl                 — E2EE key-backup session-data ops
//                                                  (put/delete), same replay-in-order
//                                                  event-log model as the version journal
//                                                  above — see persist_room_key_data_*
//                                                  and replay_room_key_data. Replaying
//                                                  both journals in order reproduces the
//                                                  same etag counters as the live run
//                                                  (etag is just "count of mutations
//                                                  applied so far" per version).
//
//          Sanitization: room_id strings ("!name:server") and alias strings ("#name:server")
//          contain characters that are illegal in file names on common FS.  We percent-encode
//          the forbidden set {!, #, :, /, \, *, ?, <, >, |, "} plus NUL, and truncate at
//          200 bytes to stay well within FS limits.
//
//          Compaction: compact_room_journal drops duplicate event_id lines from a
//          journal and its pdumeta sidecar, reading the files themselves. Nothing
//          rebuilds a journal from AppState: the timeline and the RoomLog are
//          capped, and such a rebuild loses every event beyond the cap. The one
//          pass that does delete history is the RoomLog GC (prune_room_journal,
//          compact_room_pdumeta_above), bounded by its watermark; it keeps the
//          room's state set (newest line per type+state_key).
//          compact_all reads each <dir>/rooms/*.jsonl file straight off disk (NOT from
//          AppState) and compacts each one (+ its pdumeta). Triggered at startup AFTER
//          replay so that re-appended duplicates accumulated from previous runs are
//          collapsed — keeps journal growth O(unique events). Deliberately independent
//          of AppState.room_timeline's retention cap (timeline_max_events): that cap
//          bounds only the in-memory /sync read projection, never the on-disk journal —
//          coupling compaction to it would silently truncate RoomLog and room_state
//          (membership, power_levels, ...) on the second restart after enabling the cap.
//
// DEPENDENCIES: std::fs, std::io, serde_json, base64, crate::substrate::matrix_events::{Pdu,RoomLog},
//               crate::state::{AppState,StateEvent,UserRecord}
// PUBLIC_API: PersistCtx, replay_from_dir (standalone), compact_room_journal, compact_room_pdumeta,
//             compact_all, AppState persist_* helpers (incl. persist_room_pdu_meta,
//             persist_media_blob)
// END_AI_HEADER

use crate::journal_repair::journal_lines;
pub use crate::journal_repair::mend_tail;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};

use crate::state::{state_event_beats, AppState, StateEvent, UserRecord};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use crate::substrate::matrix_events::Pdu;
use serde_json::{json, Value};

// ── filename sanitiser ─────────────────────────────────────────────────────────

// sanitize_filename:start
//   purpose: Percent-encode characters that are illegal or problematic in file names
//            on common file-systems (UFS, ZFS, ext4, APFS) so that Matrix room_ids
//            like "!name:server" and aliases like "#name:server" map to safe paths.
//            Forbidden set: ! # : / \ * ? < > | " and NUL (0x00).
//            Truncated to 200 bytes to stay well within FS NAME_MAX limits.
//   input:  s — arbitrary Matrix identifier string
//   output: String — safe filename component (no path separators, ≤200 bytes)
//   sideEffects: none
pub fn sanitize_filename(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.bytes() {
        match b {
            // Percent-encode forbidden/problematic characters.
            b'!' | b'#' | b':' | b'/' | b'\\' | b'*' | b'?' | b'<' | b'>' | b'|' | b'"' | 0 => {
                out.push('%');
                out.push(char::from_digit((b >> 4) as u32, 16).unwrap_or('0'));
                out.push(char::from_digit((b & 0xf) as u32, 16).unwrap_or('0'));
            }
            // Pass safe ASCII and valid UTF-8 continuation bytes as-is.
            _ => out.push(b as char),
        }
    }
    // Truncate at 200 bytes (safe well below typical NAME_MAX=255).
    if out.len() > 200 {
        let mut end = 200;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
    }
    out
}
// sanitize_filename:end

// ── PersistCtx — the context held in AppState ─────────────────────────────────

// PersistCtx:start
//   purpose: Opaque persistence context stored inside AppState.
//            When data_dir is Some(_), journal writes are enabled.
//            When None, all persist_* methods are no-ops (pure in-memory mode,
//            preserving the behaviour of all 13 existing tests which run without
//            MATRIX_HS_DATA_DIR set).
//   input:  constructed by PersistCtx::new(data_dir: Option<PathBuf>)
//   output: PersistCtx value
//   sideEffects: if data_dir is Some, creates the directory tree on construction
pub struct PersistCtx {
    pub data_dir: Option<PathBuf>,
    /// Journal lines of what is already in memory and could not be written, in
    /// the order they must reach the disk.
    unwritten: mrgd_core::sync::Mutex<std::collections::VecDeque<(PathBuf, String)>>,
    behind: std::sync::atomic::AtomicBool,
}
// PersistCtx:end

impl PersistCtx {
    // PersistCtx::new:start
    //   purpose: Create a PersistCtx from an optional data directory path.
    //            If data_dir is Some, creates subdirectories rooms/ and the two
    //            flat journal files (accounts.jsonl, aliases.jsonl) on-demand.
    //   input:  data_dir — Some(path) to enable persistence; None for in-memory mode
    //   output: PersistCtx
    //   sideEffects: may create directories and files if data_dir is Some
    pub fn new(data_dir: Option<PathBuf>) -> Self {
        if let Some(ref dir) = data_dir {
            // Best-effort: create directory structure.  Errors are printed but not fatal.
            // What is here is closed to other accounts, and so is what older
            // versions left.
            if let Err(e) = mrgd_core::durable::create_private_dir(&dir.join("rooms")) {
                eprintln!(
                    "matrix-hs persist: private directory {}: {e}",
                    dir.display()
                );
            }
            // One that cannot be closed is said, and the node starts.
            if let Err(e) = mrgd_core::durable::close_to_others(dir) {
                eprintln!("matrix-hs persist: {}: {e}", dir.display());
            }
        }
        PersistCtx { data_dir, unwritten: Default::default(), behind: Default::default() }
    }
    // PersistCtx::new:end

    // PersistCtx::enabled:start
    //   purpose: Return true when persistence is active (data_dir is set).
    //   input:  none
    //   output: bool
    //   sideEffects: none
    pub fn enabled(&self) -> bool {
        self.data_dir.is_some()
    }
    // PersistCtx::enabled:end
}

// ── low-level append helpers ───────────────────────────────────────────────────

/// The journal of deactivations and revocation epochs, in the data directory.
pub const ACCOUNT_STATE_JOURNAL: &str = "account_state.jsonl";

// off_executor:start
//   purpose: Run blocking disk work without costing the async runtime a worker.
//            persist_* are plain fns called straight from axum handlers, i.e. on
//            tokio workers. append_line holds one process-wide mutex across
//            write+fdatasync, so when a single fsync stalls on a busy disk every
//            handler that journals queues on that mutex and parks its worker; once
//            all workers are parked nothing serves HTTP (not even /versions) while
//            the process sits at 0% CPU in uwait. block_in_place hands the worker's
//            queue to a replacement thread for the duration of the call.
//   context: block_in_place panics on a current-thread runtime and is meaningless
//            outside a runtime, so those cases (unit tests, tools) run inline.
//   input:  f — the blocking closure
//   output: R — whatever f returns
//   sideEffects: whatever f does; may spawn a replacement runtime worker thread
pub(crate) fn off_executor<R>(f: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}
// off_executor:end

// CONTRACT: A file a journal line goes to the end of.
pub(crate) trait Tail {
    fn end(&mut self) -> std::io::Result<u64>;
    fn put(&mut self, bytes: &[u8], sync: bool) -> std::io::Result<()>;
    fn cut(&mut self, end: u64) -> std::io::Result<()>;
}

impl Tail for File {
    fn end(&mut self) -> std::io::Result<u64> {
        Ok(self.metadata()?.len())
    }
    fn put(&mut self, bytes: &[u8], sync: bool) -> std::io::Result<()> {
        self.write_all(bytes)?;
        self.flush()?;
        if sync {
            self.sync_data()?;
        }
        Ok(())
    }
    fn cut(&mut self, end: u64) -> std::io::Result<()> {
        self.set_len(end)
    }
}

// CONTRACT: The whole line or nothing of it: after a failed write or sync the
// file is cut back to what it was, so that what was reported as not saved is not
// there after a restart and the next line does not join half of this one.
fn append_whole(file: &mut impl Tail, line: &[u8], sync: bool) -> std::io::Result<()> {
    let end = file.end()?;
    file.put(line, sync).inspect_err(|_| {
        // Shortening needs no space; if it fails too, the next open mends the tail.
        let _ = file.cut(end);
    })
}

// write_line:start
//   purpose: Append one encoded line through the append cache and report a
//            failure to the caller; force_sync syncs it whatever the fsync
//            interval says.
//   input:  path — the journal; line — with its newline; force_sync
//   output: Ok(()) once written (and synced when a sync was due or forced)
//   sideEffects: appends to the file
fn write_line(path: &Path, line: &str, force_sync: bool) -> Result<(), String> {
    append_test_hook(path);
    (|| -> Result<(), Box<dyn std::error::Error>> {
        let mut files = append_files().lock().map_err(|_| "append cache poisoned")?;
        use std::collections::hash_map::Entry;
        let file = match files.entry(path.to_path_buf()) {
            Entry::Occupied(o) => o.into_mut(),
            Entry::Vacant(v) => {
                // A writer that died inside a line, a previous process or an
                // earlier failed write here: this line must not join it.
                match mend_tail(path) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                    _ => {}
                }
                v.insert(mrgd_core::durable::owner_only(OpenOptions::new().create(true).append(true)).open(path)?)
            }
        };
        // Durability policy. Default: fsync every line (the journal is the ONLY
        // copy of an accepted event on a single-node deployment — e.g. the
        // household anchor — so losing the tail means losing messages).
        // MATRIX_HS_PERSIST_FSYNC_INTERVAL_MS=N (>0) batches instead: sync when
        // N ms have passed since the last sync, trading a bounded tail-loss
        // window (N ms of events, on power loss only) for far fewer disk
        // syncs. Measured 2026-08-22: per-event fsync costs ~9 KB of physical
        // writes per ~250 B event on ext4 (journal commits) — the dominant
        // ingest cost on a weak disk.
        let interval = fsync_interval_ms();
        let sync_now = if force_sync || interval == 0 {
            true
        } else {
            fsync_due(interval)
        };
        append_whole(file, line.as_bytes(), sync_now)?;
        Ok(())
    })()
    .map_err(|e| {
        // The next append opens the file anew and looks at its end first.
        if let Ok(mut files) = append_files().lock() {
            files.remove(path);
        }
        format!("append {}: {e}", path.display())
    })
}
// write_line:end


// fsync_interval_ms:start
//   purpose: Read MATRIX_HS_PERSIST_FSYNC_INTERVAL_MS once per process.
//            0/absent (the default) = fsync every appended line — the
//            durability this module has always promised. >0 = batch syncs with
//            that many milliseconds between them (bounded loss window).
//   input:  none (env)
//   output: u64 milliseconds
//   sideEffects: none (cached after first read)
fn fsync_interval_ms() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MATRIX_HS_PERSIST_FSYNC_INTERVAL_MS")
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    })
}
// fsync_interval_ms:end

// LAST_FSYNC:start
//   purpose: Timestamp of the last batched fsync, shared across all journal
//            files. A Mutex<Option<Instant>>, NOT a OnceLock: OnceLock is
//            write-once, so .set() would silently fail after the first success
//            and batching would degrade to per-event fsync without any error.
//   input:   none (static)
//   output:  none
//   sideEffects: none
static LAST_FSYNC: mrgd_core::sync::Mutex<Option<std::time::Instant>> =
    mrgd_core::sync::Mutex::new(None);
// LAST_FSYNC:end

// fsync_due:start
//   purpose: Decide (and record) whether a batched sync is due now, under the
//            LAST_FSYNC lock so concurrent appenders cannot both see "due" and
//            double-sync the interval.
//   input:  interval — milliseconds between syncs
//   output: true when the caller should fsync
//   sideEffects: updates LAST_FSYNC when returning true
fn fsync_due(interval: u64) -> bool {
    let now = std::time::Instant::now();
    let Ok(mut last) = LAST_FSYNC.lock() else {
        return true; // poisoned — fall back to syncing every line
    };
    let due = last
        .map(|t| now.duration_since(t).as_millis() as u64 >= interval)
        .unwrap_or(true);
    if due {
        *last = Some(now);
    }
    due
}
// fsync_due:end

// APPEND_FILES:start
//   purpose: Process-wide cache of O_APPEND handles for journal files, plus the
//            lock that serialises appends against compaction renames (see
//            append_line). Invalidated per-path by the compactions in the
//            SAME critical section as the rename — a handle opened before the
//            rename still refers to the replaced inode, and an append slipping
//            between rename and cache-drop would write into the unlinked file
//            and vanish.
//   input:   none (static)
//   output:  none
//   sideEffects: none
static APPEND_FILES: std::sync::OnceLock<
    mrgd_core::sync::Mutex<std::collections::HashMap<PathBuf, std::fs::File>>,
> = std::sync::OnceLock::new();
// APPEND_FILES:end

// append_files:start
//   purpose: Accessor for the APPEND_FILES singleton (OnceLock indirection,
//            because Mutex::new of a HashMap is not const).
//   input:  none
//   output: &'static Mutex<HashMap<PathBuf, File>>
//   sideEffects: initialises on first call
fn append_files(
) -> &'static mrgd_core::sync::Mutex<std::collections::HashMap<PathBuf, std::fs::File>> {
    APPEND_FILES.get_or_init(|| mrgd_core::sync::Mutex::new(std::collections::HashMap::new()))
}
// append_files:end

// CONTRACT: The whole of what was opened, or nothing: a journal that is not
// there is empty, one that cannot be read to its end is an error naming it.
// What is read back is rewritten or decides what stays revoked, so a part of
// it must never pass for all of it.
pub(crate) fn read_journal(source: std::io::Result<impl std::io::Read>, path: &Path) -> Result<Vec<u8>, String> {
    let all = source.and_then(|mut file| {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    });
    match all {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        all => all.map_err(|e| format!("cannot read {}: {e}", path.display())),
    }
}

pub(crate) fn read_journal_file(path: &Path) -> Result<Vec<u8>, String> {
    read_journal(File::open(path), path)
}

// CONTRACT: Call after replacing a journal by another file: the next line must
// not go to the old one.
pub(crate) fn forget_append_handle(path: &Path) {
    if let Ok(mut files) = append_files().lock() {
        files.remove(path);
    }
}

// compaction_test_hook:start
//   purpose: Test-only seam. Lets a test run code at the exact point a compaction
//            has finished reading and writing its temp file but not yet swapped
//            it in, i.e. inside the window where a concurrent append used to be
//            lost. Keyed by the live file path so parallel tests cannot trigger
//            each other's hooks; the hook fires once.
//   input:  path — the live journal/sidecar about to be replaced
//   output: none
//   sideEffects: runs and removes the registered hook for that path
// compaction_test_hook:end
pub type CompactionHook = Box<dyn FnOnce() + Send>;
pub static COMPACTION_HOOKS: mrgd_core::sync::Mutex<Vec<(PathBuf, CompactionHook)>> =
    mrgd_core::sync::Mutex::new(Vec::new());
// CONTRACT: Test-only: run and remove the hook registered for this path, if any, before compaction proceeds.
fn compaction_test_hook(path: &Path) {
    let hook = {
        let mut g = COMPACTION_HOOKS.lock().unwrap();
        g.iter().position(|(p, _)| p == path).map(|i| g.remove(i).1)
    };
    if let Some(h) = hook {
        h();
    }
}

// append_test_hook:start
//   purpose: Test-only seam fired just before a journal line is appended, keyed by
//            the journal path, once. Lets a test observe what is already visible
//            (e.g. the in-memory timeline) at the instant the journal line lands,
//            to pin the write-order invariant compaction relies on.
// append_test_hook:end
pub static APPEND_HOOKS: mrgd_core::sync::Mutex<Vec<(PathBuf, CompactionHook)>> =
    mrgd_core::sync::Mutex::new(Vec::new());
// CONTRACT: Test-only: run and remove the hook registered for this path, if any, before an append proceeds.
fn append_test_hook(path: &Path) {
    let hook = {
        let mut g = APPEND_HOOKS.lock().unwrap();
        g.iter().position(|(p, _)| p == path).map(|i| g.remove(i).1)
    };
    if let Some(h) = hook {
        h();
    }
}

type Unwritten = std::collections::VecDeque<(PathBuf, String)>;

fn write_unwritten(queue: &mut Unwritten) -> Result<(), String> {
    while let Some((path, line)) = queue.front() {
        write_line(path, line, false)?;
        queue.pop_front();
    }
    Ok(())
}

impl AppState {
    // CONTRACT: Write what an earlier failure left unwritten; Ok when nothing is
    // left. While it is not, a client's write is refused before it changes
    // anything, and nothing is taken from a peer.
    pub fn flush_unwritten(&self) -> Result<(), String> {
        let ctx = &self.persist;
        if !ctx.behind.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(());
        }
        off_executor(|| {
            let mut queue = ctx.unwritten.lock().unwrap_or_else(|e| e.into_inner());
            write_unwritten(&mut queue)?;
            ctx.behind.store(false, std::sync::atomic::Ordering::Release);
            Ok(())
        })
    }

    // CONTRACT: The journal line of something that stays in memory either way: a
    // room event, a revocation, what a peer sent. Err: it waits in the queue and
    // is written when the disk takes it again.
    pub(crate) fn write_or_queue(&self, path: PathBuf, record: &Value) -> Result<(), String> {
        let ctx = &self.persist;
        let line = format!("{record}\n");
        off_executor(|| {
            let mut queue = ctx.unwritten.lock().unwrap_or_else(|e| e.into_inner());
            let written = write_unwritten(&mut queue).and_then(|()| write_line(&path, &line, false));
            if let Err(e) = &written {
                eprintln!("matrix-hs persist: {e}; kept to be written later");
                queue.push_back((path, line));
            }
            ctx.behind.store(!queue.is_empty(), std::sync::atomic::Ordering::Release);
            written
        })
    }

    // CONTRACT: One line of a journal in the data directory: Err means it is not
    // there, and the caller does not apply the change. Ok without a data dir.
    pub(crate) fn journal_line(&self, journal: &str, record: &Value) -> Result<(), String> {
        let Some(dir) = &self.persist.data_dir else {
            return Ok(());
        };
        let line = format!("{record}\n");
        off_executor(|| write_line(&dir.join(journal), &line, false))
            .inspect_err(|e| eprintln!("matrix-hs persist: {e}"))
    }

    // CONTRACT: `write` puts a change on disk, `apply` makes it in memory, in one
    // order for all callers, so that a replay ends where the memory is. Neither
    // may call this or `remember` again.
    pub fn save_then<R>(
        &self,
        write: impl FnOnce() -> Result<(), String>,
        apply: impl FnOnce() -> R,
    ) -> Result<R, String> {
        off_executor(|| {
            let _order = self.account_journal.order.lock().unwrap_or_else(|e| e.into_inner());
            write()?;
            Ok(apply())
        })
    }
}

// swap_journal_file:start
//   purpose: Atomically replace a journal file AND drop its cached append
//            handle under one hold of the append lock — the only correct shape
//            for compaction's temp-then-rename. If the cache-drop were outside
//            the critical section, an appender could take the stale handle
//            between rename and removal and its line would be written to the
//            unlinked inode, i.e. silently lost. Errors from remove are ignored:
//            a missing entry is the desired end state anyway.
//   input:  tmp_path — the written temp file; final_path — the live journal path
//   output: Result<(), io::Error> from the rename
//   sideEffects: renames tmp→final; removes final_path from the append cache
fn swap_journal_file(tmp_path: &Path, final_path: &Path) -> std::io::Result<()> {
    swap_journal_file_carry(tmp_path, final_path, None)
}
// swap_journal_file:end

// swap_journal_file_carry:start
//   purpose: swap_journal_file plus tail carry-over. A compaction reads the live
//            file, rewrites it to a temp and renames; every append that lands
//            between its read hitting EOF and the rename would be silently
//            discarded (the rename replaces the file that holds it). Appends are
//            serialised by the same lock the swap holds, so under the lock the
//            bytes past `consumed` (what the compaction actually read) are exactly
//            the appends it missed: copy them onto the temp before renaming.
//   input:  tmp_path; final_path; consumed — byte length the compaction read
//           from final_path (None = file was not read from the live path)
//   output: Result<(), io::Error>
//   sideEffects: as swap_journal_file; may append bytes to tmp_path
// swap_journal_file_carry:end
fn swap_journal_file_carry(
    tmp_path: &Path,
    final_path: &Path,
    consumed: Option<u64>,
) -> std::io::Result<()> {
    let mut files = append_files()
        .lock()
        .map_err(|_| std::io::Error::other("append cache poisoned"))?;
    if let Some(off) = consumed {
        use std::io::{Read, Seek, SeekFrom};
        let mut live = File::open(final_path)?;
        // An offset that is not at a line boundary of the live file (the file was
        // rewritten by another compaction since the offset was taken, or is shorter
        // now) cannot be trusted: carrying from it would splice half a line. Then
        // there is nothing known to carry.
        let live_len = live.metadata()?.len();
        let at_boundary = off == 0 || {
            live.seek(SeekFrom::Start(off - 1))?;
            let mut b = [0u8; 1];
            off <= live_len && live.read_exact(&mut b).is_ok() && b[0] == b'\n'
        };
        if !at_boundary {
            fs::rename(tmp_path, final_path)?;
            files.remove(final_path);
            return Ok(());
        }
        live.seek(SeekFrom::Start(off))?;
        let mut tail = Vec::new();
        live.read_to_end(&mut tail)?;
        if !tail.is_empty() {
            let mut tmp = OpenOptions::new().append(true).open(tmp_path)?;
            tmp.write_all(&tail)?;
            tmp.flush()?;
            tmp.sync_data()?;
        }
    }
    fs::rename(tmp_path, final_path)?;
    files.remove(final_path);
    Ok(())
}

// ── Compaction ─────────────────────────────────────────────────────────────────

// REWRITE_LOCK:start
//   purpose: One journal/sidecar rewrite at a time. Two rewriters of the same file
//            would share a temp name, and the second would carry the appended tail
//            from an offset of a file the first has already replaced.
//   input:  none
//   output: a mutex taken around read -> temp -> swap
//   sideEffects: none
// REWRITE_LOCK:end
static REWRITE_LOCK: mrgd_core::sync::Mutex<()> = mrgd_core::sync::Mutex::new(());

// CONTRACT: Take REWRITE_LOCK; a poisoned lock guards no data, so it is taken anyway.
fn rewrite_guard() -> std::sync::MutexGuard<'static, ()> {
    REWRITE_LOCK.lock().unwrap_or_else(|p| p.into_inner())
}

// compact_room_journal:start
//   purpose: Remove duplicate event_id lines from one room's journal and pdumeta
//            sidecar. The input is the file itself, never an in-memory view: the
//            timeline and the RoomLog are capped, and a journal rebuilt from either
//            loses every event beyond the cap. Line order and bytes are preserved.
//   input:  dir — data directory root; room_id
//   output: none (errors printed to stderr, file untouched)
//   sideEffects: may rewrite <dir>/rooms/<sanitized>.jsonl and .pdumeta.jsonl
// compact_room_journal:end
pub fn compact_room_journal(dir: &Path, room_id: &str) {
    let rooms = dir.join("rooms");
    let name = sanitize_filename(room_id);
    dedup_journal_file(&rooms.join(format!("{name}.jsonl")));
    dedup_journal_file(&rooms.join(format!("{name}.pdumeta.jsonl")));
}

// dedup_journal_file:start
//   purpose: Keep the first line of every event_id in a JSON-lines file. Lines that
//            are not JSON or carry no event_id are dropped. A last line still being
//            written (no newline) is not read; the swap carries it over.
//   input:  path — journal or sidecar; absent file is a no-op
//   output: none
//   sideEffects: rewrites path (temp + rename) only when a line is dropped
// dedup_journal_file:end
fn dedup_journal_file(path: &Path) {
    #[derive(serde::Deserialize)]
    struct Id {
        event_id: Option<String>,
    }
    let _guard = rewrite_guard();
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    if !path.exists() {
        return;
    }
    let tmp_path = path.with_file_name(format!("{name}.compact.tmp"));
    let result = (|| -> std::io::Result<()> {
        let mut reader = BufReader::new(File::open(path)?);
        let mut seen: HashSet<String> = HashSet::new();
        let mut kept: Vec<u8> = Vec::new();
        let mut consumed: u64 = 0;
        let mut dropped = false;
        let mut buf: Vec<u8> = Vec::new();
        loop {
            buf.clear();
            let n = reader.read_until(b'\n', &mut buf)?;
            if n == 0 || buf.last() != Some(&b'\n') {
                break;
            }
            consumed += n as u64;
            let id = serde_json::from_slice::<Id>(&buf).ok().and_then(|r| r.event_id);
            match id {
                Some(id) if !id.is_empty() && seen.insert(id.clone()) => kept.extend_from_slice(&buf),
                _ => dropped = true,
            }
        }
        if !dropped {
            return Ok(());
        }
        let mut tmp = mrgd_core::durable::owner_only(OpenOptions::new().write(true).create(true).truncate(true)).open(&tmp_path)?;
        tmp.write_all(&kept)?;
        tmp.sync_data()?;
        drop(tmp);
        compaction_test_hook(path);
        swap_journal_file_carry(&tmp_path, path, Some(consumed))
    })();
    if let Err(e) = result {
        eprintln!("matrix-hs compact journal {}: {e} (untouched)", path.display());
        let _ = fs::remove_file(&tmp_path);
    }
}

// compact_room_pdumeta:start
//   purpose: Atomically rewrite <dir>/rooms/<sanitized>.pdumeta.jsonl (internal-task) so it
//            contains only the FIRST occurrence of each event_id that is also present
//            in `event_ids_kept` — dedup + drop meta for event_ids that no longer exist
//            in the room's timeline.  Mirrors compaction's write-temp-then-rename
//            atomicity: a crash mid-compaction leaves the old meta journal intact.
//            No-op when the meta file does not exist yet (nothing to compact — e.g.
//            a pre-internal-task journal with no pdumeta sidecar) or when event_ids_kept is empty.
//            Malformed meta lines are dropped silently (best-effort; replay already
//            tolerates a missing/short meta map via its unsigned fallback).
//   input:  dir            — data directory root (<data_dir>);
//           room_id        — Matrix room identifier (derives the sidecar file name);
//           event_ids_kept — set of event_ids that should survive compaction (normally:
//                            every event_id currently in room_timeline for this room)
//   output: none (errors printed to stderr, not propagated)
//   sideEffects: may create/rename <dir>/rooms/<sanitized>.pdumeta.jsonl
pub fn compact_room_pdumeta(dir: &Path, room_id: &str, event_ids_kept: &HashSet<String>) {
    if event_ids_kept.is_empty() {
        return;
    }
    compact_room_pdumeta_above(dir, room_id, event_ids_kept, u64::MAX);
}

// compact_room_pdumeta_above:start
//   purpose: compact_room_pdumeta for the RoomLog GC: a record deeper than `cut`
//            is not collected and stays, whether or not the in-memory survivor set
//            has seen it (a send in flight, a room still being replayed).
//   input:  dir; room_id; event_ids_kept; cut — the GC watermark (u64::MAX = none)
//   output: none
//   sideEffects: as compact_room_pdumeta
// compact_room_pdumeta_above:end
pub fn compact_room_pdumeta_above(dir: &Path, room_id: &str, event_ids_kept: &HashSet<String>, cut: u64) {
    let _guard = rewrite_guard();
    let filename = format!("{}.pdumeta.jsonl", sanitize_filename(room_id));
    let final_path = dir.join("rooms").join(&filename);
    if !final_path.exists() {
        return; // no meta sidecar yet (pre-internal-task journal, or nothing signed) — nothing to do.
    }
    let tmp_path = dir.join("rooms").join(format!("{filename}.compact.tmp"));

    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        let mut reader = BufReader::new(File::open(&final_path)?);

        // (event_id, line, kept-by-snapshot). A record whose id is NOT in the
        // caller's snapshot is not necessarily garbage: the snapshot may be older
        // than the record (the event was inserted after it was taken), see below.
        let mut recs: Vec<(String, String, bool)> = Vec::new();
        let mut total_parsed = 0usize;
        let mut consumed: u64 = 0;
        let mut buf = String::new();
        loop {
            buf.clear();
            let n = reader.read_line(&mut buf)?;
            if n == 0 || !buf.ends_with('\n') {
                break;
            }
            consumed += n as u64;
            let trimmed = buf.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: Value = match serde_json::from_str(trimmed) {
                Ok(v) => v,
                Err(_) => continue, // malformed meta line — drop on compaction (best-effort)
            };
            total_parsed += 1;
            let event_id = rec
                .get("event_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if event_id.is_empty() {
                continue;
            }
            let kept = event_ids_kept.contains(&event_id)
                || rec.get("depth").and_then(Value::as_u64).is_some_and(|d| d > cut);
            let mut out_line = trimmed.to_string();
            out_line.push('\n');
            recs.push((event_id, out_line, kept));
        }

        // RACE GUARD 1 (snapshot older than record). Callers build `event_ids_kept`
        // from the timeline BEFORE the journal compaction and this call. An event
        // inserted in that window is journalled and then meta-appended; if its
        // journal line landed after the journal rewrite, the journal keeps the line
        // while this pass would drop its meta (id not in the snapshot) — replay then
        // rebuilds it as an UNSIGNED synthetic PDU that peers reject. Writers append
        // the journal line BEFORE the meta line, so any meta record read above has
        // its journal line on disk already: an id absent from the snapshot is only
        // garbage if the journal does not hold it either. Read the journal only
        // when there is something to drop (GC passes; boot compaction has none).
        let journal_ids: Option<HashSet<String>> = if recs.iter().any(|(_, _, k)| !*k) {
            let jpath = dir.join("rooms").join(format!("{}.jsonl", sanitize_filename(room_id)));
            Some(
                whole_room_journal(&jpath)?
                    .iter()
                    .filter_map(|ev| ev.get("event_id").and_then(|v| v.as_str()).map(str::to_string))
                    .collect(),
            )
        } else {
            None
        };
        let mut seen_ids: HashSet<String> = HashSet::new();
        let mut lines: Vec<String> = Vec::new();
        for (id, line, kept) in recs {
            let keep = kept || journal_ids.as_ref().is_some_and(|j| j.contains(&id));
            if keep && seen_ids.insert(id) {
                lines.push(line);
            }
        }

        // SKIP-WHEN-CLEAN, as in dedup_journal_file: if every parsed line
        // survived filtering and dedup, the rewrite would reproduce the file's
        // content byte-for-byte (out_line is the original trimmed line) — so
        // the write is pure amplification. The pdumeta sidecar carries the
        // base64'd PDU content and is roughly the size of the journal itself,
        // so skipping matters here as much as there. Measured boot cost without
        // either skip: the entire store rewritten on every startup.
        if total_parsed == lines.len() {
            return Ok(());
        }

        let mut tmp = mrgd_core::durable::owner_only(OpenOptions::new().write(true).create(true).truncate(true)).open(&tmp_path)?;
        for line in &lines {
            tmp.write_all(line.as_bytes())?;
        }
        tmp.flush()?;
        tmp.sync_data()?;
        drop(tmp);

        compaction_test_hook(&final_path);

        // RACE GUARD 2 (append between read EOF and rename): the swap carries
        // over whatever was appended past `consumed`.
        swap_journal_file_carry(&tmp_path, &final_path, Some(consumed))?;
        Ok(())
    })();

    if let Err(e) = result {
        eprintln!("matrix-hs compact_room_pdumeta: {room_id}: {e} (pdumeta journal untouched)");
        let _ = fs::remove_file(&tmp_path);
    }
}
// compact_room_pdumeta:end

// persist_room_gc:start
//   purpose: Record a room's GC watermark at <dir>/rooms/<sanitized>.gc.
//            Without this, collection is undone by the next restart: replay re-adds
//            every event still in the journal and the in-memory watermark is back to
//            zero, so a peer that never collected refills the room on its next
//            catch-up. The same shape of bug that made redactions vanish on restart.
//   input:  dir — data dir; room_id; depth — the watermark
//   output: none (best-effort; errors logged)
//   sideEffects: writes <dir>/rooms/<sanitized>.gc
pub fn persist_room_gc(dir: &Path, room_id: &str, depth: u64) {
    let path = dir
        .join("rooms")
        .join(format!("{}.gc", sanitize_filename(room_id)));
    if let Some(parent) = path.parent() {
        let _ = mrgd_core::durable::create_private_dir(parent);
    }
    if let Err(e) = mrgd_core::durable::replace_file(&path, depth.to_string().as_bytes(), true) {
        eprintln!("matrix-hs persist_room_gc {room_id}: {e}");
    }
}
// persist_room_gc:end

// read_room_gc:start
//   purpose: Read back a room's GC watermark. Absent, empty or unparseable all mean
//            "nothing collected" — a missing marker must never be read as a deep cut,
//            which would silently erase a room on the next replay.
//   input:  dir — data dir; room_id
//   output: the watermark, or 0
//   sideEffects: none
pub fn read_room_gc(dir: &Path, room_id: &str) -> u64 {
    let path = dir
        .join("rooms")
        .join(format!("{}.gc", sanitize_filename(room_id)));
    fs::read_to_string(&path)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}
// read_room_gc:end

// prune_room_journal:start
//   purpose: Drop collected events from a room's on-disk journal, keeping only
//            `event_ids_kept`. Memory is bounded by the watermark alone; this is what
//            bounds DISK, which is the other half of what garbage collection is for.
//            Mirrors compact_room_pdumeta: rewrite to a temp file, fsync, rename, and
//            on any error leave the original untouched.
//   input:  dir; room_id; event_ids_kept — ids surviving collection; cut — the GC
//            watermark: a line whose pdumeta depth is above it is not collected and
//            stays even when the survivor set does not know it (a send in flight, a
//            room still being replayed). u64::MAX = survivors only.
//   output: none (best-effort; errors logged)
//   sideEffects: rewrites <dir>/rooms/<sanitized>.jsonl
pub fn prune_room_journal(dir: &Path, room_id: &str, event_ids_kept: &HashSet<String>, cut: u64) {
    let _guard = rewrite_guard();
    let filename = format!("{}.jsonl", sanitize_filename(room_id));
    let final_path = dir.join("rooms").join(&filename);
    if !final_path.exists() {
        return;
    }
    let tmp_path = dir.join("rooms").join(format!("{filename}.prune.tmp"));

    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        let mut reader = BufReader::new(File::open(&final_path)?);
        let mut seen: HashSet<String> = HashSet::new();
        let mut lines: Vec<String> = Vec::new();
        let mut consumed: u64 = 0;
        let mut buf = String::new();
        // STATE RETENTION bookkeeping: state events are room_state-only (never
        // RoomLog members), so `event_ids_kept` — the RoomLog survivor set —
        // never carries their ids and this rewrite used to strip every state
        // line from the journal; on a capped room it ran after every send, so
        // m.room.create / name / alias were erased from disk within moments of
        // being written. Remember the newest line per (type, state_key) for
        // pairs with no kept line and append it below: bounded by the state
        // set, and the GC watermark still bounds RoomLog/memory exactly as
        // before (state events are not RoomLog members).
        let mut state_newest: HashMap<(String, String), String> = HashMap::new();
        let mut state_order: Vec<(String, String)> = Vec::new();
        let mut state_kept: HashSet<(String, String)> = HashSet::new();
        // Read the whole journal first, the sidecar second: writers append the meta
        // line before the journal line, so every line read here has its depth there.
        let mut read: Vec<String> = Vec::new();
        loop {
            buf.clear();
            let n = reader.read_line(&mut buf)?;
            if n == 0 || !buf.ends_with('\n') {
                break;
            }
            consumed += n as u64;
            read.push(std::mem::take(&mut buf));
        }
        let above: HashSet<String> = whole_room_journal(
            &dir.join("rooms").join(format!("{}.pdumeta.jsonl", sanitize_filename(room_id))),
        )?
        .iter()
        .filter(|m| m.get("depth").and_then(Value::as_u64).is_some_and(|d| d > cut))
        .filter_map(|m| m.get("event_id").and_then(Value::as_str).map(str::to_string))
        .collect();
        for buf in &read {
            let trimmed = buf.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: Value = match serde_json::from_str(trimmed) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let event_id = rec
                .get("event_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let mut state_pair: Option<(String, String)> = None;
            if !event_id.is_empty() && rec.get("state_key").is_some() {
                let pair = (
                    rec.get("type").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    rec.get("state_key").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                );
                if !state_newest.contains_key(&pair) && !state_kept.contains(&pair) {
                    state_order.push(pair.clone());
                }
                // File order is newest-last: every later line of the pair wins.
                state_newest.insert(pair.clone(), trimmed.to_string());
                state_pair = Some(pair);
            }
            if event_id.is_empty()
                || !(event_ids_kept.contains(&event_id) || above.contains(&event_id))
                || !seen.insert(event_id)
            {
                continue;
            }
            if let Some(pair) = state_pair {
                // A state line kept inline owns its pair; its candidate drops out.
                state_kept.insert(pair);
            }
            let mut out = trimmed.to_string();
            out.push('\n');
            lines.push(out);
        }
        for pair in &state_order {
            if state_kept.contains(pair) {
                continue;
            }
            if let Some(line) = state_newest.get(pair) {
                let mut out = line.clone();
                out.push('\n');
                lines.push(out);
            }
        }

        let mut tmp = mrgd_core::durable::owner_only(OpenOptions::new().write(true).create(true).truncate(true)).open(&tmp_path)?;
        for line in &lines {
            tmp.write_all(line.as_bytes())?;
        }
        tmp.flush()?;
        tmp.sync_data()?;
        drop(tmp);
        // swap_journal_file, not a bare rename: it takes the append-cache lock and
        // drops the cached O_APPEND handle in the SAME critical section. A bare
        // rename leaves that handle pointing at the replaced (now unlinked) inode,
        // so the next append_line writes into a file nobody reads — the event
        // exists in the pdumeta sidecar and in the RoomLog, but never reaches the
        // journal. the compactions already go through it.
        compaction_test_hook(&final_path);
        // Lines appended after our read hit EOF are carried over, not dropped.
        swap_journal_file_carry(&tmp_path, &final_path, Some(consumed))?;
        Ok(())
    })();

    if let Err(e) = result {
        eprintln!("matrix-hs prune_room_journal: {room_id}: {e} (journal untouched)");
        let _ = fs::remove_file(&tmp_path);
    }
}
// prune_room_journal:end

// compact_to_device_journal:start
//   purpose: Rewrite data_dir/to_device.jsonl keeping only entries whose msg_id
//            is still pending in the in-memory to_device_queue. Called by
//            drain_to_device after GC'ing delivered entries from memory, so the
//            on-disk journal does not grow append-only across restarts — without
//            this, replay re-adds delivered messages and a fresh drain re-delivers
//            them (to-device at-least-once already, but only ACROSS a restart
//            boundary is the double-delivery avoidable).
//
//            Atomicity: write-to-temp then rename via swap_journal_file, the SAME
//            shape as the journal compaction / prune_room_journal — a crash mid-rewrite leaves
//            the old journal intact (the temp is never visible). swap_journal_file
//            also drops the stale O_APPEND handle from the APPEND_FILES cache in the
//            SAME critical section as the rename: if the cache-drop were outside the
//            lock, an enqueue whose append_line had just opened a handle to the old
//            inode between rename and cache-clear would silently write into the
//            unlinked file. Because drain_to_device holds to_device_queue while
//            calling this (and enqueue_to_device now also persists under that same
//            lock), no enqueue can append between keep-set collection and rewrite —
//            there is no append-vs-compaction race.
//
//            Skip-when-clean: if every line's msg_id is in keep_msg_ids, the rewrite
//            would be byte-for-byte identical, so it is skipped (same rationale as
//            as dedup_journal_file — avoids fsync+rewrite on every
//            /sync when nothing new was delivered).
//
//            Empty keep-set (all messages for every device delivered): rewrites the
//            journal to an empty file — correct, since replay of an empty file
//            yields an empty queue.
//   input:  dir          — data directory root;
//           keep_msg_ids — set of msg_ids still in the in-memory queue (pending)
//   output: none (errors printed to stderr, not propagated — best-effort)
//   sideEffects: may rewrite data_dir/to_device.jsonl (temp → rename)
// compact_to_device_journal:end
pub fn compact_to_device_journal(dir: &Path, keep_msg_ids: &HashSet<String>) {
    let final_path = dir.join("to_device.jsonl");
    if !final_path.exists() {
        return; // nothing persisted yet
    }
    let tmp_path = dir.join("to_device.jsonl.compact.tmp");

    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        let reader = BufReader::new(File::open(&final_path)?);
        let mut kept: Vec<String> = Vec::new();
        let mut total = 0usize;
        for line_result in journal_lines(reader) {
            let line = line_result?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            total += 1;
            let rec: Value = serde_json::from_str(trimmed)?;
            let msg_id = rec
                .get("msg_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if msg_id.is_empty() || !keep_msg_ids.contains(msg_id) {
                continue; // delivered — drop from journal
            }
            kept.push(trimmed.to_string());
        }

        // SKIP-WHEN-CLEAN: if every line survived the filter, a rewrite would
        // reproduce the file byte-for-byte — pure write amplification on every
        // /sync. Read line count is cheap next to fsync+rename.
        if kept.len() == total {
            return Ok(());
        }

        let mut tmp = mrgd_core::durable::owner_only(OpenOptions::new().write(true).create(true).truncate(true)).open(&tmp_path)?;
        for line in &kept {
            tmp.write_all(line.as_bytes())?;
            tmp.write_all(b"\n")?;
        }
        tmp.flush()?;
        tmp.sync_data()?;
        drop(tmp);

        // swap_journal_file locks APPEND_FILES + rename + cache-drop, all atomic.
        swap_journal_file(&tmp_path, &final_path)?;
        Ok(())
    })();

    if let Err(e) = result {
        eprintln!("matrix-hs compact_to_device_journal: {e} (journal untouched)");
        let _ = fs::remove_file(&tmp_path);
    }
}

// CONTRACT: Test-only wrapper exposing read_room_journal_events.
// CONTRACT: As read_room_journal_events, for a caller that drops what it does
// not find: an unreadable journal is an error, not an empty one.
fn whole_room_journal(path: &Path) -> Result<Vec<Value>, String> {
    let bytes = read_journal_file(path)?;
    let lines = bytes.split(|&b| b == b'\n').filter_map(|l| serde_json::from_slice(l).ok());
    Ok(lines.collect())
}

pub fn read_room_journal_events_for_test(path: &Path) -> Vec<Value> {
    read_room_journal_events(path)
}

// read_room_journal_events:start
//   purpose: Read every event line from a room journal file directly off disk, in
//            file order. Deliberately independent of AppState / room_timeline: the
//            in-memory room_timeline may be trimmed by AppState::append_room_timeline's
//            retention cap (timeline_max_events), but that cap is a bound on the live
//            /sync read projection only — the on-disk journal remains the full durable
//            history until real CRDT tombstones exist (ROADMAP Phase 1 layer b).
//            compact_all uses this so compaction only DEDUPES re-appended lines and
//            never enforces the memory cap on disk.
//   input:  path — journal file path
//   output: Vec<Value> — every parseable client-event JSON line, in file order
//   sideEffects: none (errors logged to stderr)
fn read_room_journal_events(path: &Path) -> Vec<Value> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("matrix-hs compact_all: open {}: {e}", path.display());
            return Vec::new();
        }
    };
    let reader = BufReader::new(file);
    let mut events = Vec::new();
    for (line_no, line_result) in journal_lines(reader).enumerate() {
        let line = match line_result {
            Ok(l) => l,
            Err(e) => {
                eprintln!(
                    "matrix-hs compact_all: read line {} of {}: {e}",
                    line_no + 1,
                    path.display()
                );
                continue;
            }
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str(line) {
            Ok(v) => events.push(v),
            Err(e) => eprintln!(
                "matrix-hs compact_all: parse line {} of {}: {e}",
                line_no + 1,
                path.display()
            ),
        }
    }
    events
}
// read_room_journal_events:end

// compact_all:start
//   purpose: Compact every room journal in the data directory. Called once after
//            startup replay so that duplicate re-appends from previous un-compacted
//            runs are eliminated on-disk before any new events are written.
//            Reads each <dir>/rooms/*.jsonl file straight off disk (NOT from
//            AppState/room_timeline) so compaction never drops events that fell
//            outside the in-memory retention cap, and keeps the order of the lines;
//            it only removes repeated lines of an event_id (see dedup_journal_file).
//            No-op when the rooms directory does not exist yet (nothing persisted).
//   input:  dir — data directory root
//   output: none (errors printed to stderr per room)
//   sideEffects: may rewrite room journals (+ pdumeta sidecars, internal-task) on disk
pub fn compact_all(dir: &Path) {
    let rooms_dir = dir.join("rooms");
    let entries = match fs::read_dir(&rooms_dir) {
        Ok(e) => e,
        Err(_) => return, // nothing persisted yet
    };

    for entry_result in entries {
        let entry = match entry_result {
            Ok(e) => e,
            Err(e) => {
                eprintln!("matrix-hs compact_all: read_dir entry error: {e}");
                continue;
            }
        };
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }
        // <sanitized>.pdumeta.jsonl also ends in ".jsonl" — it is the sidecar
        // compacted below together with its journal, never a room journal itself.
        let is_pdumeta = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.ends_with(".pdumeta.jsonl"))
            .unwrap_or(false);
        if is_pdumeta {
            continue;
        }

        dedup_journal_file(&path);
        dedup_journal_file(&path.with_extension("pdumeta.jsonl"));
    }
}
// compact_all:end

// ── AppState persist helpers ───────────────────────────────────────────────────

impl AppState {
    // AppState::persist_room_event:start
    //   purpose: Append a room event (message or state) to the per-room journal.
    //            The record is the full client-event JSON (state events carry state_key).
    //            No-op when persistence is disabled.
    //   input:  room_id — Matrix room identifier; ev — client event JSON value
    //   output: none
    //   sideEffects: appends one JSON line to rooms/<sanitized_room_id>.jsonl
    pub fn persist_room_event(&self, room_id: &str, ev: &Value) -> Result<(), String> {
        if self.room_set_aside(room_id) {
            return Ok(());
        }
        let ctx = &self.persist;
        let dir = match &ctx.data_dir {
            Some(d) => d,
            None => return Ok(()),
        };
        let filename = format!("{}.jsonl", sanitize_filename(room_id));
        let path = dir.join("rooms").join(filename);
        self.write_or_queue(path, ev)
    }
    // AppState::persist_room_event:end

    // AppState::persist_room_pdu_meta:start
    //   purpose: Append the signed-PDU metadata (sig, signer_node, prev_events, depth) for
    //            one event to a per-room meta journal, SEPARATE from the client-event
    //            journal written by persist_room_event (internal-task).  This is what lets replay
    //            reconstruct a VERIFIABLE Pdu after restart — the client-event JSON alone
    //            cannot carry these fields because it feeds room_timeline/`/sync` directly
    //            and is rewritten from the clean timeline on compaction, so any extra keys
    //            here would either leak to clients or be silently dropped.
    //            Format: {"event_id","sig":<base64url-nopad>,"signer_node",
    //                     "prev_events":[...],"depth":<u64>,"content":<base64url-nopad>}.
    //            `content` is the Pdu's RAW content bytes (exactly what was fed into
    //            canonical_bytes for signing) — NOT re-derived from the client-event JSON
    //            on replay. serde_json::Value uses an unordered/BTreeMap-backed Map (no
    //            preserve_order feature in this workspace), so parsing the client-event's
    //            "content" and re-serializing it does NOT reproduce the original byte
    //            sequence when the source has non-alphabetical key order — a near-certainty
    //            for real client bodies (Element/nio send `{"msgtype":...,"body":...}`, not
    //            alphabetical). Storing the raw bytes here is what makes replay byte-exact,
    //            so verify_sig's canonical_bytes hash matches post-restart (internal-task RETURN).
    //            No-op when persistence is disabled (data_dir is None).
    //   input:  room_id — Matrix room identifier; event_id — the Pdu's event_id;
    //           sig — ed25519 signature bytes (may be empty if the Pdu is unsigned);
    //           signer_node — signing node_id (may be empty if unsigned);
    //           prev_events — Pdu.prev_events at insertion time; depth — Pdu.depth;
    //           content — Pdu.content raw bytes at insertion time (exactly as signed)
    //   output: none
    //   sideEffects: appends one JSON line to rooms/<sanitized_room_id>.pdumeta.jsonl
    #[allow(clippy::too_many_arguments)]
    pub fn persist_room_pdu_meta(
        &self,
        room_id: &str,
        event_id: &str,
        sig: &[u8],
        signer_node: &str,
        prev_events: &[String],
        depth: u64,
        content: &[u8],
    ) -> Result<(), String> {
        if self.room_set_aside(room_id) {
            return Ok(());
        }
        let ctx = &self.persist;
        let dir = match &ctx.data_dir {
            Some(d) => d,
            None => return Ok(()),
        };
        let filename = format!("{}.pdumeta.jsonl", sanitize_filename(room_id));
        let path = dir.join("rooms").join(filename);
        let rec = json!({
            "event_id":    event_id,
            "sig":         URL_SAFE_NO_PAD.encode(sig),
            "signer_node": signer_node,
            "prev_events": prev_events,
            "depth":       depth,
            "content":     URL_SAFE_NO_PAD.encode(content),
        });
        self.write_or_queue(path, &rec)
    }
    // AppState::persist_room_pdu_meta:end

    // AppState::persist_user:start
    //   purpose: Append a user registration record to accounts.jsonl.
    //            Format: {"localpart":"<u>","password_hash":"<h>","device_id":"<d>"}.
    //            The stored value is the Argon2id PHC hash, never plaintext.
    //            No-op when persistence is disabled.
    //   input:  localpart, password_hash (Argon2id PHC string), device_id
    //   output: none
    //   sideEffects: appends one JSON line to accounts.jsonl
    pub fn persist_user(&self, localpart: &str, password_hash: &str, device_id: &str) -> Result<(), String> {
        let ctx = &self.persist;
        let dir = match &ctx.data_dir {
            Some(d) => d,
            None => return Ok(()),
        };
        let path = dir.join("accounts.jsonl");
        let rec = json!({
            "localpart":     localpart,
            "password_hash": password_hash,
            "device_id":     device_id,
        });
        let line = format!("{rec}\n");
        off_executor(|| write_line(&path, &line, false))
    }
    // AppState::persist_user:end

    // AppState::persist_account_state:start
    //   purpose: Put a deactivation or a revocation epoch on disk, synced, before
    //            the request that asked for it is answered. It goes to
    //            account_state.jsonl, which replay applies on top of
    //            accounts.jsonl, so no account line, however late, undoes it.
    //   input:  record — {"localpart", "deactivated": true} or {"localpart", "epoch"[, "keep"]}
    //   output: Err when the record did not reach the disk; Ok without a data dir
    //   sideEffects: appends one line to account_state.jsonl
    // AppState::persist_account_state:end
    pub fn persist_account_state(&self, record: &Value) -> Result<(), String> {
        let Some(dir) = &self.persist.data_dir else {
            return Ok(());
        };
        self.write_account_line(record, true)
    }

    // CONTRACT: One line of account_state.jsonl; `durable` syncs it now.
    pub(crate) fn write_account_line(&self, record: &Value, durable: bool) -> Result<(), String> {
        let Some(dir) = &self.persist.data_dir else {
            return Ok(());
        };
        let line = format!("{record}\n");
        off_executor(|| write_line(&dir.join(ACCOUNT_STATE_JOURNAL), &line, durable))
    }

    // AppState::persist_alias:start
    //   purpose: Append an alias → room_id mapping to aliases.jsonl.
    //            Format: {"alias":"#name:srv","room_id":"!id:srv"}.
    //            No-op when persistence is disabled.
    //   input:  alias — full Matrix alias string; room_id — room identifier
    //   output: none
    //   sideEffects: appends one JSON line to aliases.jsonl
    pub fn persist_alias(&self, alias: &str, room_id: &str) -> Result<(), String> {
        let rec = json!({ "alias": alias, "room_id": room_id });
        self.journal_line("aliases.jsonl", &rec)
    }
    // AppState::persist_alias:end

    // AppState::register_managed_alias:start
    //   purpose: Register a machine-managed room alias (hub room, per-project
    //            room, queue room) in state.aliases AND journal it, so the
    //            mapping survives a restart via replay_aliases. First writer
    //            wins: an existing mapping is left untouched and NOT re-journaled,
    //            so the per-tick ensure_* calls cannot grow aliases.jsonl.
    //            Replaces the bare in-memory alias entries that previously lost
    //            every managed alias on restart (directory lookup 404 until the
    //            first new journal line re-created the alias).
    //   input:  alias — full "#name:server" string; room_id — the managed room
    //   output: none
    //   sideEffects: inserts into state.aliases when absent; appends one JSON
    //                line to aliases.jsonl via persist_alias when it inserted
    // AppState::register_managed_alias:end
    pub fn register_managed_alias(&self, alias: &str, room_id: &str) {
        let mut inserted = false;
        if let Ok(mut aliases) = self.aliases.lock() {
            if !aliases.contains_key(alias) {
                aliases.insert(alias.to_string(), room_id.to_string());
                inserted = true;
            }
        }
        // Not journalled, not kept: the next call tries again.
        if inserted && self.persist_alias(alias, room_id).is_err() {
            if let Ok(mut aliases) = self.aliases.lock() {
                aliases.remove(alias);
            }
        }
    }

    // AppState::persist_to_device:start
    //   purpose: Append one to-device message to data_dir/to_device.jsonl — a
    //            flat JSON-lines journal (the append-only + replay shape used by
    //            room PDU journals and accounts.jsonl), NOT a per-room sidecar but
    //            the same durability contract: best-effort, fsync'd, O_APPEND-cached
    //            via append_line(), replay restores via replay_to_device().
    //            Format: {"pos":N,"msg_id":"...","target_user":"...","target_device":"...",
    //                    "sender":"...","event_type":"...","content":{...}}.
    //            On replay, stream_pos is NOT reused (it is node-local and resets to 0
    //            on restart) — the file is replayed in file order and new positions are
    //            assigned. The pos field is stored only for debugging/telemetry.
    //            No-op when persistence is disabled (data_dir is None).
    //   input:  target_user, target_device — recipient identity;
    //           sender — verified sender user_id;
    //           event_type — to-device event type;
    //           content — event content JSON;
    //           msg_id — dedup key;
    //           pos — the stream_pos assigned to this message (for debugging/telemetry;
    //                 not trusted on replay — replay assigns fresh positions from the
    //                 live counter)
    //   output: none
    //   sideEffects: appends one JSON line to to_device.jsonl
    // AppState::persist_to_device:end
    pub fn persist_to_device(
        &self,
        target_user: &str,
        target_device: &str,
        sender: &str,
        event_type: &str,
        content: &Value,
        msg_id: &str,
        pos: u64,
    ) -> Result<(), String> {
        let rec = Self::to_device_line(target_user, target_device, sender, event_type, content, msg_id, pos);
        self.journal_line("to_device.jsonl", &rec)
    }

    // CONTRACT: One line of to_device.jsonl.
    pub(crate) fn to_device_line(
        target_user: &str,
        target_device: &str,
        sender: &str,
        event_type: &str,
        content: &Value,
        msg_id: &str,
        pos: u64,
    ) -> Value {
        json!({
            "pos":           pos,
            "msg_id":        msg_id,
            "target_user":   target_user,
            "target_device": target_device,
            "sender":        sender,
            "event_type":    event_type,
            "content":       content,
        })
    }

    // AppState::persist_media_blob:start
    //   purpose: Write one uploaded media blob to <data_dir>/media/<sanitized_media_id>
    //            plus a sibling "<sanitized_media_id>.ct" sidecar carrying the raw
    //            Content-Type string, so replay_media can restore both on restart.
    //            Best-effort like every other persist_* helper here: any fs error is
    //            printed to stderr and the call returns — never panics, never fails the
    //            upload response over a disk hiccup. No-op when persistence is disabled.
    //   input:  media_id — the id the blob was stored under; content_type — Content-Type
    //           string as received/defaulted at upload; bytes — raw file contents
    //   output: none (errors logged to stderr)
    //   sideEffects: creates <data_dir>/media/ (if absent) and writes two files
    pub fn persist_media_blob(&self, media_id: &str, content_type: &str, bytes: &[u8]) -> Result<(), String> {
        let ctx = &self.persist;
        let dir = match &ctx.data_dir {
            Some(d) => d,
            None => return Ok(()),
        };
        let media_dir = dir.join("media");
        let filename = sanitize_filename(media_id);
        let blob_path = media_dir.join(&filename);
        let written = mrgd_core::durable::create_private_dir(&media_dir)
            .and_then(|()| mrgd_core::durable::replace_file(&blob_path, bytes, true))
            .and_then(|()| {
                let ct_path = media_dir.join(format!("{filename}.ct"));
                mrgd_core::durable::replace_file(&ct_path, content_type.as_bytes(), true)
            });
        written.map_err(|e| {
            let _ = fs::remove_file(&blob_path);
            eprintln!("matrix-hs persist: persist_media_blob {media_id}: {e}");
            format!("media {media_id}: {e}")
        })
    }
    // AppState::persist_media_blob:end

    // AppState::persist_room_key_version_create:start
    //   purpose: Append a "create" record to room_key_versions.jsonl for one new
    //            E2EE key-backup version. No-op when persistence is disabled.
    //   input:  user_id, version, algorithm, auth_data — exactly what was stored
    //           in room_key_versions by create_room_key_version
    //   output: none
    //   sideEffects: appends one JSON line to room_key_versions.jsonl
    pub fn persist_room_key_version_create(
        &self,
        user_id: &str,
        version: &str,
        algorithm: &Value,
        auth_data: &Value,
    ) -> Result<(), String> {
        let rec = json!({
            "op": "create", "user_id": user_id, "version": version,
            "algorithm": algorithm, "auth_data": auth_data,
        });
        self.journal_line("room_key_versions.jsonl", &rec)
    }
    // AppState::persist_room_key_version_create:end

    // AppState::persist_room_key_version_update:start
    //   purpose: Append an "update" record to room_key_versions.jsonl. Only the
    //            fields actually changed (Some) are included in the record so
    //            replay can distinguish "left unchanged" from "explicitly cleared" —
    //            mirrors update_room_key_version's own Option semantics.
    //            No-op when persistence is disabled.
    //   input:  user_id, version; algorithm, auth_data — same Option<Value>
    //           semantics as update_room_key_version's parameters
    //   output: none
    //   sideEffects: appends one JSON line to room_key_versions.jsonl
    pub fn persist_room_key_version_update(
        &self,
        user_id: &str,
        version: &str,
        algorithm: Option<&Value>,
        auth_data: Option<&Value>,
    ) -> Result<(), String> {
        let mut rec = serde_json::Map::new();
        rec.insert("op".to_string(), json!("update"));
        rec.insert("user_id".to_string(), json!(user_id));
        rec.insert("version".to_string(), json!(version));
        if let Some(a) = algorithm {
            rec.insert("algorithm".to_string(), a.clone());
        }
        if let Some(ad) = auth_data {
            rec.insert("auth_data".to_string(), ad.clone());
        }
        self.journal_line("room_key_versions.jsonl", &Value::Object(rec))
    }
    // AppState::persist_room_key_version_update:end

    // AppState::persist_room_key_version_delete:start
    //   purpose: Append a "delete" record to room_key_versions.jsonl.
    //            No-op when persistence is disabled.
    //   input:  user_id, version
    //   output: none
    //   sideEffects: appends one JSON line to room_key_versions.jsonl
    pub fn persist_room_key_version_delete(&self, user_id: &str, version: &str) -> Result<(), String> {
        let rec = json!({ "op": "delete", "user_id": user_id, "version": version });
        self.journal_line("room_key_versions.jsonl", &rec)
    }
    // AppState::persist_room_key_version_delete:end

    // AppState::persist_room_key_put:start
    //   purpose: Append a "put" record to room_key_data.jsonl for one stored
    //            session's KeyBackupData. No-op when persistence is disabled.
    //   input:  user_id, version, room_id, session_id, data — exactly what was
    //           passed to put_room_key_session
    //   output: none
    //   sideEffects: appends one JSON line to room_key_data.jsonl
    pub fn persist_room_key_put(
        &self,
        user_id: &str,
        version: &str,
        room_id: &str,
        session_id: &str,
        data: &Value,
    ) -> Result<(), String> {
        let rec = json!({
            "op": "put", "user_id": user_id, "version": version,
            "room_id": room_id, "session_id": session_id, "data": data,
        });
        self.journal_line("room_key_data.jsonl", &rec)
    }
    // AppState::persist_room_key_put:end

    // AppState::persist_room_key_delete:start
    //   purpose: Append a delete record to room_key_data.jsonl, scoped exactly like
    //            delete_room_key_data (room_id/session_id optional — None means
    //            "all"). No-op when persistence is disabled.
    //   input:  user_id, version; room_id, session_id — same scoping as
    //           delete_room_key_data
    //   output: none
    //   sideEffects: appends one JSON line to room_key_data.jsonl
    pub fn persist_room_key_delete(
        &self,
        user_id: &str,
        version: &str,
        room_id: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<(), String> {
        let rec = match (room_id, session_id) {
            (Some(rid), Some(sid)) => json!({
                "op": "delete_session", "user_id": user_id, "version": version,
                "room_id": rid, "session_id": sid,
            }),
            (Some(rid), None) => json!({
                "op": "delete_room", "user_id": user_id, "version": version, "room_id": rid,
            }),
            (None, _) => json!({
                "op": "delete_all", "user_id": user_id, "version": version,
            }),
        };
        self.journal_line("room_key_data.jsonl", &rec)
    }
    // AppState::persist_room_key_delete:end

    // AppState::persist_device_keys:start
    //   purpose: Append a "device_keys" record to e2ee_device_keys.jsonl with the
    //            full device_keys blob this device now holds. One line per
    //            upload: replay keeps the last line per (user_id, device_id),
    //            which is exactly the in-memory last-wins map. No-op when
    //            persistence is disabled.
    //   input:  user_id, device_id, keys — the blob stored in device_keys
    //   output: none
    //   sideEffects: appends one JSON line to e2ee_device_keys.jsonl
    pub fn persist_device_keys(&self, user_id: &str, device_id: &str, keys: &Value) -> Result<(), String> {
        let rec = json!({
            "op": "device_keys", "user_id": user_id, "device_id": device_id, "keys": keys,
        });
        self.journal_line("e2ee_device_keys.jsonl", &rec)
    }
    // AppState::persist_device_keys:end

    // AppState::persist_device_otks:start
    //   purpose: Append a "device_otks" record to e2ee_device_otks.jsonl carrying
    //            the device's WHOLE remaining OTK map after a mutation. A whole-slot
    //            line (not per-key deltas) is what makes replay exact: the last
    //            line per (user_id, device_id) is the slot, so a claimed key is
    //            simply absent from the next line and can never come back.
    //            No-op when persistence is disabled.
    //   input:  user_id, device_id, otks — the slot as it stands after the change
    //   output: none
    //   sideEffects: appends one JSON line to e2ee_device_otks.jsonl
    pub fn persist_device_otks(
        &self,
        user_id: &str,
        device_id: &str,
        otks: &std::collections::HashMap<String, Value>,
    ) -> Result<(), String> {
        let rec = json!({
            "op": "device_otks", "user_id": user_id, "device_id": device_id, "otks": otks,
        });
        self.journal_line("e2ee_device_otks.jsonl", &rec)
    }
    // AppState::persist_device_otks:end

    // AppState::persist_device_keys_deleted:start
    //   purpose: Append a "device_keys_deleted" record to e2ee_device_keys.jsonl
    //            so replay drops this device slot instead of resurrecting it from
    //            an earlier device_keys line. One line per deletion; replay applies
    //            lines in order, so a later re-upload for the same slot wins again.
    //            No-op when persistence is disabled.
    //   input:  user_id, device_id
    //   output: none
    //   sideEffects: appends one JSON line to e2ee_device_keys.jsonl
    pub fn persist_device_keys_deleted(&self, user_id: &str, device_id: &str) -> Result<(), String> {
        let rec = json!({
            "op": "device_keys_deleted", "user_id": user_id, "device_id": device_id,
        });
        let Some(dir) = &self.persist.data_dir else {
            return Ok(());
        };
        self.write_or_queue(dir.join("e2ee_device_keys.jsonl"), &rec)
    }
    // AppState::persist_device_keys_deleted:end

    // AppState::persist_device_otks_deleted:start
    //   purpose: Append a "device_otks_deleted" record to e2ee_device_otks.jsonl so
    //            replay drops this device slot's OTK map instead of resurrecting it.
    //            No-op when persistence is disabled.
    //   input:  user_id, device_id
    //   output: none
    //   sideEffects: appends one JSON line to e2ee_device_otks.jsonl
    pub fn persist_device_otks_deleted(&self, user_id: &str, device_id: &str) -> Result<(), String> {
        let rec = json!({
            "op": "device_otks_deleted", "user_id": user_id, "device_id": device_id,
        });
        let Some(dir) = &self.persist.data_dir else {
            return Ok(());
        };
        self.write_or_queue(dir.join("e2ee_device_otks.jsonl"), &rec)
    }
    // AppState::persist_device_otks_deleted:end

    // AppState::persist_device_revoked:start
    //   purpose: Append a "device_revoked" record to revoked_devices.jsonl so a
    //            token revoked by POST /logout or DELETE /devices stays revoked
    //            across a restart: replay re-inserts the pair into
    //            state.revoked_devices and authenticate keeps answering
    //            M_UNKNOWN_TOKEN "device has been deleted". Same journal sink as
    //            persist_device_keys_deleted / persist_device_otks_deleted.
    //            No-op when persistence is disabled.
    //   input:  user_id, device_id
    //   output: none
    //   sideEffects: appends one JSON line to revoked_devices.jsonl
    pub fn persist_device_revoked(&self, user_id: &str, device_id: &str) -> Result<(), String> {
        let rec = json!({
            "op": "device_revoked", "user_id": user_id, "device_id": device_id,
        });
        let Some(dir) = &self.persist.data_dir else {
            return Ok(());
        };
        self.write_or_queue(dir.join("revoked_devices.jsonl"), &rec)
    }
    // AppState::persist_device_revoked:end

    // AppState::persist_device_unrevoked:start
    //   purpose: Append a "device_unrevoked" record to revoked_devices.jsonl when a
    //            login re-registers a device_id whose token was revoked (add_device
    //            clears the in-memory marker). Without this line replay would keep
    //            the device revoked after a restart while the live state had
    //            cleared it, and a just-logged-in session would come back dead.
    //            No-op when persistence is disabled.
    //   input:  user_id, device_id
    //   output: none
    //   sideEffects: appends one JSON line to revoked_devices.jsonl
    pub fn persist_device_unrevoked(&self, user_id: &str, device_id: &str) -> Result<(), String> {
        let rec = json!({
            "op": "device_unrevoked", "user_id": user_id, "device_id": device_id,
        });
        self.journal_line("revoked_devices.jsonl", &rec)
    }
    // AppState::persist_device_unrevoked:end
}

// ── Startup replay ─────────────────────────────────────────────────────────────

// replay_from_dir:start
//   purpose: Replay all on-disk journals into a fresh AppState to restore durable state.
//            Called by build_state() in main.rs when MATRIX_HS_DATA_DIR is set.
//            Also used directly in tests to verify round-trip persistence.
//
//            Algorithm:
//              1. Scan rooms/<file>.jsonl for each file, SKIPPING <file>.pdumeta.jsonl
//                 sidecars (internal-task — they are read per room by PduMetaIndex from inside
//                 replay_room_journal, not iterated as their own room journal here; their
//                 lines have no "room_id"/"event_id" in the client-event shape).  Each
//                 remaining line is a client-event JSON.
//                 Events without "state_key" go into RoomLog (as Pdus) + room_timeline.
//                 Events with "state_key" go into room_state + room_timeline.
//                 Dedup: RoomLog.add() is idempotent by event_id; for room_state we replace
//                 by (event_type, state_key) last-wins; for room_timeline we skip event_ids
//                 already present (HashSet dedup).
//              2. Read accounts.jsonl — insert into users; last-write-wins per localpart.
//              3. Read aliases.jsonl  — insert into aliases; last-write-wins per alias.
//              4. Set stream_pos to the total number of timeline entries restored.
//
//            Resilience: malformed JSON lines are skipped with a stderr warning; missing
//            files are treated as empty (not an error).
//
//   input:  state — Arc<AppState> to populate (should be freshly constructed);
//           data_dir — path to the data directory
//   output: Result<(), String> — Ok or error message describing a fatal setup failure
//   sideEffects: populates state.rooms, room_state, room_timeline, users, aliases;
//                updates stream_pos
pub fn replay_from_dir(state: &std::sync::Arc<AppState>, data_dir: &Path) -> Result<(), String> {
    crate::journal_repair::mend_tails(data_dir);
    state.open_stream(data_dir)?;
    replay_rooms_from_dir_sync(state, data_dir)?;
    replay_non_rooms_from_dir(state, data_dir)?;
    state.finish_stream();
    Ok(())
}

// room_journal_paths:start
//   purpose: Collect the room journal files under data_dir/rooms: every file
//            with a .jsonl extension except the <sanitized>.pdumeta.jsonl
//            sidecars (internal-task — they are loaded per-room by
//            PduMetaIndex from inside replay_room_journal, not iterated
//            as their own room journal here; their lines have no
//            "room_id"/"event_id" in the client-event shape).
//   input:  data_dir — data directory
//   output: Vec<PathBuf> — room journal paths in directory order
//   sideEffects: none
// room_journal_paths:end
fn room_journal_paths(data_dir: &Path) -> Result<Vec<PathBuf>, String> {
    let rooms_dir = data_dir.join("rooms");
    if !rooms_dir.exists() {
        return Ok(Vec::new());
    }
    let entries = fs::read_dir(&rooms_dir)
        .map_err(|e| format!("replay: read_dir {}: {e}", rooms_dir.display()))?;
    let mut paths = Vec::new();
    for entry_result in entries {
        let entry = match entry_result {
            Ok(e) => e,
            Err(e) => {
                eprintln!("matrix-hs replay: read_dir entry error: {e}");
                continue;
            }
        };
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }
        // internal-task: <sanitized>.pdumeta.jsonl also ends in ".jsonl" (extension() only sees
        // the LAST component) — it is a sidecar read by PduMetaIndex from inside
        // replay_room_journal for its matching <sanitized>.jsonl file, never a room
        // journal in its own right.  Skip it here or its meta lines (no "room_id"/
        // "event_id" in the client-event shape) would be mis-parsed as malformed events.
        let is_pdumeta = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.ends_with(".pdumeta.jsonl"))
            .unwrap_or(false);
        if is_pdumeta {
            continue;
        }
        paths.push(path);
    }
    Ok(paths)
}

// backfill_missing_room_secrets:start
//   purpose: For every room that has a journal but no secret sidecar, generate
//            a secret, write the sidecar, and register it in-memory and in the
//            cluster. This handles rooms created before selective replication
//            (hub rooms, bridge rooms) and rooms whose sidecar was lost.
//            The secret is also delivered via signed invite so peer nodes
//            converge on the same secret (docs/selective-replication.md section 5).
//   input:  state, data_dir
//   output: none (best-effort, errors logged)
//   sideEffects: writes <data_dir>/rooms/<sanitized>.secret (0600); updates
//                room_secrets map; calls cluster.set_room_secret; delivers
//                signed invites to remote members with the room_secret
// backfill_missing_room_secrets:end
fn backfill_missing_room_secrets(state: &std::sync::Arc<AppState>, data_dir: &Path) {
    let rooms_dir = data_dir.join("rooms");
    let Ok(rd) = std::fs::read_dir(&rooms_dir) else {
        return;
    };
    for entry in rd.flatten() {
        let fname = entry.file_name();
        let Some(fname) = fname.to_str() else { continue };
        if !fname.ends_with(".jsonl") || fname.ends_with(".pdumeta.jsonl") {
            continue;
        }
        let stem = fname.strip_suffix(".jsonl").unwrap_or("");
        let secret_path = rooms_dir.join(format!("{stem}.secret"));
        if secret_path.exists() {
            continue;
        }
        // Derive room_id from the journal filename (reverse of sanitize_filename).
        // The journal file is named <sanitized_room_id>.jsonl.
        // We need to find the actual room_id from the journal's first event.
        // Only the first line is needed (its room_id): read that one line, not
        // the whole journal into a String. The old read_to_string held an entire
        // room journal (~20 MiB for one 16k-event room) just to inspect one line.
        let Ok(file) = File::open(entry.path()) else { continue };
        let mut first_line = String::new();
        if BufReader::new(file).read_line(&mut first_line).is_err() {
            continue;
        }
        let Some(first_line) = first_line.lines().next() else { continue };
        let Ok(ev) = serde_json::from_str::<Value>(first_line) else { continue };
        let Some(room_id) = ev.get("room_id").and_then(|v| v.as_str()) else { continue };
        // Only backfill for hub/bridge rooms (rooms starting with !hubd- or !hub-)
        // Regular client rooms get their secret at create time via routes/rooms.rs.
        if !room_id.starts_with("!hubd-") && !room_id.starts_with("!hub-") {
            continue;
        }
        // Check if we already have the secret in memory (from selective_secret_replay)
        let has_secret = state
            .room_secrets
            .lock()
            .ok()
            .map(|m| m.contains_key(room_id))
            .unwrap_or(false);
        if has_secret {
            continue;
        }
        // Generate and persist the secret
        let room_secret: Vec<u8> = (0..32).map(|_| rand::random::<u8>()).collect();
        if let Err(e) = mrgd_core::durable::replace_file(&secret_path, &room_secret, true) {
            mrgd_core::wall_eprintln!("[matrix-hs] backfill: secret sidecar for {room_id}: {e}");
            continue;
        }
        if let Ok(mut m) = state.room_secrets.lock() {
            m.insert(room_id.to_string(), room_secret.clone());
        }
        #[cfg(feature = "cluster")]
        if let Some(c) = state.cluster.as_ref() {
            c.set_room_secret(room_id, room_secret.clone());
        }
        mrgd_core::wall_eprintln!("[matrix-hs] backfill: generated secret for {room_id}");

        // Deliver via signed invite to remote members so peer nodes converge
        // on the same secret. We create a synthetic invite event with the
        // room_secret in the content and call deliver_invite for each remote member.
        #[cfg(feature = "cluster")]
        {
            let members = state.joined_members(room_id);
            let secret_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&room_secret);
            for member in members {
                // Skip local members (same server) - they already have the secret in memory
                if member.ends_with(&format!(":{}", state.server_name)) {
                    continue;
                }
                // Create a synthetic m.room.member invite event with room_secret
                let invite_event = crate::state::StateEvent {
                    event_type: "m.room.member".to_string(),
                    state_key: member.clone(),
                    sender: format!("@hubd:{}", state.server_name),
                    content: serde_json::json!({
                        "membership": "invite",
                        "room_secret": secret_b64
                    }),
                    event_id: format!("$backfill_{}", room_secret.iter().map(|b| format!("{:02x}", b)).collect::<String>()),
                    room_id: room_id.to_string(),
                    origin_server_ts: state.hlc_now(),
                };
                crate::node_invite::deliver_invite(state, &invite_event, &member);
            }
        }
    }
}

// replay_rooms_from_dir_sync:start
//   purpose: Replay only the room journals of data_dir/rooms, one file at a
//            time, without yielding and without requiring a tokio runtime.
//            This is the synchronous path used by replay_from_dir (and by
//            tests); the async replay_rooms_from_dir (with chunk yields)
//            is the background path used by build_state.
//   input:  state; data_dir
//   output: Result<(), String>
//   sideEffects: populates state.rooms/room_state/room_timeline/stream_pos;
//                backfills missing secret sidecars for hub rooms
// replay_rooms_from_dir_sync:end
pub fn replay_rooms_from_dir_sync(
    state: &std::sync::Arc<AppState>,
    data_dir: &Path,
) -> Result<(), String> {
    for path in room_journal_paths(data_dir)? {
        replay_room_journal(state, &path);
    }
    backfill_missing_room_secrets(state, data_dir);
    // Replay is the process's largest transient peak: hand its address space
    // back now instead of leaving it in the allocator's retained pool.
    crate::alloc_bound::release_retained_extents();
    Ok(())
}

// replay_rooms_from_dir:start
//   purpose: Replay only the room journals of data_dir/rooms, one file at a time,
//            yielding every `chunk` files so a caller running this in the
//            background lets the runtime (and the HTTP listener) make progress
//            between files. The startup peak this bounds is the whole point:
//            replaying all rooms in one uninterrupted pass held ~2.9 GiB RSS on
//            the stand against a 3 GiB rctl cap, and the kernel killed the
//            process. `chunk` None = no yield (the synchronous path is
//            replay_rooms_from_dir_sync, used by replay_from_dir).
//   input:  state; data_dir; chunk — files per yield, None to never yield
//   output: Result<(), String>
//   sideEffects: populates state.rooms/room_state/room_timeline/stream_pos,
//                yields to the runtime between chunks; backfills missing secret sidecars
// replay_rooms_from_dir:end
pub async fn replay_rooms_from_dir(
    state: &std::sync::Arc<AppState>,
    data_dir: &Path,
    chunk: Option<usize>,
) -> Result<(), String> {
    let paths = room_journal_paths(data_dir)?;
    let mut since_yield = 0usize;
    for path in paths {
        replay_room_journal(state, &path);
        if let Some(chunk) = chunk {
            since_yield += 1;
            if since_yield >= chunk {
                since_yield = 0;
                tokio::task::yield_now().await;
            }
        }
    }
    state.finish_stream();
    backfill_missing_room_secrets(state, data_dir);
    // Same peak as the sync path, released as soon as the replay task ends.
    crate::alloc_bound::release_retained_extents();
    Ok(())
}

// replay_non_rooms_from_dir:start
//   purpose: Replay everything in data_dir except the room journals (accounts,
//            aliases, media, key-backup journals, to-device, device keys/OTKs).
//            Split from the room phase so the heavy room replay can run in the
//            background: this half is small and must finish before the listener
//            serves requests that depend on it (keys/query sees restored devices).
//   input:  state; data_dir
//   output: Result<(), String>
//   sideEffects: as each replay_* below
// replay_non_rooms_from_dir:end
pub fn replay_non_rooms_from_dir(
    state: &std::sync::Arc<AppState>,
    data_dir: &Path,
) -> Result<(), String> {
    crate::journal_repair::mend_tails(data_dir);
    state.open_stream(data_dir)?;
    state.account_journal.replaying.store(true, std::sync::atomic::Ordering::SeqCst);

    // ── 2. Accounts journal ──────────────────────────────────────────────────
    let accounts_path = data_dir.join("accounts.jsonl");
    replay_accounts(state, &accounts_path)?;
    replay_account_state(state, &data_dir.join(ACCOUNT_STATE_JOURNAL))?;
    state.load_pushers(data_dir)?;

    // ── 3. Aliases journal ───────────────────────────────────────────────────
    let aliases_path = data_dir.join("aliases.jsonl");
    replay_aliases(state, &aliases_path)?;

    // ── 4. Media blobs ───────────────────────────────────────────────────────
    let media_dir = data_dir.join("media");
    if media_dir.exists() {
        replay_media(state, &media_dir);
    }

    // ── 5. E2EE key-backup journals ──────────────────────────────────────────
    // Versions MUST replay before data: delete_room_key_data (§ replay_room_key_data)
    // consults room_key_versions to decide whether a "put" targets a version that
    // still exists in the FINAL post-replay state (a put for a since-deleted
    // version is simply dropped, mirroring how a live delete_room_key_version
    // eagerly clears that version's room_key_data).
    let versions_path = data_dir.join("room_key_versions.jsonl");
    replay_room_key_versions(state, &versions_path)?;
    let data_path = data_dir.join("room_key_data.jsonl");
    replay_room_key_data(state, &data_path)?;

    // ── 6. To-device queue journal ───────────────────────────────────────────────
    // replay_to_device populates to_device_queue with undelivered messages that
    // survived the last run. New stream_pos values are assigned from the live
    // counter in file order — stream_pos is node-local and resets to 0 on restart,
    // so the persisted "pos" field is NOT trusted for ordering, only for debugging.
    let td_path = data_dir.join("to_device.jsonl");
    replay_to_device(state, &td_path)?;

    // ── 7. E2EE device keys / OTKs ───────────────────────────────────────────
    // Before the listener opens (replay_from_dir runs in build_state), so a
    // keys/query arriving right after start already sees the restored devices.
    let dk_path = data_dir.join("e2ee_device_keys.jsonl");
    replay_device_keys(state, &dk_path)?;
    let otk_path = data_dir.join("e2ee_device_otks.jsonl");
    replay_device_otks(state, &otk_path)?;

    // ── 8. Revoked device tokens ────────────────────────────────────────────
    // A logout that did not survive a restart made every client log in again
    // after each release. Replay while the listener is still closed, so the
    // very first authenticate already rejects the old token.
    let revoked_path = data_dir.join("revoked_devices.jsonl");
    replay_revoked_devices(state, &revoked_path)?;
    state.load_account_journal(data_dir)?;
    state.account_journal.replaying.store(false, std::sync::atomic::Ordering::SeqCst);

    Ok(())
}
// replay_from_dir:end

// replay_to_device:start
//   purpose: Replay data_dir/to_device.jsonl into the queue of messages the
//            devices have not acknowledged. The journal loses a message once a
//            sync token covers it.
//            Records are replayed in file order; each keeps the position it was
//            stored with ("pos"), so that a token taken after it still covers it.
//            A record of an earlier version has none and takes the next one.
//   input:  state — Arc<AppState> (freshly constructed, data_dir set);
//           path — path to to_device.jsonl
//   output: Err when the journal cannot be read
//   sideEffects: populates state.to_device.to_device_queue
// replay_to_device:end
fn replay_to_device(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    let reader = BufReader::new(bytes.as_slice());
    {
        let mut queue = match state.to_device.to_device_queue.lock() {
            Ok(g) => g,
            Err(_) => {
                eprintln!("matrix-hs replay: to_device_queue poisoned");
                return Err("to_device queue poisoned".to_string());
            }
        };
        for (line_no, line_result) in journal_lines(reader).enumerate() {
            let line = match line_result {
                Ok(l) => l,
                Err(e) => {
                    eprintln!(
                        "matrix-hs replay: to_device read line {} of {}: {e}",
                        line_no + 1,
                        path.display()
                    );
                    continue;
                }
            };
            if line.trim().is_empty() {
                continue;
            }
            let rec: Value = match serde_json::from_str(&line) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!(
                        "matrix-hs replay: to_device parse line {} of {}: {e}",
                        line_no + 1,
                        path.display()
                    );
                    continue;
                }
            };
            let target_user = match rec.get("target_user").and_then(|v| v.as_str()) {
                Some(s) => s.to_string(),
                None => continue,
            };
            let target_device = match rec.get("target_device").and_then(|v| v.as_str()) {
                Some(s) => s.to_string(),
                None => continue,
            };
            let msg_id = match rec.get("msg_id").and_then(|v| v.as_str()) {
                Some(s) => s.to_string(),
                None => continue,
            };
            // The position it had: a token taken after it acknowledged it.
            let pos = rec.get("pos").and_then(|v| v.as_u64()).unwrap_or_else(|| state.take_pos());
            let ev = json!({
                "sender":  rec.get("sender").and_then(|v| v.as_str()).unwrap_or(""),
                "type":    rec.get("event_type").and_then(|v| v.as_str()).unwrap_or(""),
                "content": rec.get("content").cloned().unwrap_or(json!({})),
            });
            queue
                .entry((target_user, target_device))
                .or_default()
                .push((pos, msg_id, ev));
        }
    }
    Ok(())
}

// replay_room_key_versions:start
//   purpose: Replay room_key_versions.jsonl (create/update/delete ops, in file
//            order) to reconstruct state.e2ee.room_key_versions, room_key_backup_seq,
//            and room_key_current_version exactly as they were at the moment the
//            journal was last written. This is an EVENT LOG replay (not a
//            snapshot): applying the same ops in the same order reproduces the
//            same final maps, including room_key_backup_seq (derived as the max
//            numeric version seen per user across all "create" ops) so a restart
//            never reuses a version number.
//   input:  state — Arc<AppState> to populate; path — room_key_versions.jsonl path
//   output: none (errors logged to stderr per line)
//   sideEffects: mutates state.e2ee.room_key_versions, room_key_backup_seq,
//                room_key_current_version
fn replay_room_key_versions(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    let reader = BufReader::new(bytes.as_slice());
    for (line_no, line_result) in journal_lines(reader).enumerate() {
        let line = match line_result {
            Ok(l) => l,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: {} line {}: {e}",
                    path.display(),
                    line_no + 1
                );
                continue;
            }
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let rec: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: {} line {}: {e}",
                    path.display(),
                    line_no + 1
                );
                continue;
            }
        };
        let op = rec.get("op").and_then(|v| v.as_str()).unwrap_or("");
        let user_id = match rec.get("user_id").and_then(|v| v.as_str()) {
            Some(u) => u.to_string(),
            None => continue,
        };
        let version = match rec.get("version").and_then(|v| v.as_str()) {
            Some(v) => v.to_string(),
            None => continue,
        };

        match op {
            "create" => {
                let algorithm = rec.get("algorithm").cloned().unwrap_or(Value::Null);
                let auth_data = rec.get("auth_data").cloned().unwrap_or(Value::Null);
                if let Ok(mut versions) = state.e2ee.room_key_versions.lock() {
                    versions.insert(
                        (user_id.clone(), version.clone()),
                        crate::state::RoomKeyBackupVersion {
                            algorithm,
                            auth_data,
                            etag: 0,
                        },
                    );
                }
                if let Ok(mut cur) = state.e2ee.room_key_current_version.lock() {
                    cur.insert(user_id.clone(), version.clone());
                }
                if let Ok(n) = version.parse::<u64>() {
                    if let Ok(mut seq) = state.e2ee.room_key_backup_seq.lock() {
                        let slot = seq.entry(user_id.clone()).or_insert(0);
                        if n > *slot {
                            *slot = n;
                        }
                    }
                }
            }
            "update" => {
                if let Ok(mut versions) = state.e2ee.room_key_versions.lock() {
                    if let Some(meta) = versions.get_mut(&(user_id.clone(), version.clone())) {
                        if let Some(a) = rec.get("algorithm") {
                            meta.algorithm = a.clone();
                        }
                        if let Some(ad) = rec.get("auth_data") {
                            meta.auth_data = ad.clone();
                        }
                    }
                }
            }
            "delete" => {
                let key = (user_id.clone(), version.clone());
                if let Ok(mut versions) = state.e2ee.room_key_versions.lock() {
                    versions.remove(&key);
                }
                if let Ok(mut data) = state.e2ee.room_key_data.lock() {
                    data.remove(&key);
                }
                if let Ok(mut cur) = state.e2ee.room_key_current_version.lock() {
                    if cur.get(&user_id).map(|v| v.as_str()) == Some(version.as_str()) {
                        cur.remove(&user_id);
                    }
                }
            }
            other => {
                eprintln!(
                    "matrix-hs replay: room_key_versions line {} unknown op {other:?} — skipped",
                    line_no + 1
                );
            }
        }
    }
    Ok(())
}
// replay_room_key_versions:end

// replay_room_key_data:start
//   purpose: Replay room_key_data.jsonl (put/delete_session/delete_room/delete_all
//            ops, in file order) to reconstruct state.e2ee.room_key_data and each
//            touched version's etag counter. A "put" for a (user_id, version) that
//            no longer exists in state.e2ee.room_key_versions (because a LATER "delete"
//            op in room_key_versions.jsonl removed it) is dropped — this mirrors
//            the live behaviour where delete_room_key_version eagerly clears that
//            version's data, so an orphaned put from before the delete must not
//            resurrect it. MUST be called after replay_room_key_versions.
//   input:  state — Arc<AppState> (room_key_versions already replayed);
//           path — room_key_data.jsonl path
//   output: none (errors logged to stderr per line)
//   sideEffects: mutates state.e2ee.room_key_data; bumps room_key_versions[..].etag
fn replay_room_key_data(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    let reader = BufReader::new(bytes.as_slice());
    for (line_no, line_result) in journal_lines(reader).enumerate() {
        let line = match line_result {
            Ok(l) => l,
            Err(e) => {
                eprintln!("matrix-hs replay: {} line {}: {e}",
                    path.display(), line_no + 1);
                continue;
            }
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let rec: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: {} line {}: {e}",
                    path.display(),
                    line_no + 1
                );
                continue;
            }
        };
        let op = rec.get("op").and_then(|v| v.as_str()).unwrap_or("");
        let user_id = match rec.get("user_id").and_then(|v| v.as_str()) {
            Some(u) => u.to_string(),
            None => continue,
        };
        let version = match rec.get("version").and_then(|v| v.as_str()) {
            Some(v) => v.to_string(),
            None => continue,
        };
        let key = (user_id.clone(), version.clone());

        // Skip ops targeting a version that no longer exists in the final state
        // (it was deleted by a later room_key_versions.jsonl "delete" op).
        let version_exists = state
            .e2ee
            .room_key_versions
            .lock()
            .map(|v| v.contains_key(&key))
            .unwrap_or(false);
        if !version_exists {
            continue;
        }

        match op {
            "put" => {
                let room_id = match rec.get("room_id").and_then(|v| v.as_str()) {
                    Some(r) => r.to_string(),
                    None => continue,
                };
                let session_id = match rec.get("session_id").and_then(|v| v.as_str()) {
                    Some(s) => s.to_string(),
                    None => continue,
                };
                let data = rec.get("data").cloned().unwrap_or(Value::Null);
                if let Ok(mut store) = state.e2ee.room_key_data.lock() {
                    store
                        .entry(key.clone())
                        .or_default()
                        .entry(room_id)
                        .or_default()
                        .insert(session_id, data);
                }
                bump_etag_replay(state, &key);
            }
            "delete_session" => {
                let room_id = rec
                    .get("room_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let session_id = rec
                    .get("session_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if let Ok(mut store) = state.e2ee.room_key_data.lock() {
                    if let Some(rooms) = store.get_mut(&key) {
                        if let Some(sessions) = rooms.get_mut(&room_id) {
                            sessions.remove(&session_id);
                        }
                    }
                }
                bump_etag_replay(state, &key);
            }
            "delete_room" => {
                let room_id = rec
                    .get("room_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if let Ok(mut store) = state.e2ee.room_key_data.lock() {
                    if let Some(rooms) = store.get_mut(&key) {
                        rooms.remove(&room_id);
                    }
                }
                bump_etag_replay(state, &key);
            }
            "delete_all" => {
                if let Ok(mut store) = state.e2ee.room_key_data.lock() {
                    store.remove(&key);
                }
                bump_etag_replay(state, &key);
            }
            other => {
                eprintln!(
                    "matrix-hs replay: room_key_data line {} unknown op {other:?} — skipped",
                    line_no + 1
                );
            }
        }
    }
    Ok(())
}
// replay_room_key_data:end

// replay_device_keys:start
//   purpose: Replay e2ee_device_keys.jsonl to rebuild state.e2ee.device_keys:
//            each line is a full blob for one (user_id, device_id), and the
//            LAST line per slot wins — the same last-write-wins rule the live
//            map has. A "device_keys_deleted" line removes the slot, so a
//            deleted device is not resurrected by an earlier blob. Every
//            surviving slot is also put back into state.devices (the device
//            list is not journalled), so GET /devices lists it and DELETE
//            /devices can remove it after a restart. A malformed
//            line is skipped with a stderr warning; a missing file is the
//            caller's concern (it checks exists()).
//   input:  state; path — e2ee_device_keys.jsonl path
//   output: none
//   sideEffects: populates state.e2ee.device_keys and state.devices
// replay_device_keys:end
fn replay_device_keys(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    for (line_no, line) in journal_lines(bytes.as_slice()).enumerate() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                eprintln!("matrix-hs replay: {} line {}: {e}", path.display(), line_no + 1);
                continue;
            }
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let rec: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: {} line {}: {e}",
                    path.display(),
                    line_no + 1
                );
                continue;
            }
        };
        let (Some(user_id), Some(device_id)) = (
            rec.get("user_id").and_then(|v| v.as_str()),
            rec.get("device_id").and_then(|v| v.as_str()),
        ) else {
            continue;
        };
        let slot = (user_id.to_string(), device_id.to_string());
        let mut present = None;
        if let Ok(mut guard) = state.e2ee.device_keys.lock() {
            match (rec.get("op").and_then(|v| v.as_str()), rec.get("keys")) {
                (Some("device_keys_deleted"), _) => {
                    guard.remove(&slot);
                    present = Some(false);
                }
                (_, Some(keys)) => {
                    guard.insert(slot, keys.clone());
                    present = Some(true);
                }
                _ => {}
            }
        }
        // The device list itself is not journalled: without this a restart left
        // every older device's keys in keys/query while GET /devices listed none
        // of them, so nothing could ever delete them and senders kept sharing
        // room keys with hundreds of dead devices. A device with keys on disk is
        // a device of the account until DELETE /devices or logout removes it.
        if let (Some(p), Ok(mut devices)) = (present, state.devices.lock()) {
            if p {
                devices.entry(user_id.to_string()).or_default().insert(device_id.to_string());
            } else if let Some(set) = devices.get_mut(user_id) {
                set.remove(device_id);
            }
        }
    }
    Ok(())
}

// replay_device_otks:start
//   purpose: Replay e2ee_device_otks.jsonl to rebuild state.e2ee.device_otks:
//            each line is the device's WHOLE OTK map at that moment, and the
//            LAST line per (user_id, device_id) wins. Because keys are only
//            ever removed by claiming them, a claimed key is absent from the
//            next line and is not resurrected by replay. A
//            "device_otks_deleted" line removes the slot. Malformed lines are
//            skipped with a stderr warning.
//   input:  state; path — e2ee_device_otks.jsonl path
//   output: none
//   sideEffects: populates state.e2ee.device_otks
// replay_device_otks:end
fn replay_device_otks(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    for (line_no, line) in journal_lines(bytes.as_slice()).enumerate() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                eprintln!("matrix-hs replay: {} line {}: {e}", path.display(), line_no + 1);
                continue;
            }
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let rec: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: {} line {}: {e}",
                    path.display(),
                    line_no + 1
                );
                continue;
            }
        };
        let (Some(user_id), Some(device_id)) = (
            rec.get("user_id").and_then(|v| v.as_str()),
            rec.get("device_id").and_then(|v| v.as_str()),
        ) else {
            continue;
        };
        let slot = (user_id.to_string(), device_id.to_string());
        if let Ok(mut guard) = state.e2ee.device_otks.lock() {
            match (rec.get("op").and_then(|v| v.as_str()), rec.get("otks").and_then(|v| v.as_object())) {
                (Some("device_otks_deleted"), _) => {
                    guard.remove(&slot);
                }
                (_, Some(otks)) => {
                    let map: std::collections::HashMap<String, Value> =
                        otks.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    guard.insert(slot, map);
                }
                _ => {}
            }
        }
    }
    Ok(())
}

// replay_revoked_devices:start
//   purpose: Replay revoked_devices.jsonl to rebuild state.revoked_devices so a
//            logout survives a restart: "device_revoked" inserts a pair and
//            "device_unrevoked" (a later same-device login, add_device) removes
//            it. Lines are applied in file order, so the last line per pair wins,
//            exactly like the live set. Without this a restart resurrected every
//            token revoked by logout. Malformed lines are skipped with a stderr
//            warning.
//   input:  state; path — revoked_devices.jsonl path
//   output: none
//   sideEffects: populates state.revoked_devices
// replay_revoked_devices:end
fn replay_revoked_devices(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    let text = String::from_utf8_lossy(&bytes);
    for (line_no, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let rec: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: {} line {}: {e}",
                    path.display(),
                    line_no + 1
                );
                continue;
            }
        };
        let (Some(user_id), Some(device_id), Some(op)) = (
            rec.get("user_id").and_then(|v| v.as_str()),
            rec.get("device_id").and_then(|v| v.as_str()),
            rec.get("op").and_then(|v| v.as_str()),
        ) else {
            continue;
        };
        let slot = (user_id.to_string(), device_id.to_string());
        if let Ok(mut revoked) = state.revoked_devices.lock() {
            match op {
                "device_revoked" => {
                    revoked.insert(slot);
                }
                "device_unrevoked" => {
                    revoked.remove(&slot);
                }
                _ => {}
            }
        }
    }
    Ok(())
}

// bump_etag_replay:start
//   purpose: Replay-time equivalent of AppState::bump_room_key_etag — increments
//            the etag for (user_id, version) if that version still exists.
//            Kept as a free function (not calling the AppState method) purely to
//            avoid an extra lock/unlock round-trip inside this module; behaviour
//            is identical to bump_room_key_etag.
//   input:  state — Arc<AppState>; key — (user_id, version)
//   output: none (mutex-poison errors are silently ignored — best-effort replay)
//   sideEffects: mutates state.e2ee.room_key_versions[key].etag
fn bump_etag_replay(state: &std::sync::Arc<AppState>, key: &(String, String)) {
    if let Ok(mut versions) = state.e2ee.room_key_versions.lock() {
        if let Some(meta) = versions.get_mut(key) {
            meta.etag += 1;
        }
    }
}
// bump_etag_replay:end

// replay_media:start
//   purpose: Restore the media INDEX from <data_dir>/media/ into state.media.media —
//            metadata only, NOT blob contents (gamma-33, 2026-08-25: this loop used
//            to fs::read every blob into RAM, so a restart on a node with 20 GiB of
//            media re-inflated the process by 20 GiB before serving anything; the
//            empty-bytes sentinel marks entries as disk-backed and get_media loads
//            them on demand). Each blob is a plain file <sanitized_media_id> with a
//            sibling "<sanitized_media_id>.ct" sidecar holding its Content-Type; the
//            sidecars are skipped when iterating since they are not blobs themselves.
//            NOTE: media_id is recovered from the SANITIZED filename, not reversed back
//            to the original id. This is safe in practice because media_id is always
//            generated by AppState::new_media_id() as base64url (URL_SAFE_NO_PAD) —
//            an alphabet with no characters in sanitize_filename's forbidden set — so
//            sanitization is a no-op round-trip for every id this server itself mints.
//            owner_node is set to state.server_name (this node) for every restored
//            entry — a restart never changes which node "owns" media it originally
//            stored.
//   input:  state — Arc<AppState> to populate; media_dir — <data_dir>/media path
//   output: none (errors logged to stderr per file)
//   sideEffects: populates state.media.media with disk-backed index entries
// replay_media:end
fn replay_media(state: &std::sync::Arc<AppState>, media_dir: &Path) {
    let entries = match fs::read_dir(media_dir) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("matrix-hs replay: read_dir {}: {e}", media_dir.display());
            return;
        }
    };

    for entry_result in entries {
        let entry = match entry_result {
            Ok(e) => e,
            Err(e) => {
                eprintln!("matrix-hs replay: media read_dir entry error: {e}");
                continue;
            }
        };
        let path = entry.path();
        let file_name = match path.file_name().and_then(|n| n.to_str()) {
            Some(n) => n.to_string(),
            None => continue,
        };
        if file_name.ends_with(".ct") {
            continue; // sidecar — loaded alongside its blob below, not its own entry.
        }

        // One file that cannot be read does not stop the server; it is named.
        if let Err(e) = File::open(&path) {
            eprintln!("matrix-hs replay: media {}: {e}", path.display());
        }
        let ct_path = media_dir.join(format!("{file_name}.ct"));
        let content_type = fs::read_to_string(&ct_path).unwrap_or_else(|e| {
            if e.kind() != std::io::ErrorKind::NotFound {
                eprintln!("matrix-hs replay: media type {}: {e}", ct_path.display());
            }
            "application/octet-stream".to_string()
        });

        if let Ok(mut media) = state.media.media.lock() {
            media.insert(
                file_name,
                crate::state::MediaEntry {
                    content_type,
                    bytes: std::sync::Arc::new(Vec::new()), // disk-backed — see purpose
                    owner_node: state.server_name.clone(),
                },
            );
        }
    }
}

// PduMeta:start
//   purpose: In-memory representation of one signed-PDU metadata record loaded from a
//            room's <sanitized>.pdumeta.jsonl sidecar (internal-task).  Used by replay to
//            reconstruct a VERIFIABLE Pdu (sig/signer_node/prev_events/depth/content)
//            instead of the unsigned synthetic fallback that was the only option before
//            internal-task.  `content` is the RAW bytes as originally signed (internal-task RETURN) — NOT
//            re-derived by re-serializing the client-event JSON, which would silently
//            reorder keys (serde_json::Value's Map has no preserve_order here) and break
//            the signature's byte-exact match.
//   input:  built by PduMeta::from_record from one JSON line
//   output: PduMeta value
//   sideEffects: none
struct PduMeta {
    sig: Vec<u8>,
    signer_node: String,
    prev_events: Vec<String>,
    depth: u64,
    content: Vec<u8>,
}
// PduMeta:end

// pdu_meta_index:start
//   purpose: A room's <sanitized>.pdumeta.jsonl sidecar (internal-task) as replay
//            reads it: one pass at open notes where each record stands, take()
//            reads the record itself when its journal line comes. In memory there
//            are 16 bytes a record, never a signature or a content, and a
//            journal line without a record costs no other line its own.
//            Records appended after open are not seen; whoever appends them has
//            put the signed event into the RoomLog already.
//   input:  journal_path — the room's <sanitized>.jsonl path (the meta path is derived
//           as its sibling "<sanitized>.pdumeta.jsonl")
//   output: take(event_id) -> Option<PduMeta>; None when the sidecar is absent or the
//           event has no record (caller uses the unsigned fallback)
//   sideEffects: reads the file; malformed lines are logged to stderr and skipped
struct PduMetaIndex {
    file: BufReader<File>,
    /// Where `file` stands.
    pos: u64,
    path: PathBuf,
    /// (hash of the event id, where its line begins), sorted: records of one id
    /// stay in file order. TAKEN replaces the offset of a record already served.
    records: Vec<(u64, u64)>,
}

const TAKEN: u64 = u64::MAX;

fn id_hash(event_id: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    event_id.hash(&mut hasher);
    hasher.finish()
}

impl PduMetaIndex {
    fn open(journal_path: &Path) -> Option<Self> {
        #[derive(serde::Deserialize)]
        struct Id {
            event_id: Option<String>,
        }
        let stem = journal_path.file_stem().and_then(|s| s.to_str())?;
        let dir = journal_path.parent()?;
        let path = dir.join(format!("{stem}.pdumeta.jsonl"));
        // Back-compat: a pre-internal-task journal has no sidecar at all.
        let mut file = BufReader::new(File::open(&path).ok()?);
        let mut records = Vec::new();
        let (mut pos, mut line_no, mut line) = (0u64, 0usize, Vec::new());
        loop {
            line.clear();
            let n = match file.read_until(b'\n', &mut line) {
                Ok(0) => break,
                Ok(n) => n as u64,
                Err(e) => {
                    eprintln!("matrix-hs replay: read pdumeta {}: {e}", path.display());
                    break;
                }
            };
            line_no += 1;
            if !line.trim_ascii().is_empty() {
                match serde_json::from_slice::<Id>(&line) {
                    Ok(Id { event_id: Some(id) }) => records.push((id_hash(&id), pos)),
                    Ok(Id { event_id: None }) => {}
                    Err(e) => eprintln!(
                        "matrix-hs replay: parse pdumeta line {line_no} of {}: {e}",
                        path.display()
                    ),
                }
            }
            pos += n;
        }
        records.sort_unstable();
        Some(Self { file, pos, path, records })
    }

    fn read_at(&mut self, offset: u64) -> std::io::Result<Value> {
        // Kept within the buffer while the journal and the sidecar go in step.
        self.file.seek_relative(offset as i64 - self.pos as i64)?;
        let mut line = Vec::new();
        let n = self.file.read_until(b'\n', &mut line)?;
        self.pos = offset + n as u64;
        serde_json::from_slice(&line).map_err(std::io::Error::other)
    }

    // pdu_meta_index_take:start
    //   purpose: The first record of `event_id` not served yet.
    //   input:  event_id
    //   output: Option<PduMeta>
    //   sideEffects: reads that line of the sidecar; marks the record served
    // pdu_meta_index_take:end
    fn take(&mut self, event_id: &str) -> Option<PduMeta> {
        let hash = id_hash(event_id);
        let mut i = self.records.partition_point(|&(h, _)| h < hash);
        while let Some(&(h, offset)) = self.records.get(i) {
            if h != hash {
                break;
            }
            if offset != TAKEN {
                match self.read_at(offset) {
                    Ok(rec) if rec["event_id"] == event_id => {
                        self.records[i].1 = TAKEN;
                        return Some(PduMeta::from_record(&rec, &self.path));
                    }
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!("matrix-hs replay: read pdumeta {}: {e}", self.path.display())
                    }
                }
            }
            i += 1;
        }
        None
    }
}
// pdu_meta_index:end

impl PduMeta {
    // CONTRACT: The fields of one sidecar line; what is missing or unreadable is
    // left empty, and the signature check of the event then fails.
    fn from_record(rec: &Value, path: &Path) -> Self {
        let bytes = |key: &str| {
            let text = rec.get(key).and_then(|v| v.as_str()).unwrap_or("");
            URL_SAFE_NO_PAD.decode(text).unwrap_or_else(|e| {
                eprintln!(
                    "matrix-hs replay: pdumeta {} ({}): bad base64 {key}: {e}",
                    path.display(),
                    rec["event_id"]
                );
                Vec::new()
            })
        };
        PduMeta {
            sig: bytes("sig"),
            signer_node: rec
                .get("signer_node")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            prev_events: rec
                .get("prev_events")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|e| e.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default(),
            depth: rec.get("depth").and_then(|v| v.as_u64()).unwrap_or(0),
            // internal-task RETURN: raw content bytes, exactly as signed. Absent on
            // journals written by the pre-fix internal-task code.
            content: bytes("content"),
        }
    }
}

// read_room_journal_messages_before:start
//   purpose: Read a room's on-disk journal and return the client-event JSON values
//            for MESSAGE events that appear BEFORE `stop_at_event_id` (the
//            projection's oldest), in chronological order. Used when a RAM window
//            has trimmed older PDUs from the in-memory RoomLog but the full
//            history still lives on disk. State events are skipped (they are
//            delivered under state.events, not the timeline). Runs on disk only;
//            must NOT be called while holding the rooms mutex.
//   input:  dir — data dir; room_id; stop_at_event_id — stop when this event_id is
//           encountered (exclusive); None returns all message events.
//   output: Vec of client-event JSON values, chronological.
//   sideEffects: reads <dir>/rooms/<sanitized>.jsonl
pub(crate) fn read_room_journal_messages_before(
    dir: &Path,
    room_id: &str,
    stop_at_event_id: Option<&str>,
) -> Vec<serde_json::Value> {
    let path = dir.join("rooms").join(format!("{}.jsonl", sanitize_filename(room_id)));
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(_) => return Vec::new(),
    };
    let reader = BufReader::new(file);
    let mut out = Vec::new();
    for line_result in journal_lines(reader) {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => continue,
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let ev: serde_json::Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let eid = ev.get("event_id").and_then(|v| v.as_str()).unwrap_or("");
        if let Some(stop) = stop_at_event_id {
            if eid == stop {
                break;
            }
        }
        // Skip state events (have state_key).
        if ev.get("state_key").is_some() {
            continue;
        }
        out.push(ev);
    }
    out
}
// read_room_journal_messages_before:end

// count_room_journal_messages_before:start
//   purpose: Count the MESSAGE events before `stop_at_event_id` in a room's
//            on-disk journal, with exactly the same walk and filters as
//            read_room_journal_messages_before (stop is exclusive, state events
//            are skipped, unparsable lines are skipped). /sync's prev_batch is a
//            position in the very list /messages paginates over, so the count
//            has to match that reader event for event; building the client-event
//            JSON for every dropped event just to take its length would be waste.
//            Used when a RAM window has trimmed older PDUs from the in-memory
//            RoomLog. Runs on disk only; must NOT be called while holding the
//            rooms mutex.
//   input:  dir — data dir; room_id; stop_at_event_id — stop when this event_id is
//           encountered (exclusive); None counts all message events.
//   output: number of message events before the stop id
//   sideEffects: reads <dir>/rooms/<sanitized>.jsonl
pub(crate) fn count_room_journal_messages_before(
    dir: &Path,
    room_id: &str,
    stop_at_event_id: Option<&str>,
) -> usize {
    let path = dir.join("rooms").join(format!("{}.jsonl", sanitize_filename(room_id)));
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(_) => return 0,
    };
    let reader = BufReader::new(file);
    let mut count = 0usize;
    for line_result in journal_lines(reader) {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => continue,
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let ev: serde_json::Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let eid = ev.get("event_id").and_then(|v| v.as_str()).unwrap_or("");
        if let Some(stop) = stop_at_event_id {
            if eid == stop {
                break;
            }
        }
        // Skip state events (have state_key), same as the reader above.
        if ev.get("state_key").is_some() {
            continue;
        }
        count += 1;
    }
    count
}
// count_room_journal_messages_before:end

// read_room_journal_delta:start
//   purpose: Read a room's on-disk journal and pdumeta sidecar and return a
//            RoomLogDelta with ALL signed PDUs (not just the RAM-window-resident
//            subset). Used by the history/catchup queryables when a RAM window is
//            active so that peers requesting history beyond the window receive the
//            complete signed event set from disk. The CRDT set is logically complete
//            on disk; the RAM window is a reversible in-memory trim only.
//   input:  dir — data dir; room_id
//   output: RoomLogDelta with all signed PDUs from the journal and the GC watermark
//   sideEffects: reads <dir>/rooms/<sanitized>.jsonl and .pdumeta.jsonl; runs on
//                disk only, must NOT be called while holding the rooms mutex
pub(crate) fn read_room_journal_delta(
    dir: &Path,
    room_id: &str,
) -> crate::substrate::matrix_events::RoomLogDelta {
    use crate::substrate::matrix_events::{Pdu, RoomLogDelta};
    let journal_path = dir.join("rooms").join(format!("{}.jsonl", sanitize_filename(room_id)));
    let file = match File::open(&journal_path) {
        Ok(f) => f,
        Err(_) => return RoomLogDelta::default(),
    };
    let reader = BufReader::new(file);
    let mut pdu_meta = PduMetaIndex::open(&journal_path);
    let collected_depth = read_room_gc(dir, room_id);
    let mut pdus = Vec::new();
    for line_result in journal_lines(reader) {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => continue,
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let ev: serde_json::Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let event_id = match ev.get("event_id").and_then(|v| v.as_str()) {
            Some(id) => id.to_string(),
            None => continue,
        };
        let room_id_ev = match ev.get("room_id").and_then(|v| v.as_str()) {
            Some(id) => id.to_string(),
            None => continue,
        };
        let event_type = ev
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let has_state_key = ev.get("state_key").is_some();
        if has_state_key {
            continue;
        }
        let sender = ev
            .get("sender")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let ts = ev
            .get("origin_server_ts")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let pdu = match pdu_meta.as_mut().and_then(|m| m.take(&event_id)) {
            Some(meta) => {
                if meta.sig.is_empty() || meta.signer_node.is_empty() {
                    continue;
                }
                Pdu {
                    event_id: event_id.clone(),
                    room_id: room_id_ev.clone(),
                    sender: sender.clone(),
                    kind: event_type.clone(),
                    content: meta.content,
                    prev_events: meta.prev_events,
                    depth: meta.depth,
                    ts,
                    sig: meta.sig,
                    signer_node: meta.signer_node,
                }
            }
            None => continue,
        };
        pdus.push(pdu);
    }
    drop(pdu_meta);
    RoomLogDelta { pdus, collected_depth }
}
// read_room_journal_delta:end

// bounded_room_buffer:start
//   purpose: Per-room bounded buffer used while replaying a room journal with a
//            RAM window: it keeps only the newest `cap` PDUs per room and evicts
//            the oldest on push, so the replay peak holds the window instead of
//            the whole room. What is kept is exactly what the previous
//            buffer-all-then-skip path kept, in the same journal order.
//   input:  cap — window size (0 = keep everything, the unwindowed semantics)
//   output: into_rooms() -> room_id -> PDUs in journal order
//   sideEffects: none outside itself
struct BoundedRoomBuffer {
    cap: usize,
    rooms: HashMap<String, std::collections::VecDeque<Pdu>>,
}

impl BoundedRoomBuffer {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            rooms: HashMap::new(),
        }
    }

    fn push(&mut self, room_id: String, pdu: Pdu) {
        let queue = self.rooms.entry(room_id).or_default();
        if self.cap > 0 && queue.len() >= self.cap {
            queue.pop_front();
        }
        queue.push_back(pdu);
    }

    fn into_rooms(self) -> HashMap<String, std::collections::VecDeque<Pdu>> {
        self.rooms
    }
}
// bounded_room_buffer:end

// bounded_id_set:start
//   purpose: FIFO-bounded set of event ids for replay's room_timeline dedup. The
//            old replay built an unbounded HashSet from EVERY room's timeline for
//            every room journal; this one is capped by the same timeline cap it
//            mirrors (cap 0 keeps the timeline's own unlimited semantics). Seeded
//            from one room's timeline, it evicts oldest-first exactly like
//            append_room_timeline's drain, so it stays a shadow of the timeline.
//   input:  cap; seeded_from_timeline reads the room's current timeline entry
//   output: insert(id) -> true when id is new (caller appends it to the timeline)
//   sideEffects: none
struct BoundedIdSet {
    cap: usize,
    set: HashSet<String>,
    order: std::collections::VecDeque<String>,
}

impl BoundedIdSet {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            set: HashSet::new(),
            order: std::collections::VecDeque::new(),
        }
    }

    fn seeded_from_timeline(
        timeline: &mrgd_core::sync::Mutex<HashMap<String, crate::state::RoomTimeline>>,
        room_id: &str,
        cap: usize,
    ) -> Self {
        let mut out = Self::new(cap);
        if let Ok(rt) = timeline.lock() {
            if let Some(v) = rt.get(room_id) {
                for e in v.iter() {
                    out.insert(e.event_id.as_ref());
                }
            }
        }
        out
    }

    fn insert(&mut self, id: &str) -> bool {
        if self.set.contains(id) {
            return false;
        }
        if self.cap > 0 && self.set.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        self.set.insert(id.to_string());
        self.order.push_back(id.to_string());
        true
    }
}
// bounded_id_set:end

// StateLoad:start
//   purpose: One room's state while its journal is read: the events found by
//            (type, state_key) without a search, in the order a live apply
//            leaves them (a replaced event goes, its successor joins the end).
//            The room keeps its state meanwhile, and what is applied to it
//            during the load (catch-up, gap healing) is kept by the same rule.
//   input:  the state the room already has
//   output: written back by put_back
//   sideEffects: put_back replaces the room's state
// StateLoad:end
#[derive(Default)]
struct StateLoad {
    events: Vec<Option<StateEvent>>,
    at: HashMap<(String, String), usize>,
    /// Ids the room held when the load began.
    held: HashSet<String>,
}

impl StateLoad {
    fn take_over(state: &AppState, room_id: &str) -> Self {
        let held = state
            .room_state
            .lock()
            .ok()
            .and_then(|rs| rs.get(room_id).cloned())
            .unwrap_or_default();
        let mut load = Self::default();
        for event in held {
            load.held.insert(event.event_id.clone());
            load.apply(event);
        }
        load
    }

    fn apply(&mut self, event: StateEvent) {
        let key = (event.event_type.clone(), event.state_key.clone());
        let found = self.at.get(&key).copied();
        if !state_event_beats(found.and_then(|i| self.events[i].as_ref()), &event) {
            return;
        }
        if let Some(i) = found {
            self.events[i] = None;
        }
        self.at.insert(key, self.events.len());
        self.events.push(Some(event));
    }

    // CONTRACT: Under one lock, apply what arrived in the room since take_over
    // and write the result. What was held then is in already: applying it again
    // would let an old join beat a later invite of the journal.
    fn put_back(mut self, state: &AppState, room_id: String) {
        if let Ok(mut rs) = state.room_state.lock() {
            for event in rs.remove(&room_id).unwrap_or_default() {
                if !self.held.contains(&event.event_id) {
                    self.apply(event);
                }
            }
            rs.insert(room_id, self.events.into_iter().flatten().collect());
        }
    }
}

// replay_room_journal:start
//   purpose: Read one room journal file and merge its events into AppState.
//            Events are client-event JSON objects as written by persist_room_event.
//            Message events (no state_key) go to RoomLog, as a Pdu rebuilt from
//            the room's pdumeta.jsonl sidecar when it has a record (real
//            signature, signer, prev_events and depth, so a peer accepts it after
//            a restart), else unsigned; and to room_timeline, once per event_id.
//            State events (has state_key) go to room_timeline and, through a
//            StateLoad, to room_state, which is written when the file is read.
//   input:  state — Arc<AppState>; path — path to the .jsonl file
//   output: none (errors logged to stderr)
//   sideEffects: mutates state.rooms, room_state, room_timeline; increments stream_pos
fn replay_room_journal(state: &std::sync::Arc<AppState>, path: &Path) {
    if crate::journal_repair::set_aside_if_damaged(path) {
        return;
    }
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("matrix-hs replay: open {}: {e}", path.display());
            return;
        }
    };
    let reader = BufReader::new(file);
    // internal-task: load this room's signed-PDU metadata sidecar (event_id → sig/signer_node/
    // prev_events/depth), if present, so message Pdus below can be reconstructed as
    // VERIFIABLE instead of the unsigned synthetic fallback.
    let mut pdu_meta = PduMetaIndex::open(path);
    // Which room this journal belongs to — needed after the loop to re-apply the GC
    // watermark. A journal file holds exactly one room, so the last line's room_id is
    // the file's room_id.
    let mut journal_room: Option<String> = None;
    // Collect already-present event_ids so double-replay is idempotent. The set is
    // BOUNDED by the same cap that bounds room_timeline: it is seeded from this
    // room's timeline (event ids are per-room, so no other room can match) and
    // evicts oldest-first exactly as the timeline does, so it mirrors the timeline's
    // contents instead of growing to every event ever replayed (the old code copied
    // the ids of ALL rooms' timelines into a new HashSet for EVERY room journal).
    // It is filled lazily on the first journal line, when the room id is known.
    let mut seen_ids: Option<BoundedIdSet> = None;
    let mut state_loads: HashMap<String, StateLoad> = HashMap::new();
    let ram_window = state.roomlog_ram_window;
    let mut buffered: Option<BoundedRoomBuffer> =
        if ram_window > 0 { Some(BoundedRoomBuffer::new(ram_window)) } else { None };

    for (line_no, line_result) in journal_lines(reader).enumerate() {
        let line = match line_result {
            Ok(l) => l,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: read line {} of {}: {e}",
                    line_no + 1,
                    path.display()
                );
                continue;
            }
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let ev: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "matrix-hs replay: parse line {} of {}: {e}",
                    line_no + 1,
                    path.display()
                );
                continue;
            }
        };

        let event_id = match ev.get("event_id").and_then(|v| v.as_str()) {
            Some(id) => id.to_string(),
            None => {
                eprintln!(
                    "matrix-hs replay: line {} of {} missing event_id — skipped",
                    line_no + 1,
                    path.display()
                );
                continue;
            }
        };
        let room_id = match ev.get("room_id").and_then(|v| v.as_str()) {
            Some(id) => id.to_string(),
            None => {
                eprintln!(
                    "matrix-hs replay: line {} of {} missing room_id — skipped",
                    line_no + 1,
                    path.display()
                );
                continue;
            }
        };
        let event_type = ev
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let has_state_key = ev.get("state_key").is_some();

        // Ensure room structures exist.
        state.ensure_room_state(&room_id);

        if has_state_key {
            // State event → room_state (last-wins by type+key) + room_timeline.
            let state_key = ev
                .get("state_key")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let sender = ev
                .get("sender")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let content = ev.get("content").cloned().unwrap_or(Value::Null);
            let ts = ev
                .get("origin_server_ts")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);

            let new_ev = StateEvent {
                event_type: event_type.clone(),
                state_key: state_key.clone(),
                sender,
                content,
                event_id: event_id.clone(),
                room_id: room_id.clone(),
                origin_server_ts: ts,
            };

            state_loads
                .entry(room_id.clone())
                .or_insert_with(|| StateLoad::take_over(state, &room_id))
                .apply(new_ev);
        } else {
            // Message event → RoomLog, as a Pdu.
            let sender = ev
                .get("sender")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let ts = ev
                .get("origin_server_ts")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            // Compute the re-serialized content bytes lazily: they are only needed in the
            // unsigned fallback branch (events without pdumeta). Computing them up front
            // allocated a Vec for every signed event even though it was never used.
            let content_ref = ev.get("content").unwrap_or(&Value::Null);
 
                // internal-task: if this event_id has a pdumeta.jsonl record, reconstruct the REAL
                // sig/signer_node/prev_events/depth — this is what makes the replayed Pdu
                // pass verify_sig / apply_delta_verified for a fresh peer catching up after
                // this node restarts.  Otherwise (pre-internal-task journal, or an event that was
                // never signed) fall back to the unsigned synthetic Pdu: prev_events=[],
                // depth=0.  The RoomLog CRDT still accepts and orders these events correctly
                // (events with no prev_events sit at depth 0 by ordered()); since we replay
                // in journal order and event_id is content-addressed, convergence on THIS
                // node is preserved either way — only cross-node verification differs.
                //
                // internal-task RETURN: the signed branch uses meta.content (the RAW bytes captured at
                // signing time), NOT content_bytes (re-serialized from the client-event JSON).
                // serde_json::Value's Map has no preserve_order here, so re-serializing silently
                // reorders keys alphabetically — a byte-for-byte mismatch against what
                // canonical_bytes hashed at signing time, which made verify_sig fail-closed on
                // every real (non-alphabetical) message body after a restart. content_bytes is
                // only used in the unsigned fallback below, where there is no signature to match.
                let pdu = match pdu_meta.as_mut().and_then(|m| m.take(&event_id)) {
                Some(meta) => Pdu {
                    event_id: event_id.clone(),
                    room_id: room_id.clone(),
                    sender: sender.clone(),
                    kind: event_type.clone(),
                    // Move (not clone) the large transient buffers out of the removed
                    // pdumeta entry: meta is owned here, so its Vecs can be moved into
                    // the Pdu without a second allocation, letting the allocator reuse
                    // the freed extents instead of retaining both copies.
                    content: meta.content,
                    prev_events: meta.prev_events,
                    depth: meta.depth,
                    ts,
                    sig: meta.sig,
                    signer_node: meta.signer_node,
                },
                None => {
                    let content_bytes = serde_json::to_vec(content_ref).unwrap_or_default();
                    Pdu {
                        event_id: event_id.clone(),
                        room_id: room_id.clone(),
                        sender: sender.clone(),
                        kind: event_type.clone(),
                        content: content_bytes,
                        prev_events: vec![],
                        depth: 0,
                        ts,
                        sig: Vec::new(),
                        signer_node: String::new(),
                    }
                }
            };

            if let Some(ref mut buf) = buffered {
                buf.push(room_id.clone(), pdu);
            } else {
                let mut rooms = state.lock_rooms();
                let log = rooms.entry(room_id.clone()).or_default();
                log.set_ram_window(state.roomlog_ram_window);
                log.add(pdu);
            }
        }

        // Append to room_timeline (dedup by event_id).
        let seen = seen_ids.get_or_insert_with(|| {
            BoundedIdSet::seeded_from_timeline(&state.room_timeline, &room_id, state.timeline_max_events)
        });
        if seen.insert(&event_id) {
            state.append_room_timeline(&room_id, ev);
        }
        journal_room = Some(room_id);
    }

    // Drop the per-room transient buffers as soon as replay of this room's journal is done:
    // pdu_meta is a HashMap one entry per signed event, seen_ids one entry per event;
    // neither must outlive the loop, so the allocator can reuse their extents.
    drop(pdu_meta);
    drop(seen_ids);
    for (room_id, load) in state_loads {
        load.put_back(state, room_id);
    }

    // RAM window: только новейшие N PDU комнаты остаются в RAM; старые
    // события остаются в on-disk журнале (без вотермарки, без удаления —
    // обратимая подрезка, не GC). CRDT-множество логически полно на диске.
    if let Some(buf) = buffered {
        let mut rooms = state.lock_rooms();
        for (room_id, pdus) in buf.into_rooms() {
            for pdu in pdus {
                let log = rooms.entry(room_id.clone()).or_default();
                log.set_ram_window(state.roomlog_ram_window);
                log.add(pdu);
            }
        }
    }

    // Re-apply the GC watermark. Replay has just re-added every event still on disk,
    // so without this a collected room comes back in full — and then a peer that never
    // collected sees a node offering the old events again, which is the resurrection
    // the watermark exists to prevent. The marker is what carries the decision across
    // a restart.
    if let (Some(room_id), Some(dir)) = (journal_room, path.parent().and_then(|p| p.parent())) {
        let watermark = read_room_gc(dir, &room_id);
        if watermark > 0 {
            {
            let mut rooms = state.lock_rooms();
                if let Some(log) = rooms.get_mut(&room_id) {
                    let dropped = log.collect_below(watermark);
                    if dropped > 0 {
                        eprintln!(
                            "matrix-hs replay: {room_id}: re-applied GC watermark \
                             {watermark}, dropped {dropped} replayed event(s)"
                        );
                    }
                }
            }
        }
        // selective_secret_replay:start
        //   purpose: Reload this room's selective-replication secret sidecar
        //            (<sanitized>.secret, 32 raw bytes), so the node resubscribes the
        //            per-room key before the first catch-up pass after a restart
        //            (docs/selective-replication.md section 5).
        //   input:  state, room_id, dir (data dir)
        //   output: none (missing or malformed sidecar is skipped silently — the room
        //           simply stays old-prefix-only)
        //   sideEffects: populates room_secrets (both maps)
        // selective_secret_replay:end
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        let secret_path = dir.join("rooms").join(format!("{stem}.secret"));
        if let Ok(secret) = std::fs::read(&secret_path) {
            if secret.len() == 32 {
                if let Ok(mut m) = state.room_secrets.lock() {
                    m.insert(room_id.clone(), secret.clone());
                }
                #[cfg(feature = "cluster")]
                if let Some(c) = state.cluster.as_ref() {
                    c.set_room_secret(&room_id, secret);
                }
            }
        }
    }
}
// replay_room_journal:end

// replay_accounts:start
//   purpose: Read accounts.jsonl and populate state.users.
//            Each line: {"localpart":"...","password":"...","device_id":"..."}
//            plus the optional "observer":true flag written only by the admin CLI.
//            Last-write-wins per localpart (last line for a localpart takes effect).
//   input:  state — Arc<AppState>; path — accounts.jsonl path
//   output: none (errors logged to stderr)
//   sideEffects: mutates state.users
fn replay_accounts(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    for (line_no, line) in bytes.split(|&b| b == b'\n').enumerate() {
        let line = line.trim_ascii();
        if line.is_empty() {
            continue;
        }
        let rec: Value = match serde_json::from_slice(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("matrix-hs replay: {} line {}: {e}",
                    path.display(), line_no + 1);
                continue;
            }
        };
        let localpart = match rec.get("localpart").and_then(|v| v.as_str()) {
            Some(u) => u.to_string(),
            None => continue,
        };
        // Accept both "password_hash" (new format) and legacy "password" field.
        // If neither is present, fall back to an empty string (an invalid hash that
        // will never verify — user effectively has no password but can be re-registered).
        let password_hash = rec
            .get("password_hash")
            .or_else(|| rec.get("password"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let device_id = rec
            .get("device_id")
            .and_then(|v| v.as_str())
            .unwrap_or("DEVICE1")
            .to_string();

        // Observer flag: only an admin-CLI line carries it; every older or ordinary
        // line replays as a normal account (absent field == false).
        let observer = rec.get("observer").and_then(|v| v.as_bool()).unwrap_or(false);

        if let Ok(mut users) = state.users.lock() {
            // Last-write-wins: overwrite any existing entry for this localpart.
            users.insert(
                localpart,
                UserRecord {
                    password_hash,
                    device_id,
                    provisional: false,
                    rename_required: false,
                    epoch: 0,
                    kept_token: None,
                    observer,
                    displayname: None,
                    avatar_url: None,
                },
            );
        }
    }
    Ok(())
}
// replay_accounts:end

// replay_account_state:start
//   purpose: Apply account_state.jsonl over the accounts just read: a
//            deactivated name loses its record and stays taken; a revocation
//            epoch is restored, on a passwordless placeholder when the account
//            is one the hub makes and accounts.jsonl has no line for it.
//   input:  state; path — account_state.jsonl, absent when nothing was recorded
//   output: none (unreadable lines logged to stderr)
//   sideEffects: mutates state.users and state.deactivated
// replay_account_state:end
fn replay_account_state(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    for (line_no, line) in bytes.split(|&b| b == b'\n').enumerate() {
        if line.trim_ascii().is_empty() {
            continue;
        }
        let Ok(rec) = serde_json::from_slice::<Value>(line.trim_ascii()) else {
            eprintln!("matrix-hs replay: {}: unreadable line {}", path.display(), line_no + 1);
            continue;
        };
        let Some(localpart) = rec.get("localpart").and_then(Value::as_str) else {
            continue;
        };
        if rec.get("deactivated").and_then(Value::as_bool) == Some(true) {
            state.deactivate_account(localpart);
        } else if let Some(epoch) = rec.get("epoch").and_then(Value::as_u64) {
            let keep = rec.get("keep").and_then(Value::as_str).map(str::to_string);
            state.restore_epoch(localpart, u32::try_from(epoch).unwrap_or(u32::MAX), keep);
        }
    }
    Ok(())
}

// replay_aliases:start
//   purpose: Read aliases.jsonl and populate state.aliases.
//            Each line: {"alias":"#name:srv","room_id":"!id:srv"}.
//            Last-write-wins per alias.
//   input:  state — Arc<AppState>; path — aliases.jsonl path
//   output: none (errors logged to stderr)
//   sideEffects: mutates state.aliases
fn replay_aliases(state: &std::sync::Arc<AppState>, path: &Path) -> Result<(), String> {
    let bytes = read_journal_file(path)?;
    let reader = BufReader::new(bytes.as_slice());
    for (line_no, line_result) in journal_lines(reader).enumerate() {
        let line = match line_result {
            Ok(l) => l,
            Err(e) => {
                eprintln!("matrix-hs replay: {} line {}: {e}",
                    path.display(), line_no + 1);
                continue;
            }
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let rec: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("matrix-hs replay: {} line {}: {e}",
                    path.display(), line_no + 1);
                continue;
            }
        };
        let alias = match rec.get("alias").and_then(|v| v.as_str()) {
            Some(a) => a.to_string(),
            None => continue,
        };
        let room_id = match rec.get("room_id").and_then(|v| v.as_str()) {
            Some(r) => r.to_string(),
            None => continue,
        };
        if let Ok(mut aliases) = state.aliases.lock() {
            aliases.insert(alias, room_id);
        }
    }
    Ok(())
}
// replay_aliases:end

#[cfg(test)]
mod window_pagination_tests {
    use super::*;
    use crate::state::AppState;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmpdir(name: &str) -> test_dir::TestDir {
        let p = test_dir::TestDir::new(format!("mrgd-{}-{}-{}", name, std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn mk_state(dir: &Path, window: usize) -> Arc<AppState> {
        let mut st = AppState::new();
        {
            let s = Arc::get_mut(&mut st).expect("unique arc");
            s.persist = PersistCtx::new(Some(dir.to_path_buf()));
            s.roomlog_ram_window = window;
        }
        st
    }

    fn write_room_journal(dir: &Path, room_id: &str, events: &[serde_json::Value]) {
        let rooms = dir.join("rooms");
        fs::create_dir_all(&rooms).unwrap();
        let path = rooms.join(format!("{}.jsonl", sanitize_filename(room_id)));
        let mut f = File::create(&path).unwrap();
        for ev in events {
            let mut line = serde_json::to_string(ev).unwrap();
            line.push('\n');
            f.write_all(line.as_bytes()).unwrap();
        }
    }

    fn msg(i: u64) -> serde_json::Value {
        serde_json::json!({
            "type": "m.room.message",
            "event_id": format!("$e{i}"),
            "sender": "@u:s",
            "room_id": "!r:s",
            "origin_server_ts": i,
            "content": {"body": format!("m{i}"), "msgtype": "m.text"}
        })
    }

    fn state_ev(i: u64) -> serde_json::Value {
        serde_json::json!({
            "type": "m.room.name",
            "event_id": format!("$s{i}"),
            "sender": "@u:s",
            "room_id": "!r:s",
            "origin_server_ts": i,
            "state_key": "",
            "content": {"name": "n"}
        })
    }

    // (a) pagination /messages: diff window=0 vs window>0 on loopback-copy.
    // Beyond-window events are read from disk; content matches exactly.
    #[test]
    fn dropped_head_disk_matches_inmemory_window0() {
        let dir = tmpdir("wh0");
        let dir = dir.as_path();
        let room = "!r:s";
        let mut events = Vec::new();
        for i in 0..10 { events.push(msg(i)); }
        // insert a state event in the middle - must be skipped like in-memory walk
        events.insert(5, state_ev(100));
        write_room_journal(dir, room, &events);

        // window=0: in-memory path (no disk read). Build a RoomLog with same events.
        let mut log = crate::substrate::matrix_events::RoomLog::new();
        let mut prev: Vec<String> = Vec::new();
        for i in 0..10u64 {
            let mut pdu = crate::substrate::matrix_events::Pdu::new(
                room.to_string(), "@u:s".to_string(), "m.room.message".to_string(),
                serde_json::json!({"body": format!("m{i}"), "msgtype": "m.text"}).to_string().into_bytes(),
                prev.clone(), i, i,
            );
            pdu.event_id = format!("$e{i}");
            prev = vec![pdu.event_id.clone()];
            log.add(pdu);
        }
        // in-memory dropped_head: stop at $e7 (projection oldest)
        let mem = AppState::dropped_head_events_from(&log, Some("$e7"));
        let mem_ids: Vec<String> = mem.iter().map(|v| v["event_id"].as_str().unwrap().to_string()).collect();

        // window>0: disk path via state.dropped_head_events
        let st = mk_state(dir, 4);
        let disk = st.dropped_head_events(room, Some("$e7"));
        let disk_ids: Vec<String> = disk.iter().map(|v| v["event_id"].as_str().unwrap().to_string()).collect();

        assert_eq!(disk_ids, mem_ids, "window>0 disk read must match window=0 in-memory walk");
        assert_eq!(disk_ids, vec!["$e0","$e1","$e2","$e3","$e4","$e5","$e6"]);
        // content equality on one element
        assert_eq!(disk[0]["content"]["body"], "m0");
        assert_eq!(disk[6]["content"]["body"], "m6");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn read_room_journal_messages_before_stops_and_skips_state() {
        let dir = tmpdir("wjournal");
        let dir = dir.as_path();
        let room = "!r2:s";
        let mut events = Vec::new();
        for i in 0..5 { events.push(msg(i)); }
        events.insert(2, state_ev(99));
        write_room_journal(dir, room, &events);
        let got = read_room_journal_messages_before(dir, room, Some("$e3"));
        let ids: Vec<&str> = got.iter().map(|v| v["event_id"].as_str().unwrap()).collect();
        assert_eq!(ids, vec!["$e0","$e1","$e2"], "must stop before stop_at and skip state events");
        let _ = std::fs::remove_dir_all(dir);
    }

    // test:bounded_replay_buffer:start
    //   purpose: The bounded per-room replay buffer must keep exactly what the old
    //            buffer-all-then-skip path kept: the newest N PDUs of the room in
    //            journal order. Checked at N=0 and N=64 on the same PDU sequence,
    //            both as the kept sequence and as the final RoomLog state
    //            (ordered event ids and length).
    //   input:  150 synthetic PDUs of one room with non-monotonic depth/ts
    //   output: equal kept sequences and equal final RoomLog state for N=0 and N=64
    //   sideEffects: none
    // test:bounded_replay_buffer:end
    #[test]
    fn bounded_replay_buffer_matches_old_path_final_state() {
        use crate::substrate::matrix_events::RoomLog;
        let room = "!rb:s";
        let pdus: Vec<Pdu> = (0..150u64)
            .map(|i| {
                let mut p = Pdu::new(
                    room.to_string(),
                    "@u:s".to_string(),
                    "m.room.message".to_string(),
                    format!("m{i}").into_bytes(),
                    vec![],
                    (i * 7) % 13,
                    i,
                );
                p.event_id = format!("$e{i}");
                p
            })
            .collect();
        for n in [0usize, 64] {
            // Old path: collect the whole room, then keep the last n.
            let start = pdus.len().saturating_sub(n);
            let old_seq: Vec<String> = pdus
                .iter()
                .skip(if n == 0 { 0 } else { start })
                .map(|p| p.event_id.clone())
                .collect();
            // New path: evict the oldest on push while reading.
            let mut buf = BoundedRoomBuffer::new(n);
            for p in &pdus {
                buf.push(room.to_string(), p.clone());
            }
            let new_seq: Vec<String> = buf
                .into_rooms()
                .remove(room)
                .expect("room present in the bounded buffer")
                .into_iter()
                .map(|p| p.event_id)
                .collect();
            assert_eq!(old_seq, new_seq, "kept sequence differs at N={n}");

            let by_id = |id: &str| pdus.iter().find(|p| p.event_id == id).unwrap().clone();
            let mut old_log = RoomLog::new();
            old_log.set_ram_window(n);
            for id in &old_seq {
                old_log.add(by_id(id));
            }
            let mut new_log = RoomLog::new();
            new_log.set_ram_window(n);
            for id in &new_seq {
                new_log.add(by_id(id));
            }
            let ids = |l: &RoomLog| -> Vec<String> {
                l.ordered().iter().map(|p| p.event_id.clone()).collect()
            };
            assert_eq!(ids(&old_log), ids(&new_log), "final RoomLog state differs at N={n}");
            assert_eq!(old_log.len(), new_log.len(), "final RoomLog length differs at N={n}");
        }
    }

    // test:bounded_replay_window_journal:start
    //   purpose: End-to-end on a small journal: a windowed replay keeps the last N
    //            journal-order PDUs per room (same final log as the old path:
    //            replay everything, then trim to the window), and N=0 keeps all.
    //   input:  one room journal with 150 message events
    //   output: N=64 log == last 64 of the N=0 log (same ids, same order); len 64 vs 150
    //   sideEffects: writes and replays a temp journal; cleaned up after test
    // test:bounded_replay_window_journal:end
    #[test]
    fn journal_replay_window_matches_trimmed_full_replay() {
        let dir = tmpdir("wbounded");
        let dir = dir.as_path();
        let room = "!r:s";
        let events: Vec<serde_json::Value> = (0..150u64).map(msg).collect();
        write_room_journal(dir, room, &events);
        let path = dir.join("rooms").join(format!("{}.jsonl", sanitize_filename(room)));

        let st64 = mk_state(dir, 64);
        replay_room_journal(&st64, &path);
        let got64: Vec<String> = {
            let rooms = st64.lock_rooms();
            let log = rooms.get(room).expect("room log after bounded replay");
            assert_eq!(log.len(), 64, "window must bound the replayed RoomLog");
            log.ordered().iter().map(|p| p.event_id.clone()).collect()
        };

        let st0 = mk_state(dir, 0);
        replay_room_journal(&st0, &path);
        let full: Vec<String> = {
            let rooms = st0.lock_rooms();
            let log = rooms.get(room).expect("room log after full replay");
            assert_eq!(log.len(), 150, "N=0 keeps the whole room");
            log.ordered().iter().map(|p| p.event_id.clone()).collect()
        };
        // The old path kept the last N journal-order PDUs; this journal is in
        // (depth, ts) order, so that equals trimming the full log to the window.
        let want: Vec<String> = full[full.len() - 64..].to_vec();
        assert_eq!(got64, want, "bounded replay must match the old last-N path");
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[cfg(test)]
mod append_whole_test {
    use super::{append_whole, Tail};

    /// A disk that takes `room` more bytes.
    struct Full {
        held: Vec<u8>,
        room: usize,
    }

    impl Tail for Full {
        fn end(&mut self) -> std::io::Result<u64> {
            Ok(self.held.len() as u64)
        }
        fn put(&mut self, bytes: &[u8], _sync: bool) -> std::io::Result<()> {
            let taken = bytes.len().min(self.room);
            self.held.extend_from_slice(&bytes[..taken]);
            self.room -= taken;
            if taken < bytes.len() {
                return Err(std::io::ErrorKind::StorageFull.into());
            }
            Ok(())
        }
        fn cut(&mut self, end: u64) -> std::io::Result<()> {
            self.held.truncate(end as usize);
            Ok(())
        }
    }

    #[test]
    fn a_line_the_disk_took_half_of_is_not_there_and_the_next_one_is_whole() {
        let mut disk = Full { held: b"one\n".to_vec(), room: 2 };
        assert!(append_whole(&mut disk, b"second\n", true).is_err());
        assert_eq!(disk.held, b"one\n");
        disk.room = 100;
        append_whole(&mut disk, b"third\n", true).expect("room again");
        assert_eq!(disk.held, b"one\nthird\n");
    }
}

#[cfg(test)]
mod replay_load_tests {
    use super::*;

    const ROOM: &str = "!load:s";

    fn state_event(id: &str, kind: &str, key: &str, ts: u64, content: Value) -> StateEvent {
        StateEvent {
            event_type: kind.to_string(),
            state_key: key.to_string(),
            sender: "@u:s".to_string(),
            content,
            event_id: id.to_string(),
            room_id: ROOM.to_string(),
            origin_server_ts: ts,
        }
    }

    fn name(id: &str, ts: u64) -> StateEvent {
        state_event(id, "m.room.name", "", ts, json!({"name": id}))
    }

    fn member(id: &str, ts: u64, membership: &str) -> StateEvent {
        state_event(id, "m.room.member", "@v:s", ts, json!({"membership": membership}))
    }

    fn ids(state: &AppState) -> Vec<String> {
        let rs = state.room_state.lock().unwrap();
        rs[ROOM].iter().map(|e| e.event_id.clone()).collect()
    }

    // What is applied to a room while its journal is read survives the load,
    // and the newer of the two wins.
    #[test]
    fn state_applied_during_the_load_is_kept_by_the_live_rule() {
        for (arrives, journal, kept) in [(20, 10, "$live"), (10, 20, "$journal")] {
            let state = AppState::new();
            state.ensure_room_state(ROOM);
            let mut load = StateLoad::take_over(&state, ROOM);
            load.apply(name("$journal", journal));
            state.apply_remote_state_event(name("$live", arrives)).unwrap();
            load.put_back(&state, ROOM.to_string());
            assert_eq!(ids(&state), [kept]);
        }
    }

    // The room keeps its state during the load, and what it held then does not
    // come back over what the journal says happened later.
    #[test]
    fn state_held_before_the_load_does_not_undo_the_journal() {
        let state = AppState::new();
        state.apply_remote_state_event(member("$join", 1, "join")).unwrap();
        let mut load = StateLoad::take_over(&state, ROOM);
        assert_eq!(ids(&state), ["$join"]);
        load.apply(member("$leave", 2, "leave"));
        load.apply(member("$invite", 3, "invite"));
        load.put_back(&state, ROOM.to_string());
        assert_eq!(ids(&state), ["$invite"]);
    }

    // Records are found wherever they stand, a repeated id gives each of its
    // records once, and a line without a record costs no other line its own,
    // however much the records hold.
    #[test]
    fn every_record_is_found_however_far_it_stands() {
        let dir = test_dir::TestDir::new("pdumeta");
        fs::create_dir_all(&dir).unwrap();
        let big = URL_SAFE_NO_PAD.encode(vec![7u8; 700 * 1024]);
        let record = |id: &str, depth: u64, content: &str| {
            format!("{}\n", json!({"event_id": id, "depth": depth, "content": content}))
        };
        let lines = record("$a", 1, &big)
            + &record("$x", 2, "")
            + "not a record\n"
            + &record("$b", 3, &big)
            + &record("$x", 4, &big)
            + &record("$c", 5, "");
        fs::write(dir.join("r.pdumeta.jsonl"), lines).unwrap();
        let mut meta = PduMetaIndex::open(&dir.join("r.jsonl")).unwrap();
        assert!(meta.take("$none").is_none());
        for (id, depth) in [("$c", 5), ("$a", 1), ("$x", 2), ("$b", 3), ("$x", 4)] {
            assert_eq!(meta.take(id).map(|m| m.depth), Some(depth), "{id}");
        }
        assert!(meta.take("$x").is_none() && meta.take("$a").is_none());
    }
}

#[cfg(test)]
mod long_name_tests {
    #[test]
    fn a_long_name_is_cut_between_characters() {
        let name = super::sanitize_filename(&format!("!{}\u{e9}", "a".repeat(196)));
        assert!(name.len() <= 200 && name.starts_with("%21aaa"), "{name}");
    }
}
