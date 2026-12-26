// START_AI_HEADER
// MODULE: crates/runtime/src/hub_scan.rs
// PURPOSE: Streamed reading of a hub's append-only logs: a small record per line
//          (where it is, when, what it changes), the fold of task events into
//          tasks, and the re-read of only the lines a view shows.
// INTENT: A working hub holds hundreds of megabytes of logs; a view must cost
//         neither their size in memory nor a full parse on every call. So a file
//         is parsed once, later only what was appended, and line bodies are
//         never kept.
// DEPENDENCIES: hub_contract::timestamps, serde_json
// PUBLIC_API: (crate) tasks, journal_tail, journal_latest, line_at
// END_AI_HEADER

use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use mrgd_core::sync::Mutex;
use std::sync::{Arc, OnceLock};
use std::time::SystemTime;

/// Kept of a task's title or text: enough to redact and then cut to a title.
const TEXT_KEPT_CHARS: usize = 240;
/// How much of an indexed file's end is compared before only the rest is read.
const SEAM_BYTES: u64 = 4096;

// CONTRACT: Where one line lies, and the hash that tells a repeated line.
#[derive(Clone, Copy)]
pub(crate) struct Span {
    offset: u64,
    len: u32,
    hash: u64,
}

// CONTRACT: One line of a log: its place and what the reader needs of it.
struct Row<T> {
    span: Span,
    data: T,
}

// CONTRACT: One file read so far; its records come in the chunks they were
// read in, shared with the index that preceded it.
struct FileIndex<T> {
    len: u64,
    modified: Option<SystemTime>,
    consumed: u64,
    seam: u64,
    chunks: Vec<Arc<Vec<Row<T>>>>,
}

impl<T> FileIndex<T> {
    fn rows(&self) -> impl Iterator<Item = &Row<T>> {
        self.chunks.iter().flat_map(|c| c.iter())
    }
}

type Cache<T> = Mutex<HashMap<PathBuf, Arc<FileIndex<T>>>>;

fn hash_of(bytes: &[u8]) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut h);
    h.finish()
}

fn seam_hash(file: &mut File, end: u64) -> Option<u64> {
    let start = end.saturating_sub(SEAM_BYTES);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::with_capacity((end - start) as usize);
    file.take(end - start).read_to_end(&mut buf).ok()?;
    Some(hash_of(&buf))
}

// index_file:start
//   purpose: The records of one log file, from the cache when it did not change,
//            from the appended part when it only grew, else read anew.
//   input:  cache, file path, line reader
//   output: the file's index; None when the file cannot be read
//   sideEffects: reads the file; replaces the cache entry
// index_file:end
fn index_file<T: Send + Sync>(
    cache: &Cache<T>,
    path: &Path,
    parse: fn(Value) -> Option<T>,
) -> Option<Arc<FileIndex<T>>> {
    let meta = std::fs::metadata(path).ok()?;
    let (len, modified) = (meta.len(), meta.modified().ok());
    let old = cache.lock().ok()?.get(path).cloned();
    if let Some(old) = old
        .as_ref()
        .filter(|o| o.len == len && o.modified == modified)
    {
        return Some(Arc::clone(old));
    }
    let mut file = crate::hub_write::open(path).ok()?;
    let grown =
        old.filter(|o| len >= o.consumed && seam_hash(&mut file, o.consumed) == Some(o.seam));
    let (mut chunks, mut at) = grown.map_or((Vec::new(), 0), |o| (o.chunks.clone(), o.consumed));
    let mut rows = Vec::new();
    file.seek(SeekFrom::Start(at)).ok()?;
    let mut reader = BufReader::with_capacity(1 << 16, &mut file);
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line).ok()?;
        // A line still being written is left for the next reading.
        if n == 0 || line.last() != Some(&b'\n') {
            break;
        }
        let body = line.trim_ascii();
        if let Some(data) = serde_json::from_slice::<Value>(body).ok().and_then(parse) {
            let span = Span {
                offset: at,
                len: n as u32,
                hash: hash_of(body),
            };
            rows.push(Row { span, data });
        }
        at += n as u64;
    }
    drop(reader);
    if !rows.is_empty() {
        rows.shrink_to_fit();
        chunks.push(Arc::new(rows));
    }
    let index = Arc::new(FileIndex {
        len,
        modified,
        consumed: at,
        seam: seam_hash(&mut file, at)?,
        chunks,
    });
    cache
        .lock()
        .ok()?
        .insert(path.to_path_buf(), Arc::clone(&index));
    Some(index)
}

// CONTRACT: The `<prefix>*<suffix>` files of the hub root, sorted by name.
fn log_files(dir: &Path, prefix: &str, suffix: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = crate::hub_write::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.starts_with(prefix) && n.ends_with(suffix))
        })
        .map(|e| e.path())
        .collect();
    files.sort();
    files
}

// CONTRACT: The indexes of the files, in their order, read on several threads.
fn index_all<T: Send + Sync>(
    cache: &Cache<T>,
    files: &[PathBuf],
    parse: fn(Value) -> Option<T>,
) -> Vec<Option<Arc<FileIndex<T>>>> {
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(8);
    let next = std::sync::atomic::AtomicUsize::new(0);
    let out: Vec<OnceLock<Option<Arc<FileIndex<T>>>>> =
        files.iter().map(|_| OnceLock::new()).collect();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(path) = files.get(i) else { break };
                let _ = out[i].set(index_file(cache, path, parse));
            });
        }
    });
    out.into_iter().map(|c| c.into_inner().flatten()).collect()
}

// CONTRACT: The node a log file belongs to: the month archives rotated out of a
// node's log carry its name plus "-YYYY-MM[.n]".
fn node_of(path: &Path, prefix: &str, suffix: &str) -> String {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let node = name
        .strip_prefix(prefix)
        .and_then(|n| n.strip_suffix(suffix))
        .unwrap_or("");
    let base = match node.rsplit_once('.') {
        Some((head, n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => head,
        _ => node,
    };
    let b = base.as_bytes();
    let dated = b.len() > 8 && {
        let t = &b[b.len() - 8..];
        t[0] == b'-' && t[5] == b'-' && [1, 2, 3, 4, 6, 7].iter().all(|i| t[*i].is_ascii_digit())
    };
    base[..base.len() - if dated { 8 } else { 0 }].to_string()
}

pub(crate) fn id_text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

// CONTRACT: The fields of a task one event sets.
#[derive(Default, Clone)]
pub(crate) struct Fields {
    pub(crate) project: Option<Box<str>>,
    pub(crate) title: Option<Box<str>>,
    pub(crate) text: Option<Box<str>>,
    pub(crate) importance: Option<Box<str>>,
    pub(crate) assignee: Option<Box<str>>,
    pub(crate) depends_on: Option<Vec<String>>,
    pub(crate) status: Option<Box<str>>,
    /// What else the task object said, kept as it came and not read here; a
    /// null takes the key away.
    pub(crate) extra: Vec<(Box<str>, Value)>,
}

// The bounds of what a task keeps beyond the known fields: a foreign writer must
// not grow the fold.
const EXTRA_KEYS_MAX: usize = 32;
const EXTRA_KEY_BYTES_MAX: usize = 64;
const EXTRA_VALUE_BYTES_MAX: usize = 1024;
const EXTRA_TOTAL_BYTES_MAX: usize = 4096;

// Fields read by name, and the two that name the task and its hold.
const KNOWN_FIELDS: [&str; 10] = [
    "id",
    "project",
    "title",
    "text",
    "importance",
    "assignee",
    "depends_on",
    "status",
    "review",
    "node",
];

// CONTRACT: A value without the nulls inside it: a card holds none.
fn without_nulls(v: &Value) -> Value {
    match v {
        Value::Object(o) => Value::Object(
            o.iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k.clone(), without_nulls(v)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(
            a.iter()
                .filter(|v| !v.is_null())
                .map(without_nulls)
                .collect(),
        ),
        other => other.clone(),
    }
}

// CONTRACT: Bytes of one kept value as it is written.
fn value_bytes(v: &Value) -> usize {
    v.to_string().len()
}

// CONTRACT: Set one unknown key of a task; a null takes it away. What was
// written last stays: the keys stand in the order they were written, and the
// ones written longest ago make room. Events reach this in time order.
fn keep(extra: &mut Vec<(Box<str>, Value)>, key: &str, value: &Value) {
    extra.retain(|(k, _)| &**k != key);
    if value.is_null() {
        return;
    }
    extra.push((key.into(), value.clone()));
    let bytes = |(k, v): &(Box<str>, Value)| k.len() + value_bytes(v);
    let mut held: usize = extra.iter().map(bytes).sum();
    let mut old = 0;
    while extra.len() - old > EXTRA_KEYS_MAX || held > EXTRA_TOTAL_BYTES_MAX {
        held -= bytes(&extra[old]);
        old += 1;
    }
    extra.drain(..old);
}

impl Fields {
    // CONTRACT: Read the known fields of one object; `text` only when the object
    // is the task itself, not the note of an event.
    fn take(&mut self, v: &Value, of_task: bool) {
        let get = |key: &str| {
            v.get(key).and_then(Value::as_str).map(|s| {
                let line = s.lines().next().unwrap_or("");
                Box::<str>::from(line.chars().take(TEXT_KEPT_CHARS).collect::<String>())
            })
        };
        self.project = get("project").or(self.project.take());
        self.title = get("title").or(self.title.take());
        if of_task {
            self.text = get("text").or(self.text.take());
        }
        self.importance = get("importance").or(self.importance.take());
        self.assignee = get("assignee").or(self.assignee.take());
        self.status = get("status")
            .filter(|s| !s.is_empty())
            .or(self.status.take());
        if let Some(deps) = v.get("depends_on") {
            let list = deps.as_array().map(Vec::as_slice).unwrap_or_default();
            self.depends_on = Some(list.iter().filter_map(|d| id_text(Some(d))).collect());
        }
        // A flat line is an event and a task at once: its other keys are the
        // event's own.
        if of_task {
            // The keys of one line are written at once: the larger go first, so
            // they are the first to make room.
            let mut said: Vec<(usize, &String, &Value)> = v
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(k, _)| {
                    !KNOWN_FIELDS.contains(&k.as_str()) && k.len() <= EXTRA_KEY_BYTES_MAX
                })
                .map(|(k, v)| (value_bytes(v), k, v))
                .collect();
            said.sort_by_key(|(size, key, _)| (*size, *key));
            // What one line may hold: twice what a task keeps. A null, or a
            // value too large to keep, takes the key away.
            let gone = |(size, _, v): &(usize, &String, &Value)| {
                v.is_null() || *size > EXTRA_VALUE_BYTES_MAX
            };
            let removed = said.iter().filter(|s| gone(s)).take(2 * EXTRA_KEYS_MAX);
            for (_, key, _) in removed {
                self.extra.push((key.as_str().into(), Value::Null));
            }
            let mut held = 0;
            let mut fit = Vec::new();
            for (size, key, value) in said.iter().filter(|s| !gone(s)).take(2 * EXTRA_KEYS_MAX) {
                if held + size > 2 * EXTRA_TOTAL_BYTES_MAX {
                    break;
                }
                held += size;
                fit.push((key.as_str().into(), without_nulls(value)));
            }
            self.extra.extend(fit.into_iter().rev());
        }
    }

    fn apply(&mut self, patch: &Fields) {
        macro_rules! over {
            ($($f:ident),*) => { $( if patch.$f.is_some() { self.$f = patch.$f.clone(); } )* };
        }
        over!(project, title, text, importance, assignee, depends_on, status);
        for (key, value) in &patch.extra {
            keep(&mut self.extra, key, value);
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Add,
    Set,
    Del,
    /// A record about a task (attempt, review, retro): it changes nothing.
    Note,
    /// A flat line carrying the fields itself.
    Flat,
}

// CONTRACT: When a line was written, unix milliseconds, 0 when it does not say:
// the hub's stamp, a number, or "YYYY-MM-DDTHH:MM:SSZ" some writers use.
fn at_ms(v: &Value) -> u64 {
    use hub_contract::timestamps::{journal_line_ts, parse_timestamp_ms};
    journal_line_ts(v)
        .or_else(|| {
            let minute = v.get("ts")?.as_str()?.get(..16)?;
            parse_timestamp_ms(&minute.replace('T', " "))
        })
        .unwrap_or(0)
}

// CONTRACT: A time written as a string, unix milliseconds, 0 when unreadable.
pub(crate) fn stamp_ms(ts: &str) -> u64 {
    at_ms(&serde_json::json!({ "ts": ts }))
}

// CONTRACT: One task event as the fold reads it.
struct Event {
    /// What the event says about the task's review.
    pub(crate) review: Option<Round>,
    at: u64,
    ts: Box<str>,
    kind: Kind,
    id: String,
    node: Option<Box<str>>,
    keyed_origin: bool,
    done: Option<bool>,
    /// Absent when the event sets nothing.
    fields: Option<Box<Fields>>,
}

fn parse_event(v: Value) -> Option<Event> {
    let id = id_text(v.get("id")).or_else(|| id_text(v.get("task")))?;
    let ev = v.get("ev").and_then(Value::as_str).unwrap_or("");
    let (task, patch) = (v.get("t"), v.get("patch"));
    let kind = match ev {
        "add" => Kind::Add,
        "del" => Kind::Del,
        "attempt" | "review" | "retro" => Kind::Note,
        "set" => Kind::Set,
        _ => Kind::Flat,
    };
    let mut fields = Fields::default();
    match kind {
        Kind::Note | Kind::Del => {}
        _ => match task.or(patch) {
            Some(of_task) => fields.take(of_task, true),
            None => fields.take(&v, false),
        },
    }
    if kind == Kind::Add {
        // The project of a task may be said beside it.
        if fields.project.is_none() {
            fields.project = v.get("project").and_then(Value::as_str).map(Box::from);
        }
    }
    let done = match ev {
        "close" | "done" => Some(true),
        "reopen" => Some(false),
        _ => None,
    };
    let review = match kind {
        Kind::Add => task.and_then(|t| t.get("review")).map(need_of),
        Kind::Note if ev == "review" => v.get("r").and_then(Round::of),
        _ => None,
    };
    Some(Event {
        review,
        at: at_ms(&v),
        ts: v
            .get("ts")
            .map_or_else(String::new, |t| match t {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .into(),
        kind,
        id,
        node: v
            .get("node")
            .and_then(Value::as_str)
            .filter(|n| !n.is_empty())
            .map(Box::from),
        keyed_origin: v.get("keyed").and_then(Value::as_str) == Some("origin"),
        done,
        fields: (!matches!(kind, Kind::Note | Kind::Del)).then(|| Box::new(fields)),
    })
}

// CONTRACT: One step of a task's cross-project review.
pub(crate) enum Round {
    /// A round opens and names the projects that must rule; none for a task
    /// that is not held.
    Need(Vec<Box<str>>),
    /// One project's word: agreed or not.
    Verdict(Box<str>, bool),
}

/// Who must rule on a task and what each said, in the round that is open.
pub(crate) type Review = Vec<(Box<str>, Option<bool>)>;

const REVIEW_PROJECTS_MAX: usize = 32;

// CONTRACT: The record of a round as a `need` writes it, in an event or in the
// task object of an `add`.
fn need_of(r: &Value) -> Round {
    let exempt = r.get("exempt").and_then(Value::as_bool) == Some(true);
    let need = r.get("need").and_then(Value::as_array).filter(|_| !exempt);
    Round::Need(
        need.into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|p| p.len() <= EXTRA_KEY_BYTES_MAX)
            .take(REVIEW_PROJECTS_MAX)
            .map(Box::from)
            .collect(),
    )
}

impl Round {
    fn of(r: &Value) -> Option<Round> {
        match r.get("kind").and_then(Value::as_str)? {
            "need" => Some(need_of(r)),
            "verdict" => Some(Round::Verdict(
                r.get("project")?.as_str()?.into(),
                r.get("verdict").and_then(Value::as_str) == Some("agree"),
            )),
            _ => None,
        }
    }

    fn apply(&self, review: &mut Review) {
        match self {
            Round::Need(need) => *review = need.iter().map(|p| (p.clone(), None)).collect(),
            Round::Verdict(project, agreed) => {
                if let Some(said) = review.iter_mut().find(|(p, _)| p == project) {
                    said.1 = Some(*agreed);
                }
            }
        }
    }
}

// CONTRACT: One task after the fold; `seq` grows with its last event.
pub(crate) struct Task {
    pub(crate) fields: Fields,
    pub(crate) review: Review,
    pub(crate) seq: usize,
    /// The latest place in time order among the events applied to the task.
    pub(crate) last: Stamp,
}

// CONTRACT: Where the latest event of a task stands in the fold's order: its
// stamp, the node it sorts under and the node whose log holds it, "" when
// several logs tie.
#[derive(Default, Clone)]
pub(crate) struct Stamp {
    pub(crate) ts: Box<str>,
    pub(crate) node: Box<str>,
    pub(crate) family: Box<str>,
}

impl Stamp {
    fn saw(&mut self, ts: &str, node: &str, family: &str) {
        match (ts, node).cmp(&(&self.ts, &self.node)) {
            std::cmp::Ordering::Greater => {
                *self = Stamp {
                    ts: ts.into(),
                    node: node.into(),
                    family: family.into(),
                }
            }
            std::cmp::Ordering::Equal if &*self.family != family => self.family = "".into(),
            _ => {}
        }
    }
}

// CONTRACT: One event of the fold, in time order: where its line is, which task
// it speaks of and the project it names itself.
pub(crate) struct EventRef {
    pub(crate) file: u32,
    pub(crate) span: Span,
    /// Unix milliseconds, 0 when the line does not say.
    pub(crate) at: u64,
    pub(crate) task: Box<str>,
    pub(crate) project: Option<Box<str>>,
}

pub(crate) struct Folded {
    stamp: Vec<(PathBuf, u64, Option<SystemTime>)>,
    pub(crate) files: Vec<PathBuf>,
    pub(crate) tasks: HashMap<String, Task>,
    pub(crate) events: Vec<EventRef>,
}

// CONTRACT: One event with where it came from: (event, node it sorts under,
// node of its log, line number in that node's logs, file, span).
type Item<'a> = (&'a Event, &'a str, &'a str, usize, u32, Span);

// causes_first:start
//   purpose: Put no event of a task before the `add` that creates it, whatever
//            the clocks and node names say: an event whose task is not created
//            yet in time order waits and follows its `add`.
//   input:  events in time order
//   output: the same events; only those that would have found no task move
//   sideEffects: none
// causes_first:end
fn causes_first(all: Vec<Item<'_>>) -> Vec<Item<'_>> {
    let adds = || all.iter().filter(|i| i.0.kind == Kind::Add);
    let keys: HashSet<(&str, &str)> = adds().map(|i| (i.1, i.0.id.as_str())).collect();
    let ids: HashSet<&str> = adds().map(|i| i.0.id.as_str()).collect();
    let mut made_key: HashSet<(&str, &str)> = HashSet::new();
    let mut made_id: HashSet<&str> = HashSet::new();
    // Each with its place in time order, to leave the waiting ones in it.
    let mut wait_key: HashMap<(&str, &str), Vec<(usize, Item)>> = HashMap::new();
    let mut wait_id: HashMap<&str, Vec<(usize, Item)>> = HashMap::new();
    let mut out = Vec::with_capacity(all.len());
    for (at, item) in all.into_iter().enumerate() {
        let (ev, node, family) = (item.0, item.1, item.2);
        let key = (node, ev.id.as_str());
        if ev.kind == Kind::Add {
            made_key.insert(key);
            made_id.insert(key.1);
            out.push(item);
            let mut due = wait_key.remove(&key).unwrap_or_default();
            due.extend(wait_id.remove(key.1).unwrap_or_default());
            due.sort_by_key(|(at, _)| *at);
            out.extend(due.into_iter().map(|(_, item)| item));
            continue;
        }
        let origin_keyed = ev.keyed_origin || ev.node.as_deref().is_some_and(|n| n != family);
        // A flat line without a verdict makes its task itself.
        let needs_task = ev.kind != Kind::Flat || ev.done.is_some();
        if !needs_task || made_key.contains(&key) || (!origin_keyed && made_id.contains(key.1)) {
            out.push(item);
        } else if keys.contains(&key) {
            wait_key.entry(key).or_default().push((at, item));
        } else if !origin_keyed && ids.contains(key.1) {
            wait_id.entry(key.1).or_default().push((at, item));
        } else {
            out.push(item);
        }
    }
    out
}

// fold:start
//   purpose: Tasks from the events of every node, by hubd's rules: time order
//            (then node, then line) with no event before its task's `add`, a
//            colliding id of an `add` takes the next number, `set`/`del` name
//            the live id unless keyed by origin.
//   input:  file indexes in file-name order, node of every file
//   output: tasks by final id and the events in that order
//   sideEffects: none
// fold:end
fn fold(
    files: &[PathBuf],
    indexes: &[Option<Arc<FileIndex<Event>>>],
) -> (HashMap<String, Task>, Vec<EventRef>) {
    let nodes: Vec<String> = files
        .iter()
        .map(|f| node_of(f, "tasks.", ".events.jsonl"))
        .collect();
    let mut seen_lines: HashSet<(&str, u64, u32)> = HashSet::new();
    let mut count: HashMap<&str, usize> = HashMap::new();
    let mut all: Vec<Item> = Vec::new();
    for (file, index) in indexes.iter().enumerate() {
        let Some(index) = index else { continue };
        let family = nodes[file].as_str();
        for row in index.rows() {
            if !seen_lines.insert((family, row.span.hash, row.span.len)) {
                continue;
            }
            let idx = count.entry(family).or_default();
            let node = row.data.node.as_deref().unwrap_or(family);
            all.push((&row.data, node, family, *idx, file as u32, row.span));
            *idx += 1;
        }
    }
    all.sort_by(|a, b| (&a.0.ts, a.1, a.3).cmp(&(&b.0.ts, b.1, b.3)));
    let all = causes_first(all);

    let mut tasks: HashMap<String, Task> = HashMap::new();
    let mut remap: HashMap<(&str, &str), String> = HashMap::new();
    let mut used: HashSet<String> = HashSet::new();
    let mut top: u64 = 0;
    let mut events = Vec::with_capacity(all.len());
    for (seq, (ev, node, family, _, file, span)) in all.into_iter().enumerate() {
        let key = (node, ev.id.as_str());
        let origin_keyed = ev.keyed_origin || ev.node.as_deref().is_some_and(|n| n != family);
        let remapped = || remap.get(&key).cloned().unwrap_or_else(|| ev.id.clone());
        let task = match ev.kind {
            Kind::Add => {
                let prior = remap.get(&key).cloned();
                let taken = tasks.contains_key(&ev.id) || used.contains(&ev.id);
                let id = prior.unwrap_or_else(|| {
                    if taken {
                        (top + 1).to_string()
                    } else {
                        ev.id.clone()
                    }
                });
                let mut fields = ev.fields.as_deref().cloned().unwrap_or_default();
                fields.status.get_or_insert_with(|| "open".into());
                let last = Stamp::default();
                let mut review = Review::new();
                if let Some(round) = &ev.review {
                    round.apply(&mut review);
                }
                for (key, value) in std::mem::take(&mut fields.extra) {
                    keep(&mut fields.extra, &key, &value);
                }
                tasks.insert(
                    id.clone(),
                    Task {
                        fields,
                        review,
                        seq,
                        last,
                    },
                );
                used.insert(id.clone());
                remap.insert(key, id.clone());
                top = top.max(id.parse().unwrap_or(0));
                id
            }
            Kind::Set | Kind::Del => {
                let id = if origin_keyed || !tasks.contains_key(&ev.id) {
                    remapped()
                } else {
                    ev.id.clone()
                };
                if ev.kind == Kind::Del {
                    tasks.remove(&id);
                } else if let Some(task) = tasks.get_mut(&id) {
                    if let Some(f) = &ev.fields {
                        task.fields.apply(f);
                    }
                    task.seq = seq;
                }
                id
            }
            Kind::Note => {
                let id = remapped();
                if let (Some(round), Some(task)) = (&ev.review, tasks.get_mut(&id)) {
                    round.apply(&mut task.review);
                }
                id
            }
            Kind::Flat => {
                let task = tasks.entry(ev.id.clone()).or_insert_with(|| {
                    let mut fields = Fields::default();
                    fields.status = Some("open".into());
                    let last = Stamp::default();
                    let review = Review::new();
                    Task {
                        fields,
                        review,
                        seq,
                        last,
                    }
                });
                if let Some(f) = &ev.fields {
                    task.fields.apply(f);
                }
                task.seq = seq;
                ev.id.clone()
            }
        };
        if let Some(done) = ev.done {
            if let Some(t) = tasks.get_mut(&task) {
                t.fields.status = Some(if done { "done" } else { "open" }.into());
            }
        }
        if ev.kind != Kind::Note {
            if let Some(t) = tasks.get_mut(&task) {
                t.last.saw(&ev.ts, node, family);
            }
        }
        let project = ev.fields.as_ref().and_then(|f| f.project.clone());
        events.push(EventRef {
            file,
            span,
            at: ev.at,
            task: task.into(),
            project,
        });
    }
    (tasks, events)
}

// CONTRACT: The folded tasks of the hub, folded anew only when a task log
// changed.
pub(crate) fn tasks(dir: &Path) -> Arc<Folded> {
    static LINES: OnceLock<Cache<Event>> = OnceLock::new();
    static FOLDS: OnceLock<Mutex<HashMap<PathBuf, Arc<Folded>>>> = OnceLock::new();
    let folds = FOLDS.get_or_init(Default::default);
    let files = log_files(dir, "tasks.", ".events.jsonl");
    let stamp: Vec<_> = files
        .iter()
        .map(|f| {
            let m = std::fs::metadata(f).ok();
            (
                f.clone(),
                m.as_ref().map_or(0, |m| m.len()),
                m.and_then(|m| m.modified().ok()),
            )
        })
        .collect();
    if let Some(folded) = folds.lock().ok().and_then(|c| c.get(dir).cloned()) {
        if folded.stamp == stamp {
            return folded;
        }
    }
    let indexes = index_all(LINES.get_or_init(Default::default), &files, parse_event);
    let (tasks, events) = fold(&files, &indexes);
    let folded = Arc::new(Folded {
        stamp,
        files,
        tasks,
        events,
    });
    if let Ok(mut c) = folds.lock() {
        c.insert(dir.to_path_buf(), Arc::clone(&folded));
    }
    folded
}

// CONTRACT: The line a span points at, parsed; None when the file has changed
// under it.
pub(crate) fn line_at(path: &Path, span: Span) -> Option<Value> {
    let mut file = crate::hub_write::open(path).ok()?;
    file.seek(SeekFrom::Start(span.offset)).ok()?;
    let mut buf = vec![0; span.len as usize];
    file.read_exact(&mut buf).ok()?;
    serde_json::from_slice(buf.trim_ascii()).ok()
}

// CONTRACT: One journal line: its time and the hash of its project's name, so
// hundreds of thousands of entries hold no strings.
struct Entry {
    at: u64,
    project: Option<u64>,
}

// An entry marked private never leaves its machine, so no view shows it.
fn parse_entry(v: Value) -> Option<Entry> {
    if v.get("private").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    Some(Entry {
        at: at_ms(&v),
        project: v
            .get("project")
            .and_then(Value::as_str)
            .map(|p| hash_of(p.as_bytes())),
    })
}

/// How a journal entry names a project: see `journal_tail`.
pub(crate) fn project_key(name: &str) -> u64 {
    hash_of(name.as_bytes())
}

// CONTRACT: The journal logs of the hub and what was read of each.
fn journal_index(dir: &Path) -> (Vec<PathBuf>, Vec<Option<Arc<FileIndex<Entry>>>>) {
    static LINES: OnceLock<Cache<Entry>> = OnceLock::new();
    let files = log_files(dir, "journal.", ".jsonl");
    let indexes = index_all(LINES.get_or_init(Default::default), &files, parse_entry);
    (files, indexes)
}

// CONTRACT: The time of the newest journal line of every project (as
// `project_key`), unix milliseconds.
pub(crate) fn journal_latest(dir: &Path) -> HashMap<u64, u64> {
    let mut latest = HashMap::new();
    for index in journal_index(dir).1.iter().flatten() {
        for row in index.rows() {
            if let Some(project) = row.data.project {
                let at = latest.entry(project).or_insert(0);
                *at = row.data.at.max(*at);
            }
        }
    }
    latest
}

// CONTRACT: The newest `limit` journal lines whose project (as `project_key`)
// passes `wanted`, oldest first (equal or absent stamps keep file order). A line
// repeated in one node's logs counts once.
pub(crate) fn journal_tail(
    dir: &Path,
    limit: usize,
    wanted: impl Fn(Option<u64>) -> bool,
) -> Vec<Value> {
    let (files, indexes) = journal_index(dir);
    let mut families: Vec<String> = Vec::new();
    // (time, file, position, family, line)
    let mut rows: Vec<(u64, u32, u32, u32, Span)> = Vec::new();
    for (file, index) in indexes.iter().enumerate() {
        let Some(index) = index else { continue };
        let name = node_of(&files[file], "journal.", ".jsonl");
        let family = families.iter().position(|f| *f == name).unwrap_or_else(|| {
            families.push(name);
            families.len() - 1
        });
        for (n, row) in index.rows().enumerate() {
            if wanted(row.data.project) {
                rows.push((row.data.at, file as u32, n as u32, family as u32, row.span));
            }
        }
    }
    // Newest first, so only as many lines as asked for are told apart.
    rows.sort_unstable_by_key(|r| std::cmp::Reverse((r.0, r.1, r.2)));
    let mut seen: HashSet<(u32, u64, u32)> = HashSet::new();
    let mut tail: Vec<Value> = rows
        .iter()
        .filter(|r| seen.insert((r.3, r.4.hash, r.4.len)))
        .take(limit)
        .filter_map(|r| line_at(&files[r.1 as usize], r.4))
        .collect();
    tail.reverse();
    tail
}
