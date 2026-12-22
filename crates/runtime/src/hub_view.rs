// START_AI_HEADER
// MODULE: crates/runtime/src/hub_view.rs
// PURPOSE: The server half of the client's hub page: bounded, scrubbed reads of
//          a hub directory for the view (folded task cards, event and journal
//          tails, presence) and the publisher that ships the built package as
//          media plus the net.hubd.view pointer state of the hub plugin room.
// INTENT: The hub's files grow without bound while the client accepts one
//         package of at most 1 MiB and the Lua state has a memory ceiling, so
//         folding and bounding happen here, before anything reaches Lua.
// DEPENDENCIES: crate::hub, hub_contract::timestamps, serde_json, tokio
// PUBLIC_API: publish_view, spawn_view_publisher, VIEW_EVENT_TYPE
// END_AI_HEADER

use crate::hub::{
    hub_room_id, project_slug_from_room_id, redact_secrets, sha256_hex,
    upsert_room_state_event, HubHost,
};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// State event type (state key "") of the view pointer in the plugin room.
pub const VIEW_EVENT_TYPE: &str = "net.hubd.view";
/// Largest package the client renderer accepts.
const VIEW_MAX_BYTES: usize = 1024 * 1024;
const VIEW_FIRST_DELAY: Duration = Duration::from_secs(5);
const VIEW_PERIOD: Duration = Duration::from_secs(60);

const TEXT_MAX_CHARS: usize = 400;
const TITLE_MAX_CHARS: usize = 160;
const OPEN_CARDS_MAX: usize = 100;
const CLOSED_CARDS_MAX: usize = 20;
const HUB_EVENTS_TAIL: usize = 200;
const PEOPLE_MAX: usize = 50;

// CONTRACT: Which part of the hub a view argument names.
pub(crate) enum Scope {
    /// The plugin room: the whole hub.
    All,
    /// One project, by slug.
    Project(String),
    /// Not a hub room: nothing.
    Nothing,
}

// CONTRACT: Scope of a room id; with `bare_slug` a non-room argument is taken
// as a project slug (the task and law surfaces accept either).
pub(crate) fn scope_of(arg: &str, bare_slug: bool) -> Scope {
    if arg == hub_room_id() {
        return Scope::All;
    }
    match project_slug_from_room_id(arg) {
        Some(slug) => Scope::Project(slug.to_string()),
        None if bare_slug && !arg.is_empty() && !arg.starts_with('!') => {
            Scope::Project(arg.to_string())
        }
        None => Scope::Nothing,
    }
}

// CONTRACT: Every parseable JSON line of the `<prefix>*<suffix>` files in the
// hub root, in time order (stable: equal or absent stamps keep file order).
// One file per writing node, so file order alone is not time order.
fn read_lines(dir: &Path, prefix: &str, suffix: &str) -> Vec<Value> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| {
            let name = e.file_name();
            name.to_str()
                .is_some_and(|n| n.starts_with(prefix) && n.ends_with(suffix))
        })
        .map(|e| e.path())
        .collect();
    files.sort();
    let mut out: Vec<(u64, Value)> = Vec::new();
    for file in files {
        let Ok(text) = std::fs::read_to_string(&file) else { continue };
        for line in text.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line.trim()) {
                let at = hub_contract::timestamps::journal_line_ts(&v).unwrap_or(0);
                out.push((at as u64, v));
            }
        }
    }
    out.sort_by_key(|(at, _)| *at);
    out.into_iter().map(|(_, v)| v).collect()
}

fn clip_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

// CONTRACT: The view goes into a room: cut secrets and bound every string.
pub(crate) fn scrub(v: &mut Value) {
    match v {
        Value::String(s) => *s = clip_chars(&redact_secrets(s), TEXT_MAX_CHARS),
        Value::Array(a) => a.iter_mut().for_each(scrub),
        Value::Object(o) => o.values_mut().for_each(scrub),
        _ => {}
    }
}

fn id_text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn event_task_id(ev: &Value) -> Option<String> {
    id_text(ev.get("id")).or_else(|| id_text(ev.get("task")))
}

// CONTRACT: The state of one task after folding its events.
#[derive(Default)]
struct Card {
    id: String,
    fields: Map<String, Value>,
    status: String,
    seq: usize,
}

impl Card {
    fn str_field(&self, key: &str) -> Option<&str> {
        self.fields
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    }

    fn closed(&self) -> bool {
        matches!(self.status.as_str(), "done" | "closed")
    }

    fn priority(&self) -> Option<&str> {
        self.str_field("importance")
            .filter(|p| matches!(*p, "high" | "med" | "low"))
    }

    fn rank(&self) -> u8 {
        match self.priority() {
            Some("high") => 0,
            Some("med") => 1,
            Some("low") => 3,
            _ => 2,
        }
    }

    fn depends_on(&self) -> Vec<String> {
        self.fields
            .get("depends_on")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(|d| id_text(Some(d))).collect())
            .unwrap_or_default()
    }

    // CONTRACT: The card as the client's TaskCard reads it; absent means absent
    // (the renderer rejects null anywhere in a package).
    fn to_value(&self) -> Value {
        let title = self
            .str_field("title")
            .or_else(|| self.str_field("text"))
            .and_then(|t| t.lines().next())
            .unwrap_or(&self.id);
        let mut out = Map::new();
        out.insert("id".into(), json!(self.id));
        out.insert(
            "title".into(),
            json!(clip_chars(&redact_secrets(title), TITLE_MAX_CHARS)),
        );
        if let Some(p) = self.priority() {
            out.insert("priority".into(), json!(p));
        }
        if let Some(a) = self.str_field("assignee") {
            out.insert("assignee".into(), json!(a));
        }
        let deps = self.depends_on();
        if !deps.is_empty() {
            out.insert("dep".into(), json!(deps.join(", ")));
            out.insert("depends_on".into(), json!(deps));
        }
        out.insert("closed".into(), json!(self.closed()));
        Value::Object(out)
    }
}

// CONTRACT: Fold task events (time order) into one card per task id: the `t`
// object of `add`, then the fields of every later `patch`; a deleted task is gone.
fn fold_cards(events: &[Value]) -> HashMap<String, Card> {
    let mut cards: HashMap<String, Card> = HashMap::new();
    for (seq, ev) in events.iter().enumerate() {
        let Some(id) = event_task_id(ev) else { continue };
        let kind = ev.get("ev").and_then(Value::as_str).unwrap_or("");
        if kind == "del" {
            cards.remove(&id);
            continue;
        }
        let card = cards.entry(id.clone()).or_insert_with(|| Card {
            id,
            status: "open".into(),
            ..Card::default()
        });
        card.seq = seq;
        // Records about a task (attempts, reviews) do not change it, and a
        // top-level `text` is the note of an event, not the task's text.
        let top = (!matches!(kind, "attempt" | "review" | "retro")).then_some(ev);
        let layers = [(top, false), (ev.get("t"), true), (ev.get("patch"), true)];
        for (layer, of_task) in layers {
            let Some(layer) = layer.and_then(Value::as_object) else { continue };
            for key in ["project", "title", "text", "importance", "assignee", "depends_on", "status"] {
                if key == "text" && !of_task {
                    continue;
                }
                let Some(value) = layer.get(key) else { continue };
                if key == "status" {
                    if let Some(s) = value.as_str().filter(|s| !s.is_empty()) {
                        card.status = s.to_string();
                    }
                } else {
                    card.fields.insert(key.into(), value.clone());
                }
            }
        }
        match kind {
            "close" | "done" => card.status = "done".into(),
            "reopen" => card.status = "open".into(),
            _ => {}
        }
    }
    cards
}

fn in_scope(scope: &Scope, project: Option<&str>) -> bool {
    match scope {
        Scope::All => true,
        Scope::Project(slug) => project == Some(slug.as_str()),
        Scope::Nothing => false,
    }
}

// CONTRACT: Task events of the scope, oldest first. An event belongs to a
// project by its own "project" field or by its task's (real hub events carry the
// project only inside the added task). The whole hub is cut to its tail.
pub(crate) fn task_events(dir: &Path, scope: &Scope) -> Vec<Value> {
    if matches!(scope, Scope::Nothing) {
        return Vec::new();
    }
    let mut events = read_lines(dir, "tasks.", ".events.jsonl");
    match scope {
        Scope::All => {
            events.drain(..events.len().saturating_sub(HUB_EVENTS_TAIL));
        }
        _ => {
            let members: HashSet<String> = fold_cards(&events)
                .into_values()
                .filter(|c| in_scope(scope, c.str_field("project")))
                .map(|c| c.id)
                .collect();
            events.retain(|ev| {
                in_scope(scope, ev.get("project").and_then(Value::as_str))
                    || event_task_id(ev).is_some_and(|id| members.contains(&id))
            });
        }
    }
    events.iter_mut().for_each(scrub);
    events
}

// CONTRACT: The kanban cards of the scope and the total number of its tasks:
// open ones by priority then recency, then the most recently closed, both capped.
pub(crate) fn task_cards(dir: &Path, scope: &Scope) -> (usize, Vec<Value>) {
    if matches!(scope, Scope::Nothing) {
        return (0, Vec::new());
    }
    let cards = fold_cards(&read_lines(dir, "tasks.", ".events.jsonl"));
    let (mut closed, mut open): (Vec<Card>, Vec<Card>) = cards
        .into_values()
        .filter(|c| in_scope(scope, c.str_field("project")))
        .partition(Card::closed);
    let total = open.len() + closed.len();
    open.sort_by_key(|c| (c.rank(), std::cmp::Reverse(c.seq)));
    closed.sort_by_key(|c| std::cmp::Reverse(c.seq));
    open.truncate(OPEN_CARDS_MAX);
    closed.truncate(CLOSED_CARDS_MAX);
    (total, open.iter().chain(&closed).map(Card::to_value).collect())
}

// CONTRACT: The folded card of one task, however old or closed; None if unknown.
pub(crate) fn task_card(dir: &Path, id: &str) -> Option<Value> {
    fold_cards(&read_lines(dir, "tasks.", ".events.jsonl"))
        .remove(id)
        .map(|c| c.to_value())
}

// CONTRACT: The newest `limit` journal lines of the scope, oldest first.
pub(crate) fn journal_tail(dir: &Path, scope: &Scope, limit: usize) -> Vec<Value> {
    if matches!(scope, Scope::Nothing) {
        return Vec::new();
    }
    let mut lines = read_lines(dir, "journal.", ".jsonl");
    lines.retain(|l| in_scope(scope, l.get("project").and_then(Value::as_str)));
    lines.drain(..lines.len().saturating_sub(limit));
    lines.iter_mut().for_each(scrub);
    lines
}

// CONTRACT: One row per agent, freshest first: presence/*.json, presence.jsonl,
// presence.json and the per-node presence.<node>.json files (their "agents").
pub(crate) fn presence(dir: &Path) -> Vec<Value> {
    fn take(rows: &mut Vec<Value>, v: Value) {
        match v {
            Value::Array(a) => a.into_iter().for_each(|v| take(rows, v)),
            Value::Object(mut o) => match o.remove("agents") {
                Some(agents) => take(rows, agents),
                None => rows.push(Value::Object(o)),
            },
            _ => {}
        }
    }
    let json_files = |d: &Path, prefix: &str| {
        let mut files: Vec<PathBuf> = std::fs::read_dir(d)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| {
                let name = e.file_name();
                name.to_str()
                    .is_some_and(|n| n.starts_with(prefix) && n.ends_with(".json"))
            })
            .map(|e| e.path())
            .collect();
        files.sort();
        files
    };
    let mut files = json_files(&dir.join("presence"), "");
    files.extend(json_files(dir, "presence."));
    let mut rows = Vec::new();
    for file in files {
        if let Some(v) = std::fs::read_to_string(file)
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(t.trim()).ok())
        {
            take(&mut rows, v);
        }
    }
    if let Ok(text) = std::fs::read_to_string(dir.join("presence.jsonl")) {
        for line in text.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line.trim()) {
                take(&mut rows, v);
            }
        }
    }
    let seen = |v: &Value| {
        v.get("last_seen")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    rows.sort_by_key(|v| std::cmp::Reverse(seen(v)));
    let mut names = HashSet::new();
    rows.retain(|v| {
        match v.get("agent").or_else(|| v.get("name")).and_then(Value::as_str) {
            Some(n) => names.insert(n.to_string()),
            None => true,
        }
    });
    rows.truncate(PEOPLE_MAX);
    rows.iter_mut().for_each(scrub);
    rows
}

fn media_of(content: &Value) -> Option<String> {
    content
        .get("mxc_uris")?
        .get(0)?
        .as_str()
        .map(str::to_string)
}

// publish_view:start
//   purpose: Ship one built package: media plus the pointer state of the plugin
//            room, only when the bytes differ from what the pointer names. The
//            package before the replaced one is dropped, so two are kept.
//   input:  host, package bytes, widget-set version, the replaced package's uri
//   output: true when a new pointer was written
//   sideEffects: stores and drops media; writes one state event
// publish_view:end
pub fn publish_view(
    host: &dyn HubHost,
    package: Vec<u8>,
    widget_set_version: &str,
    previous: &mut Option<String>,
) -> bool {
    if package.len() > VIEW_MAX_BYTES {
        eprintln!(
            "[matrix-hs] hub-view: package of {} bytes is over the client limit, not published",
            package.len()
        );
        return false;
    }
    let room = hub_room_id();
    let state = host.room_state(&room);
    if state.is_empty() {
        return false; // the hub driver has not created the room yet
    }
    let current: Option<Value> = state
        .iter()
        .find(|e| e.event_type == VIEW_EVENT_TYPE && e.state_key.is_empty())
        .and_then(|e| serde_json::from_slice(&e.content).ok());
    let sha = sha256_hex(&package);
    if current.as_ref().is_some_and(|c| {
        c["sha256"] == sha.as_str() && c["widgetSetVersion"] == widget_set_version
    }) {
        return false;
    }
    let uri = host.store_media(&format!("hubview-{}", &sha[..32]), package, "application/json");
    if uri.is_empty() {
        return false;
    }
    let content = json!({
        "widgetSetVersion": widget_set_version,
        "sha256": sha,
        "mxc_uris": [uri],
        "fallbackText": "HubFallback",
    });
    upsert_room_state_event(host, &room, VIEW_EVENT_TYPE, "", &content, "hub view");
    let replaced = current.as_ref().and_then(media_of);
    let stale = std::mem::replace(previous, replaced.clone());
    if let Some(stale) = stale.filter(|s| *s != uri && Some(s) != replaced.as_ref()) {
        host.drop_media(&stale);
    }
    true
}

// CONTRACT: Rebuild the view every period off the async threads and publish it
// when it changed. `build` answers None while there is nothing to publish.
pub fn spawn_view_publisher(
    host: Arc<dyn HubHost>,
    build: Arc<dyn Fn() -> Option<(Vec<u8>, String)> + Send + Sync>,
) {
    tokio::spawn(async move {
        let mut previous = None;
        tokio::time::sleep(VIEW_FIRST_DELAY).await;
        loop {
            let b = Arc::clone(&build);
            if let Ok(Some((package, version))) = tokio::task::spawn_blocking(move || b()).await {
                publish_view(host.as_ref(), package, &version, &mut previous);
            }
            tokio::time::sleep(VIEW_PERIOD).await;
        }
    });
}
