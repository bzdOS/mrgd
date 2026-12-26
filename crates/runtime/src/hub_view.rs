// START_AI_HEADER
// MODULE: crates/runtime/src/hub_view.rs
// PURPOSE: The data of the client's hub page: bounded, scrubbed reads of a hub
//          directory for the view (folded task cards, event and journal tails,
//          presence).
// INTENT: The hub's files grow without bound while the Lua state has a memory
//         ceiling, so folding and bounding happen here, before anything reaches
//         Lua. The view is asked for on the node that holds the hub; it is not
//         sent to a room.
// DEPENDENCIES: crate::hub, crate::hub_scan, serde_json
// PUBLIC_API: (crate) scope_of, task_events, task_cards, task_card, journal_tail, presence
// END_AI_HEADER

use crate::hub::{hub_room_id, project_slug_from_room_id, redact_secrets};
use crate::hub_scan::{self, Fields, Review, Stamp};
use serde_json::{json, Map, Value};
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TEXT_MAX_CHARS: usize = 400;
/// A task event's own title and text: what a reader opens a task for.
const EVENT_TEXT_MAX_CHARS: usize = 20_000;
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
    let slug = match project_slug_from_room_id(arg) {
        Some(slug) => slug,
        None if bare_slug && !arg.starts_with('!') => arg,
        None => return Scope::Nothing,
    };
    // The slug names a file under projects/.
    match crate::hub_write::safe_name(slug) {
        true => Scope::Project(slug.to_string()),
        false => Scope::Nothing,
    }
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

// CONTRACT: A task event for the plugin: secrets cut from every string, title
// and text kept up to EVENT_TEXT_MAX_CHARS, the rest bounded as elsewhere.
// True when a title or a text lost its end.
fn scrub_event(v: &mut Value) -> bool {
    let mut cut = false;
    match v {
        Value::Object(o) => {
            for (key, value) in o.iter_mut() {
                match value {
                    Value::String(s) if key == "title" || key == "text" => {
                        let clean = redact_secrets(s);
                        cut |= clean.chars().count() > EVENT_TEXT_MAX_CHARS;
                        *s = clip_chars(&clean, EVENT_TEXT_MAX_CHARS);
                    }
                    _ => cut |= scrub_event(value),
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|item| cut |= scrub_event(item)),
        _ => scrub(v),
    }
    cut
}

// CONTRACT: The card of one task as the client's TaskCard reads it; absent means
// absent (the renderer rejects null anywhere in a package).
struct Card<'a> {
    id: &'a str,
    fields: &'a Fields,
    review: &'a Review,
    last: &'a Stamp,
}

impl Card<'_> {
    fn closed(&self) -> bool {
        matches!(self.fields.status.as_deref(), Some("done" | "closed"))
    }

    // CONTRACT: One of the words the client knows; anything else is open.
    fn status(&self) -> &str {
        match self.fields.status.as_deref() {
            Some(s @ ("in_progress" | "blocked" | "done" | "closed")) => s,
            _ => "open",
        }
    }

    // CONTRACT: Unix seconds of the task's latest change, None when its events
    // carry no readable time.
    fn updated(&self) -> Option<u64> {
        Some(hub_scan::stamp_ms(&self.last.ts) / 1000).filter(|at| *at > 0)
    }

    fn priority(&self) -> Option<&str> {
        self.fields
            .importance
            .as_deref()
            .filter(|p| matches!(*p, "high" | "med" | "low"))
    }

    // CONTRACT: Work under way and stuck work first, then high priority, so
    // age alone never cuts it off, then the rest.
    fn rank(&self) -> u8 {
        match self.status() {
            "blocked" | "in_progress" => 0,
            _ if self.priority() == Some("high") => 1,
            _ => 2,
        }
    }

    fn to_value(&self, wanted: &[String]) -> Value {
        let title = [&self.fields.title, &self.fields.text]
            .into_iter()
            .flatten()
            .find(|s| !s.is_empty())
            .map_or(self.id, |s| s);
        let mut out = Map::new();
        out.insert("id".into(), json!(self.id));
        out.insert(
            "title".into(),
            json!(clip_chars(&redact_secrets(title), TITLE_MAX_CHARS)),
        );
        if let Some(p) = self.priority() {
            out.insert("priority".into(), json!(p));
        }
        if let Some(a) = self.fields.assignee.as_deref().filter(|a| !a.is_empty()) {
            out.insert("assignee".into(), json!(a));
        }
        if let Some(deps) = self.fields.depends_on.as_ref().filter(|d| !d.is_empty()) {
            out.insert("dep".into(), json!(deps.join(", ")));
            out.insert("depends_on".into(), json!(deps));
        }
        out.insert("closed".into(), json!(self.closed()));
        out.insert("status".into(), json!(self.status()));
        if let Some(at) = self.updated() {
            out.insert("updated".into(), json!(at));
        }
        if !self.closed() {
            let extra: Map<String, Value> = self
                .fields
                .extra
                .iter()
                .filter(|(k, _)| wanted.iter().any(|w| **w == **k))
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect();
            if !extra.is_empty() {
                let mut extra = Value::Object(extra);
                scrub_event(&mut extra);
                out.insert("extra".into(), extra);
            }
            // only while a project has not agreed
            if self.review.iter().any(|(_, said)| *said != Some(true)) {
                let marks: Vec<Value> = self
                    .review
                    .iter()
                    .map(|(project, said)| {
                        let said = match said {
                            Some(true) => "agree",
                            Some(false) => "object",
                            None => "pending",
                        };
                        json!({"project": &**project, "said": said})
                    })
                    .collect();
                out.insert("review".into(), Value::Array(marks));
            }
        }
        Value::Object(out)
    }
}

// CONTRACT: The projects a scope takes in: the whole hub, or one project under
// every name HUB/project-aliases.json gives it (old -> canonical).
pub(crate) struct Members(Option<HashSet<String>>);

impl Members {
    pub(crate) fn of(dir: &Path, scope: &Scope) -> Members {
        let slug = match scope {
            Scope::All => return Members(None),
            Scope::Project(slug) => slug,
            Scope::Nothing => return Members(Some(HashSet::new())),
        };
        let aliases: Map<String, Value> = crate::hub_write::read(dir.join("project-aliases.json"))
            .ok()
            .and_then(|t| serde_json::from_slice(&t).ok())
            .unwrap_or_default();
        let canon = |name: &str| {
            let mut at = name.to_string();
            let mut seen = HashSet::new();
            while let Some(next) = aliases.get(&at).and_then(Value::as_str) {
                if !seen.insert(at.clone()) {
                    break;
                }
                at = next.to_string();
            }
            at
        };
        let target = canon(slug);
        let mut set: HashSet<String> = aliases
            .keys()
            .filter(|from| canon(from) == target)
            .cloned()
            .collect();
        set.extend([target, slug.clone()]);
        Members(Some(set))
    }

    pub(crate) fn has(&self, project: Option<&str>) -> bool {
        match &self.0 {
            None => true,
            Some(set) => project.is_some_and(|p| set.contains(p)),
        }
    }
}

// CONTRACT: The newest task events of the scope, oldest first. An event belongs
// to a project by its own "project" field or by its task's (real hub events
// carry the project only inside the added task).
pub(crate) fn task_events(dir: &Path, scope: &Scope) -> Vec<Value> {
    if matches!(scope, Scope::Nothing) {
        return Vec::new();
    }
    let folded = hub_scan::tasks(dir);
    let members = Members::of(dir, scope);
    let of_scope = |e: &&hub_scan::EventRef| {
        members.0.is_none()
            || members.has(e.project.as_deref())
            || folded
                .tasks
                .get(&*e.task)
                .is_some_and(|t| members.has(t.fields.project.as_deref()))
    };
    let mut newest: Vec<&hub_scan::EventRef> = folded
        .events
        .iter()
        .rev()
        .filter(of_scope)
        .take(HUB_EVENTS_TAIL)
        .collect();
    newest.reverse();
    let mut events: Vec<Value> = newest
        .into_iter()
        .filter_map(|e| hub_scan::line_at(&folded.files[e.file as usize], e.span))
        .collect();
    for event in &mut events {
        if scrub_event(event) {
            event["cut"] = Value::Bool(true);
        }
    }
    events
}

// CONTRACT: The kanban of a scope: how many tasks it has, open and closed, and
// the capped cards of both.
#[derive(Default)]
pub(crate) struct Kanban {
    pub(crate) total: usize,
    pub(crate) open: usize,
    pub(crate) items: Vec<Value>,
}

// CONTRACT: Open cards: blocked and in progress, then high priority, then the
// rest, freshest first within each; then the most recently closed.
pub(crate) fn task_cards(dir: &Path, scope: &Scope, wanted: &[String]) -> Kanban {
    if matches!(scope, Scope::Nothing) {
        return Kanban::default();
    }
    let folded = hub_scan::tasks(dir);
    let members = Members::of(dir, scope);
    let (mut closed, mut open): (Vec<_>, Vec<_>) = folded
        .tasks
        .iter()
        .filter(|(_, t)| members.has(t.fields.project.as_deref()))
        .map(|(id, t)| {
            (
                Card {
                    id,
                    fields: &t.fields,
                    review: &t.review,
                    last: &t.last,
                },
                t.seq,
            )
        })
        .partition(|(c, _)| c.closed());
    let (total, open_count) = (open.len() + closed.len(), open.len());
    open.sort_by_cached_key(|(c, seq)| (c.rank(), Reverse(c.updated()), Reverse(*seq)));
    closed.sort_by_cached_key(|(c, seq)| (Reverse(c.updated()), Reverse(*seq)));
    open.truncate(OPEN_CARDS_MAX);
    closed.truncate(CLOSED_CARDS_MAX);
    Kanban {
        total,
        open: open_count,
        items: open
            .iter()
            .chain(&closed)
            .map(|(c, _)| c.to_value(wanted))
            .collect(),
    }
}

// CONTRACT: What tells one project of the list from another: its open tasks and
// the time of its newest task event or journal line, unix seconds. Every name an
// alias gives the project counts, as in its view.
pub(crate) fn activity(dir: &Path, slugs: &[String]) -> Vec<(usize, Option<u64>)> {
    let folded = hub_scan::tasks(dir);
    let mut open: HashMap<&str, usize> = HashMap::new();
    for (id, t) in &folded.tasks {
        let card = Card {
            id,
            fields: &t.fields,
            review: &t.review,
            last: &t.last,
        };
        if let Some(project) = t.fields.project.as_deref().filter(|_| !card.closed()) {
            *open.entry(project).or_default() += 1;
        }
    }
    let mut touched: HashMap<&str, u64> = HashMap::new();
    for e in &folded.events {
        let of_task = || folded.tasks.get(&*e.task)?.fields.project.as_deref();
        if let Some(project) = e.project.as_deref().or_else(of_task) {
            let at = touched.entry(project).or_default();
            *at = e.at.max(*at);
        }
    }
    let written = hub_scan::journal_latest(dir);
    slugs
        .iter()
        .map(|slug| {
            let names = Members::of(dir, &Scope::Project(slug.clone()));
            let names = names.0.iter().flatten().map(String::as_str);
            let (mut count, mut at) = (0, 0);
            for name in names {
                count += open.get(name).copied().unwrap_or(0);
                at = at.max(touched.get(name).copied().unwrap_or(0)).max(
                    written
                        .get(&hub_scan::project_key(name))
                        .copied()
                        .unwrap_or(0),
                );
            }
            (count, (at > 0).then_some(at / 1000))
        })
        .collect()
}

// CONTRACT: The folded card of one task, however old or closed; None if unknown.
pub(crate) fn task_card(dir: &Path, id: &str, wanted: &[String]) -> Option<Value> {
    let folded = hub_scan::tasks(dir);
    let task = folded.tasks.get(id)?;
    Some(
        Card {
            id,
            fields: &task.fields,
            review: &task.review,
            last: &task.last,
        }
        .to_value(wanted),
    )
}

// CONTRACT: The newest `limit` journal lines of the scope, oldest first.
pub(crate) fn journal_tail(dir: &Path, scope: &Scope, limit: usize) -> Vec<Value> {
    if matches!(scope, Scope::Nothing) {
        return Vec::new();
    }
    let members = Members::of(dir, scope);
    let keys: Option<HashSet<u64>> = members
        .0
        .as_ref()
        .map(|set| set.iter().map(|p| hub_scan::project_key(p)).collect());
    let mut lines = hub_scan::journal_tail(dir, limit, |p| {
        keys.as_ref()
            .is_none_or(|keys| p.is_some_and(|p| keys.contains(&p)))
    });
    lines.iter_mut().for_each(scrub);
    lines
}

// CONTRACT: One row per agent, freshest first: presence/*.json, presence.jsonl,
// presence.json and the per-node presence.<node>.json files (their "agents").
// With `within`, only those whose last_seen is no older than that, and `fresh`
// on those still inside their own ttlMin (15 minutes when not said).
pub(crate) fn presence(dir: &Path, within: Option<Duration>) -> Vec<Value> {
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
        let mut files: Vec<PathBuf> = crate::hub_write::read_dir(d)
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
        if let Some(v) = crate::hub_write::read_to_string(file)
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(t.trim()).ok())
        {
            take(&mut rows, v);
        }
    }
    if let Ok(text) = crate::hub_write::read_to_string(dir.join("presence.jsonl")) {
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
    rows.sort_by_key(|v| Reverse(seen(v)));
    let mut names = HashSet::new();
    rows.retain(|v| {
        match v
            .get("agent")
            .or_else(|| v.get("name"))
            .and_then(Value::as_str)
        {
            Some(n) => names.insert(n.to_string()),
            None => true,
        }
    });
    if let Some(within) = within {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let since = now.saturating_sub(within).as_millis();
        rows.retain(|v| u128::from(hub_scan::stamp_ms(&seen(v))) >= since);
        for row in &mut rows {
            let ttl = row.get("ttlMin").and_then(Value::as_u64).unwrap_or(15);
            let age = now
                .as_millis()
                .saturating_sub(u128::from(hub_scan::stamp_ms(&seen(row))));
            if age <= u128::from(ttl) * 60_000 {
                if let Value::Object(o) = row {
                    o.insert("fresh".into(), json!(true));
                }
            }
        }
    }
    rows.truncate(PEOPLE_MAX);
    rows.iter_mut().for_each(scrub);
    rows
}

#[cfg(test)]
mod scope_tests {
    use super::*;

    #[test]
    fn a_slug_that_is_not_a_file_name_is_no_project() {
        let room = |slug: &str| crate::hub::project_room_id(slug);
        for slug in ["../outside", "..", "a/b", "a\\b", ".git"] {
            assert!(matches!(scope_of(slug, true), Scope::Nothing), "{slug}");
            assert!(matches!(scope_of(&room(slug), false), Scope::Nothing), "{slug}");
        }
        assert!(matches!(scope_of("alpha.v2", true), Scope::Project(s) if s == "alpha.v2"));
    }
}
