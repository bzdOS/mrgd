// START_AI_HEADER
// MODULE: crates/hub-rooms/src/state.rs
// PURPOSE: The semantic state of a hub, as served to a client: tasks with
//          id/status, the journal, the role queues and the ✅/❌ decisions.
//          The input is the hub mirror's own text (task events, journal lines,
//          queue files) handed in by the caller; this module never touches the
//          filesystem, so the server is only the I/O wrapper and a client core
//          builds the very same model from the same files. Every list has a
//          deterministic order and every field a fixed place, so the same
//          mirror always serialises to the same JSON.
// DEPENDENCIES: serde, serde_json, crate::timestamps
// PUBLIC_API: HubState, HubStateInput, TaskState, JournalEntry, QueueEntry,
//             Decision, build_hub_state
// END_AI_HEADER

use serde::Serialize;
use serde_json::Value;

use crate::timestamps::journal_line_ts;

/// One task of the hub: its id and its last known status word.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct TaskState {
    pub id: String,
    pub status: String,
}

/// One journal line, reduced to its semantic fields.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct JournalEntry {
    pub ts: Option<u64>,
    pub project: String,
    pub agent: Option<String>,
    pub kind: String,
    pub task: Option<String>,
    pub text: String,
}

/// One queue block: the role (and node) the queue belongs to, the block header
/// and its body.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct QueueEntry {
    pub role: String,
    pub node: Option<String>,
    pub ts: String,
    pub from: String,
    pub body: String,
}

/// One decision line: a journal entry of kind decision/verdict that carries the
/// owner's ✅ or ❌.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Decision {
    pub task: Option<String>,
    pub project: Option<String>,
    pub decision: String,
}

/// The whole semantic state of the hub.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct HubState {
    pub tasks: Vec<TaskState>,
    pub journal: Vec<JournalEntry>,
    pub queue: Vec<QueueEntry>,
    pub decisions: Vec<Decision>,
}

impl HubState {
    // HubState::to_json:start
    //   purpose: The state as a JSON value; struct serialisation writes the
    //            fields in declaration order, so the shape is fixed.
    //   input:  none
    //   output: serde_json::Value
    //   sideEffects: none
    // HubState::to_json:end
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// The hub mirror as text, exactly as the I/O layer read it. Every field is a
/// plain list of raw lines/files: the caller owns the filesystem, this model
/// owns the meaning.
#[derive(Clone, Debug, Default)]
pub struct HubStateInput {
    /// Lines of every tasks.<node>.events.jsonl, in mirror order.
    pub task_events: Vec<String>,
    /// Lines of every journal.<node>.jsonl, in mirror order.
    pub journal_lines: Vec<String>,
    /// (file name, text) of every queue file under queues/.
    pub queue_files: Vec<(String, String)>,
}

// task_status:start
//   purpose: The status word one task event implies: add/create/open and
//            reopen open a task, close/done close it, any other event with a
//            "status" field carries that word; None leaves the old status.
//   input:  event name, parsed event
//   output: Option<&str>
//   sideEffects: none
// task_status:end
fn task_status<'a>(ev: &str, event: &'a Value) -> Option<&'a str> {
    match ev {
        "add" | "create" | "open" | "reopen" => Some("open"),
        "close" | "done" => Some("done"),
        _ => event.get("status").and_then(Value::as_str),
    }
}

// build_tasks:start
//   purpose: Replay the task event stream: the last status per id wins, and
//            the list is sorted by id so two mirrors of the same state agree.
//   input:  raw task event lines
//   output: tasks sorted by id
//   sideEffects: none
// build_tasks:end
fn build_tasks(lines: &[String]) -> Vec<TaskState> {
    let mut status: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    for line in lines {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(id) = event
            .get("id")
            .or_else(|| event.get("task"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let ev = event.get("ev").and_then(Value::as_str).unwrap_or("");
        if let Some(word) = task_status(ev, &event) {
            status.insert(id.to_string(), word.to_string());
        } else {
            status.entry(id.to_string()).or_insert_with(|| "open".to_string());
        }
    }
    status
        .into_iter()
        .map(|(id, status)| TaskState { id, status })
        .collect()
}

// parse_journal:start
//   purpose: Reduce journal lines to their semantic fields, dropping the ones
//            that are not a JSON object. Order is the mirror's own order.
//   input:  raw journal lines
//   output: journal entries (unsorted, with their source index kept by order)
//   sideEffects: none
// parse_journal:end
fn parse_journal(lines: &[String]) -> Vec<JournalEntry> {
    let mut out = Vec::new();
    for line in lines {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if !value.is_object() {
            continue;
        }
        let text = |key: &str| {
            value
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let opt = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_string);
        out.push(JournalEntry {
            ts: journal_line_ts(&value),
            project: text("project"),
            agent: opt("agent"),
            kind: text("kind"),
            task: opt("task"),
            text: text("text"),
        });
    }
    out
}

// parse_blocks:start
//   purpose: Split one queue file into blocks: a header line
//            "## YYYY-MM-DD HH:MM · from <sender>" opens a block, every line up
//            to the next header is its body. Text before the first header is
//            ignored (it belongs to a block already consumed).
//   input:  queue file text
//   output: (ts, from, body) in file order
//   sideEffects: none
// parse_blocks:end
fn parse_blocks(text: &str) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    let mut cur: Option<(String, String, Vec<&str>)> = None;
    for line in text.lines() {
        let header = line.strip_prefix("## ").and_then(|rest| {
            let (ts, from) = rest.split_once(" · from ")?;
            let b = ts.as_bytes();
            let shaped = b.len() == 16
                && b[4] == b'-'
                && b[7] == b'-'
                && b[10] == b' '
                && b[13] == b':'
                && b.iter()
                    .enumerate()
                    .all(|(i, c)| matches!(i, 4 | 7 | 10 | 13) || c.is_ascii_digit());
            shaped.then(|| (ts.to_string(), from.trim().to_string()))
        });
        if let Some((ts, from)) = header {
            if let Some((t, f, body)) = cur.take() {
                out.push((t, f, body.join("\n").trim().to_string()));
            }
            cur = Some((ts, from, Vec::new()));
        } else if let Some((_, _, body)) = cur.as_mut() {
            body.push(line);
        }
    }
    if let Some((t, f, body)) = cur {
        out.push((t, f, body.join("\n").trim().to_string()));
    }
    out
}

// build_queue:start
//   purpose: Every queue file becomes its blocks: the role is the first
//            dot-segment of the file stem and the node the rest (a legacy
//            <role>.queue.md has no node). Files are sorted by name first, so
//            the merged queue order does not depend on readdir order.
//   input:  (file name, text) pairs
//   output: queue entries
//   sideEffects: none
// build_queue:end
fn build_queue(files: &[(String, String)]) -> Vec<QueueEntry> {
    let mut files: Vec<&(String, String)> = files.iter().collect();
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = Vec::new();
    for (name, text) in files {
        let stem = name.strip_suffix(".queue.md").unwrap_or(name);
        let (role, node) = match stem.split_once('.') {
            Some((role, node)) if !node.is_empty() => (role.to_string(), Some(node.to_string())),
            _ => (stem.to_string(), None),
        };
        for (ts, from, body) in parse_blocks(text) {
            out.push(QueueEntry {
                role: role.clone(),
                node: node.clone(),
                ts,
                from,
                body,
            });
        }
    }
    out
}

// build_decisions:start
//   purpose: A decision is a journal line of kind decision or verdict that
//            carries the owner's mark: ✅ (accepted) or ❌ (rejected). The task
//            and project the line names are kept; the list is sorted by task,
//            project and source order.
//   input:  journal entries in mirror order
//   output: decisions
//   sideEffects: none
// build_decisions:end
fn build_decisions(journal: &[JournalEntry]) -> Vec<Decision> {
    let mut out: Vec<(String, String, usize, Decision)> = Vec::new();
    for (index, entry) in journal.iter().enumerate() {
        if !matches!(entry.kind.as_str(), "decision" | "verdict") {
            continue;
        }
        let decision = if entry.text.contains('✅') {
            "✅"
        } else if entry.text.contains('❌') {
            "❌"
        } else {
            continue;
        };
        out.push((
            entry.task.clone().unwrap_or_default(),
            entry.project.clone(),
            index,
            Decision {
                task: entry.task.clone(),
                project: (!entry.project.is_empty()).then(|| entry.project.clone()),
                decision: decision.to_string(),
            },
        ));
    }
    out.sort_by(|a, b| (&a.0, &a.1, a.2).cmp(&(&b.0, &b.1, b.2)));
    out.into_iter().map(|(_, _, _, d)| d).collect()
}

// build_hub_state:start
//   purpose: The one entry point: mirror text in, semantic state out. The
//            journal keeps the mirror's chronology (sorted by its source stamp,
//            undated lines last in mirror order); every other list has its own
//            fixed order.
//   input:  HubStateInput
//   output: HubState
//   sideEffects: none
// build_hub_state:end
pub fn build_hub_state(input: &HubStateInput) -> HubState {
    let mut journal = parse_journal(&input.journal_lines);
    journal.sort_by_key(|entry| entry.ts.unwrap_or(u64::MAX));
    HubState {
        tasks: build_tasks(&input.task_events),
        decisions: build_decisions(&journal),
        journal,
        queue: build_queue(&input.queue_files),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input() -> HubStateInput {
        HubStateInput {
            task_events: vec![
                r#"{"ev":"add","id":"t2","project":"alpha"}"#.to_string(),
                r#"{"ev":"add","id":"t1","project":"alpha"}"#.to_string(),
                r#"{"ev":"close","id":"t1","project":"alpha"}"#.to_string(),
                "not json".to_string(),
            ],
            journal_lines: vec![
                r#"{"ts":"2026-12-04 15:09","project":"alpha","agent":"dev","kind":"note","text":"later","task":"t1"}"#.to_string(),
                r#"{"ts":100,"project":"alpha","agent":"dev","kind":"note","text":"earlier"}"#.to_string(),
                r#"{"ts":101,"project":"alpha","agent":"head","kind":"decision","text":"✅ accepted","task":"t1"}"#.to_string(),
                r#"{"ts":102,"project":"alpha","agent":"head","kind":"verdict","text":"❌ rejected","task":"t2"}"#.to_string(),
                r#"{"ts":103,"project":"alpha","agent":"head","kind":"note","text":"✅ not a decision"}"#.to_string(),
            ],
            queue_files: vec![
                (
                    "dev.node.queue.md".to_string(),
                    "\n## 2026-12-04 15:09 · from head\nfirst\nline\n\n## 2026-12-04 15:10 · from dev\nsecond\n".to_string(),
                ),
                (
                    "owner.queue.md".to_string(),
                    "preamble\n## 2026-12-04 15:11 · from head\nthird\n".to_string(),
                ),
            ],
        }
    }

    // test:tasks_replay_to_last_status:start
    //   purpose: The last event per id wins and the list is sorted by id.
    //   input:  add t2, add t1, close t1
    //   output: t1 done, t2 open
    //   sideEffects: none
    // test:tasks_replay_to_last_status:end
    #[test]
    fn tasks_replay_to_last_status() {
        let state = build_hub_state(&input());
        assert_eq!(
            state.tasks,
            vec![
                TaskState { id: "t1".to_string(), status: "done".to_string() },
                TaskState { id: "t2".to_string(), status: "open".to_string() },
            ]
        );
    }

    // test:journal_is_chronological:start
    //   purpose: The hubd string stamp resolves and the journal is sorted by
    //            time, not by file order.
    //   input:  a string stamp (later) before an epoch stamp (earlier)
    //   output: epoch line first
    //   sideEffects: none
    // test:journal_is_chronological:end
    #[test]
    fn journal_is_chronological() {
        let state = build_hub_state(&input());
        assert_eq!(state.journal.len(), 5);
        assert_eq!(state.journal[0].text, "earlier");
        assert_eq!(state.journal[0].ts, Some(100));
        assert_eq!(state.journal.last().unwrap().ts, Some(1_796_396_940_000));
    }

    // test:queue_blocks_and_roles:start
    //   purpose: A per-node queue keeps role and node; a legacy queue has no
    //            node; blocks split on their headers.
    //   input:  dev.node.queue.md (2 blocks), owner.queue.md (1 block)
    //   output: 3 entries in file-name order
    //   sideEffects: none
    // test:queue_blocks_and_roles:end
    #[test]
    fn queue_blocks_and_roles() {
        let state = build_hub_state(&input());
        assert_eq!(state.queue.len(), 3);
        assert_eq!(state.queue[0].role, "dev");
        assert_eq!(state.queue[0].node.as_deref(), Some("node"));
        assert_eq!(state.queue[0].body, "first\nline");
        assert_eq!(state.queue[2].role, "owner");
        assert_eq!(state.queue[2].node, None);
        assert_eq!(state.queue[2].body, "third");
    }

    // test:decisions_only_marked:start
    //   purpose: Only decision/verdict lines carrying ✅ or ❌ become decisions.
    //   input:  decision ✅ t1, verdict ❌ t2, note ✅
    //   output: two decisions
    //   sideEffects: none
    // test:decisions_only_marked:end
    #[test]
    fn decisions_only_marked() {
        let state = build_hub_state(&input());
        assert_eq!(state.decisions.len(), 2);
        assert_eq!(state.decisions[0].task.as_deref(), Some("t1"));
        assert_eq!(state.decisions[0].decision, "✅");
        assert_eq!(state.decisions[1].task.as_deref(), Some("t2"));
        assert_eq!(state.decisions[1].decision, "❌");
    }

    // test:json_is_deterministic:start
    //   purpose: The same input serialises identically, the top-level shape is
    //            fixed, and an empty mirror is four empty lists.
    //   input:  the fixture twice; the default input
    //   output: equal strings; keys tasks/journal/queue/decisions
    //   sideEffects: none
    // test:json_is_deterministic:end
    #[test]
    fn json_is_deterministic() {
        let a = build_hub_state(&input()).to_json();
        let b = build_hub_state(&input()).to_json();
        assert_eq!(
            serde_json::to_string(&a).unwrap(),
            serde_json::to_string(&b).unwrap()
        );
        let mut keys: Vec<&String> = a.as_object().unwrap().keys().collect();
        keys.sort();
        assert_eq!(keys, ["decisions", "journal", "queue", "tasks"]);
        assert_eq!(
            build_hub_state(&HubStateInput::default()).to_json(),
            serde_json::json!({"tasks": [], "journal": [], "queue": [], "decisions": []})
        );
    }
}
