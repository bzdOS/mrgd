// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_fold_random_test.rs
// PURPOSE: A random run of task edits against the fold of the task logs. The
//          state of a node that follows the logs as they grow (it reads only
//          what was appended) must equal a plain replay of the edits, and equal
//          what a node reading the same logs for the first time sees. The run
//          includes what happens to a log besides growing: a line written in
//          two parts, a line repeated by a merge, a return to an older version.
//   DEPENDENCIES: runtime::embed::HubNode, serde_json
// END_AI_HEADER

#![cfg(feature = "scripting")]

#[path = "fixtures/hub_plugin/package.rs"]
mod fixture;

use runtime::embed::HubNode;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

const NODES: [&str; 3] = ["a", "b", "c"];
const PROJECTS: [&str; 2] = ["alpha", "beta"];
const HUBS: u64 = 12;
const STEPS: u64 = 90;
// Below the card caps of a view, so every task of the model has its card.
const TASKS_MAX: usize = 18;

// CONTRACT: A small repeatable generator (xorshift): a failure names its hub.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }

    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len() as u64) as usize]
    }
}

// CONTRACT: The replay: every task by id with the fields its edits left.
type Model = BTreeMap<String, Map<String, Value>>;

// CONTRACT: Random values of some of a task's fields.
fn fields(rng: &mut Rng) -> Map<String, Value> {
    let long = "x".repeat(300);
    let choices = [
        ("title", vec![json!("t1"), json!("two\nlines"), json!(long)]),
        ("text", vec![json!("body"), json!("другое")]),
        ("project", PROJECTS.iter().map(|p| json!(p)).collect()),
        ("status", vec![json!("open"), json!("done"), json!("in_progress"), json!("blocked")]),
        ("assignee", vec![json!("w"), json!("v"), json!("")]),
        ("importance", vec![json!("high"), json!("low")]),
        ("depends_on", vec![json!(["a-1"]), json!(["b-1", "c-2"]), json!([])]),
    ];
    let mut out = Map::new();
    for (key, values) in choices {
        if rng.below(3) == 0 {
            out.insert(key.into(), rng.pick(&values).clone());
        }
    }
    out
}

// CONTRACT: The card a view must show for one task of the model.
fn card(id: &str, t: &Map<String, Value>) -> Value {
    let text = |key: &str| t.get(key).and_then(Value::as_str).filter(|s| !s.is_empty());
    let line = |key: &str| text(key).and_then(|s| s.lines().next());
    let title: String = line("title").or_else(|| line("text")).unwrap_or(id).chars().take(160).collect();
    let status = text("status").unwrap_or("open");
    let mut out = json!({ "id": id, "title": title, "status": status, "closed": status == "done" });
    if let Some(p) = text("importance") {
        out["priority"] = json!(p);
    }
    if let Some(a) = text("assignee") {
        out["assignee"] = json!(a);
    }
    let deps: Vec<&str> = t.get("depends_on").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str).collect();
    if !deps.is_empty() {
        out["dep"] = json!(deps.join(", "));
        out["depends_on"] = json!(deps);
    }
    out
}

// CONTRACT: The cards of both projects as the node gives them, by task id.
fn view(node: &HubNode) -> Vec<BTreeMap<String, Value>> {
    PROJECTS
        .iter()
        .map(|slug| {
            let args = json!({ "project": slug }).to_string();
            let list: Value = serde_json::from_str(&node.call("task_list", &args).expect("list")).expect("json");
            let cards: BTreeMap<String, Value> = list["items"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|c| (c["id"].as_str().expect("id").to_string(), c.clone()))
                .collect();
            assert_eq!(list["total"].as_u64(), Some(cards.len() as u64), "every task has its card");
            cards
        })
        .collect()
}

// CONTRACT: The view must be the model's; the time of a card is not modelled.
fn assert_model(node: &HubNode, model: &Model, at: &str) {
    let mut seen = view(node);
    for cards in &mut seen {
        for c in cards.values_mut() {
            c.as_object_mut().expect("card").remove("updated");
        }
    }
    let want: Vec<BTreeMap<String, Value>> = PROJECTS
        .iter()
        .map(|slug| {
            model
                .iter()
                .filter(|(_, t)| t.get("project").and_then(Value::as_str) == Some(*slug))
                .map(|(id, t)| (id.clone(), card(id, t)))
                .collect()
        })
        .collect();
    assert_eq!(seen, want, "{at}");
}

fn log_of(dir: &Path, node: &str) -> PathBuf {
    dir.join(format!("tasks.{node}.events.jsonl"))
}

fn append(path: &Path, bytes: &[u8]) {
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path).expect("open log");
    f.write_all(bytes).expect("append");
}

// CONTRACT: A hub with its two project cards under a fresh directory.
fn hub(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir.join("projects")).expect("mkdir");
    for p in PROJECTS {
        std::fs::write(dir.join(format!("projects/{p}.md")), format!("# {p}\n")).expect("card");
    }
}

// test:fold_follows_random_edits:start
//   purpose: See the module header; every step is checked.
//   input:  HUBS seeded runs of STEPS events each
//   output: assertions against the replay and against a first reading
//   sideEffects: temp directories, removed at the end
// test:fold_follows_random_edits:end
#[test]
fn fold_follows_random_edits() {
    let root = std::env::temp_dir().join(format!("mhs_fold_random_{}", std::process::id()));
    for seed in 1..=HUBS {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let dir = root.join(format!("live{seed}"));
        hub(&dir);
        let node = HubNode::open(&dir, "reader", fixture::package()).expect("open");
        let mut model = Model::new();
        let mut lines: Vec<Vec<String>> = vec![Vec::new(); NODES.len()];
        let mut made = [0u32; NODES.len()];
        // The logs and the model as they were at an earlier step.
        let mut saved: Option<(Vec<Vec<String>>, Model)> = None;
        for step in 0..STEPS {
            let at = format!("hub {seed} step {step}");
            let n = rng.below(NODES.len() as u64) as usize;
            let ts = format!("2026-12-{:02} 10:{:02}", 1 + step / 60, step % 60);
            let live: Vec<String> = model.keys().cloned().collect();
            let kind = if live.is_empty() { 0 } else { rng.below(8) };
            let before = model.clone();
            let line = if kind < 2 && live.len() < TASKS_MAX {
                made[n] += 1;
                let id = format!("{}-{}", NODES[n], made[n]);
                let mut t = fields(&mut rng);
                t.entry("project").or_insert_with(|| json!(rng.pick(&PROJECTS)));
                t.entry("status").or_insert_with(|| json!("open"));
                let mut written = t.clone();
                written.insert("id".into(), json!(id));
                model.insert(id.clone(), t);
                json!({ "ts": ts, "id": id, "ev": "add", "t": written })
            } else if live.is_empty() {
                continue;
            } else {
                let id = rng.pick(&live).clone();
                match kind {
                    6 => {
                        model.remove(&id);
                        json!({ "ts": ts, "id": id, "ev": "del" })
                    }
                    7 => json!({ "ts": ts, "id": id, "ev": "review", "r": { "kind": "verdict" } }),
                    _ => {
                        let patch = fields(&mut rng);
                        model.get_mut(&id).expect("live").extend(patch.clone());
                        json!({ "ts": ts, "id": id, "ev": "set", "patch": patch })
                    }
                }
            };
            let line = format!("{line}\n");
            let path = log_of(&dir, NODES[n]);
            if rng.below(8) == 0 {
                // The first part of a line is not a line yet.
                let cut = 1 + rng.below(line.len() as u64 - 1) as usize;
                append(&path, &line.as_bytes()[..cut]);
                assert_model(&node, &before, &format!("{at}, line half written"));
                append(&path, &line.as_bytes()[cut..]);
            } else {
                append(&path, line.as_bytes());
            }
            lines[n].push(line);
            if rng.below(12) == 0 {
                let again = rng.pick(&lines[n]).clone();
                append(&path, again.as_bytes());
                lines[n].push(again);
            }
            assert_model(&node, &model, &at);
            if rng.below(15) == 0 {
                match saved.take() {
                    None => saved = Some((lines.clone(), model.clone())),
                    Some((old_lines, old_model)) => {
                        (lines, model) = (old_lines, old_model);
                        for (node_name, of_node) in NODES.iter().zip(&lines) {
                            std::fs::write(log_of(&dir, node_name), of_node.concat()).expect("return");
                        }
                        assert_model(&node, &model, &format!("{at}, returned to an older version"));
                    }
                }
            }
        }
        // A first reading of the same logs, under a path nothing is kept for.
        let copy = root.join(format!("fresh{seed}"));
        hub(&copy);
        for name in NODES {
            if let Ok(bytes) = std::fs::read(log_of(&dir, name)) {
                std::fs::write(log_of(&copy, name), bytes).expect("copy");
            }
        }
        let fresh = HubNode::open(&copy, "reader", fixture::package()).expect("open");
        assert_eq!(view(&node), view(&fresh), "hub {seed}: followed and first reading differ");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&copy);
    }
    let _ = std::fs::remove_dir_all(&root);
}
