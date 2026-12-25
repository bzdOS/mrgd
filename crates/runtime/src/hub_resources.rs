// START_AI_HEADER
// MODULE: crates/runtime/src/hub_resources.rs
// PURPOSE: The hub's resource cards as a graph for a plugin: names, kinds and
//          the links between them, read from the frontmatter of
//          resources/<slug>.md and nothing else of a card.
// INTENT: A plugin can draw what runs where without ever holding an address,
//          a token or a line of a card's text.
// DEPENDENCIES: crate::hub (redact_secrets), crate::hub_view, serde_json
// PUBLIC_API (crate): graph
// END_AI_HEADER

use crate::hub::redact_secrets;
use crate::hub_view::{Members, Scope};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::Read;
use std::path::Path;

const MAX_ITEMS: usize = 100;
const MAX_EDGES: usize = 200;
/// Bytes of a name, a kind or a link's field name that leave this module.
const NAME_MAX_BYTES: usize = 64;
/// A larger file is not a resource card.
const CARD_MAX_BYTES: u64 = 1024 * 1024;
const PLAIN_KIND: &str = "resource";

struct Card {
    kind: String,
    /// (field name, target)
    links: Vec<(String, String)>,
}

// CONTRACT: The first line of `text`, without secrets, at most NAME_MAX_BYTES.
fn name(text: &str) -> String {
    let line = redact_secrets(text.lines().next().unwrap_or("").trim());
    let mut end = line.len().min(NAME_MAX_BYTES);
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    line[..end].to_string()
}

// CONTRACT: The targets of every [[slug]] or [[slug|label]] in a value.
fn targets(value: &str) -> impl Iterator<Item = String> + '_ {
    value
        .split("[[")
        .skip(1)
        .filter_map(|rest| rest.split_once("]]"))
        .map(|(inside, _)| name(inside.split('|').next().unwrap_or("")))
        .filter(|target| !target.is_empty())
}

// card:start
//   purpose: One card from its text. Only the leading frontmatter block is read;
//            a field's value may continue on indented or "- " lines.
//   input:  the file's text
//   output: the card (no frontmatter: a plain resource), or None for a block
//           that never closes
//   sideEffects: none
// card:end
fn card(text: &str) -> Option<Card> {
    let mut card = Card {
        kind: PLAIN_KIND.to_string(),
        links: Vec::new(),
    };
    let mut lines = text.lines();
    if lines.next().map(str::trim) != Some("---") {
        return Some(card);
    }
    let mut field = String::new();
    for line in lines {
        let trimmed = line.trim();
        if trimmed == "---" {
            return Some(card);
        }
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let continued = line.starts_with([' ', '\t']) || trimmed.starts_with("- ");
        let value = match trimmed.split_once(':') {
            Some((key, value)) if !continued => {
                field = name(key);
                value.trim()
            }
            _ if continued => trimmed,
            _ => {
                field.clear();
                continue;
            }
        };
        if field.is_empty() {
            continue;
        }
        if field == "type" && !value.contains("[[") {
            let kind = name(value.trim_matches(['"', '\'']));
            if !kind.is_empty() {
                card.kind = kind;
            }
            continue;
        }
        card.links
            .extend(targets(value).map(|target| (field.clone(), target)));
    }
    None
}

// CONTRACT: Every readable card of resources/, by slug. Links, directories,
// oversized and non-UTF-8 files are left out.
fn cards(dir: &Path) -> BTreeMap<String, Card> {
    let Ok(entries) = crate::hub_write::read_dir(dir.join("resources")) else {
        return BTreeMap::new();
    };
    entries
        .flatten()
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_file()))
        .filter_map(|entry| {
            let path = entry.path();
            if path.extension()? != "md" {
                return None;
            }
            let slug = name(path.file_stem()?.to_str()?);
            let mut text = String::new();
            let file = crate::hub_write::open(&path).ok()?;
            file.take(CARD_MAX_BYTES + 1).read_to_string(&mut text).ok()?;
            if slug.is_empty() || text.len() as u64 > CARD_MAX_BYTES {
                return None;
            }
            Some((slug, card(&text)?))
        })
        .collect()
}

// CONTRACT: The names connected to the project, through any number of links in
// either direction, under every alias of the project.
fn connected<'a>(
    members: &Members,
    nodes: &BTreeSet<&'a str>,
    edges: &[(&'a str, &'a str, &'a str)],
) -> HashSet<&'a str> {
    let mut reached: HashSet<&str> = nodes
        .iter()
        .copied()
        .filter(|node| members.has(Some(node)))
        .collect();
    let mut next: Vec<&str> = reached.iter().copied().collect();
    let mut near: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for &(from, _, to) in edges {
        near.entry(from).or_default().push(to);
        near.entry(to).or_default().push(from);
    }
    while let Some(at) = next.pop() {
        for &other in near.get(at).into_iter().flatten() {
            if reached.insert(other) {
                next.push(other);
            }
        }
    }
    reached
}

// graph:start
//   purpose: hub_resources(room|slug): { total, items = {{slug, type}...},
//            edges = {{from, rel, to}...} }. Items by name, at most 100; edges
//            only between listed items, at most 200; total counts before the
//            cut. A link's target with no card of its own is listed too, as
//            "project" when the hub has that project, else "resource".
//   access: any loaded plugin may read this; the rights of its manifest do not
//           restrict reading (the same holds for the task functions).
//   input:  hub directory, scope (the whole hub or one project)
//   output: the table as JSON; empty without resources/
//   sideEffects: reads resources/*.md and project-aliases.json
// graph:end
pub(crate) fn graph(dir: &Path, scope: &Scope) -> Value {
    let cards = match scope {
        Scope::Nothing => BTreeMap::new(),
        _ => cards(dir),
    };
    let mut nodes: BTreeSet<&str> = cards.keys().map(String::as_str).collect();
    let mut edges: Vec<(&str, &str, &str)> = Vec::new();
    for (from, card) in &cards {
        for (rel, to) in &card.links {
            nodes.insert(to);
            edges.push((from, rel, to));
        }
    }
    edges.sort_unstable();
    edges.dedup();
    if let Scope::Project(_) = scope {
        let reached = connected(&Members::of(dir, scope), &nodes, &edges);
        nodes.retain(|node| reached.contains(node));
        edges.retain(|(from, _, _)| reached.contains(from));
    }
    let total = nodes.len();
    let listed: BTreeSet<&str> = nodes.into_iter().take(MAX_ITEMS).collect();
    let items: Vec<Value> = listed
        .iter()
        .map(|&slug| {
            let kind = match cards.get(slug) {
                Some(card) => card.kind.as_str(),
                None if is_project(dir, slug) => "project",
                None => PLAIN_KIND,
            };
            json!({"slug": slug, "type": kind})
        })
        .collect();
    let edges: Vec<Value> = edges
        .into_iter()
        .filter(|(from, _, to)| listed.contains(from) && listed.contains(to))
        .take(MAX_EDGES)
        .map(|(from, rel, to)| json!({"from": from, "rel": rel, "to": to}))
        .collect();
    json!({"total": total, "items": items, "edges": edges})
}

// CONTRACT: A plain name that has a project card; a path is never followed.
fn is_project(dir: &Path, slug: &str) -> bool {
    !slug.contains(['/', '\\']) && dir.join("projects").join(format!("{slug}.md")).is_file()
}
