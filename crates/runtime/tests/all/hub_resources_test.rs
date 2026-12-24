// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_resources_test.rs
// PURPOSE: What hub_resources gives a plugin from resources/*.md: names, kinds
//          and links, and nothing else of a card.
// DEPENDENCIES: runtime::scripting, serde_json
// END_AI_HEADER
#![cfg(feature = "scripting")]

use runtime::scripting::Scripting;
use serde_json::{json, Value};
use std::path::PathBuf;

struct Hub(test_dir::TestDir);

impl Drop for Hub {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Hub {
    fn new(tag: &str) -> Hub {
        let dir =
            test_dir::TestDir::new(format!("mrgd_resources_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("hub/projects")).unwrap();
        std::fs::create_dir_all(dir.join("plugin")).unwrap();
        std::fs::write(
            dir.join("plugin/view.lua"),
            "function hub_widget_view(arg) return hub_resources(arg) end\n",
        )
        .unwrap();
        Hub(dir)
    }

    fn put(&self, file: &str, bytes: &[u8]) {
        let path = self.0.join("hub").join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }

    fn card(&self, slug: &str, front: &str) {
        self.put(
            &format!("resources/{slug}.md"),
            format!("---\n{front}\n---\n# {slug}\n").as_bytes(),
        );
    }

    // CONTRACT: What a script gets for hub_resources(arg).
    fn resources(&self, arg: &str) -> Value {
        let scripting = Scripting::default();
        scripting
            .load_dir(self.0.join("plugin").to_str().unwrap())
            .unwrap();
        scripting.set_hub_dir(&self.0.join("hub"));
        let (bytes, _) = scripting
            .hub_view_package(arg, "1.0.0", "none")
            .unwrap()
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
}

// CONTRACT: A list of the answer; an empty Lua table may read back as {}.
fn list<'a>(answer: &'a Value, key: &str) -> &'a [Value] {
    answer[key].as_array().map_or(&[], Vec::as_slice)
}

#[test]
fn only_names_kinds_and_links_leave_a_card() {
    let hub = Hub::new("private");
    hub.put(
        "resources/relay.md",
        b"---\nkind: resource\ntype: service\naddress: 10.0.0.5\ntoken: hunter2\nos: SomeOS\n\
          runs_on: [[edge-1]]\npart_of: [[atlas|The Atlas]]\n---\n\
          ## Digest\nprivate digest text [[hidden-in-body]]\n",
    );
    hub.put("projects/atlas.md", b"# Atlas\n");
    let answer = hub.resources("");
    assert_eq!(
        answer,
        json!({
            "total": 3,
            "items": [
                {"slug": "atlas", "type": "project"},
                {"slug": "edge-1", "type": "resource"},
                {"slug": "relay", "type": "service"},
            ],
            "edges": [
                {"from": "relay", "rel": "part_of", "to": "atlas"},
                {"from": "relay", "rel": "runs_on", "to": "edge-1"},
            ],
        })
    );
    let text = answer.to_string();
    for private in ["10.0.0.5", "hunter2", "SomeOS", "digest", "hidden", "The Atlas"] {
        assert!(!text.contains(private), "{private} left the card: {text}");
    }
}

#[test]
fn a_project_takes_what_is_linked_to_it_directly_or_through_cards() {
    let hub = Hub::new("scope");
    hub.put("projects/atlas.md", b"# Atlas\n");
    hub.put("project-aliases.json", br#"{"old-atlas":"atlas"}"#);
    hub.card("relay", "part_of: [[old-atlas]]\nruns_on:\n  - [[edge-1]]");
    hub.card("edge-1", "type: host\nin: [[rack]]");
    hub.card("stranger", "runs_on: [[elsewhere]]");
    for arg in ["atlas", "!hub-atlas:hubd"] {
        let answer = hub.resources(arg);
        let slugs: Vec<&str> = list(&answer, "items")
            .iter()
            .map(|item| item["slug"].as_str().unwrap())
            .collect();
        assert_eq!(slugs, ["edge-1", "old-atlas", "rack", "relay"], "{arg}");
        assert_eq!(answer["total"], 4);
        assert_eq!(list(&answer, "edges").len(), 3);
    }
    assert_eq!(hub.resources("!hubd-hub:hubd")["total"], 6);
    assert_eq!(hub.resources("nobody")["total"], 0);
}

#[test]
fn a_broken_card_is_skipped_and_a_hub_without_cards_is_empty() {
    let hub = Hub::new("broken");
    let empty = hub.resources("");
    assert_eq!(empty["total"], 0);
    assert!(list(&empty, "items").is_empty() && list(&empty, "edges").is_empty());
    hub.card("good", "type: host");
    hub.put("resources/unclosed.md", b"---\ntype: host\nruns_on: [[good]]\n");
    hub.put("resources/binary.md", &[0xff, 0xfe, 0x00]);
    std::fs::create_dir_all(hub.0.join("hub/resources/folder.md")).unwrap();
    assert_eq!(
        hub.resources("")["items"],
        json!([{"slug": "good", "type": "host"}])
    );
}

#[test]
fn the_lists_are_bounded_and_total_counts_everything() {
    let hub = Hub::new("bounds");
    let far: String = (0..30).map(|n| format!("[[t{n:02}]] ")).collect();
    for n in 0..130 {
        hub.card(&format!("c{n:03}"), &format!("type: {}", "k".repeat(200)));
    }
    for n in 0..10 {
        hub.card(&format!("a{n}"), &format!("uses: {far}"));
    }
    let answer = hub.resources("");
    assert_eq!(answer["total"], 170);
    let items = list(&answer, "items");
    assert_eq!(items.len(), 100);
    assert_eq!(items[10]["type"].as_str().unwrap().len(), 64);
    // The targets sort after the hundred listed names: no edge leads to them.
    assert!(list(&answer, "edges").is_empty());
    let near: String = (0..30).map(|n| format!("[[c{n:03}]] ")).collect();
    for n in 0..10 {
        hub.card(&format!("a{n}"), &format!("uses: {near}"));
    }
    assert_eq!(list(&hub.resources(""), "edges").len(), 200);
}
