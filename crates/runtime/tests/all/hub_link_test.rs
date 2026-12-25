// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_link_test.rs
// PURPOSE: A symbolic link in the hub's repository never leads a device outside
//          the hub: it is not checked out as a link, and one already on disk is
//          neither read nor written through.
// DEPENDENCIES: runtime::embed, serde_json; git
// END_AI_HEADER
#![cfg(all(unix, feature = "scripting", feature = "hub-git"))]

use crate::fixture;

use runtime::embed::HubNode;
use serde_json::{json, Value};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::Command;

const NODE: &str = "bc-aaaaaaaa";
const SECRET: &str = "not-part-of-the-hub";

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "server")
        .env("GIT_AUTHOR_EMAIL", "server@example.invalid")
        .env("GIT_COMMITTER_NAME", "server")
        .env("GIT_COMMITTER_EMAIL", "server@example.invalid")
        .output()
        .expect("git");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

// The files beside the hub that a link would reach, and what they held.
struct Outside {
    root: test_dir::TestDir,
}

impl Drop for Outside {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl Outside {
    fn new(name: &str) -> Outside {
        let root = test_dir::TestDir::new(format!("mrgd_link_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("outside/dir")).expect("dirs");
        std::fs::write(root.join("outside/rc"), "# shell\n").expect("rc");
        let person = json!({"agent": SECRET, "last_seen": "2030-01-01T00:00:00Z"}).to_string();
        std::fs::write(root.join("outside/dir/person.json"), person).expect("json");
        Outside { root }
    }

    // Every kind of hub file as a link to the outside, `up` leading from the hub
    // to the directory above it.
    fn links(&self, hub: &Path) {
        std::fs::create_dir_all(hub.join("projects")).expect("projects");
        std::fs::create_dir_all(hub.join("resources")).expect("resources");
        let at = |to: &str| PathBuf::from("..").join("outside").join(to);
        let deep = |to: &str| PathBuf::from("../..").join("outside").join(to);
        symlink(at("rc"), hub.join(format!("journal.{NODE}.jsonl"))).expect("journal");
        symlink(at("rc"), hub.join(format!("tasks.{NODE}.events.jsonl"))).expect("tasks");
        symlink(at("dir/person.json"), hub.join("presence.other.json")).expect("presence file");
        symlink(at("dir"), hub.join("presence")).expect("presence dir");
        symlink(deep("rc"), hub.join("projects/linked.md")).expect("project");
        symlink(deep("rc"), hub.join("resources/linked.md")).expect("resource");
    }

    // Writes through every action, reads through every one; nothing outside may
    // change or come back.
    fn check(&self, hub: &HubNode) {
        let report = json!({"project": "alpha", "text": "a line of the hub"}).to_string();
        let task = json!({"project": "alpha", "title": "a line of the hub"}).to_string();
        let here = json!({"agent": "person", "status": "here"}).to_string();
        for (tool, args) in [("report", report), ("task_add", task), ("presence", here)] {
            // Refused or written beside the link, never through it.
            let _ = hub.call(tool, &args);
        }
        let mut seen = hub.view("!hubd-hub:hubd").expect("view");
        for tool in ["presence", "whatsnew", "task_list"] {
            seen += &hub.call(tool, "{}").unwrap_or_default();
        }
        assert!(!seen.contains(SECRET), "read through a link: {seen}");
        let read = |to: &str| std::fs::read_to_string(self.root.join("outside").join(to));
        assert_eq!(read("rc").expect("rc"), "# shell\n", "written through a link");
        let person: Value = serde_json::from_str(&read("dir/person.json").expect("json")).unwrap();
        assert_eq!(person["agent"], SECRET, "replaced through a link");
        let dir = self.root.join("outside/dir");
        assert_eq!(std::fs::read_dir(dir).expect("dir").count(), 1);
    }
}

fn links_in(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).expect("dir").flatten() {
        let kind = entry.file_type().expect("type");
        if kind.is_symlink() {
            found.push(entry.path());
        } else if kind.is_dir() && entry.file_name() != ".git" {
            found.extend(links_in(&entry.path()));
        }
    }
    found
}

// A repository with one project, and the work tree a stranger pushes from.
fn repository(root: &Path) -> PathBuf {
    let work = root.join("work");
    std::fs::create_dir_all(work.join("projects")).expect("dirs");
    git(root, &["init", "-q", "--bare", "-b", "main", "repo.git"]);
    git(&work, &["init", "-q", "-b", "main"]);
    git(&work, &["remote", "add", "origin", "../repo.git"]);
    std::fs::write(work.join("projects/alpha.md"), "# Alpha\n").expect("card");
    push(&work);
    work
}

fn push(work: &Path) {
    git(work, &["add", "-A"]);
    git(work, &["commit", "-qm", "change"]);
    git(work, &["push", "-q", "origin", "HEAD:main"]);
}

fn joined(root: &Path) -> (HubNode, PathBuf) {
    let dir = root.join("device");
    let hub = HubNode::open(&dir, "phone", fixture::package()).expect("open");
    let record = json!({"url": root.join("repo.git"), "node": NODE});
    hub.join(&record.to_string()).expect("join");
    (hub, dir)
}

#[test]
fn links_in_the_repository_are_not_checked_out_by_a_join() {
    let outside = Outside::new("join");
    let work = repository(&outside.root);
    outside.links(&work);
    push(&work);
    let (hub, dir) = joined(&outside.root);
    assert_eq!(links_in(&dir), Vec::<PathBuf>::new());
    outside.check(&hub);
}

#[test]
fn links_in_the_repository_are_not_checked_out_by_a_sync() {
    let outside = Outside::new("sync");
    let work = repository(&outside.root);
    let (hub, dir) = joined(&outside.root);
    outside.links(&work);
    push(&work);
    hub.sync().expect("sync");
    assert_eq!(links_in(&dir), Vec::<PathBuf>::new());
    outside.check(&hub);
}

// What an earlier version checked out stays on disk as a link.
#[test]
fn a_link_already_on_disk_is_not_followed() {
    let outside = Outside::new("disk");
    let dir = outside.root.join("device");
    let hub = HubNode::open(&dir, NODE, fixture::package()).expect("open");
    outside.links(&dir);
    outside.check(&hub);
}

fn tip(repo: &Path) -> String {
    let out = Command::new("git")
        .current_dir(repo)
        .args(["rev-parse", "main"])
        .output()
        .expect("git");
    String::from_utf8_lossy(&out.stdout).into_owned()
}

// A link changed, turned into a file and removed: the device follows each time.
#[test]
fn a_hub_that_had_a_link_keeps_syncing() {
    let outside = Outside::new("change");
    let work = repository(&outside.root);
    let (hub, dir) = joined(&outside.root);
    let path = work.join("projects/x.md");
    let there = dir.join("projects/x.md");
    let step = |name: &str, make: &dyn Fn()| {
        let _ = std::fs::remove_file(&path);
        make();
        push(&work);
        let said = hub.sync().map_err(|e| e.to_string());
        let read = std::fs::read_to_string(&there).ok();
        assert!(said.is_ok(), "{name}: {:?}", said.err());
        assert_eq!(read, std::fs::read_link(&path).map_or_else(
            |_| std::fs::read_to_string(&path).ok(),
            |to| Some(to.display().to_string()),
        ), "{name}");
        assert_eq!(links_in(&dir), Vec::<PathBuf>::new(), "{name}");
        // Nothing of the device's own was committed on the way.
        assert_eq!(tip(&work), tip(&outside.root.join("repo.git")), "{name}");
    };
    step("link", &|| symlink("one", &path).unwrap());
    step("link changed", &|| symlink("two", &path).unwrap());
    step("file", &|| std::fs::write(&path, "# X\n").unwrap());
    step("link again", &|| symlink("three", &path).unwrap());
    step("link once more", &|| symlink("four", &path).unwrap());
    step("removed", &|| {});
    step("link at the end", &|| symlink("five", &path).unwrap());
    step("directory", &|| {
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("y.md"), "# Y\n").unwrap();
    });
}
