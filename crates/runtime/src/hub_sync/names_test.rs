// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/names_test.rs
// PURPOSE: A repository whose tree names a file outside the hub, or the git
//          directory, is refused before anything is written or removed, on
//          every path that touches the worktree.
// INTENT: The trees are written object by object: git itself would not make them.
// DEPENDENCIES: git2, test_dir
// PUBLIC_API: (tests)
// END_AI_HEADER

use std::path::{Path, PathBuf};

use git2::{ObjectType, Oid, Repository, Signature};

use super::{join, recover, unpack};
use crate::{git_sync, hub_write};

const KEPT: &str = "kept outside the hub\n";

// A tree of (mode, name, object), as it arrives from whoever made it.
fn tree(repo: &Repository, entries: &[(&str, &str, Oid)]) -> Oid {
    let mut data = Vec::new();
    for (mode, name, id) in entries {
        data.extend_from_slice(format!("{mode} {name}\0").as_bytes());
        data.extend_from_slice(id.as_bytes());
    }
    repo.odb().unwrap().write(ObjectType::Tree, &data).unwrap()
}

fn commit(repo: &Repository, tree: Oid, parent: Option<Oid>) -> Oid {
    let who = Signature::now("t", "t@t").unwrap();
    let tree = repo.find_tree(tree).unwrap();
    let parent = parent.map(|id| repo.find_commit(id).unwrap());
    let parents: Vec<_> = parent.iter().collect();
    repo.commit(None, &who, &who, "t", &tree, &parents).unwrap()
}

// A commit that names a file beside the hub. Its content begins with what that
// file holds, so it looks like one a checkout left cut.
fn outward(repo: &Repository, parent: Option<Oid>) -> Oid {
    let blob = repo.blob(format!("{KEPT}and more\n").as_bytes()).unwrap();
    let card = repo.blob(b"# Alpha\n").unwrap();
    let root = tree(repo, &[("100644", "../victim", blob), ("100644", "card.md", card)]);
    commit(repo, root, parent)
}

struct Hub {
    base: test_dir::TestDir,
    dir: PathBuf,
}

impl Hub {
    fn new(name: &str) -> Hub {
        let base = test_dir::TestDir::new(format!("hub-names-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let dir = base.join("hub");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(base.join("victim"), KEPT).unwrap();
        let mut options = git2::RepositoryInitOptions::new();
        options.initial_head("main");
        Repository::init_opts(&dir, &options).unwrap();
        hub_write::hold(&dir);
        Hub { base, dir }
    }

    fn repo(&self) -> Repository {
        Repository::open(&self.dir).unwrap()
    }

    // With a first commit checked out.
    fn started(name: &str) -> (Hub, Oid) {
        let hub = Hub::new(name);
        let repo = hub.repo();
        let card = repo.blob(b"# Alpha\n").unwrap();
        let first = commit(&repo, tree(&repo, &[("100644", "card.md", card)]), None);
        unpack::checkout_first(&repo, "main", first, &|_, _| ()).unwrap();
        (hub, first)
    }

    fn untouched(&self) {
        let victim = std::fs::read_to_string(self.base.join("victim"));
        assert_eq!(victim.ok().as_deref(), Some(KEPT), "the file beside the hub");
    }
}

#[test]
fn only_ordinary_names_make_a_path() {
    for name in [
        "", ".", "..", ".. ", "...", "a/b", "a\\b", "C:", "c:x", ".git", ".GIT", ".git.", ".git ",
        ".git::$INDEX_ALLOCATION", "git~1", "GIT~1", ".g\u{200c}it", "\u{feff}.git", "a\0b",
    ] {
        assert!(!hub_write::safe_name(name), "{name:?}");
    }
    let long = "a".repeat(250);
    for name in [
        "card.md", ".gitignore", ".gitattributes", "git", "план работ.md", "a.b..c", "v1.", "role:y:z9",
        "journal.bc-aaaaaaaa.jsonl", "-", "~", &long,
    ] {
        assert!(hub_write::safe_name(name), "{name:?}");
    }
    assert!(hub_write::join_tree(Path::new("/hub"), "/etc/x").is_err());
    assert_eq!(
        hub_write::join_tree(Path::new("/hub"), "projects/a.md").unwrap(),
        Path::new("/hub/projects/a.md")
    );
}

#[test]
fn a_tree_is_refused_whole() {
    let hub = Hub::new("check");
    let repo = hub.repo();
    let blob = repo.blob(b"x").unwrap();
    let inside = tree(&repo, &[("100644", "victim", blob)]);
    for name in ["..", ".GIT", "git~1"] {
        let deep = tree(&repo, &[("40000", name, inside)]);
        let root = tree(&repo, &[("40000", "projects", deep)]);
        let why = git_sync::check_names(&repo, commit(&repo, root, None)).expect_err(name);
        assert!(why.contains("unsafe file name") && why.contains(name), "{why}");
    }
    git_sync::check_names(&repo, commit(&repo, inside, None)).expect("ordinary names");
}

#[test]
fn a_resumed_first_load_removes_nothing_outside() {
    let hub = Hub::new("load");
    let bad = outward(&hub.repo(), None);
    std::fs::create_dir_all(hub.dir.join(".mxstate")).unwrap();
    std::fs::write(hub.dir.join(".mxstate").join(super::remote::CHECKING_OUT), b"").unwrap();
    std::fs::write(hub.dir.join("card.md"), "# mine\n").unwrap();
    let error = join::check_out(&hub.dir, "bc-aaaaaaaa", bad, &|_, _| ()).expect_err("refused");
    assert!(error.message.contains("unsafe file name"), "{}", error.message);
    hub.untouched();
    assert_eq!(std::fs::read_to_string(hub.dir.join("card.md")).unwrap(), "# mine\n");
}

#[test]
fn a_first_checkout_removes_nothing_outside() {
    let hub = Hub::new("first");
    let repo = hub.repo();
    let bad = outward(&repo, None);
    assert!(unpack::checkout_first(&repo, "main", bad, &|_, _| ()).is_err());
    hub.untouched();
    assert!(!hub.dir.join("card.md").exists(), "nothing is written");
}

#[test]
fn an_exchange_takes_nothing_from_a_refused_commit() {
    let (hub, first) = Hub::started("exchange");
    let repo = hub.repo();
    let bad = outward(&repo, Some(first));
    for taken in [git_sync::fast_forward(&hub.dir, bad), git_sync::merge(&hub.dir, bad, None, "n", "n@local").map(drop)] {
        let why = taken.expect_err("refused");
        assert!(why.contains("unsafe file name"), "{why}");
    }
    hub.untouched();
    assert_eq!(git_sync::head_oid(&hub.dir).unwrap(), first);
    assert!(!hub.dir.join(".git").join(recover::MARKER).exists());

    // Fetched from a repository that holds it.
    repo.reference("refs/heads/bad", bad, true, "t").unwrap();
    let (mine, _) = Hub::started("fetch");
    let why = git_sync::fetch(hub.dir.to_str().unwrap(), "bad", &mine.dir).expect_err("refused");
    assert!(why.contains("unsafe file name"), "{why}");
}

#[test]
fn recovery_of_a_marked_checkout_touches_nothing_outside() {
    for marker in [recover::FAILED, recover::MARKER] {
        let (hub, first) = Hub::started(marker);
        let repo = hub.repo();
        let bad = outward(&repo, Some(first));
        let target = repo.find_commit(bad).unwrap().tree_id();
        std::fs::write(repo.path().join(marker), target.to_string()).unwrap();
        if marker == recover::FAILED {
            recover::settle(&repo).expect("settle");
        } else {
            recover::undo_cut_checkout(&hub.dir, true).expect("undo");
        }
        hub.untouched();
        assert!(!repo.path().join(marker).exists(), "{marker}");
    }
}

#[test]
fn the_write_layer_refuses_to_climb_out() {
    let hub = Hub::new("layer");
    let out = hub.dir.join("../victim");
    assert!(hub_write::remove_file(&out).is_err());
    assert!(hub_write::write(&out, "x").is_err());
    assert!(hub_write::append(&out, "x").is_err());
    assert!(hub_write::read(&out).is_err());
    assert!(hub_write::create_dir_all(&hub.dir.join("../made")).is_err());
    assert!(!hub.base.join("made").exists());
    hub.untouched();
}
