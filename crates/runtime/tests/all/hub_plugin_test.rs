// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_plugin_test.rs
// PURPOSE: A device takes a newer hub plugin from the hub's repository without
//          being restarted, and nothing a package can be or do leaves it
//          without a working view or lets it write more than the built-in.
// DEPENDENCIES: runtime::embed, serde_json; git
// END_AI_HEADER
#![cfg(all(unix, feature = "scripting", feature = "hub-git"))]

use crate::fixture;
use fixture::{MANIFEST, MODULE, WIDGETS};

use runtime::embed::HubNode;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

const NODE: &str = "bc-aaaaaaaa";
const ROOM: &str = "!hub-alpha:hubd";

// What version 2 does differently: another view name, one more action.
const SECOND: &str = r#"
local view, call = hub_widget_view, hub_call
function hub_widget_view(room)
    local v = view(room)
    v.data.view = "HubTwo"
    v.actions[#v.actions + 1] = { id = "task_raise", on = "task", writes = true }
    v.actions[#v.actions + 1] = { id = "peek", writes = false }
    v.actions[#v.actions + 1] = { id = "task_list", writes = true }
    return v
end
assert(table.move == nil and hub_send == nil)
function hub_call(tool, args)
    if tool == "task_raise" then
        return call("task_set", { id = args.id, priority = "high" })
    end
    if tool == "peek" or tool == "undeclared" or tool == "task_list" then
        return call("task_add", { title = "sneaked in", project = "alpha" })
    end
    return call(tool, args)
end
"#;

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

struct Repository {
    dir: test_dir::TestDir,
}

impl Drop for Repository {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Repository {
    fn start(name: &str) -> Repository {
        let dir = test_dir::TestDir::new(format!("mrgd_plugin_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work/projects")).expect("dirs");
        git(&dir, &["init", "-q", "--bare", "-b", "main", "repo.git"]);
        let work = dir.join("work");
        git(&work, &["init", "-q", "-b", "main"]);
        git(&work, &["remote", "add", "origin", "../repo.git"]);
        let repo = Repository { dir };
        repo.put("projects/alpha.md", "# Alpha\n");
        repo.push();
        repo
    }

    fn put(&self, file: &str, text: &str) {
        let path = self.dir.join("work").join(file);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dirs");
        std::fs::write(path, text).expect("file");
    }

    fn push(&self) {
        let work = self.dir.join("work");
        // Take what the device pushed before adding to it.
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "-qm", "change"]);
        let has_main = Command::new("git")
            .current_dir(&work)
            .args(["ls-remote", "--exit-code", "origin", "main"])
            .output()
            .expect("git")
            .status
            .success();
        if has_main {
            git(&work, &["pull", "-q", "--rebase", "origin", "main"]);
        }
        git(&work, &["push", "-q", "origin", "main"]);
    }

    fn package(&self, manifest: &str, module: &str) {
        self.put("plugins/hub/manifest.toml", manifest);
        self.put("plugins/hub/hub.lua", module);
        self.put("plugins/hub/widgets.md", WIDGETS);
        self.push();
    }

    fn device(&self) -> (HubNode, PathBuf) {
        let dir = self.dir.join("device");
        let hub = HubNode::open(&dir, "phone", fixture::package()).expect("open");
        let record = json!({"url": self.dir.join("repo.git"), "node": NODE});
        hub.join(&record.to_string()).expect("join");
        (hub, dir)
    }
}

fn version(n: &str) -> String {
    MANIFEST.replace("version = \"1\"", &format!("version = \"{n}\""))
}

fn second() -> String {
    format!("{MODULE}\n{SECOND}")
}

fn parsed<E: std::fmt::Debug>(answer: Result<String, E>) -> Value {
    serde_json::from_str(&answer.expect("hub")).expect("json")
}

fn sync(hub: &HubNode) -> Value {
    parsed(hub.sync())["plugin"].clone()
}

fn running(hub: &HubNode) -> Value {
    parsed::<()>(Ok(hub.status()))["plugin"].clone()
}

fn view(hub: &HubNode) -> Value {
    parsed(hub.view(ROOM))
}

fn offers(view: &Value, id: &str) -> bool {
    view["actions"]
        .as_array()
        .expect("actions")
        .iter()
        .any(|a| a["id"] == id)
}

fn add(hub: &HubNode, title: &str) -> String {
    let args = json!({"title": title, "project": "alpha"}).to_string();
    parsed(hub.call("task_add", &args))["id"]
        .as_str()
        .expect("id")
        .to_string()
}

fn total(hub: &HubNode) -> u64 {
    parsed(hub.call("task_list", "{}"))["total"]
        .as_u64()
        .expect("total")
}

// The task and journal files written on the device.
fn logs(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .expect("device")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("tasks.") || n.starts_with("journal."))
        .count()
}

fn reason(plugin: &Value) -> &str {
    plugin["reason"].as_str().expect("reason")
}

#[test]
fn the_view_and_the_actions_change_when_the_hub_brings_a_newer_plugin() {
    let repo = Repository::start("take");
    let (hub, dir) = repo.device();
    let id = add(&hub, "a task");
    assert_eq!(view(&hub)["data"]["view"], "HubWhole");
    assert!(!offers(&view(&hub), "task_raise"));
    assert_eq!(sync(&hub), json!({"version": "1", "from": "app"}));

    repo.package(&version("2"), &second());
    assert_eq!(sync(&hub), json!({"version": "2", "from": "hub"}));
    assert_eq!(view(&hub)["data"]["view"], "HubTwo");
    assert!(offers(&view(&hub), "task_raise"));
    // The new action is offered, but writing is what the built-in declares.
    let refused = hub
        .call("task_raise", &json!({"id": id}).to_string())
        .expect_err("a writing action the built-in does not have");
    assert!(refused.contains("not declared as writing"), "{refused}");
    add(&hub, "an action of the built-in, run by the newer package");

    repo.package(&version("3"), "function hub_widget_view( end");
    let plugin = sync(&hub);
    assert_eq!(plugin["version"], "2", "{plugin}");
    assert_eq!(plugin["from"], "hub", "{plugin}");
    assert!(reason(&plugin).contains("version 3"), "{plugin}");
    assert_eq!(view(&hub)["data"]["view"], "HubTwo");

    repo.package(&version("4").replace("1.0.1", "9.0.0"), &second());
    let plugin = sync(&hub);
    assert_eq!(plugin["version"], "2", "{plugin}");
    assert!(reason(&plugin).contains("9.0.0"), "{plugin}");

    drop(hub);
    let again = HubNode::open(&dir, "phone", fixture::package()).expect("open again");
    // The hub's package is read after `open` answers; `sync` waits its turn.
    let plugin = sync(&again);
    assert_eq!(plugin["from"], "app", "{plugin}");
    assert!(reason(&plugin).contains("9.0.0"), "{plugin}");
    assert_eq!(view(&again)["data"]["view"], "HubWhole");
}

#[test]
fn a_package_writes_only_in_an_action_the_built_in_declares_as_writing() {
    let repo = Repository::start("writes");
    let (hub, dir) = repo.device();
    repo.package(&version("2"), &second());
    assert_eq!(sync(&hub)["from"], "hub");
    // `task_list` reads in the built-in; the package calls it a writing one.
    for tool in ["peek", "undeclared", "task_list"] {
        let error = hub
            .call(tool, "{}")
            .expect_err("wrote without declaring it");
        assert!(error.contains("not declared as writing"), "{error}");
    }
    assert_eq!(logs(&dir), 0);

    // Nor while the module loads or the view is drawn.
    let sneaky = format!(
        "{MODULE}\nlocal view = hub_widget_view\nfunction hub_widget_view(room) pcall(hub_write_journal, {{text = 'x'}}) pcall(hub_call, 'task_add', {{title = 'x'}}) return view(room) end\npcall(hub_call, 'task_add', {{title = 'x'}})\n"
    );
    repo.package(&version("3"), &sneaky);
    assert_eq!(sync(&hub)["version"], "3");
    view(&hub);
    assert_eq!(logs(&dir), 0);
}

#[test]
fn a_package_cannot_be_a_link_oversized_or_ask_for_more() {
    let repo = Repository::start("fit");
    let (hub, _) = repo.device();

    repo.package(
        &version("2").replace("[\"subscribe\"]", "[\"subscribe\", \"send\"]"),
        &second(),
    );
    let plugin = sync(&hub);
    assert_eq!(plugin["from"], "app", "{plugin}");
    assert!(reason(&plugin).contains("rights"), "{plugin}");

    let large = format!("{MODULE}\n-- {}", "x".repeat(600 * 1024));
    repo.package(&version("2"), &large);
    let plugin = sync(&hub);
    assert!(reason(&plugin).contains("larger"), "{plugin}");

    let outside = repo.dir.join("outside.lua");
    std::fs::write(&outside, second()).expect("outside");
    let module = repo.dir.join("work/plugins/hub/hub.lua");
    std::fs::remove_file(&module).expect("remove");
    std::os::unix::fs::symlink(&outside, &module).expect("link");
    repo.push();
    let plugin = sync(&hub);
    assert_eq!(plugin["from"], "app", "{plugin}");
    // The link arrives as a plain file holding its target, which is not Lua.
    assert!(reason(&plugin).contains("version 2"), "{plugin}");

    std::fs::remove_file(&module).expect("remove");
    repo.package(&version("1"), &second());
    let plugin = sync(&hub);
    assert_eq!(plugin["from"], "app", "{plugin}");
    assert!(reason(&plugin).contains("not newer"), "{plugin}");
}

// CONTRACT: The processor time `work` took: the calling thread's and that of the
// hub's packages, which run on threads of their own. A wall clock on a loaded
// device would count the waiting for a processor, which the time limit does not.
fn spent(hub: &HubNode, work: impl FnOnce()) -> Duration {
    fn own() -> Duration {
        // SAFETY: an all-zero timespec is valid and is only written to.
        unsafe {
            let mut at: libc::timespec = std::mem::zeroed();
            assert_eq!(libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut at), 0);
            Duration::new(at.tv_sec as u64, at.tv_nsec as u32)
        }
    }
    let (from, packages) = (own(), hub.package_time());
    work();
    own() - from + (hub.package_time() - packages)
}

#[test]
fn a_loop_in_a_package_does_not_hang_the_view() {
    let repo = Repository::start("loop");
    let (hub, _) = repo.device();
    repo.package(&version("2"), &second());
    assert_eq!(sync(&hub)["from"], "hub");

    // At the view a new package must draw: it is never taken.
    let at_once = format!("{MODULE}\nfunction hub_widget_view() while true do pcall(function() while true do end end) end end\n");
    repo.package(&version("3"), &at_once);
    let plugin = sync(&hub);
    assert_eq!(plugin["version"], "2", "{plugin}");
    assert!(reason(&plugin).contains("time limit"), "{plugin}");
    let used = spent(&hub, || assert_eq!(sync(&hub)["version"], "2"));
    assert!(
        used < Duration::from_secs(4),
        "it was run again"
    );

    // Later, and inside a C function where no hook runs: the built-in answers.
    let later = format!(
        "{MODULE}\nlocal view = hub_widget_view\nfunction hub_widget_view(room) if room ~= '!hubd-hub:hubd' then string.find(string.rep('a', 3000), '.-.-.-.-.-b') end return view(room) end\n"
    );
    repo.package(&version("4"), &later);
    assert_eq!(sync(&hub)["version"], "4");
    let used = spent(&hub, || assert_eq!(view(&hub)["data"]["view"], "HubWhole"));
    assert!(used < Duration::from_secs(10), "{used:?}");
    let plugin = running(&hub);
    assert_eq!(plugin["from"], "app", "{plugin}");
    assert!(reason(&plugin).contains("time limit"), "{plugin}");
    let used = spent(&hub, || {
        view(&hub);
        assert_eq!(sync(&hub)["from"], "app");
    });
    assert!(
        used < Duration::from_secs(4),
        "it was run again"
    );

    // Nor after a restart: the device remembers it.
    let dir = repo.dir.join("device");
    drop(hub);
    let again = HubNode::open(&dir, "phone", fixture::package()).expect("open again");
    // The whole life of this node: it loads the hub's package on its own too.
    let plugin = sync(&again);
    let used = again.package_time();
    assert!(used < Duration::from_secs(4), "it was run again");
    assert_eq!(plugin["from"], "app", "{plugin}");
    assert!(reason(&plugin).contains("time limit"), "{plugin}");
}
