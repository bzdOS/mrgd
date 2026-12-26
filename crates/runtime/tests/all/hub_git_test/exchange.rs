// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_git_test/exchange.rs
// PURPOSE: An exchange of a hub loaded one commit deep brings what is new and
//          not the history: merges of old branches, a device long away, one
//          that has all the history already, and the packs that pile up.
// DEPENDENCIES: the helpers of hub_git_test.rs; git fast-import
// END_AI_HEADER

use super::*;

/// `count` commits on main made elsewhere, each rewriting one file; every
/// tenth is a merge of a branch cut `back` commits earlier.
fn history(server: &Server, count: usize, back: usize) {
    let work = server.dir.join("work");
    run("git", &work, &["pull", "-q", "--no-rebase", "origin", "main"]);
    let data = |text: &str| format!("data {}\n{text}\n", text.len());
    let mut stream = String::new();
    for n in 1..=count {
        let merge = n % 10 == 0 && n > back;
        if merge {
            stream.push_str(&format!(
                "commit refs/heads/side\nmark :{}\ncommitter s <s@x> {n} +0000\n{}from :{}\nM 100644 inline side.txt\n{}",
                count + n,
                data("side"),
                n - back,
                data(&format!("side {n}")),
            ));
        }
        stream.push_str(&format!(
            "commit refs/heads/main\nmark :{n}\ncommitter s <s@x> {n} +0000\n{}",
            data("churn")
        ));
        if n == 1 {
            stream.push_str("from refs/heads/main^0\n");
        } else {
            stream.push_str(&format!("from :{}\n", n - 1));
        }
        if merge {
            stream.push_str(&format!("merge :{}\n", count + n));
        }
        stream.push_str(&format!(
            "M 100644 inline churn.txt\n{}",
            data(&format!("line {n}"))
        ));
    }
    let mut import = Command::new("git")
        .current_dir(&work)
        .args(["fast-import", "--quiet", "--force"])
        .stdin(Stdio::piped())
        .spawn()
        .expect("fast-import");
    import
        .stdin
        .take()
        .expect("stdin")
        .write_all(stream.as_bytes())
        .expect("stream");
    assert!(import.wait().expect("fast-import").success());
    run("git", &work, &["reset", "-q", "--hard"]);
    run("git", &work, &["push", "-q", "origin", "main"]);
}

fn commits_here(dir: &Path) -> usize {
    run("git", dir, &["rev-list", "--count", "HEAD"])
        .parse()
        .expect("count")
}

/// The device's work reaches main whole and main comes back to it.
fn converges(server: &Server, hub: &HubNode, dir: &Path, titles_wanted: &[&str]) {
    server.merge_devices();
    server.git(&["fsck", "--full"]);
    let status = parsed(hub.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert_eq!(titles(hub), titles_wanted);
    run("git", dir, &["fsck", "--connectivity-only"]);
}

#[test]
fn a_merge_of_an_old_branch_does_not_bring_the_history() {
    let server = Server::start("oldbranch", 1000);
    history(&server, 300, 100);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    history(&server, 20, 15);
    // forked before the commit the device loaded
    let work = server.dir.join("work");
    run("git", &work, &["checkout", "-qb", "late", "HEAD~80"]);
    std::fs::write(work.join("late.txt"), "late\n").expect("file");
    run("git", &work, &["add", "-A"]);
    run("git", &work, &["commit", "-qm", "late"]);
    run("git", &work, &["checkout", "-q", "main"]);
    run("git", &work, &["merge", "-q", "--no-edit", "late"]);
    run("git", &work, &["push", "-q", "origin", "main"]);
    add(&a, "made on the phone");
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert!(commits_here(&a_dir) < 10, "{}", commits_here(&a_dir));
    assert_eq!(std::fs::read_to_string(a_dir.join("late.txt")).unwrap(), "late\n");
    converges(&server, &a, &a_dir, &["made on the phone"]);
}

#[test]
fn a_device_long_away_takes_what_is_new_and_its_work_arrives() {
    let server = Server::start("away", 1000);
    history(&server, 300, 50);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "sent before leaving");
    parsed(a.sync());
    server.merge_devices();
    history(&server, 3000, 50);
    add(&a, "made while away");
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert!(commits_here(&a_dir) < 10, "{}", commits_here(&a_dir));
    assert_eq!(
        std::fs::read_to_string(a_dir.join("churn.txt")).unwrap(),
        "line 3000"
    );
    converges(&server, &a, &a_dir, &["made while away", "sent before leaving"]);
}

#[test]
fn a_file_the_repository_has_taken_changes_again_without_a_conflict() {
    let server = Server::start("again", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    for text in ["one", "two"] {
        std::fs::write(a_dir.join("presence.bc-aaaaaaaa.json"), text).expect("note");
        let status = parsed(a.sync());
        assert_eq!(status["verdict"]["ok"], true, "{status}");
        server.merge_devices();
        server.commit("projects/gamma.md", &format!("# {text}\n"));
    }
    std::fs::write(a_dir.join("presence.bc-aaaaaaaa.json"), "three").expect("note");
    parsed(a.sync());
    server.merge_devices();
    assert_eq!(server.git(&["show", "main:presence.bc-aaaaaaaa.json"]), "three");
}

#[test]
fn a_hub_with_the_whole_history_keeps_it_and_takes_what_is_new() {
    let server = Server::start("whole", 100_000);
    history(&server, 300, 100);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    let repo = server.dir.join("repo.git");
    run(
        "git",
        &a_dir,
        &["fetch", "-q", "--unshallow", repo.to_str().unwrap(), "main"],
    );
    let had = commits_here(&a_dir);
    assert!(had > 300, "{had}");
    let packs = pack_names(&a_dir);
    history(&server, 10, 50);
    add(&a, "made after");
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert!(commits_here(&a_dir) > had);
    let now = pack_names(&a_dir);
    assert!(packs.iter().all(|p| now.contains(p)), "{packs:?} {now:?}");
    let new: u64 = now
        .iter()
        .filter(|p| !packs.contains(p))
        .map(|p| std::fs::metadata(a_dir.join(".git/objects/pack").join(p)).unwrap().len())
        .sum();
    assert!(new < 50_000, "{new}");
    converges(&server, &a, &a_dir, &["made after"]);
}

#[test]
fn a_cut_pack_goes_at_the_next_start() {
    let server = Server::start("leftover", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    drop(a);
    let left = a_dir.join(".git/objects/pack/pack_git2_left");
    std::fs::write(&left, "half").expect("left");
    let a = HubNode::open(&a_dir, "phone", fixture::package()).expect("open again");
    assert!(!left.exists());
    assert_eq!(parsed(a.sync())["verdict"]["ok"], true);
}

fn pack_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(".git/objects/pack"))
        .expect("packs")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".pack"))
        .collect();
    names.sort();
    names
}

#[test]
fn packs_of_many_exchanges_are_put_together() {
    let server = Server::start("packs", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    for n in 0..40 {
        server.commit("projects/gamma.md", &format!("# Gamma {n}\n"));
        parsed(a.sync());
    }
    let packs = pack_names(&a_dir);
    assert!(packs.len() <= 17, "{}: {packs:?}", packs.len());
    run("git", &a_dir, &["fsck", "--connectivity-only"]);
    assert_eq!(
        std::fs::read_to_string(a_dir.join("projects/gamma.md")).unwrap(),
        "# Gamma 39\n"
    );
}

/// Every line of the device's journals and task logs in main, in its order.
fn own_lines(server: &Server, prefix: &str) -> Vec<String> {
    let mut files: Vec<String> = server
        .git(&["ls-tree", "--name-only", "main"])
        .lines()
        .filter(|f| f.starts_with(prefix) && f.contains(A))
        .map(str::to_string)
        .collect();
    // a month segment comes before the log that goes on
    files.sort();
    files
        .iter()
        .flat_map(|f| {
            server
                .git(&["show", &format!("main:{f}")])
                .lines()
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .collect()
}

fn exactly_once(lines: &[String], titles: &[&str]) {
    let at: Vec<Vec<usize>> = titles
        .iter()
        .map(|t| {
            (0..lines.len())
                .filter(|&n| lines[n].contains(&format!("\"{t}\"")))
                .collect()
        })
        .collect();
    assert!(at.iter().all(|a| a.len() == 1), "{titles:?}: {at:?} in {lines:#?}");
    assert!(at.windows(2).all(|w| w[0][0] < w[1][0]), "order: {at:?}");
}

fn synced(hub: &HubNode) {
    let status = parsed(hub.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
}

#[test]
fn main_that_took_only_the_first_push_gets_the_second_without_repeats() {
    let server = Server::start("halftaken", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "one");
    synced(&a);
    server.merge_devices();
    add(&a, "two");
    // main moves past the first push while the second is on its way
    server.commit("projects/gamma.md", "# g\n");
    synced(&a);
    add(&a, "three");
    server.commit("projects/delta.md", "# d\n");
    synced(&a);
    converges(&server, &a, &a_dir, &["one", "three", "two"]);
    exactly_once(&own_lines(&server, "tasks."), &["one", "two", "three"]);
    let journal = own_lines(&server, "journal.");
    let unique: std::collections::HashSet<&String> = journal.iter().collect();
    assert_eq!(unique.len(), journal.len(), "{journal:#?}");
}

#[test]
fn a_push_taken_whose_answer_was_lost_is_not_doubled() {
    let server = Server::start("lostanswer", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "one");
    // the refs are updated, then the server side dies before it says so
    let hook = server.dir.join("repo.git/hooks/reference-transaction");
    script(
        &hook,
        "#!/bin/sh\n[ \"$1\" = committed ] && grep -q refs/nodes/ && kill -9 $PPID\nexit 0\n",
    );
    a.sync().expect_err("no answer");
    std::fs::remove_file(&hook).expect("hook");
    server.commit("projects/gamma.md", "# g\n");
    synced(&a);
    add(&a, "two");
    synced(&a);
    converges(&server, &a, &a_dir, &["one", "two"]);
    exactly_once(&own_lines(&server, "tasks."), &["one", "two"]);
}

#[test]
fn a_log_moved_into_its_month_over_there_keeps_each_line_once() {
    let server = Server::start("moved", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "one");
    synced(&a);
    server.merge_devices();
    synced(&a);
    let work = server.dir.join("work");
    run("git", &work, &["pull", "-q", "--no-rebase", "origin", "main"]);
    let log = server
        .git(&["ls-tree", "--name-only", "main"])
        .lines()
        .find(|f| f.starts_with("tasks.") && f.contains(A))
        .expect("the device's log")
        .to_string();
    let month = log.replace(".events.jsonl", "-2026-11.events.jsonl");
    run("git", &work, &["mv", &log, &month]);
    run("git", &work, &["rm", "-q", "projects/alpha.md"]);
    run("git", &work, &["commit", "-qm", "moved, a project gone"]);
    run("git", &work, &["push", "-q", "origin", "main"]);
    add(&a, "two");
    synced(&a);
    server.merge_devices();
    synced(&a);
    exactly_once(&own_lines(&server, "tasks."), &["one", "two"]);
    assert!(!a_dir.join("projects/alpha.md").exists());
}

#[test]
fn the_same_card_added_on_both_sides_keeps_the_repositorys() {
    let server = Server::start("twocards", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    std::fs::write(a_dir.join("projects/new.md"), "# Here\n").expect("card");
    server.commit("projects/new.md", "# There\n");
    let error = a.sync().expect_err("both added it");
    assert_eq!(error.kind, "conflict", "{error}");
    let read = || std::fs::read_to_string(a_dir.join("projects/new.md")).unwrap();
    assert_eq!(read(), "# There\n");
    add(&a, "after");
    synced(&a);
    converges(&server, &a, &a_dir, &["after"]);
}

#[test]
fn a_device_with_nothing_of_its_own_sends_nothing() {
    let server = Server::start("quiet", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "one");
    synced(&a);
    server.merge_devices();
    synced(&a);
    for n in 0..3 {
        server.commit("projects/gamma.md", &format!("# {n}\n"));
        // the hook counts the repository side's pushes too
        let pushes = server.pushes();
        synced(&a);
        assert_eq!(server.pushes(), pushes);
        let status = parsed::<()>(Ok(a.status()));
        assert!(status.get("unsent").is_none(), "{status}");
        assert_eq!(
            run("git", &a_dir, &["rev-parse", "HEAD"]),
            server.git(&["rev-parse", "main"])
        );
    }
}

fn copy_of(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    run("cp", from.parent().unwrap(), &["-a", from.to_str().unwrap(), to.to_str().unwrap()]);
}

/// Two records pushed, then the hub put back as it was after the first one.
fn put_back_from_a_copy(name: &str, main_took_the_second: bool) {
    let server = Server::start(name, 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "one");
    synced(&a);
    server.merge_devices();
    synced(&a);
    drop(a);
    let copy = server.dir.join("copy");
    copy_of(&a_dir, &copy);
    let a = HubNode::open(&a_dir, "phone", crate::fixture::package()).expect("open");
    add(&a, "two");
    synced(&a);
    if main_took_the_second {
        server.merge_devices();
    }
    drop(a);
    copy_of(&copy, &a_dir);
    let a = HubNode::open(&a_dir, "phone", crate::fixture::package()).expect("open");
    // the app syncs as soon as the hub opens; a record made before that would
    // take the number of the record the copy does not have
    synced(&a);
    add(&a, "three");
    synced(&a);
    let status = parsed::<()>(Ok(a.status()));
    assert!(status.get("unsent").is_none(), "{status}");
    converges(&server, &a, &a_dir, &["one", "three", "two"]);
    let lines = own_lines(&server, "tasks.");
    for title in ["one", "two", "three"] {
        let found = lines.iter().filter(|l| l.contains(&format!("\"{title}\""))).count();
        assert_eq!(found, 1, "{title}: {lines:#?}");
    }
    let commits = commits_here(&a_dir);
    assert!(commits < 12, "{commits}");
}

#[test]
fn a_hub_put_back_from_a_copy_sends_again() {
    put_back_from_a_copy("restored", false);
}

#[test]
fn a_hub_put_back_from_a_copy_of_a_taken_record_sends_again() {
    put_back_from_a_copy("restoredtaken", true);
}

#[test]
fn a_record_made_before_the_first_sync_of_a_copy_loses_no_line() {
    let server = Server::start("restoredearly", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "one");
    synced(&a);
    server.merge_devices();
    synced(&a);
    drop(a);
    let copy = server.dir.join("copy");
    copy_of(&a_dir, &copy);
    let a = HubNode::open(&a_dir, "phone", crate::fixture::package()).expect("open");
    add(&a, "two");
    synced(&a);
    server.merge_devices();
    drop(a);
    copy_of(&copy, &a_dir);
    let a = HubNode::open(&a_dir, "phone", crate::fixture::package()).expect("open");
    add(&a, "three");
    synced(&a);
    server.merge_devices();
    let lines = own_lines(&server, "tasks.");
    // main's lines stay where they are, the new one goes after them
    exactly_once(&lines, &["one", "two", "three"]);
}

#[test]
fn what_was_accepted_stays_before_what_a_copy_added() {
    let server = Server::start("restoredorder", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "one");
    synced(&a);
    server.merge_devices();
    synced(&a);
    drop(a);
    let copy = server.dir.join("copy");
    copy_of(&a_dir, &copy);
    let a = HubNode::open(&a_dir, "phone", crate::fixture::package()).expect("open");
    add(&a, "two");
    synced(&a);
    drop(a);
    copy_of(&copy, &a_dir);
    let a = HubNode::open(&a_dir, "phone", crate::fixture::package()).expect("open");
    add(&a, "three");
    synced(&a);
    server.merge_devices();
    exactly_once(&own_lines(&server, "tasks."), &["one", "two", "three"]);
}
