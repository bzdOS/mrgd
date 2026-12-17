// START_AI_HEADER
// MODULE: crates/runtime/src/hub_git_loopback_test.rs
// PURPOSE: Git-variant two-node hub-sync loopback scenario as a cargo test:
//          two hub directories, each a git repo; transport is git (HubSync::sync
//          + ensure_hub_git + git_sync), peers are bare git repos (no mesh).
//          A's journal/task-event/card edits land in B and vice versa; B
//          restarted mid-run catches up what shipped while it was down without
//          duplicates; the two replicated manifests end equal.
// DEPENDENCIES: runtime::{hub_sync::HubSync, hub_git::ensure_hub_git, git_sync},
//               std::fs, sha2
// END_AI_HEADER

#[cfg(test)]
mod tests {
    use crate::git_sync::run_git;
    use crate::hub_git::ensure_hub_git;
    use crate::hub_sync::HubSync;
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_gitloop_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn project_card(dir: &Path, slug: &str) {
        std::fs::create_dir_all(dir.join("projects")).unwrap();
        std::fs::write(dir.join("projects").join(format!("{slug}.md")), format!("# {slug} v1.0 from A\n")).unwrap();
    }

    fn role_card(dir: &Path, stem: &str) {
        let p = dir.join("resources").join(format!("{stem}.md"));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, format!("---\ntype: role\nrank: head\nproject: alpha\n---\n# {stem}\n")).unwrap();
    }

    fn journal_line(dir: &Path, node: &str, text: &str) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(format!("journal.{node}.jsonl")))
            .unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({"ts": 1_742_000_000_000u64, "project": "alpha", "agent": "sample-agent", "kind": "FACT", "text": text})
        )
        .unwrap();
    }

    fn task_event(dir: &Path, node: &str, id: &str, text: &str) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(format!("tasks.{node}.events.jsonl")))
            .unwrap();
        writeln!(f, "{}", serde_json::json!({"ev": "add", "id": id, "text": text})).unwrap();
    }

    fn file_has(p: &Path, marker: &str) -> bool {
        std::fs::read_to_string(p)
            .map(|s| s.contains(marker))
            .unwrap_or(false)
    }

    fn manifest(dir: &Path) -> BTreeMap<String, String> {
        fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<String, String>) {
            let Ok(rd) = std::fs::read_dir(cur) else { return };
            for e in rd.flatten() {
                let p = e.path();
                let rel = p.strip_prefix(base).unwrap().display().to_string();
                if rel.starts_with(".mxstate") || rel.starts_with(".git") {
                    continue;
                }
                if p.is_dir() {
                    walk(base, &p, out);
                } else {
                    let h = Sha256::digest(std::fs::read(&p).unwrap_or_default());
                    out.insert(rel, format!("{h:x}"));
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(dir, dir, &mut out);
        out
    }

    fn manifest_sha(m: &BTreeMap<String, String>) -> String {
        let mut h = Sha256::new();
        for (name, sha) in m {
            h.update(name.as_bytes());
            h.update(b"\0");
            h.update(sha.as_bytes());
            h.update(b"\n");
        }
        format!("{:x}", h.finalize())
    }

    #[test]
    fn hub_git_loopback_two_nodes() {
        let root = tmp("two");
        let dir_a = root.join("hub-a");
        let dir_b = root.join("hub-b");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();

        // Seed hub layout on A (project card only on A, per p.1 discipline).
        role_card(&dir_a, "sample-agent");
        project_card(&dir_a, "alpha");
        journal_line(&dir_a, "node-a", "A journal round one");
        task_event(&dir_a, "node-a", "loop-a", "A opened a task");
        // B gets role_card seeded only; will be overwritten by clone base. We keep
        // B empty of independent commits so histories stay linear.

        ensure_hub_git(&dir_a).unwrap();
        let branch = run_git(&dir_a, &["symbolic-ref", "--short", "HEAD"]).unwrap();

        let bare_a = root.join("a.git");
        let bare_b = root.join("b.git");
        let bare_a_s = bare_a.to_str().unwrap();
        let bare_b_s = bare_b.to_str().unwrap();
        run_git(&root, &["init", "--bare", "-q", "-b", &branch, bare_a_s]).unwrap();
        run_git(&root, &["init", "--bare", "-q", "-b", &branch, bare_b_s]).unwrap();

        // A publishes its catalog to both bare peers.
        run_git(&dir_a, &["remote", "add", "bare-a", bare_a_s]).unwrap();
        run_git(&dir_a, &["remote", "add", "bare-b", bare_b_s]).unwrap();
        let sync_a = HubSync::new(&dir_a);
        let st = sync_a.sync().unwrap();
        assert_eq!(st.state(), "synced", "A must publish to fresh peers");

        // B starts from A's published state (clone), so histories stay linear.
        let _ = std::fs::remove_dir_all(&dir_b);
        run_git(&root, &["clone", "-q", bare_a_s, dir_b.to_str().unwrap()]).unwrap();
        run_git(&dir_b, &["config", "user.name", "node-b"]).unwrap();
        run_git(&dir_b, &["config", "user.email", "node-b@example.com"]).unwrap();
        // remotes: origin -> bare-a, plus bare-b
        run_git(&dir_b, &["remote", "add", "bare-b", bare_b_s]).unwrap();

        // B → A round one.
        journal_line(&dir_b, "node-b", "B journal round one");
        task_event(&dir_b, "node-b", "loop-b", "B opened a task");
        std::fs::write(dir_b.join("projects/alpha.md"), "# alpha v2.0 from B\n").unwrap();
        let sync_b = HubSync::new(&dir_b);
        let st = sync_b.sync().unwrap();
        assert_eq!(st.state(), "synced", "B must publish its round one");

        // A catches B's round one.
        let mut caught = false;
        for _ in 0..10 {
            let _ = sync_a.sync();
            if file_has(&dir_a.join("journal.node-b.jsonl"), "B journal round one")
                && file_has(&dir_a.join("tasks.node-b.events.jsonl"), "B opened a task")
                && file_has(&dir_a.join("projects/alpha.md"), "v2.0 from B")
            {
                caught = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        assert!(caught, "A must receive B's round one");

        // B receives A's round one (already via clone, but journal/task event present).
        assert!(file_has(&dir_b.join("journal.node-a.jsonl"), "A journal round one"));
        assert!(file_has(&dir_b.join("tasks.node-a.events.jsonl"), "A opened a task"));

        // B restarts mid-run: A writes while B is down.
        journal_line(&dir_a, "node-a", "written while B was down");
        let _ = sync_a.sync();

        // B comes back on a fresh HubSync over the same dir.
        let sync_b2 = HubSync::new(&dir_b);
        journal_line(&dir_a, "node-a", "after B came back");
        let _ = sync_a.sync();

        let mut caught2 = false;
        for attempt in 1..=6 {
            let _ = sync_b2.sync();
            let b = dir_b.join("journal.node-a.jsonl");
            if file_has(&b, "written while B was down") && file_has(&b, "after B came back") {
                caught2 = true;
                break;
            }
            let _ = attempt;
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        assert!(caught2, "restarted B must catch up missed journal lines");

        // No duplicates.
        let b_journal = std::fs::read_to_string(dir_b.join("journal.node-a.jsonl")).unwrap_or_default();
        for marker in ["A journal round one", "written while B was down", "after B came back"] {
            assert_eq!(
                b_journal.matches(marker).count(),
                1,
                "{marker:?} must appear exactly once on B"
            );
        }

        // Converge manifests.
        for _ in 0..10 {
            let _ = sync_a.sync();
            let _ = sync_b2.sync();
            if manifest(&dir_a) == manifest(&dir_b) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        let (ma, mb) = (manifest(&dir_a), manifest(&dir_b));
        assert_eq!(ma, mb, "the two hub dirs must converge to one manifest");
        let (sha_a, sha_b) = (manifest_sha(&ma), manifest_sha(&mb));
        println!("MANIFEST_A_SHA256={sha_a} MANIFEST_B_SHA256={sha_b} EQUAL={}", sha_a == sha_b);
        assert_eq!(sha_a, sha_b);

        let _ = std::fs::remove_dir_all(&root);
    }

    // test:hub_git_loopback_concurrent_task_edits_converge:start
    //   purpose: Two direct-git loopback hubs (bare-remote transport, no mesh
    //            or zenoh) edit ONE task from their own per-node event logs.
    //            Both update events survive, the combined sorted task-event
    //            set is identical on the two dirs after the git remotes settle,
    //            and the replicated hub manifests fingerprint equal. The
    //            assertion set is run for BOTH arrival orders (A publishes
    //            first and B pulls before its own edit; B publishes first
    //            and A pulls before its own edit), and the two orders must
    //            agree on the combined set and on the manifest sha256.
    //            This is the direct-git sibling of the mesh
    //            concurrent-task-edits convergence test, same assertion
    //            form, over the proven two-node linear git sync harness:
    //            each node writes a disjoint tasks.<node>.events.jsonl,
    //            so same-task edits merge without a content conflict and
    //            the union is arrival-order independent.
    //   input:  none
    //   output: assertions (both markers on both nodes, combined lines eq,
    //           manifest sha256 eq) per order; the two orders must agree on
    //           the combined set and the manifest sha256
    //   sideEffects: two temp hub dirs and two local bare git remotes per
    //            order; local git add/commit/pull/push through HubSync only;
    //            no network, stand or prod touch
    // test:hub_git_loopback_concurrent_task_edits_converge:end
    #[test]
    fn hub_git_loopback_concurrent_task_edits_converge() {
        let (ca1, sha1) = concurrent_task_edit_scenario(false);
        let (ca2, sha2) = concurrent_task_edit_scenario(true);
        assert_eq!(ca1, ca2, "the combined task-event set must be identical for either arrival order");
        assert_eq!(sha1, sha2, "the converged manifest sha256 must be identical for either arrival order");
    }

    fn concurrent_task_edit_scenario(b_first: bool) -> (Vec<String>, String) {
        let root = tmp("concurrent");
        let dir_a = root.join("hub-a");
        let dir_b = root.join("hub-b");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();

        // Shared base task t-1 seeded on A before the clone, so B learns the
        // task id from A's published log and both later edits target it.
        role_card(&dir_a, "sample-agent");
        project_card(&dir_a, "alpha");
        task_event(&dir_a, "node-a", "t-1", "base task");

        ensure_hub_git(&dir_a).unwrap();
        let branch = run_git(&dir_a, &["symbolic-ref", "--short", "HEAD"]).unwrap();

        let bare_a = root.join("a.git");
        let bare_b = root.join("b.git");
        let bare_a_s = bare_a.to_str().unwrap();
        let bare_b_s = bare_b.to_str().unwrap();
        run_git(&root, &["init", "--bare", "-q", "-b", &branch, bare_a_s]).unwrap();
        run_git(&root, &["init", "--bare", "-q", "-b", &branch, bare_b_s]).unwrap();

        run_git(&dir_a, &["remote", "add", "bare-a", bare_a_s]).unwrap();
        run_git(&dir_a, &["remote", "add", "bare-b", bare_b_s]).unwrap();
        let st = HubSync::new(&dir_a).sync().unwrap();
        assert_eq!(st.state(), "synced", "A must publish the base task to fresh peers");

        // B starts from A's published state so the shared history is linear.
        let _ = std::fs::remove_dir_all(&dir_b);
        run_git(&root, &["clone", "-q", bare_a_s, dir_b.to_str().unwrap()]).unwrap();
        run_git(&dir_b, &["config", "user.name", "node-b"]).unwrap();
        run_git(&dir_b, &["config", "user.email", "node-b@example.com"]).unwrap();
        run_git(&dir_b, &["remote", "add", "bare-b", bare_b_s]).unwrap();
        assert!(
            file_has(&dir_b.join("tasks.node-a.events.jsonl"), "base task"),
            "B must hold A's seeded task after clone"
        );

        fn append_update(dir: &Path, node: &str, id: &str, text: &str) {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join(format!("tasks.{node}.events.jsonl")))
                .unwrap();
            writeln!(
                f,
                "{}",
                serde_json::json!({"ev": "update", "id": id, "text": text})
            )
            .unwrap();
        }

        fn combined(dir: &Path) -> Vec<String> {
            let mut lines = Vec::new();
            if let Ok(rd) = std::fs::read_dir(dir) {
                for e in rd.flatten() {
                    let name = e.file_name().to_string_lossy().to_string();
                    if name.starts_with("tasks.") && name.ends_with(".events.jsonl") {
                        if let Ok(s) = std::fs::read_to_string(e.path()) {
                            for l in s.lines() {
                                if !l.trim().is_empty() {
                                    lines.push(l.to_string());
                                }
                            }
                        }
                    }
                }
            }
            lines.sort();
            lines
        }

        fn pull_until(dir: &Path, file: &str, marker: &str) -> bool {
            for _ in 0..20 {
                let _ = HubSync::new(dir).sync();
                if file_has(&dir.join(file), marker) {
                    return true;
                }
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
            false
        }

        let marker_a = "GIT-EDIT-A-fieldX";
        let marker_b = "GIT-EDIT-B-fieldY";

        // First arrival: the first node edits t-1 and publishes; the other
        // node pulls that commit before writing its own, keeping history
        // linear.
        if b_first {
            append_update(&dir_b, "node-b", "t-1", marker_b);
            let _ = HubSync::new(&dir_b).sync();
            assert!(pull_until(&dir_a, "tasks.node-b.events.jsonl", marker_b), "A must pull B's first edit over direct git");
        } else {
            append_update(&dir_a, "node-a", "t-1", marker_a);
            let _ = HubSync::new(&dir_a).sync();
            assert!(pull_until(&dir_b, "tasks.node-a.events.jsonl", marker_a), "B must pull A's first edit over direct git");
        }

        // Second arrival: the other node edits t-1 and publishes; the first
        // node then pulls that commit.
        if b_first {
            append_update(&dir_a, "node-a", "t-1", marker_a);
            let st = HubSync::new(&dir_a).sync().unwrap();
            assert_eq!(st.state(), "synced", "A must publish its second edit");
            assert!(pull_until(&dir_b, "tasks.node-a.events.jsonl", marker_a), "B must pull A's second edit over direct git");
        } else {
            append_update(&dir_b, "node-b", "t-1", marker_b);
            let st = HubSync::new(&dir_b).sync().unwrap();
            assert_eq!(st.state(), "synced", "B must publish its second edit");
            assert!(pull_until(&dir_a, "tasks.node-b.events.jsonl", marker_b), "A must pull B's second edit over direct git");
        }

        // Drive both remotes until the replicated manifests settle equal.
        for _ in 0..20 {
            let _ = HubSync::new(&dir_a).sync();
            let _ = HubSync::new(&dir_b).sync();
            if manifest(&dir_a) == manifest(&dir_b) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }

        for d in [&dir_a, &dir_b] {
            assert!(
                file_has(&d.join("tasks.node-a.events.jsonl"), marker_a),
                "A edit must survive on {d:?}"
            );
            assert!(
                file_has(&d.join("tasks.node-b.events.jsonl"), marker_b),
                "B edit must survive on {d:?}"
            );
        }

        let (ca, cb) = (combined(&dir_a), combined(&dir_b));
        assert_eq!(ca, cb, "combined task events must be identical on both git nodes");
        let joined = ca.join("\n");
        assert!(joined.contains(marker_a), "A's concurrent edit must survive");
        assert!(joined.contains(marker_b), "B's concurrent edit must survive");

        let (ma, mb) = (manifest(&dir_a), manifest(&dir_b));
        assert_eq!(ma, mb, "the two git hub dirs must converge to one manifest");
        let (sha_a, sha_b) = (manifest_sha(&ma), manifest_sha(&mb));
        println!(
            "GIT_CONCURRENT_MANIFEST_A_SHA256={sha_a} MANIFEST_B_SHA256={sha_b} EQUAL={}",
            sha_a == sha_b
        );
        assert_eq!(sha_a, sha_b, "converged git hub manifests must fingerprint equal");

        let _ = std::fs::remove_dir_all(&root);
        (ca, sha_a)
    }
}