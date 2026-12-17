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
}