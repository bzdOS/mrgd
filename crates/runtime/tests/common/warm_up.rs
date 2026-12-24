// START_AI_HEADER
// MODULE: crates/runtime/tests/common/warm_up.rs
// PURPOSE: What a failed replication warm-up says: enough to tell a link that
//          never came up from a delivery that was only slow.
// DEPENDENCIES: mrgd::AppState (cluster)
// END_AI_HEADER

use mrgd::AppState;
use std::path::Path;
use std::time::Instant;

/// One end of the warm-up: the node, the peer it should hold a key for, and the
/// file the lines are written to (A) or arrive in (B).
pub struct End<'a> {
    pub state: &'a AppState,
    pub peer: &'a str,
    pub file: &'a Path,
}

// CONTRACT: The lines of a file, or that there is no file.
fn lines(path: &Path) -> String {
    match std::fs::read_to_string(path) {
        Ok(text) => format!("{} lines", text.lines().count()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => "no file".to_string(),
        Err(e) => format!("unreadable: {e}"),
    }
}

// CONTRACT: Whether the node sees a mesh peer now and holds the peer's key.
async fn link(end: &End<'_>) -> String {
    let peers = match end.state.cluster.as_ref() {
        Some(cluster) => cluster.session().info().peers_zid().await.count(),
        None => 0,
    };
    format!(
        "sees a peer: {} ({peers}), has the key of {}: {}",
        if peers > 0 { "yes" } else { "no" },
        end.peer,
        if end.state.key_store.contains(end.peer) { "yes" } else { "no" },
    )
}

// CONTRACT: The whole account of a warm-up that gave up.
pub async fn report(tries: usize, since: Instant, a: End<'_>, b: End<'_>) -> String {
    format!(
        "{tries} tries in {} s\n  A wrote: {}\n  B has:   {}\n  A {}\n  B {}",
        since.elapsed().as_secs(),
        lines(a.file),
        lines(b.file),
        link(&a).await,
        link(&b).await,
    )
}
