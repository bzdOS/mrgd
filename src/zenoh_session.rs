use crate::cluster_env;

// open_cluster_session:start
//   purpose: Open a sibling Zenoh session using the same MATRIX_HS_ZENOH_CONNECT /
//            MATRIX_HS_ZENOH_LISTEN configuration as the main cluster session.
//            The catch-up queryables and the startup catch-up queries each need a
//            session, and the main one was consumed into ClusterState.
//   input:  none (reads MATRIX_HS_ZENOH_CONNECT / MATRIX_HS_ZENOH_LISTEN)
//   output: Result<zenoh::Session, String> — Err carries the Zenoh error as text
//   sideEffects: opens a Zenoh session (caller is responsible for keeping it alive)
// open_cluster_session:end
#[cfg(feature = "cluster")]
pub(crate) async fn open_cluster_session() -> Result<zenoh::Session, String> {
    let to_json5 = |s: &str| -> String {
        let quoted: Vec<String> = s.split(',').map(|e| format!("\"{}\"", e.trim())).collect();
        format!("[{}]", quoted.join(","))
    };
    let mut cfg = zenoh::Config::default();
    if let Ok(c) = std::env::var("MATRIX_HS_ZENOH_CONNECT") {
        let _ = cfg.insert_json5("connect/endpoints", &to_json5(&c));
    }
    let env = cluster_env::ClusterEnv::from_process_env();
    let _ = cfg.insert_json5("listen/endpoints", &env.listen_endpoints_json5());
    for (k, v) in env.scouting_config() {
        cfg.insert_json5(k, &v)
            .map_err(|e| format!("zenoh scouting config {k}: {e}"))?;
    }
    zenoh::open(cfg).await.map_err(|e| e.to_string())
}
