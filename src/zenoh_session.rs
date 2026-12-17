use crate::carriers;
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
pub async fn open_cluster_session() -> Result<zenoh::Session, String> {
    let to_json5 = |s: &str| -> String {
        let quoted: Vec<String> = s.split(',').map(|e| format!("\"{}\"", e.trim())).collect();
        format!("[{}]", quoted.join(","))
    };
    let mut cfg = zenoh::Config::default();
    // Same carrier merge as build_state: a sibling session must open on the
    // same links as the session it siblings.
    let carrier_map = match carriers::carriers_from_lookup(|k| std::env::var(k).ok()) {
        None => None,
        Some(entries) => {
            let node_id = std::env::var("MATRIX_HS_NODE_ID")
                .unwrap_or_else(|_| format!("node-{}", std::process::id()));
            let psk = std::env::var("BSDOS_SCOUT_PSK").ok();
            Some(
                carriers::map_carriers(&entries, &node_id, psk.as_deref())
                    .map_err(|e| format!("carrier config: {e}"))?,
            )
        }
    };
    let (mc, ml) = carriers::merged_endpoints(
        std::env::var("MATRIX_HS_ZENOH_CONNECT").ok().as_deref(),
        std::env::var("MATRIX_HS_ZENOH_LISTEN").ok().as_deref(),
        carrier_map.as_ref(),
    );
    if !mc.is_empty() {
        let _ = cfg.insert_json5("connect/endpoints", &to_json5(&mc.join(",")));
    }
    let env = cluster_env::ClusterEnv::from_process_env();
    let listen_json5 = if carrier_map.is_some() {
        if ml.is_empty() {
            "[]".to_string()
        } else {
            cluster_env::to_json5_endpoints(&ml.join(","))
        }
    } else {
        env.listen_endpoints_json5()
    };
    let _ = cfg.insert_json5("listen/endpoints", &listen_json5);
    for (k, v) in env.scouting_config() {
        cfg.insert_json5(k, &v)
            .map_err(|e| format!("zenoh scouting config {k}: {e}"))?;
    }
    zenoh::open(cfg).await.map_err(|e| e.to_string())
}

// open_carrier_session:start
//   purpose: Open a Zenoh session on exactly the endpoints a carrier map names — the
//            ends an invitee derives from the inviter's carrier table with its own
//            node_id — so a receiver that was handed a table can reach it without
//            restarting on new CONNECT/LISTEN env. Scouting stays off: the map is the
//            whole link list, and a discovered stranger would make a carrier test pass
//            over a link it did not test.
//   input:  map — already mapped by carriers::map_carriers (loopback/multicast guarded)
//   output: Result<zenoh::Session, String>
//   sideEffects: opens a Zenoh session; the caller owns its lifetime
// open_carrier_session:end
#[cfg(feature = "cluster")]
pub async fn open_carrier_session(map: &carriers::CarrierMap) -> Result<zenoh::Session, String> {
    let mut cfg = zenoh::Config::default();
    if !map.connect.is_empty() {
        cfg.insert_json5(
            "connect/endpoints",
            &cluster_env::to_json5_endpoints(&map.connect.join(",")),
        )
        .map_err(|e| format!("carrier connect config: {e}"))?;
    }
    let listen_json5 = if map.listen.is_empty() {
        "[]".to_string()
    } else {
        cluster_env::to_json5_endpoints(&map.listen.join(","))
    };
    cfg.insert_json5("listen/endpoints", &listen_json5)
        .map_err(|e| format!("carrier listen config: {e}"))?;
    cfg.insert_json5("scouting/multicast/enabled", "false")
        .map_err(|e| format!("carrier scouting config: {e}"))?;
    cfg.insert_json5("scouting/gossip/enabled", "false")
        .map_err(|e| format!("carrier scouting config: {e}"))?;
    zenoh::open(cfg).await.map_err(|e| e.to_string())
}
