use super::*;

// The signing key kept in `dir`, made there on the first start. The directory
// comes first: nothing else has made it yet.
fn load_node_key(dir: &Path, node_id: &str) -> Result<NodeSigner, String> {
    mrgd_core::durable::create_private_dir(dir)
        .map_err(|e| e.to_string())
        .and_then(|()| NodeSigner::load_or_generate(dir, node_id.to_string()))
        .map_err(|e| {
            format!(
                "the node's signing key cannot be kept in the data directory {}: {e}",
                dir.display()
            )
        })
}

// CONTRACT: The node can keep its signing key in `dir`; asked at start, so that
// the answer is an error message and not a node that changes keys.
pub fn ensure_node_key(dir: &Path, node_id: &str) -> Result<(), String> {
    load_node_key(dir, node_id).map(drop)
}

// build_signer:start
//   purpose: Construct this node's NodeSigner plus a NodeKeyStore pre-seeded with the
//            node's own pubkey (a node always TOFU-trusts its own key — inserted here so
//            self-signed PDUs verify locally without any network round-trip).
//            When data_dir is Some: the ed25519 seed is persisted to
//            <data_dir>/node_ed25519.key (ensure_node_key) — survives restarts.  A key
//            that cannot be read or kept stops the start: peers that learnt one key
//            refuse events signed with the next one.
//            When data_dir is None (in-memory AppState variants — new()/with_server_name()/
//            tests): uses NodeSigner::generate() — a random unforgeable key, NOT persisted
//            across restarts (acceptable: these variants have no durable state to protect).
//            Never a key DERIVED from node_id: node_id is public, so a derived key would be
//            forgeable by anyone (see NodeSigner::generate).
//   input:  node_id — this node's stable id, == server_name; data_dir — optional
//           persistence directory (mirrors PersistCtx::new's data_dir)
//   output: (Arc<NodeSigner>, Arc<NodeKeyStore>) — key_store already contains node_id's
//           own pubkey
//   sideEffects: may create <data_dir> and <data_dir>/node_ed25519.key; panics
//                when the key cannot be read or written there
// build_signer:end
pub(crate) fn build_signer(node_id: &str, data_dir: Option<&Path>) -> (Arc<NodeSigner>, Arc<NodeKeyStore>) {
    let signer = match data_dir {
        // A server asks ensure_node_key first and reports; this is for who did not.
        Some(dir) => load_node_key(dir, node_id).unwrap_or_else(|e| panic!("{e}")),
        None => NodeSigner::generate(node_id.to_string()),
    };
    // Trust anchor (internal-task). With MATRIX_HS_NODE_KEYS set, the set of nodes is fixed
    // here and the unauthenticated announcement channel can no longer introduce one:
    // whoever announces first stops owning the node_id. Unset → TOFU, as before.
    let key_store = match std::env::var("MATRIX_HS_NODE_KEYS") {
        Ok(spec) if !spec.trim().is_empty() => {
            match crate::substrate::node_auth::parse_node_keys(&spec) {
                Ok(mut pinned) => {
                    let own = signer.verifying_key_bytes();
                    match pinned.get(node_id) {
                        Some(k) if k != &own => {
                            // Loud, because it means the operator pinned a key this
                            // node cannot sign with: nobody will accept our events.
                            eprintln!(
                                "[node_auth] anchor: MATRIX_HS_NODE_KEYS pins a DIFFERENT \
                                 key for our own node_id {node_id:?} than the one we sign \
                                 with. Peers will reject everything we send. Fix the list \
                                 or the key file."
                            );
                        }
                        _ => {
                            pinned.insert(node_id.to_string(), own);
                        }
                    }
                    println!(
                        "node auth: anchored to {} configured node key(s) (TOFU disabled)",
                        pinned.len()
                    );
                    NodeKeyStore::anchored(pinned)
                }
                Err(e) => {
                    // FAIL CLOSED. Falling back to TOFU here would quietly turn a
                    // typo into "trust anyone", which is the opposite of what setting
                    // this variable asked for. Trust only ourselves until it is fixed.
                    eprintln!(
                        "[node_auth] anchor: MATRIX_HS_NODE_KEYS is malformed ({e}). \
                         Trusting NO peer keys until it is corrected — cross-node events \
                         will be rejected. This is deliberate: a broken allow-list must \
                         not silently become no allow-list."
                    );
                    let mut only_us = std::collections::HashMap::new();
                    only_us.insert(node_id.to_string(), signer.verifying_key_bytes());
                    NodeKeyStore::anchored(only_us)
                }
            }
        }
        _ => {
            let mut store = NodeKeyStore::new();
            if let Some(dir) = data_dir {
                store = store.with_persistence(dir.join("trusted_node_keys.json"));
            }
            // Self-trust: insert our own pubkey so locally-created (self-signed) PDUs
            // verify without needing any network round-trip.
            store.insert(node_id, signer.verifying_key_bytes());
            store
        }
    };
    (Arc::new(signer), Arc::new(key_store))
}
