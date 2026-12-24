// START_AI_HEADER
// MODULE: crates/runtime/tests/all/catalog_witness_real_bus_test.rs
// PURPOSE: The witness-gated catalog install over the REAL Bus, not the
//          in-process LoopbackWitnessRoom: three mesh nodes each run the
//          server's HubState, node A publishes its signed head witness while
//          installing, node B collects it from the shared service room, and a
//          substituted head from a third signer makes detect_divergence refuse
//          B's install before any file is copied.
// DEPENDENCIES: mrgd (AppState, HubState, ClusterConfig, test mesh), runtime
//          (catalog, BusWitnessRoom), ed25519-dalek, rand.
// END_AI_HEADER

#[cfg(feature = "cluster")]
mod tests {
    use ed25519_dalek::SigningKey;
    use mrgd::hub_host::HubState;
    use mrgd::state::ClusterConfig;
    use mrgd::AppState;
    use rand::RngCore;
    use runtime::catalog::{
        collect_valid_witnesses, node_key_id, publish_witness, CatalogIndex, WITNESS_ROOM_ID,
    };
    use runtime::hub::{BusWitnessRoom, HubHost};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    const MANIFEST_TEMPLATE: &str = r#"
name = "demo"
version = "__VERSION__"
matrix_identity = "@demo:localhost"
data = ["m.demo.state"]

[[rooms]]
room = "!demo:localhost"
rights = ["subscribe", "send"]

[min_widget_set]
name = "demo-widgets"
version = "1.0.0"

[design]
mxc = "mxc://localhost/demo.rfwtxt"
state_event_type = "m.demo.design_version"
state_key = ""

[entry]
type = "lua_module"
module = "demo"
"#;

    fn temp_base(tag: &str) -> test_dir::TestDir {
        let d = test_dir::TestDir::new(format!("mhs_witness_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn generate_key() -> SigningKey {
        let mut seed = [0u8; 32];
        rand::rng().fill_bytes(&mut seed);
        SigningKey::from_bytes(&seed)
    }

    struct Fixture {
        package_dir: PathBuf,
        index_path: PathBuf,
    }

    // build_catalog:start
    //   purpose: Temp signed demo package plus index.toml trusting the fresh
    //            generated publisher key (same shape as the catalog unit tests).
    //   input:  base dir, version, Lua marker user, key-id, publisher key.
    //   output: Fixture with package dir and index path.
    //   sideEffects: writes a temp catalog tree; removed by the caller.
    // build_catalog:end
    fn build_catalog(
        base: &Path,
        version: &str,
        visible_user: &str,
        key_id: &str,
        key: &SigningKey,
    ) -> Fixture {
        let package_dir = base.join("catalog").join("packages").join("demo");
        std::fs::create_dir_all(package_dir.join("assets")).unwrap();
        let manifest = MANIFEST_TEMPLATE.replace("__VERSION__", version);
        std::fs::write(package_dir.join("manifest.toml"), manifest).unwrap();
        std::fs::write(
            package_dir.join("demo.lua"),
            format!("function on_room_visible(u, r)\n  return u == '{visible_user}'\nend\n"),
        )
        .unwrap();
        std::fs::write(package_dir.join("assets").join("view.txt"), "catalog view\n").unwrap();
        runtime::catalog::seal_package(&package_dir, key_id, key).expect("test package seals");

        let index_path = base.join("catalog").join("index.toml");
        use base64::engine::general_purpose::STANDARD;
        use base64::Engine as _;
        let public_b64 = STANDARD.encode(key.verifying_key().to_bytes());
        std::fs::write(
            &index_path,
            format!("[keys]\n\"{key_id}\" = \"{public_b64}\"\n"),
        )
        .unwrap();

        Fixture {
            package_dir,
            index_path,
        }
    }

    // mk_node:start
    //   purpose: One mesh node holding the shared witness room, with its own
    //            server identity and key store.
    //   input:  server name, Zenoh session, shared key prefix.
    //   output: Arc<AppState>
    //   sideEffects: registers the room in rooms/room_state/room_timeline.
    // mk_node:end
    fn mk_node(name: &str, sess: zenoh::Session, prefix: &str) -> Arc<AppState> {
        let state = AppState::with_cluster(ClusterConfig::new(
            sess,
            prefix.to_string(),
            name.to_string(),
        ));
        state.ensure_room_state(WITNESS_ROOM_ID);
        state
    }

    // test:catalog_witness_real_bus_fork_blocks_install:start
    //   purpose: Acceptance for the production witness wiring. Node A installs
    //            through the server Bus and its signed witness reaches node B
    //            over the mesh; a third signer then publishes a substituted
    //            head at the same catalog/seq, and B's witnessed install is
    //            refused by detect_divergence before any package file is copied.
    //   input:  three mesh nodes, a temp signed catalog package.
    //   output: A's install succeeds; B collects A's witness; B's install
    //            fails with a fork refusal and no destination directory.
    //   sideEffects: opens three loopback Zenoh sessions; temp dirs only.
    // test:catalog_witness_real_bus_fork_blocks_install:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn catalog_witness_real_bus_fork_blocks_install() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        let [sess_a, sess_b, sess_c] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/witness-bus");

        let state_a = mk_node("node-a", sess_a, &prefix);
        let state_b = mk_node("node-b", sess_b, &prefix);
        let state_c = mk_node("node-c", sess_c, &prefix);

        let states = [&state_a, &state_b, &state_c];
        for state in states {
            for peer in states {
                if state.server_name != peer.server_name {
                    state
                        .key_store
                        .insert(&peer.server_name, peer.signer.verifying_key_bytes());
                }
            }
        }

        // Subscribe every node's sink to the witness room BEFORE any publish:
        // a Zenoh put reaches only the subscribers declared at publication time.
        for state in states {
            state
                .cluster
                .as_ref()
                .expect("mesh node has a cluster")
                .sink_for(WITNESS_ROOM_ID)
                .await
                .expect("witness room sink");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;

        let hub_a = Arc::new(HubState::new(state_a.clone()));
        let hub_b = Arc::new(HubState::new(state_b.clone()));
        let hub_c = Arc::new(HubState::new(state_c.clone()));

        let base = temp_base("real_bus");
        let publisher = generate_key();
        let fx = build_catalog(&base, "1.0.0", "@v1:localhost", "test-key-1", &publisher);
        let index = CatalogIndex::load(&fx.index_path).expect("catalog index loads");

        let node_a = generate_key();
        let id_a = node_key_id(&node_a.verifying_key());
        let node_b = generate_key();
        let id_b = node_key_id(&node_b.verifying_key());
        let node_c = generate_key();
        let id_c = node_key_id(&node_c.verifying_key());

        let room_a = BusWitnessRoom::new(hub_a.clone());
        let room_b = BusWitnessRoom::new(hub_b.clone());
        let room_c = BusWitnessRoom::new(hub_c.clone());

        // Node A installs over the real Bus: publishes its signed head
        // witness, sees no divergence, and copies the package.
        let plugins_a = base.join("plugins-a");
        let installed = hub_a
            .clone()
            .install_plugin_witnessed(
                &fx.package_dir,
                &plugins_a,
                &index,
                |_| true,
                "demo",
                "sha256:head-a",
                1,
                &node_a,
                &id_a,
            )
            .expect("first witnessed install over the real Bus succeeds");
        assert!(
            installed.destination.join("manifest.toml").is_file(),
            "installed package files are on disk"
        );

        // Node B must collect A's witness from the room over the mesh. A lost
        // first put (subscription still propagating) is retried by republishing
        // the SAME head/seq, which is a harmless duplicate for the protocol.
        let mut saw_a = false;
        for _ in 0..25 {
            hub_b.drain_cluster().await;
            let ws = collect_valid_witnesses(&room_b).expect("witness room read");
            if ws.iter().any(|w| w.head == "sha256:head-a") {
                saw_a = true;
                break;
            }
            let _ = publish_witness(&room_a, &node_a, &id_a, "demo", "sha256:head-a", 1);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(
            saw_a,
            "node-b must collect node-a's signed witness over the real Bus"
        );

        // Third signer with a SUBSTITUTED head at the same catalog id and seq:
        // a forked catalog history published into the shared room.
        let mut saw_c = false;
        for _ in 0..25 {
            let _ = publish_witness(&room_c, &node_c, &id_c, "demo", "sha256:head-c-sub", 1);
            hub_b.drain_cluster().await;
            let ws = collect_valid_witnesses(&room_b).expect("witness room read");
            if ws.iter().any(|w| w.head == "sha256:head-c-sub") {
                saw_c = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(saw_c, "node-b must collect node-c's witness over the real Bus");

        // Node B installs on the forked room: its own witness is published,
        // then detect_divergence refuses before install_package copies.
        let plugins_b = base.join("plugins-b");
        let err = hub_b
            .clone()
            .install_plugin_witnessed(
                &fx.package_dir,
                &plugins_b,
                &index,
                |_| true,
                "demo",
                "sha256:head-b",
                1,
                &node_b,
                &id_b,
            )
            .expect_err("a forked witness history must block the install");
        assert!(
            err.to_string().contains("fork"),
            "expected fork refusal, got: {err}"
        );
        assert!(
            !plugins_b.join("demo").exists(),
            "no package files may be copied on witness fork"
        );

        let _ = std::fs::remove_dir_all(&base);
    }
}
