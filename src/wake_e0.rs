// START_AI_HEADER
// MODULE: src/wake_e0.rs
// PURPOSE: E0 loopback acceptance for wake-mailbox.
//          Sender deposits sealed envelope while recipient is down; relay sends
//          wake push to mock gateway; recipient wakes, catches up.
//          Prints WAKE PASS and CATCHUP PASS.
// DEPENDENCIES: mrgd::relay, mrgd::substrate::{keyexpr,matrix_events,node_auth}, zenoh
// PUBLIC_API: run() subcommand of matrix-hs (probe wake-e0)
// END_AI_HEADER

use mrgd::relay::{decode_relay_catchup, seal, unseal, RelayConfig, RelayRuntime};
use mrgd::substrate::keyexpr;
use mrgd::substrate::matrix_events::{delta_from_bytes, delta_to_bytes, Pdu, RoomLog, RoomLogDelta};
use mrgd::substrate::node_auth::NodeSigner;
use std::path::PathBuf;
use std::sync::Arc;
use mrgd_core::sync::Mutex;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zenoh::sample::SourceInfo;

pub async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let data_dir = PathBuf::from(std::env::var("WAKE_E0_DIR").unwrap_or_else(|_| "/var/tmp/wake-e0".into()));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir)?;

    let prefix = std::env::var("WAKE_E0_PREFIX").unwrap_or_else(|_| "mrgd/wake/e0".into());
    let room_id = "!wake:localhost".to_string();
    let room_secret = [7u8; 32];
    let room_hash = keyexpr::room_hash(&room_secret, &room_id);
    let pdu_key = format!("{prefix}/r/{room_hash}/pdu");
    let catchup_key = format!("{prefix}/r/{room_hash}/catchup");

    // Mock push gateway on loopback: records whether it received a POST /wake
    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("mock gateway port");
    let mock_port = mock_listener.local_addr().unwrap().port();
    let mock_url = format!("http://127.0.0.1:{mock_port}/wake");
    let mock_received: Arc<Mutex<bool>> = Arc::new(Mutex::new(false));
    let mock_received_clone = mock_received.clone();

    let mock_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = mock_listener.accept().await {
            let received = mock_received_clone.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.contains("POST /wake") && req.contains("\r\n\r\n{}") {
                    *received.lock().unwrap() = true;
                }
                let response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Configure the relay wake URL before starting relay components
    unsafe {
        std::env::set_var("MATRIX_HS_WAKE_URL", &mock_url);
    }

    // Relay R: store + catchup queryable + deposit subscriber with wake hook
    let relay_dir = data_dir.join("relay");
    std::fs::create_dir_all(&relay_dir)?;
    let runtime = RelayRuntime::open(relay_dir.clone(), RelayConfig::from_env())?;
    let relay_port = 17449u16;
    let relay_ep = format!("tcp/127.0.0.1:{relay_port}");
    let relay_ep_json = serde_json::to_string(&vec![relay_ep.clone()])?;
    let mut rcfg = zenoh::Config::default();
    rcfg.insert_json5("scouting/multicast/enabled", "false").map_err(|e| format!("{e}"))?;
    rcfg.insert_json5("scouting/gossip/enabled", "false").map_err(|e| format!("{e}"))?;
    rcfg.insert_json5("listen/endpoints", &relay_ep_json).map_err(|e| format!("{e}"))?;
    let rsession = zenoh::open(rcfg).await.map_err(|e| format!("{e}"))?;
    let (_rq, _rqt) = mrgd::relay::serve_relay_catchup(runtime.clone(), rsession.clone(), prefix.clone()).await?;
    let _rst = mrgd::relay::start_relay_deposit_subscriber(runtime.clone(), rsession.clone(), prefix.clone()).await?;

    // A: sender session
    let mut acfg = zenoh::Config::default();
    acfg.insert_json5("scouting/multicast/enabled", "false").map_err(|e| format!("{e}"))?;
    acfg.insert_json5("scouting/gossip/enabled", "false").map_err(|e| format!("{e}"))?;
    acfg.insert_json5("listen/endpoints", "[\"tcp/127.0.0.1:0\"]").map_err(|e| format!("{e}"))?;
    acfg.insert_json5("connect/endpoints", &relay_ep_json).map_err(|e| format!("{e}"))?;
    let asession = zenoh::open(acfg).await.map_err(|e| format!("{e}"))?;

    // Recipient B is down. A deposits sealed envelope to relay mailbox.
    let signer = NodeSigner::generate("node-a.test".to_string());
    let plaintext_msg = "wake-e0-secret-message";
    let content = serde_json::to_vec(&serde_json::json!({"msgtype":"m.text","body":plaintext_msg}))?;
    let pdu = Pdu::signed(room_id.clone(), "@a:localhost".into(), "m.room.message".into(), content, vec![], 0, 1000, &signer);
    let delta = RoomLogDelta { pdus: vec![pdu.clone()], collected_depth: 0 };
    let delta_bytes = delta_to_bytes(&delta);
    let sealed = seal(&room_secret, &room_id, 1, 1000, 2000, &delta_bytes)?;

    // Deposit via zenoh put to relay pdu key
    {
        let sid = asession.id();
        let si = SourceInfo::new(sid, 1);
        asession.put(&pdu_key, sealed.clone()).source_info(si).await.map_err(|e| format!("{e}"))?;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    // WAKE PASS: mock gateway received empty POST {} (no content/room_id)
    if *mock_received.lock().unwrap() {
        println!("WAKE PASS");
    } else {
        eprintln!("WAKE FAIL: mock gateway received no wake POST");
        std::process::exit(1);
    }

    // Verify relay stored the envelope
    let stored = runtime.store.load_room(&room_hash);
    if stored.is_empty() {
        eprintln!("WAKE FAIL: relay stored no envelopes");
        std::process::exit(1);
    }

    // B comes up and catches up via relay catch-up queryable
    let mut bcfg = zenoh::Config::default();
    bcfg.insert_json5("scouting/multicast/enabled", "false").map_err(|e| format!("{e}"))?;
    bcfg.insert_json5("scouting/gossip/enabled", "false").map_err(|e| format!("{e}"))?;
    bcfg.insert_json5("listen/endpoints", "[\"tcp/127.0.0.1:0\"]").map_err(|e| format!("{e}"))?;
    bcfg.insert_json5("connect/endpoints", &relay_ep_json).map_err(|e| format!("{e}"))?;
    let bsession = zenoh::open(bcfg).await.map_err(|e| format!("{e}"))?;

    let replies = {
        let sid = bsession.id();
        let si = SourceInfo::new(sid, 6);
        bsession.get(&catchup_key).source_info(si).timeout(Duration::from_secs(2)).await.map_err(|e| format!("{e}"))?
    };
    let mut got = Vec::new();
    while let Ok(Ok(reply)) = tokio::time::timeout(Duration::from_secs(2), replies.recv_async()).await {
        if let Ok(sample) = reply.result() {
            got.extend_from_slice(&sample.payload().to_bytes());
        }
    }
    if got.is_empty() {
        eprintln!("CATCHUP FAIL: B got no catchup reply");
        std::process::exit(1);
    }
    let envs = decode_relay_catchup(&got);
    let mut log = RoomLog::new();
    for env in envs {
        let env_bytes = env.encode()?;
        let plain = unseal(&room_secret, &env_bytes)?;
        if let Some(delta) = delta_from_bytes(&plain) {
            for p in delta.pdus {
                log.add(p);
            }
        }
    }
    let has = log.ordered().iter().any(|p| p.event_id == pdu.event_id);
    if has {
        println!("CATCHUP PASS");
    } else {
        eprintln!("CATCHUP FAIL: B did not receive event");
        std::process::exit(1);
    }

    rsession.close().await.map_err(|e| format!("{e}"))?;
    asession.close().await.map_err(|e| format!("{e}"))?;
    bsession.close().await.map_err(|e| format!("{e}"))?;
    Ok(())
}
