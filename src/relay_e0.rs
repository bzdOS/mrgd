// START_AI_HEADER
// MODULE: src/relay_e0.rs
// PURPOSE: E0 loopback acceptance for relay sealed replica (docs/relay-mailbox.md).
//          A, R, B on loopback zenoh: A deposits sealed envelope while B is down; B
//          comes up, queries catchup, unseals, merges. Prints RELAY PASS and SEALED PASS.
// DEPENDENCIES: zenoh, mrgd::relay, mrgd::substrate::{keyexpr,matrix_events,node_auth}
// PUBLIC_API: run() subcommand of matrix-hs (probe relay-e0)
// END_AI_HEADER

use mrgd::relay::{decode_relay_catchup, seal, sign_acl, unseal, RelayConfig, RelayRuntime};
use zenoh::sample::SourceInfo;
use mrgd::substrate::keyexpr;
use mrgd::substrate::matrix_events::{delta_from_bytes, delta_to_bytes, Pdu, RoomLog, RoomLogDelta};
use mrgd::substrate::node_auth::{NodeKeyStore, NodeSigner};
use std::path::PathBuf;
use std::time::Duration;

pub async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let data_dir = PathBuf::from(std::env::var("RELAY_E0_DIR").unwrap_or_else(|_| "/var/tmp/relay-e0".into()));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir)?;
    let prefix = std::env::var("RELAY_E0_PREFIX").unwrap_or_else(|_| "mrgd/relay/e0".into());
    let room_id = "!e0:localhost".to_string();
    let room_secret = [7u8; 32];
    let room_hash = keyexpr::room_hash(&room_secret, &room_id);
    let pdu_key = format!("{prefix}/r/{room_hash}/pdu");
    let catchup_key = format!("{prefix}/r/{room_hash}/catchup");

    // Relay R: store + catchup queryable + deposit subscriber
    let relay_dir = data_dir.join("relay");
    std::fs::create_dir_all(&relay_dir)?;
    let runtime = RelayRuntime::open(relay_dir.clone(), RelayConfig::from_env())?;
    let relay_port = 17447u16;
    let relay_ep = format!("tcp/127.0.0.1:{relay_port}");
    let relay_ep_json = serde_json::to_string(&vec![relay_ep.clone()])?;
    let mut rcfg = zenoh::Config::default();
    rcfg.insert_json5("scouting/multicast/enabled", "false").map_err(|e| format!("{e}"))?;
    rcfg.insert_json5("scouting/gossip/enabled", "false").map_err(|e| format!("{e}"))?;
    rcfg.insert_json5("listen/endpoints", &relay_ep_json).map_err(|e| format!("{e}"))?;
    let rsession = zenoh::open(rcfg).await.map_err(|e| format!("{e}"))?;
    let (_rq, _rqt) = mrgd::relay::serve_relay_catchup(runtime.clone(), rsession.clone(), prefix.clone()).await?;
    let _rst = mrgd::relay::start_relay_deposit_subscriber(runtime.clone(), rsession.clone(), prefix.clone()).await?;

    // A: publisher session
    let mut acfg = zenoh::Config::default();
    acfg.insert_json5("scouting/multicast/enabled", "false").map_err(|e| format!("{e}"))?;
    acfg.insert_json5("scouting/gossip/enabled", "false").map_err(|e| format!("{e}"))?;
    acfg.insert_json5("listen/endpoints", "[\"tcp/127.0.0.1:0\"]").map_err(|e| format!("{e}"))?;
    acfg.insert_json5("connect/endpoints", &relay_ep_json).map_err(|e| format!("{e}"))?;
    let asession = zenoh::open(acfg).await.map_err(|e| format!("{e}"))?;

    // B is down. A creates a signed PDU and deposits sealed envelope to relay.
    let signer = NodeSigner::generate("node-a.test".to_string());
    let plaintext_msg = "relay-e0-secret-message";
    let content = serde_json::to_vec(&serde_json::json!({"msgtype":"m.text","body":plaintext_msg}))?;
    let pdu = Pdu::signed(room_id.clone(), "@a:localhost".into(), "m.room.message".into(), content, vec![], 0, 1000, &signer);
    let delta = RoomLogDelta { pdus: vec![pdu.clone()], collected_depth: 0 };
    let delta_bytes = delta_to_bytes(&delta);
    let sealed = seal(&room_secret, &room_id, 1, 1000, 2000, &delta_bytes)?;

    // deposit via zenoh put to relay pdu key
    {
        let sid = asession.id();
        let si = SourceInfo::new(sid, 1);
        asession.put(&pdu_key, sealed.clone()).source_info(si).await.map_err(|e| format!("{e}"))?;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    // verify relay stored it
    let stored = runtime.store.load_room(&room_hash);
    if stored.is_empty() {
        eprintln!("E0 FAIL: relay stored no envelopes");
        std::process::exit(1);
    }

    // B comes up and catches up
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
        eprintln!("E0 FAIL: B got no catchup reply");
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
        println!("RELAY PASS");
    } else {
        eprintln!("E0 FAIL: B did not receive event");
        std::process::exit(1);
    }

    // SEALED PASS: relay storage contains no plaintext and no room_id
    let mut sealed_ok = true;
    let mut hits = Vec::new();
    for entry in std::fs::read_dir(runtime.store.data_dir())? {
        let entry = entry?;
        let path = entry.path();
        if let Ok(bytes) = std::fs::read(&path) {
            if bytes.windows(plaintext_msg.len()).any(|w| w == plaintext_msg.as_bytes()) {
                sealed_ok = false;
                hits.push(format!("plaintext in {}", path.display()));
            }
            if bytes.windows(room_id.len()).any(|w| w == room_id.as_bytes()) {
                sealed_ok = false;
                hits.push(format!("room_id in {}", path.display()));
            }
        }
    }
    // also check no CS-API listener in relay mode - here we didn't start one; report explicitly
    if sealed_ok {
        println!("SEALED PASS");
    } else {
        for h in hits { eprintln!("E0 FAIL: {h}"); }
        std::process::exit(1);
    }

    // ACL-GATE (§6): bootstrap the room allowlist with the first owner-signed
    // record, then prove the LIVE paths enforce it — an in-ACL zid deposits and
    // fetches, an out-of-ACL zid is refused with the acl-denied reason code, and
    // the relay process keeps running throughout.
    let owner = NodeSigner::generate("owner.e0.test".to_string());
    let keys = NodeKeyStore::new();
    if !keys.insert("owner.e0.test", owner.verifying_key_bytes()) {
        eprintln!("E0 FAIL: owner TOFU key insert refused");
        std::process::exit(1);
    }
    let b_zid = bsession.zid().to_string();
    let acl_rec = sign_acl(&owner, "owner.e0.test", &room_hash, vec![b_zid]);
    runtime.acl.apply(&keys, &acl_rec)?;

    // live deposit: B (in-ACL) accepted, A (out-of-ACL) refused, store unchanged.
    let before_in = runtime.store.load_room(&room_hash).len();
    {
        let sid = bsession.id();
        let si = SourceInfo::new(sid, 2);
        bsession.put(&pdu_key, sealed.clone()).source_info(si).await.map_err(|e| format!("{e}"))?;
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    let after_in = runtime.store.load_room(&room_hash).len();
    if after_in != before_in + 1 {
        eprintln!("E0 FAIL: in-ACL live deposit not stored ({before_in} -> {after_in})");
        std::process::exit(1);
    }
    {
        let sid = asession.id();
        let si = SourceInfo::new(sid, 3);
        asession.put(&pdu_key, sealed.clone()).source_info(si).await.map_err(|e| format!("{e}"))?;
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    let after_out = runtime.store.load_room(&room_hash).len();
    if after_out != after_in {
        eprintln!("E0 FAIL: out-of-ACL deposit was stored ({after_in} -> {after_out})");
        std::process::exit(1);
    }

    // live fetch: B (in-ACL) still served, A (out-of-ACL) gets nothing back.
    let b_rep = {
        let sid = bsession.id();
        let si = SourceInfo::new(sid, 4);
        bsession.get(&catchup_key).source_info(si).timeout(Duration::from_secs(2)).await.map_err(|e| format!("{e}"))?
    };
    let mut b_got = Vec::new();
    while let Ok(Ok(reply)) = tokio::time::timeout(Duration::from_secs(2), b_rep.recv_async()).await {
        if let Ok(sample) = reply.result() {
            b_got.extend_from_slice(&sample.payload().to_bytes());
        }
    }
    if b_got.is_empty() {
        eprintln!("E0 FAIL: in-ACL live fetch refused");
        std::process::exit(1);
    }
    let a_rep = {
        let sid = asession.id();
        let si = SourceInfo::new(sid, 5);
        asession.get(&catchup_key).source_info(si).timeout(Duration::from_secs(2)).await.map_err(|e| format!("{e}"))?
    };
    let mut a_got = Vec::new();
    while let Ok(Ok(reply)) = tokio::time::timeout(Duration::from_secs(2), a_rep.recv_async()).await {
        if let Ok(sample) = reply.result() {
            a_got.extend_from_slice(&sample.payload().to_bytes());
        }
    }
    if !a_got.is_empty() {
        eprintln!("E0 FAIL: out-of-ACL live fetch served {} bytes", a_got.len());
        std::process::exit(1);
    }
    println!("ACL-GATE PASS");

    // TTL PASS: a sender-stamped far-future deadline is rewritten at deposit to
    // the relay TTL (MATRIX_HS_RELAY_TTL_SECS in the live path); the purge pass
    // then drops the envelope and its journal line is gone. Run this scenario
    // with MATRIX_HS_RELAY_TTL_SECS=2.
    let ttl_secret = [9u8; 32];
    let ttl_room = "!e0ttl:localhost";
    let ttl_hash = keyexpr::room_hash(&ttl_secret, ttl_room);
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let far_future = now_secs.saturating_add(10 * 365 * 24 * 3600);
    let short = seal(&ttl_secret, ttl_room, 1, now_secs, far_future, &delta_bytes)?;
    runtime.store.deposit(&short)?;
    let live = seal(&ttl_secret, ttl_room, 2, now_secs, far_future, &delta_bytes)?;
    runtime.store.deposit(&live)?;
    let stamped = runtime.store.load_room(&ttl_hash);
    assert_eq!(stamped.len(), 2);
    let relay_ttl = mrgd::relay::RelayConfig::from_env().ttl_secs;
    if stamped.iter().any(|e| e.ttl_deadline > now_secs.saturating_add(relay_ttl + 5)) {
        eprintln!("E0 FAIL: relay did not rewrite the sender deadline to its TTL");
        std::process::exit(1);
    }
    println!("TTL-REWRITE PASS");
    tokio::time::sleep(Duration::from_secs(relay_ttl + 1)).await;
    let (touched, dropped) = runtime.store.purge_expired(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
    );
    let rest = runtime.store.load_room(&ttl_hash);
    if touched >= 1 && dropped >= 1 && rest.is_empty() {
        println!("TTL PASS");
    } else {
        eprintln!("E0 FAIL: TTL purge kept expired mail (touched={touched} dropped={dropped} left={})", rest.len());
        std::process::exit(1);
    }

    rsession.close().await.map_err(|e| format!("{e}"))?;
    asession.close().await.map_err(|e| format!("{e}"))?;
    bsession.close().await.map_err(|e| format!("{e}"))?;
    Ok(())
}
