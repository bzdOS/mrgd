// MODULE: mrgd-core/src/test_util.rs
// PURPOSE: Shared test-only helpers that the substrate's own tests need: the
//          zenoh serialization lock and a private-mesh session opener.
//          Moved here from the server crate with the substrate split so a
//          substrate test compiles without the server crate.

#![allow(dead_code)]

pub static ZENOH_TEST_LOCK: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

// free_loopback_addr:start
//   purpose: One free loopback endpoint in zenoh's "tcp/host:port" form, for a test
//            that has to open its own sessions because the ORDER of the handshakes
//            is the thing under test (a peer that connects after the other side's
//            startup pass). `open_mesh` links its sessions as it opens them, so it
//            cannot express a late joiner.
//   input:  none
//   output: "tcp/127.0.0.1:<free port>"
//   sideEffects: binds and immediately releases a loopback port
// free_loopback_addr:end
pub fn free_loopback_addr() -> String {
    // The window before zenoh re-binds is negligible: every caller holds
    // ZENOH_TEST_LOCK, so nothing else in this process races for it.
    format!("tcp/127.0.0.1:{}", free_loopback_port())
}

// free_loopback_port:start
//   purpose: A port the OS says is free right now, as a bare number. Split out of
//            free_loopback_addr because one test needs the port itself: it builds its
//            own endpoint string with a transport prefix of its own (obfs), not tcp.
//   input:  none
//   output: u16 — a port that was bindable a moment ago
//   sideEffects: binds and immediately releases a loopback port
//
//   What "free" means, precisely, because callers now depend on it: the kernel had no
//   listener on this port at the moment of the probe. That is all it means — the port is
//   released again before the caller binds it, so anything else on the HOST can take it
//   in between. Callers that bind for real must therefore be prepared for "already in
//   use" and retry; see the obfs listener in cluster_test.rs.
// free_loopback_port:end
pub fn free_loopback_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("probe loopback port")
        .local_addr()
        .expect("loopback addr")
        .port()
}

// open_at:start
//   purpose: One Zenoh session on an explicit endpoint, optionally connected to
//            endpoints opened earlier. Same configuration as `open_mesh` — private
//            loopback mesh, multicast AND gossip scouting off — because a test that
//            scouted would merge with the deployed node and with other tests, and
//            then every assertion here would be about strangers.
//   input:  listen endpoint, endpoints to connect to
//   output: the session
//   sideEffects: binds the loopback port for the session's lifetime
// open_at:end
pub async fn open_at(listen: &str, connect: &[String]) -> zenoh::Session {
    assert_loopback_endpoint(listen);
    connect.iter().for_each(|c| assert_loopback_endpoint(c));
    let mut cfg = zenoh::Config::default();
    cfg.insert_json5("listen/endpoints", &format!("[\"{listen}\"]"))
        .expect("zenoh listen config");
    if !connect.is_empty() {
        let quoted: Vec<String> = connect.iter().map(|a| format!("\"{a}\"")).collect();
        cfg.insert_json5("connect/endpoints", &format!("[{}]", quoted.join(",")))
            .expect("zenoh connect config");
    }
    cfg.insert_json5("scouting/multicast/enabled", "false")
        .expect("zenoh scouting config");
    cfg.insert_json5("scouting/gossip/enabled", "false")
        .expect("zenoh gossip config");
    zenoh::open(cfg).await.expect("isolated zenoh session")
}

// assert_loopback_endpoint:start
//   purpose: Guard for the rule "a test may only listen on 127.0.0.1": panics unless the
//            endpoint is `<proto>/127.0.0.1:<port>[#config]`. Called by `open_at` for
//            every listen and connect endpoint, so no helper-built session can bind a
//            public interface (wildcard, [::], a LAN address) by accident.
//   input:  zenoh endpoint string
//   output: nothing; panics on a non-loopback host
//   sideEffects: none
// assert_loopback_endpoint:end
pub fn assert_loopback_endpoint(ep: &str) {
    let host_port = ep.split_once('/').map(|(_, r)| r).unwrap_or("");
    let host_port = host_port.split('#').next().unwrap_or("");
    let ok = host_port.starts_with("127.0.0.1:");
    assert!(ok, "test zenoh endpoint must be loopback (127.0.0.1), got {ep:?}");
}

// open_mesh:start
//   purpose: N Zenoh sessions that form a PRIVATE mesh: every session listens on
//            its own ephemeral loopback port and connects to the ports of the
//            sessions opened before it (full mesh, no transit-routing assumptions),
//            with multicast AND gossip scouting disabled so no participant outside
//            this call can join or be discovered. Replaces
//            `zenoh::open(Config::default())`, which relied on loopback multicast
//            scouting — and therefore merged the test mesh with whatever else was
//            scouting on the host (deployed matrix-hs node, the hubd queue
//            router), making ~4 cluster tests fail per run with a shifting set.
//            Explicit listen/connect is also what production does; tests now
//            exercise the same carrier shape.
//   input:  N, inferred from the destructuring pattern
//   output: N linked sessions, scouting off, on unique loopback ports
//   sideEffects: binds loopback ports for the sessions' lifetime
// open_mesh:end
pub async fn open_mesh<const N: usize>() -> [zenoh::Session; N] {
    let mut addrs: Vec<String> = Vec::with_capacity(N);
    let mut sessions: Vec<zenoh::Session> = Vec::with_capacity(N);
    for _ in 0..N {
        let addr = free_loopback_addr();
        sessions.push(open_at(&addr, &addrs).await);
        addrs.push(addr);
    }
    sessions
        .try_into()
        .unwrap_or_else(|_| panic!("open_mesh: internal size error"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // loopback_guard_accepts_loopback_only:start
    //   purpose: assert_loopback_endpoint accepts 127.0.0.1 endpoints (tcp and obfs) and panics on
    //            wildcard, hostname, public or empty ones.
    // loopback_guard_accepts_loopback_only:end
    #[test]
    fn loopback_guard_accepts_loopback_only() {
        assert_loopback_endpoint("tcp/127.0.0.1:0");
        assert_loopback_endpoint("obfs/127.0.0.1:7447#obfs_psk_base64=AAAA");
        for bad in ["tcp/[::]:0", "tcp/0.0.0.0:0", "tcp/192.0.2.1:7447", "tcp/localhost:1", ""] {
            assert!(
                std::panic::catch_unwind(|| assert_loopback_endpoint(bad)).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }
}
