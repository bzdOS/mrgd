// START_AI_HEADER
// MODULE: crates/runtime/src/bin/mrgd-hub-peer.rs
// PURPOSE: The node-to-node hub transfer as a program: the fleet node serves its
//          hub, another node is invited, joins and syncs.
// DEPENDENCIES: runtime::{hub_sync, hub_invite} (feature carrier)
// PUBLIC_API: mrgd-hub-peer invite|serve|join|sync
// END_AI_HEADER

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use runtime::hub_invite;
use runtime::hub_sync::{peer, HubSync};

const USAGE: &str = "usage:
  mrgd-hub-peer invite --state DIR --node SERVER --addr HOST:PORT --hub NAME [--kind stub] [--ttl SECS]
  mrgd-hub-peer serve  --state DIR --node SERVER --repo HUB --mailbox DIR --addr HOST:PORT [--kind stub]
  mrgd-hub-peer join   --dir HUB --node DEVICE --invite FILE
  mrgd-hub-peer sync   --dir HUB";

fn main() {
    if let Err(reason) = run() {
        eprintln!("mrgd-hub-peer: {reason}");
        std::process::exit(1);
    }
}

// run:start
//   purpose: Parse "verb --name value ..." and call the library.
//   input:  process arguments
//   output: Ok or one error line
//   sideEffects: per verb
// run:end
fn run() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let verb = args.next().ok_or(USAGE)?;
    let mut flags = HashMap::new();
    while let Some(name) = args.next() {
        let name = name.strip_prefix("--").ok_or(USAGE)?.to_string();
        flags.insert(name, args.next().ok_or(USAGE)?);
    }
    let flag = |name: &str| {
        flags
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| format!("--{name} is required\n{USAGE}"))
    };
    let kind = flags.get("kind").map(String::as_str).unwrap_or("stub");
    match verb.as_str() {
        "invite" => {
            let ttl = match flags.get("ttl") {
                Some(value) => value.parse().map_err(|_| "--ttl: not a number")?,
                None => 24 * 60 * 60,
            };
            println!(
                "{}",
                hub_invite::issue(
                    Path::new(flag("state")?),
                    flag("node")?,
                    kind,
                    flag("addr")?,
                    flag("hub")?,
                    ttl,
                )?
            );
        }
        "serve" => {
            let _server = peer::serve(
                Path::new(flag("state")?),
                flag("node")?,
                Path::new(flag("repo")?),
                Path::new(flag("mailbox")?),
                kind,
                flag("addr")?,
            )?;
            println!("serving");
            loop {
                std::thread::park();
            }
        }
        "join" => {
            let dir = Path::new(flag("dir")?);
            let invite = std::fs::read_to_string(flag("invite")?)
                .map_err(|e| format!("invite file: {e}"))?;
            let node = flag("node")?;
            let started = Instant::now();
            std::thread::scope(|scope| {
                let load = scope.spawn(|| peer::join(dir, node, &invite));
                let mut shown = 0;
                while !load.is_finished() {
                    if let Some((done, total)) = peer::progress(dir) {
                        if done * 10 / total.max(1) > shown {
                            shown = done * 10 / total.max(1);
                            println!(r#"{{"state":"syncing","done":{done},"total":{total}}}"#);
                        }
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                load.join().map_err(|_| "join failed".to_string())?
            })?;
            report("joined", started);
        }
        "sync" => {
            let started = Instant::now();
            let dir = Path::new(flag("dir")?);
            let outcome = HubSync::new(dir).sync();
            report(
                match &outcome {
                    Ok(status) => status.state(),
                    Err(_) => "offline",
                },
                started,
            );
            println!("unsent: {}", peer::unsent(dir)?);
            if let Some(verdict) = peer::verdict(dir) {
                println!("hub verdict: ok={} {}", verdict.ok, verdict.reason);
            }
            outcome?;
        }
        _ => return Err(USAGE.to_string()),
    }
    Ok(())
}

fn report(what: &str, started: Instant) {
    let (sent, received) = peer::traffic();
    println!(
        "{what}: {:.2} s, sent {sent} bytes, received {received} bytes",
        started.elapsed().as_secs_f64()
    );
}
