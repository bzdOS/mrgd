// carriers.rs — replaceable-carrier config per contracts (g)/(d').
//
// WHY IT EXISTS. The node code is carrier-blind; the endpoint strings it opens
// the zenoh session with are the whole carrier decision. This module maps one
// carrier config — a JSON/JSON5 list of {kind:"wifi-scout"|"stub", addr,
// node_id, pub} — to the (connect, listen) zenoh endpoint lists, so swapping
// the carrier is swapping the entry, not the code. wifi-scout → a scout/
// locator (LinkManagerMulticastScout is already wired in
// vendor/zenoh-link-patched, no link crate to write); stub → a plain tcp/ on
// 127.0.0.1, the second kind the contract's replaceability test needs.
// tor is here as the OUTBOUND CLIENT HALF only: a tor entry is always
// dialled (the mailbox/relay .onion is always on, the node is outbound
// only); a tor entry naming this node's own id is refused, because serving
// an onion of our own (the server half) is not implemented. An unknown kind
// is refused, not guessed.
//
// WHAT IT DOES NOT DO. It opens nothing. The caller applies the two lists to
// a zenoh::Config. Without a carrier config the node behaves exactly as
// before: MATRIX_HS_ZENOH_CONNECT/LISTEN pass through untouched.
//
// ENV. MATRIX_HS_CARRIERS carries the list (JSON; JSON5 comments accepted by
// zenoh's own parser are stripped here). Unset or blank = no carriers, the
// previous CONNECT/LISTEN behaviour is unchanged.

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CarrierEntry {
    pub kind: String,
    pub addr: String,
    pub node_id: String,
    /// Wire name of the announcement public key (contract d'): carried verbatim, not
    /// consulted by the mapper.
    #[serde(rename = "pub")]
    pub pubkey: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CarrierMap {
    pub connect: Vec<String>,
    pub listen: Vec<String>,
}

// carriers_from_lookup:start
//   purpose: Read MATRIX_HS_CARRIERS through a lookup closure into entries.
//   input:  get: name -> Option<value>
//   output: None when unset/blank (no carriers), Some(entries) otherwise
//   sideEffects: none
// carriers_from_lookup:end
pub fn carriers_from_lookup<F>(get: F) -> Option<Vec<CarrierEntry>>
where
    F: Fn(&str) -> Option<String>,
{
    let raw = get("MATRIX_HS_CARRIERS")?;
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    parse_carriers(raw).ok()
}

// parse_carriers:start
//   purpose: Parse the carrier JSON list into entries.
//   input:  raw JSON text: [{kind,addr,node_id,pub}]
//   output: Ok(entries) or Err naming the first bad entry
//   sideEffects: none
// parse_carriers:end
pub fn parse_carriers(raw: &str) -> Result<Vec<CarrierEntry>, String> {
    let stripped = strip_json5_comments(raw);
    let v: serde_json::Value =
        serde_json::from_str(&stripped).map_err(|e| format!("MATRIX_HS_CARRIERS: not a JSON list: {e}"))?;
    let arr = v.as_array().ok_or("MATRIX_HS_CARRIERS: top level must be a list")?;
    let mut out = Vec::with_capacity(arr.len());
    for (i, e) in arr.iter().enumerate() {
        let field = |name: &str| {
            e.get(name)
                .and_then(|x| x.as_str())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| format!("MATRIX_HS_CARRIERS[{i}]: missing {name:?}"))
        };
        out.push(CarrierEntry {
            kind: field("kind")?,
            addr: field("addr")?,
            node_id: field("node_id")?,
            pubkey: field("pub")?,
        });
    }
    Ok(out)
}

// strip_json5_comments:start
//   purpose: Strip // and /* */ comments so JSON5-style configs parse as JSON.
//   input:  raw text
//   output: text without comments (string literals preserved)
//   sideEffects: none
// strip_json5_comments:end
pub fn strip_json5_comments(raw: &str) -> String {
    let b = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut i = 0;
    let mut in_str = false;
    while i < b.len() {
        let c = b[i] as char;
        if in_str {
            out.push(c);
            if c == '\\' && i + 1 < b.len() {
                out.push(b[i + 1] as char);
                i += 2;
                continue;
            }
            if c == '"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if c == '"' {
            in_str = true;
            out.push(c);
            i += 1;
            continue;
        }
        if c == '/' && i + 1 < b.len() {
            let n = b[i + 1] as char;
            if n == '/' {
                while i < b.len() && (b[i] as char) != '\n' {
                    i += 1;
                }
                continue;
            }
            if n == '*' {
                i += 2;
                while i + 1 < b.len() && !((b[i] as char) == '*' && (b[i + 1] as char) == '/') {
                    i += 1;
                }
                i += 2;
                continue;
            }
        }
        out.push(c);
        i += 1;
    }
    out
}

// map_carriers:start
//   purpose: Map carrier entries to zenoh (connect, listen) endpoint lists. The table may
//            be shared by the whole mesh: every node derives its own ends from node_id.
//            wifi-scout entries (deduped by addr) are always joined (listen); a stub
//            entry with this node's id is listened on, any other node's is dialled;
//            a tor entry is always dialled (outbound client half), whatever its id.
//   input:  entries; this node's id (MATRIX_HS_NODE_ID); the scout PSK in base64, when
//           the run carries one (BSDOS_SCOUT_PSK — inlined exactly like mesh-up.sh
//           does today; without it the locator carries no PSK and the link reads
//           BSDOS_SCOUT_PSK itself or refuses with "scout PSK missing")
//   output: Ok(CarrierMap) or Err on unknown kind / non-multicast scout group /
//           non-loopback stub
//   sideEffects: none
// map_carriers:end
pub fn map_carriers(
    entries: &[CarrierEntry],
    node_id: &str,
    psk_b64: Option<&str>,
) -> Result<CarrierMap, String> {
    let mut map = CarrierMap::default();
    for e in entries {
        match e.kind.as_str() {
            "wifi-scout" => {
                let group = e.addr.trim();
                let mut parts = group.splitn(2, ':');
                let host = parts.next().unwrap_or("");
                let port = parts.next().ok_or_else(|| {
                    format!("wifi-scout addr {group:?} must be group:port")
                })?;
                let ip: std::net::IpAddr = host
                    .parse()
                    .map_err(|_| format!("wifi-scout addr {group:?} is not an IP:port"))?;
                let multicast = match ip {
                    std::net::IpAddr::V4(v4) => v4.is_multicast(),
                    std::net::IpAddr::V6(v6) => v6.is_multicast(),
                };
                if !multicast {
                    return Err(format!("wifi-scout addr {group:?} must be a multicast group"));
                }
                let mut loc = format!("scout/{group}");
                if let Some(psk) = psk_b64.map(str::trim).filter(|s| !s.is_empty()) {
                    loc.push_str(&format!("#scout_psk_base64={psk}"));
                }
                loc.push_str(";iface=127.0.0.1;bind=127.0.0.1:");
                loc.push_str(port);
                if !map.listen.contains(&loc) {
                    map.listen.push(loc);
                }
            }
            "stub" => {
                let addr = e.addr.trim();
                let host = addr.split(':').next().unwrap_or("");
                if !matches!(host, "127.0.0.1" | "::1" | "localhost") {
                    return Err(format!("stub addr {addr:?} must be loopback (127.0.0.1)"));
                }
                if e.node_id == node_id {
                    push_unique(&mut map.listen, format!("tcp/{addr}"));
                } else {
                    push_unique(&mut map.connect, format!("tcp/{addr}"));
                }
            }
            "tor" => {
                let addr = e.addr.trim();
                let (host, port) = addr.rsplit_once(':').ok_or_else(|| {
                    format!("tor addr {addr:?} must be host:port")
                })?;
                if !host.ends_with(".onion") || host == ".onion" {
                    return Err(format!("tor addr {addr:?} must name a .onion host"));
                }
                if port.parse::<u16>().is_err() {
                    return Err(format!("tor addr {addr:?} has a bad port"));
                }
                if e.node_id == node_id {
                    return Err(format!(
                        "tor entry names this node's own id, but the server half \
                         (publishing an onion service) is not implemented"
                    ));
                }
                push_unique(&mut map.connect, format!("tor/{addr}"));
            }
            other => {
                return Err(format!("unknown carrier kind {other:?} (want wifi-scout|stub|tor)"));
            }
        }
    }
    Ok(map)
}

// push_unique:start
//   purpose: Push a string unless already present (shared tables repeat addrs).
// push_unique:end
fn push_unique(list: &mut Vec<String>, v: String) {
    if !list.contains(&v) {
        list.push(v);
    }
}

// merged_endpoints:start
//   purpose: Merge the legacy CONNECT/LISTEN env lists with the carrier-mapped ones.
//            Without a carrier config the two env lists pass through untouched
//            (the default before carriers existed).
//   input:  connect, listen: the raw env lists (comma-separated, maybe None);
//            mapped: the carrier map, maybe None
//   output: (connect, listen) as endpoint vecs, deduped, order kept
//   sideEffects: none
// merged_endpoints:end
pub fn merged_endpoints(
    connect: Option<&str>,
    listen: Option<&str>,
    mapped: Option<&CarrierMap>,
) -> (Vec<String>, Vec<String>) {
    let mut c: Vec<String> = connect
        .map(|s| s.split(',').map(|e| e.trim().to_string()).filter(|e| !e.is_empty()).collect())
        .unwrap_or_default();
    let mut l: Vec<String> = listen
        .map(|s| s.split(',').map(|e| e.trim().to_string()).filter(|e| !e.is_empty()).collect())
        .unwrap_or_default();
    if let Some(m) = mapped {
        for e in &m.connect {
            push_unique(&mut c, e.clone());
        }
        for e in &m.listen {
            push_unique(&mut l, e.clone());
        }
    }
    (c, l)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_of(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(k, x)| (k.to_string(), x.to_string())).collect()
    }

    // unset_carriers_is_none:start
    //   purpose: Unset or blank MATRIX_HS_CARRIERS means no carriers (old path).
    // unset_carriers_is_none:end
    #[test]
    fn unset_carriers_is_none() {
        let v = env_of(&[("MATRIX_HS_SERVER_NAME", "x")]);
        let get = |k: &str| v.iter().find(|(a, _)| a == k).map(|(_, b)| b.clone());
        assert!(carriers_from_lookup(get).is_none());
        let v = env_of(&[("MATRIX_HS_CARRIERS", "   ")]);
        let get = |k: &str| v.iter().find(|(a, _)| a == k).map(|(_, b)| b.clone());
        assert!(carriers_from_lookup(get).is_none());
    }

    // entries_map_to_scout_and_stub_endpoints:start
    //   purpose: A shared table maps per node: wifi-scout is always joined (listen),
    //            a stub entry is listen for its own node_id and connect for the rest.
    // entries_map_to_scout_and_stub_endpoints:end
    #[test]
    fn entries_map_to_scout_and_stub_endpoints() {
        let raw = r#"[
          {"kind":"wifi-scout","addr":"239.255.42.98:7447","node_id":"node-a","pub":"AAA"},
          {"kind":"wifi-scout","addr":"239.255.42.98:7447","node_id":"node-b","pub":"BBB"},
          {"kind":"stub","addr":"127.0.0.1:7450","node_id":"node-a","pub":"AAA"}
        ]"#;
        let entries = parse_carriers(raw).unwrap();
        assert_eq!(entries.len(), 3);
        let a = map_carriers(&entries, "node-a", Some("PSK")).unwrap();
        assert_eq!(
            a.listen,
            vec![
                "scout/239.255.42.98:7447#scout_psk_base64=PSK;iface=127.0.0.1;bind=127.0.0.1:7447",
                "tcp/127.0.0.1:7450",
            ]
        );
        assert!(a.connect.is_empty());
        let c = map_carriers(&entries, "node-c", Some("PSK")).unwrap();
        assert_eq!(
            c.listen,
            vec!["scout/239.255.42.98:7447#scout_psk_base64=PSK;iface=127.0.0.1;bind=127.0.0.1:7447"]
        );
        assert_eq!(c.connect, vec!["tcp/127.0.0.1:7450"]);
    }

    // carriers_round_trip_as_invite_field:start
    //   purpose: A carrier table survives serde unchanged (wire name "pub" for pubkey), so
    //            it can ride an invite and be mapped by the receiver exactly as the sender
    //            configured it.
    // carriers_round_trip_as_invite_field:end
    #[test]
    fn carriers_round_trip_as_invite_field() {
        let raw = r#"[
          {"kind":"wifi-scout","addr":"239.255.42.98:7447","node_id":"node-a","pub":"AAA"},
          {"kind":"stub","addr":"127.0.0.1:7450","node_id":"node-b","pub":"BBB"}
        ]"#;
        let entries = parse_carriers(raw).unwrap();
        let encoded = serde_json::to_string(&entries).unwrap();
        let decoded: Vec<CarrierEntry> = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, entries);
        assert!(encoded.contains("\"pub\":\"AAA\""), "{encoded}");
    }

    // merge_keeps_the_old_vars_untouched_without_carriers:start
    //   purpose: Without a carrier map the legacy lists pass through as before.
    // merge_keeps_the_old_vars_untouched_without_carriers:end
    #[test]
    fn merge_keeps_the_old_vars_untouched_without_carriers() {
        let (c, l) = merged_endpoints(Some("tcp/127.0.0.1:7449"), Some("tcp/127.0.0.1:7448"), None);
        assert_eq!(c, vec!["tcp/127.0.0.1:7449"]);
        assert_eq!(l, vec!["tcp/127.0.0.1:7448"]);
        let (c, l) = merged_endpoints(None, None, None);
        assert!(c.is_empty() && l.is_empty());
    }

    // tor_maps_to_connect_only:start
    //   purpose: A tor entry for a foreign node is dialled (connect list, deduped);
    //            a tor entry for this node's own id and a non-.onion addr are refused.
    // tor_maps_to_connect_only:end
    #[test]
    fn tor_maps_to_connect_only() {
        let raw = r#"[
          {"kind":"tor","addr":"mailboxbox8xkq.onion:7447","node_id":"node-a","pub":"AAA"},
          {"kind":"tor","addr":"mailboxbox8xkq.onion:7447","node_id":"node-a","pub":"AAA"}
        ]"#;
        let entries = parse_carriers(raw).unwrap();
        let m = map_carriers(&entries, "node-c", None).unwrap();
        assert_eq!(m.connect, vec!["tor/mailboxbox8xkq.onion:7447"]);
        assert!(m.listen.is_empty());

        let own = vec![CarrierEntry {
            kind: "tor".into(),
            addr: "mailboxbox8xkq.onion:7447".into(),
            node_id: "node-c".into(),
            pubkey: "p".into(),
        }];
        let err = map_carriers(&own, "node-c", None).unwrap_err();
        assert!(err.contains("server half"), "{err}");

        let bad = vec![CarrierEntry {
            kind: "tor".into(),
            addr: "10.0.0.1:7447".into(),
            node_id: "node-a".into(),
            pubkey: "p".into(),
        }];
        let err = map_carriers(&bad, "node-c", None).unwrap_err();
        assert!(err.contains(".onion"), "{err}");
    }

    // guards_reject_bad_carriers:start
    //   purpose: Unknown kinds, non-multicast scout groups and non-loopback stubs are refused.
    // guards_reject_bad_carriers:end
    #[test]
    fn guards_reject_bad_carriers() {
        let bad_kind = vec![CarrierEntry {
            kind: "tor-onion".into(),
            addr: "x".into(),
            node_id: "n".into(),
            pubkey: "p".into(),
        }];
        assert!(map_carriers(&bad_kind, "n", None).is_err());
        let bad_group = vec![CarrierEntry {
            kind: "wifi-scout".into(),
            addr: "192.0.2.1:7447".into(),
            node_id: "n".into(),
            pubkey: "p".into(),
        }];
        assert!(map_carriers(&bad_group, "n", None).is_err());
        let bad_stub = vec![CarrierEntry {
            kind: "stub".into(),
            addr: "198.51.100.7:7448".into(),
            node_id: "n".into(),
            pubkey: "p".into(),
        }];
        assert!(map_carriers(&bad_stub, "n", None).is_err());
    }
}
