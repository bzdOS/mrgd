// START_AI_HEADER
// MODULE: matrix-hs/src/substrate/keyexpr.rs
// PURPOSE: One encoder/decoder for a room_id used as a Zenoh key-expression segment.
//
//          WHY THIS EXISTS: a room_id is opaque and may legally contain `#`, `?`, `*`
//          and `/`, all of which are FORBIDDEN in a Zenoh key expression (the router
//          answers `Invalid Key Expr`). The stand hit exactly that: a room with `#` in
//          its localpart made every per-room `subscribe` fail, and since a fresh
//          `initial /sync` walks all rooms, the whole sync failed with M_UNKNOWN —
//          while already-established sessions kept working, because an incremental sync
//          never touches the per-room subscriber.
//
//          WHAT IT DOES: percent-encodes every byte outside `[A-Za-z0-9-_]`, so a room
//          id becomes exactly ONE key segment whatever it contains. `%` itself is
//          encoded like any other byte, so the mapping is single-pass and cannot
//          double-encode. Decoding is the exact inverse, which is what lets a node read
//          a room id back out of an incoming key and compare it against its own map.
//
//          WHERE IT MUST BE APPLIED — both ends of every key, or the keys diverge:
//            * the request side  (query_keys) builds `<prefix>/<room>/<leaf>`;
//            * the subscribe side (sink_for) builds the per-room prefix;
//            * the reply side    (the queryables) answers with `<prefix>/<room>/<leaf>`;
//            * the parse side    (room_from_key) must DECODE, so the comparison against
//              local room ids is between two decoded strings.
//
// DEPENDENCIES: none (std only)
// PUBLIC_API: encode_segment, decode_segment, room_hash, room_pdu_key, room_catchup_key,
//             room_hash_from_key, room_hash_from_any_r_key
// END_AI_HEADER

/// Percent-encode one key segment: bytes outside `[A-Za-z0-9-_]` become `%XX`.
///
/// Single pass over the bytes, so a literal `%` in the input becomes `%25` and is never
/// mistaken for the start of an escape. Uppercase hex, because that is the canonical
/// spelling and it keeps the mapping byte-for-byte comparable across nodes.
pub fn encode_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.as_bytes() {
        let keep = b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_';
        if keep {
            out.push(*b as char);
        } else {
            out.push('%');
            out.push_str(&format!("{b:02X}"));
        }
    }
    out
}

/// Exact inverse of [`encode_segment`]. Invalid escapes are left as written rather than
/// dropped: a key this node did not write must not silently become some other room.
pub fn decode_segment(seg: &str) -> String {
    let bytes = seg.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            // Bytes, not a str slice: what follows '%' may be half a character.
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
            if let Some(v) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

// room_hash:start
//   purpose: Keyed, opaque room identifier for the selective-replication key layout.
//            base32_lower_nopad(HMAC-SHA256(room_secret, room_id))[..26]. A relay or
//            observer that knows or guesses a room_id cannot compute the key without the
//            secret (D-key / Q6, CONTRACTS v2).
//   input:  room_secret — per-room 32-byte secret shared only among members (carried in
//           the signed invite, stored with membership); room_id — the Matrix room id
//   output: 26-char base32-lowercase string (no padding)
//   sideEffects: none
// room_hash:end
pub fn room_hash(room_secret: &[u8], room_id: &str) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac =
        HmacSha256::new_from_slice(room_secret).expect("HMAC-SHA256 accepts any key length");
    mac.update(room_id.as_bytes());
    let digest = mac.finalize().into_bytes();
    base32_lower_nopad(&digest)[..26].to_string()
}

// base32_lower_nopad:start
//   purpose: RFC4648 base32, lowercase, no padding. Used for room hashes so the key
//            segment is hash-safe and stable across nodes.
//   input:  bytes
//   output: base32-lowercase string without '=' padding
//   sideEffects: none
// base32_lower_nopad:end
fn base32_lower_nopad(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut out = String::with_capacity((bytes.len() * 8).div_ceil(5));
    let mut buffer: u64 = 0;
    let mut bits: u32 = 0;
    for &b in bytes {
        buffer = (buffer << 8) | b as u64;
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            let idx = ((buffer >> bits) & 0x1f) as usize;
            out.push(ALPHABET[idx] as char);
        }
    }
    if bits > 0 {
        let idx = ((buffer << (5 - bits)) & 0x1f) as usize;
        out.push(ALPHABET[idx] as char);
    }
    out
}

// room_pdu_key:start
//   purpose: New-layout pdu key "<prefix>/r/<room_hash>/pdu".
//   input:  prefix, room_secret, room_id
//   output: key expression string
//   sideEffects: none
// room_pdu_key:end
pub fn room_pdu_key(prefix: &str, room_secret: &[u8], room_id: &str) -> String {
    format!("{prefix}/r/{}/pdu", room_hash(room_secret, room_id))
}

// room_catchup_key:start
//   purpose: New-layout catchup key "<prefix>/r/<room_hash>/catchup".
//   input:  prefix, room_secret, room_id
//   output: key expression string
//   sideEffects: none
// room_catchup_key:end
pub fn room_catchup_key(prefix: &str, room_secret: &[u8], room_id: &str) -> String {
    format!("{prefix}/r/{}/catchup", room_hash(room_secret, room_id))
}

// room_hash_from_key:start
//   purpose: Extract the room hash from a new-layout key "<prefix>/r/<hash>/<leaf>".
//            Returns None for keys that do not match the expected shape.
//   input:  key, prefix, leaf
//   output: Some(hash) or None
//   sideEffects: none
// room_hash_from_key:end
pub fn room_hash_from_key<'a>(key: &'a str, prefix: &str, leaf: &str) -> Option<&'a str> {
    let rest = key.strip_prefix(prefix)?.strip_prefix('/')?;
    let rest = rest.strip_prefix("r/")?;
    let hash = rest.strip_suffix(leaf)?.strip_suffix('/')?;
    if hash.is_empty() || hash.contains('/') || hash.len() != 26 {
        return None;
    }
    Some(hash)
}

// node_id_hash:start
//   purpose: Keyed, opaque node identifier for the per-node invite key (design section 6,
//            D-invite): HKDF-SHA256 as specified in "Ops epic 1223" of
//            docs/selective-replication.md — Extract with the per-node salt (the node id
//            itself), IKM = the cluster key material (MATRIX_HS_KEYS_PSK), then one
//            Expand block with the fixed info, truncated to 128 bits and base32-encoded.
//            The node id never appears in the key, and without the cluster key material
//            the hash cannot be recomputed by trying candidate node names.
//   input:  cluster_key — shared cluster key material (32 bytes from MATRIX_HS_KEYS_PSK);
//           node_id — the node's server name (the invitee's MXID domain)
//   output: 26-char base32-lowercase string (128 bits of output, no padding)
//   sideEffects: none
// node_id_hash:end
pub fn node_id_hash(cluster_key: &[u8], node_id: &str) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    const INFO: &[u8] = b"mrgd/node-id-hash/v1";
    let mut extract =
        HmacSha256::new_from_slice(node_id.as_bytes()).expect("HMAC-SHA256 accepts any key");
    extract.update(cluster_key);
    let prk = extract.finalize().into_bytes();
    let mut expand = HmacSha256::new_from_slice(&prk).expect("prk is 32 bytes");
    expand.update(INFO);
    expand.update(&[1u8]);
    let okm = expand.finalize().into_bytes();
    base32_lower_nopad(&okm[..16])[..26].to_string()
}

// node_invite_key:start
//   purpose: The always-subscribed per-node invite key "<prefix>/n/<node_id_hash>/invite"
//            (design section 6). Every node subscribes to its own; an inviter derives the
//            invitee's key from the invitee's server name and the shared cluster key
//            material.
//   input:  prefix — cluster key prefix; cluster_key — cluster key material;
//           node_id — the target node's server name
//   output: key expression string
//   sideEffects: none
// node_invite_key:end
pub fn node_invite_key(prefix: &str, cluster_key: &[u8], node_id: &str) -> String {
    format!("{prefix}/n/{}/invite", node_id_hash(cluster_key, node_id))
}

// node_invite_publish_key:start
//   purpose: Per-invite unique publication key (decision per-invite unique key +
//            wildcard subscription): the base per-node invite key plus a unique invite id
//            segment, so no two invites share a Zenoh key. The receiver subscribes to the
//            wildcard form (node_invite_wildcard) and catches every one of them.
//   input:  prefix, cluster_key, node_id, invite_id — opaque, slash-free unique token
//   output: key expression string
//   sideEffects: none
// node_invite_publish_key:end
pub fn node_invite_publish_key(
    prefix: &str,
    cluster_key: &[u8],
    node_id: &str,
    invite_id: &str,
) -> String {
    format!(
        "{}/{}",
        node_invite_key(prefix, cluster_key, node_id),
        invite_id
    )
}

// node_invite_wildcard:start
//   purpose: Wildcard subscription key for one node's invites: catches every per-invite
//            unique key published for that node, including ones that land after this
//            subscriber was declared.
//   input:  prefix, cluster_key, node_id
//   output: key expression string
//   sideEffects: none
// node_invite_wildcard:end
pub fn node_invite_wildcard(prefix: &str, cluster_key: &[u8], node_id: &str) -> String {
    format!("{}/{}", node_invite_key(prefix, cluster_key, node_id), "*")
}

// node_invite_from_key:start
//   purpose: Pull the node hash out of an invite key "<prefix>/n/<hash>/invite".
//   input:  key, prefix
//   output: Some(hash) or None for any other shape
//   sideEffects: none
// node_invite_from_key:end
pub fn node_invite_from_key<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = key.strip_prefix(prefix)?.strip_prefix('/')?;
    let rest = rest.strip_prefix("n/")?;
    // Per-invite keys append an extra segment after "/invite" (per-invite unique key +
    // wildcard subscription): accept both the base key and any "<base>/<invite_id>".
    let invite_pos = rest.find("/invite")?;
    let hash = &rest[..invite_pos];
    let after = &rest[invite_pos + "/invite".len()..];
    if !after.is_empty() && !after.starts_with('/') {
        return None;
    }
    if hash.is_empty() || hash.contains('/') {
        return None;
    }
    Some(hash)
}

// room_hash_from_pdu_key:start
//   purpose: Extract the room hash from any "<prefix>/r/<hash>/<...>" key (no leaf check
//            beyond structure). Useful for discovery/injection paths.
//   input:  key, prefix
//   output: Some((hash, tail)) where tail is the segment after hash (e.g. "pdu")
//   sideEffects: none
// room_hash_from_pdu_key:end
pub fn room_hash_from_any_r_key<'a>(key: &'a str, prefix: &str) -> Option<(&'a str, &'a str)> {
    let rest = key.strip_prefix(prefix)?.strip_prefix('/')?;
    let rest = rest.strip_prefix("r/")?;
    let slash = rest.find('/')?;
    let hash = &rest[..slash];
    let tail = &rest[slash + 1..];
    if hash.len() != 26 || hash.contains('/') || tail.is_empty() {
        return None;
    }
    Some((hash, tail))
}

#[cfg(test)]
mod tests {
    use super::*;

    // round_trips_forbidden_bytes:start
    //   purpose: The whole point of the encoder — a room_id may contain exactly the
    //            bytes Zenoh forbids, and it must survive a round trip unchanged so the
    //            parse side compares like with like. Includes `%` itself, which is the
    //            case a naive "escape the specials" implementation gets wrong.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // round_trips_forbidden_bytes:end
    #[test]
    fn round_trips_forbidden_bytes() {
        for raw in [
            "!plain:localhost",
            "!#seed433-chatlong:localhost",
            "!chat?long:localhost",
            "!star*room:localhost",
            "!pct%25room:localhost",
            "!slash/inside:localhost",
            "!#?%*/:localhost",
            "!*?%#",
            "",
        ] {
            let enc = encode_segment(raw);
            assert_eq!(decode_segment(&enc), raw, "round trip failed for {raw:?} -> {enc:?}");
            assert!(!enc.contains('#'), "#{raw:?} survived encoding: {enc:?}");
            assert!(!enc.contains('?'), "? survived encoding: {enc:?}");
            assert!(!enc.contains('*'), "* survived encoding: {enc:?}");
            assert!(!enc.contains('/'), "/ survived encoding: {enc:?}");
        }
    }

    // encoding_is_single_segment:start
    //   purpose: A room_id with a `/` in it must not be able to forge a deeper key
    //            path (`<room>/history`), because the router would read it as two
    //            segments. This is why `/` is encoded rather than passed through.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // encoding_is_single_segment:end
    #[test]
    fn encoding_is_single_segment() {
        let enc = encode_segment("!a/b:localhost");
        // `!` and `:` are encoded too: the spec for this encoder is "everything outside
        // [A-Za-z0-9-_]", and a narrower allow-list would make the key spelling depend
        // on which characters a room happened to get.
        assert_eq!(enc, "%21a%2Fb%3Alocalhost");
        assert_eq!(enc.matches('/').count(), 0);
        assert_eq!(decode_segment(&enc), "!a/b:localhost");
    }

    // percent_is_escaped_not_double_encoded:start
    //   purpose: Encoding twice must not equal encoding once — otherwise a key that
    //            passes through two hops (publish on A, re-publish on B) would grow a
    //            second layer of escapes and the two ends would no longer match.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // percent_is_escaped_not_double_encoded:end
    #[test]
    fn percent_is_escaped_not_double_encoded() {
        assert_eq!(encode_segment("%"), "%25");
        assert_eq!(encode_segment("%2F"), "%252F");
        assert_eq!(decode_segment("%252F"), "%2F");
        assert_ne!(encode_segment("%2F"), encode_segment("/"));
        // …and yet both decode to themselves' originals only via their own single pass.
        assert_eq!(decode_segment(&encode_segment("%2F")), "%2F");
        assert_eq!(decode_segment(&encode_segment("/")), "/");
    }

    // key_spelling_changes_for_every_room:start
    //   purpose: The encoder rewrites the key for EVERY room, not only for the broken
    //            ones: `!` and `:` are outside the allow-list, so even `!plain:localhost`
    //            moves from `!plain:localhost` to `%21plain%3Alocalhost`. That is a
    //            deliberate consequence of one encoder for all rooms (no second spelling
    //            to reason about), and it is a ROLLOUT fact rather than a detail: a node
    //            on the old build publishes to keys a node on the new build does not
    //            subscribe to. Recorded here so nobody discovers it from a symptom.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // key_spelling_changes_for_every_room:end
    #[test]
    fn key_spelling_changes_for_every_room() {
        assert_eq!(encode_segment("!plain:localhost"), "%21plain%3Alocalhost");
        // …and the wildcard that answers catch-up still matches, because the encoded id
        // is exactly ONE segment.
        assert!(!encode_segment("!plain:localhost").contains('/'));
    }

    // decode_leaves_unknown_escapes_alone:start
    //   purpose: A key written by someone else may carry an escape this node does not
    //            understand. Dropping or mangling it would silently answer a query about
    //            the wrong room, so an invalid escape stays as written.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // decode_leaves_unknown_escapes_alone:end
    #[test]
    fn decode_leaves_unknown_escapes_alone() {
        assert_eq!(decode_segment("%zz"), "%zz");
        assert_eq!(decode_segment("%2"), "%2");
        assert_eq!(decode_segment("100%"), "100%");
    }
}

// ── Zenoh acceptance: the test that reproduces the incident ───────────────────
#[cfg(all(test, feature = "cluster"))]
mod zenoh_acceptance {
    use super::encode_segment;

    /// The key the router rejected in the stand incident, and the encoded one.
    const RAW: &str = "mrgd/matrix/room/!#seed433-chatlong:localhost/**";

    fn accepts(expr: &str) -> bool {
        zenoh::key_expr::OwnedKeyExpr::try_from(expr).is_ok()
    }

    // raw_room_id_is_rejected_by_the_router:start
    //   purpose: Reproduce the incident as a test. The stand's rooms with `#` in the
    //            localpart produced `Invalid Key Expr … !#seed433-chatlong:localhost/**`
    //            from declare_subscriber, which failed every per-room subscribe and with
    //            it the whole initial /sync. If zenoh ever stops rejecting this, the test
    //            says so rather than letting the encoder look unnecessary.
    //   input:  none
    //   output: ()
    //   sideEffects: none — pure key-expression parse, no session, no network
    // raw_room_id_is_rejected_by_the_router:end
    #[test]
    fn raw_room_id_is_rejected_by_the_router() {
        assert!(
            !accepts(RAW),
            "zenoh now accepts a raw `#` in a key expression — re-check whether the encoder is still needed"
        );
    }

    // encoded_room_id_is_accepted_by_the_router:start
    //   purpose: The other half of the same proof: what sink_for actually builds for
    //            such a room must parse. This is the assertion that would have caught
    //            the incident, because it runs the real expression through the real
    //            parser instead of eyeballing it.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // encoded_room_id_is_accepted_by_the_router:end
    #[test]
    fn encoded_room_id_is_accepted_by_the_router() {
        let expr = format!(
            "mrgd/matrix/room/{}/**",
            encode_segment("!#seed433-chatlong:localhost")
        );
        assert!(
            accepts(&expr),
            "the encoded subscribe expression must parse: {expr}"
        );
        // And the catch-up side: request and reply keys for the same room.
        assert!(accepts(&format!(
            "mrgd/matrix/room/{}/history",
            encode_segment("!#seed433-chatlong:localhost")
        )));
        assert!(accepts(&format!(
            "mrgd/matrix/room/{}/state",
            encode_segment("!chat?long:localhost")
        )));
        // A room id with a slash must not be able to forge extra key depth.
        assert!(accepts(&format!(
            "mrgd/matrix/room/{}/**",
            encode_segment("!a/b:localhost")
        )));
    }
}

#[cfg(test)]
mod selective_key_tests {
    use super::*;

    #[test]
    fn room_hash_is_stable_and_26_chars() {
        let h1 = room_hash(b"secret-32-bytes-0000000000000000", "!room:example");
        let h2 = room_hash(b"secret-32-bytes-0000000000000000", "!room:example");
        assert_eq!(h1, h2);
        assert_eq!(h1.len(), 26);
        assert!(h1.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()));
    }

    #[test]
    fn room_hash_changes_with_secret_or_room() {
        let h1 = room_hash(b"secret-a-00000000000000000000000", "!room:example");
        let h2 = room_hash(b"secret-b-00000000000000000000000", "!room:example");
        let h3 = room_hash(b"secret-a-00000000000000000000000", "!other:example");
        assert_ne!(h1, h2);
        assert_ne!(h1, h3);
    }

    #[test]
    fn room_hash_keys_round_trip() {
        let p = "mrgd/matrix/room";
        let s = b"secret-32-bytes-0000000000000000";
        let rid = "!r:localhost";
        let pdu = room_pdu_key(p, s, rid);
        let cu = room_catchup_key(p, s, rid);
        let h = room_hash(s, rid);
        assert_eq!(pdu, format!("{p}/r/{h}/pdu"));
        assert_eq!(cu, format!("{p}/r/{h}/catchup"));
        assert_eq!(room_hash_from_key(&pdu, p, "pdu"), Some(h.as_str()));
        assert_eq!(room_hash_from_key(&cu, p, "catchup"), Some(h.as_str()));
        assert_eq!(room_hash_from_any_r_key(&pdu, p), Some((h.as_str(), "pdu")));
    }

    #[test]
    fn node_id_hash_is_keyed_opaque_and_128_bits() {
        let key = b"cluster-key-material-32-bytes!!!!";
        let n1 = node_id_hash(key, "node-a.test");
        let n2 = node_id_hash(key, "node-b.test");
        let n3 = node_id_hash(&b"another-cluster-key-material!!!!"[..], "node-a.test");
        assert_eq!(n1.len(), 26);
        assert!(n1.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()));
        // Per-node salt and keyed material both change the output.
        assert_ne!(n1, n2);
        assert_ne!(n1, n3);
        // The open node id is not recoverable from the hash by an unkeyed derivation
        // of the name (the e2e scenario greps the same property on the wire key).
        let unkeyed = {
            use sha2::{Digest, Sha256};
            base32_lower_nopad(&Sha256::digest(b"node-a.test"))[..26].to_string()
        };
        assert_ne!(n1, unkeyed);
        assert!(!n1.contains("node"));
    }

    #[test]
    fn node_invite_key_round_trip() {
        let p = "mrgd/matrix/room";
        let key = b"cluster-key-material-32-bytes!!!!";
        let k = node_invite_key(p, key, "node-c.test");
        let h = node_id_hash(key, "node-c.test");
        assert_eq!(k, format!("{p}/n/{h}/invite"));
        assert_eq!(node_invite_from_key(&k, p), Some(h.as_str()));
        assert_eq!(node_invite_from_key(&format!("{p}/r/{h}/catchup"), p), None);
    }
}

#[cfg(test)]
mod decode_tests {
    #[test]
    fn a_percent_before_a_multibyte_character_is_kept() {
        assert_eq!(super::decode_segment("%a\u{20ac}"), "%a\u{20ac}");
        assert_eq!(super::decode_segment("%2f%\u{e9}"), "/%\u{e9}");
    }
}
