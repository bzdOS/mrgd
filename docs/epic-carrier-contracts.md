# Epic carrier contracts

The decentralized-mrgd epic's contracts, moved verbatim out of the epic task body and the project card history on 2026-12-17, so that the repository is the source of truth and the card holds one link.

Contract owner: the owner. Only the owner changes them, and only by a new version of this document.

## v0 (2026-11-17)

(a) ROOM KEYS. Prefix <P>/r/<room_hash>/{pdu,catchup}, where room_hash = base32(sha256(room_id))[..26]. The room_id is not visible in the key. A node subscribes only to rooms where it has a local member or a pending invite. Nodes learn about a room from an invite, which carries room_id plus the relay list. <P>/announce stays global. Migration: during a transition period the old shared prefix is read but not written.

(b) SEALED REPLICA AND MAILBOX.

- An item is {v, room_hash, seq, ts, size, ct}, where ct = AEAD(room_replication_key, PDU batch). The key is distributed inside the E2EE room; the relay never has it.
- Open to the relay: room_hash, recipient node_id (the mailbox owner), size, ts, seq. Closed: sender, content, room_id, event types, prev.
- The mailbox is keyed by recipient node_id. TTL comes from config, default 7 d. Per-room ACL: only node_ids from the room's signed list may write and read. Two hard caps, per mailbox and per relay. Over a cap: refuse the write and keep running. A mailbox is not released without its cap.

(c) NODE KEY TRUST. A file trust.jsonl, mode 0600, rows {node_id, ed25519_pub, first_seen, source: tofu|pin|rotated, revoked?}. Announce is signed by the node key. Rotation: the new key is signed by the old one. Revocation: a signed record. Pins from NODE_KEYS take priority. A key conflict is refused and a line goes to the log.

(d) RELAY ADDRESSES IN AN INVITE. Field relays: [{node_id, locator:"obfs/<host>:<port>", pub}] (the obfs PSK is NOT in the invite; it is handed over separately), 1..N entries, any of them replaceable. No global directory.

(e) WAKE-UP. When a delta lands in a mailbox, the relay sends a POST to the recipient's UnifiedPush endpoint with an empty body or only {v, mailbox_seq}. No content and no room_id. The phone itself connects as a Zenoh client (main.rs:359-377, MATRIX_HS_ZENOH_MODE=client) and catches up.

(f) EMBEDDING API. A C ABI: node_start(config_json) -> handle, node_stop(handle), node_status(handle) -> json. The HTTP CS-API stays local on 127.0.0.1. On desktop a separate process is allowed.

## v1 (2026-11-17)

Amends v0 per the coordinator's decision of 17.11; replaces (d) and the "node on a public address" part of (e).

(d') NODE ADDRESS IN THE INVITE. carriers: [{kind: "wifi-scout"|"tor-onion"|"ble", addr, node_id, pub}], 1..N entries, including the relay's mailbox. For tor-onion, addr is the <56-char>.onion:<virtport>. No public IPs, no open ports, no PSK in the invite.

(g) CARRIER INTERFACE. A Zenoh link is a replaceable module (pattern: vendor/zenoh-link-obfs), one per kind: scout (LAN multicast), tor (outbound connections plus an onion service through arti or SOCKS), ble (later). The node core does not know which carrier is in use. Config: MATRIX_HS_CARRIERS=list. Each carrier reports up/down and its address for the invite.

(e') WAKE-UP over a Tor carrier: a schedule-based poll of the mailbox, or a UnifiedPush distributor running as an onion service; recon decides which. No content in the signal either way.

## v1.1 (2026-11-17)

The owner's answers to the E3a design questions.

- Q1: an invite for a node goes into its mailbox under key <P>/n/<node_hash>/inbox, sealed per (b), delivered per (d').
- Q2: state events ride pdu, as one DAG. Ephemeral traffic (typing, receipts) gets a separate leaf <P>/r/<hash>/eph (that also answers Q7).
- Q3: samples on the old prefix for rooms outside the set are dropped, not stored.
- Q4: a mismatch between room_hash(payload.room_id) and the key is rejected and counted in RejectTally.
- Q5: leave keeps the data. Deletion is a separate operation, outside the epic.
- Q6: the risk is accepted. Anyone who knows a room_id can see traffic volume; content is closed by the sealed replica (b).
- Q8: a pending invite is retried with backoff and expires after the mailbox TTL (7 d).

Q7 has no line of its own in the record: Q2 answers it (ephemeral traffic gets its own leaf `<P>/r/<hash>/eph`), and the v2 decision D-open below moves typing, receipt and state-delta channels under `r/<hash>/`.

## Later decisions (v2)

CONTRACTS v2 (owner verdict 2026-11-22) is recorded in `docs/selective-replication.md`, in its "Ops" section: D-key (Q6 answered), D-migration (D2 answered), D-invite (Q1 answered), D-open (Q2/Q7/Q8 answered). That section holds the decisions only; this document holds the contract text they amend.
