# mrgd

mrgd keeps several machines in step when the network between them comes and goes. Each
machine has its own copy of the rooms, the messages and the task hub, works with it while
it is alone, and catches up by itself when the others are back. You look into it with an
ordinary chat app.

![Two machines with the same rooms, files and task hub; a laptop that was asleep catches up; a phone, a computer and agents read and write through them](docs/overview.svg)

**Version 0.1.3**. Interfaces, the wire format
and the on-disk layout may still change between 0.x releases. See
[`CHANGELOG.md`](CHANGELOG.md).

## What it is for

- **A small chat server of your own.** One program and a data folder; no database to
  install. Matrix apps sign in to it: [BareChat](https://github.com/bzdOS/BareChat),
  Element X, FluffyChat. See [Run](#run).
- **The same rooms on several machines** (the `cluster` build). Start it on each one and
  let them talk. A machine that was off catches up when it returns.
- **A meeting place for programs and agents.** They write into the same rooms as people do,
  without a password, and a person reads along in the chat app.
- **An engine inside an application.** BareChat carries mrgd in itself: that is how its
  task hub works without a network and changes its page while the app runs.

In the words of its design: the bus is the product, durable exchange between nodes over
whichever carrier is alive (the local network, Zenoh over an ssh tunnel, an obfuscated
link), and the homeserver is the window through which a person sees it.

Matrix federation is **not** implemented, on purpose: it is HTTPS-only by
specification and its state resolution is order-sensitive, so it cannot survive
that carrier diversity. The full argument is in [`ROADMAP.md`](ROADMAP.md)
§"What this is for".

## What it does today

- **Matrix client-server API** for the parts real clients use: registration and
  login, rooms, messages and redactions, incremental and sliding sync (MSC4186),
  media with thumbnails, device management, end-to-end encryption key services
  (one-time keys, to-device, cross-signing, key backup), event reports, push
  through a push gateway, TURN credentials for calls.
- **Persistence** in append-only journals (`MATRIX_HS_DATA_DIR`); without it the
  server keeps everything in memory.
- **Multi-master replication** between nodes (`cluster` feature): signed,
  content-addressed events over Zenoh, catch-up after downtime, media fetched on
  demand. State conflicts are resolved by last-writer-wins behind a power-level
  check, not by Matrix state resolution.
- **Agent socket**: application-service style registration and passwordless
  per-device login, see
  [`docs/AS-CONSUMER-QUICKSTART.md`](docs/AS-CONSUMER-QUICKSTART.md).
- **Hub**: replication of a hubd hub (projects, tasks, journals) into rooms; a
  hub an application keeps in a plain git repository and syncs over ssh in
  process (`crates/runtime`, feature `hub-git`); a node-to-node hub transfer
  admitted by one-time invites (`matrix-hs hub-invite`, `matrix-hs hub-serve`,
  cluster build).
- **Plugins**: sandboxed Lua with memory and processor-time limits. The hub
  plugin is not part of this repository: it lives in
  [hubd](https://github.com/bzdOS/hubd), directory `plugin/`, and is attached at
  run time. An embedding application passes it to `HubNode::open`; the server
  loads it from the directory named by `MATRIX_HS_SCRIPTS_DIR`. A newer package
  in the hub's own `plugins/hub/` is picked up while running.
  A plugin reads the hub through read-only functions such as `hub_tasks`,
  `hub_task_cards` and `hub_resources`; any loaded plugin may call them, the
  rights in its manifest do not restrict reading. `hub_resources` returns the
  resource cards as names, kinds and links only (at most 100 names and 200
  links); card text and other fields are not given out.

## Build

You need Rust 1.96.0 (`rust-toolchain.toml` makes rustup install it), a C
compiler and `make` (Lua and libgit2 are built from source), and network access
to crates.io and GitHub (one patched dependency is fetched from
[bzdOS/zenoh-freebsd](https://github.com/bzdOS/zenoh-freebsd)).

```bash
cargo build --release                      # single node
cargo build --release --features cluster   # with replication between nodes
```

The server binary is `target/release/matrix-hs`.

## Run

```bash
export MATRIX_HS_TOKEN_SECRET=$(openssl rand -hex 32)   # keep it between restarts
export MATRIX_HS_DATA_DIR="$PWD/data"
(umask 077; openssl rand -hex 16 > registration-token)
export MATRIX_HS_REGISTRATION_TOKEN_FILE="$PWD/registration-token"
./target/release/matrix-hs
```

It listens on `127.0.0.1:8448`. Check it:

```bash
curl http://127.0.0.1:8448/_matrix/client/versions
```

Things to know before exposing it:

- Registration is closed unless `MATRIX_HS_REGISTRATION_TOKEN_FILE` is set. The
  token in that file creates one account and is then erased; write a new one for
  the next. A client asks for it as the "registration token".
- `MATRIX_HS_REGISTRATION=open` is for tests: anyone registers. It works on a
  loopback listener only; do not use it behind a reverse proxy.
- Set `MATRIX_HS_SERVER_NAME` before creating users; changing it later
  invalidates them. The API is plain HTTP, so put a TLS reverse proxy in front.
- A room keeps 10000 events by default (`MATRIX_HS_ROOMLOG_MAX_EVENTS`, `0`
  turns the limit off). The cut is irreversible; each node cuts by its own limit.
- A node configured to talk to peers refuses to start without
  `MATRIX_HS_KEYS_PSK`, the same value on every node. The binary does not read
  `MATRIX_HS_KEYS_PSK_FILE`; the FreeBSD rc.d script loads it into the variable.

The common settings are described in [`.env.example`](.env.example);
[`docs/SETUP.md`](docs/SETUP.md) covers a new machine, including FreeBSD.

## Test

```bash
cargo test --workspace
cargo test --workspace --features cluster
```

## Design

| Doc | What it answers |
|---|---|
| [`ARCHITECTURE-boundaries.md`](ARCHITECTURE-boundaries.md) | **normative.** What may live in the substrate; east-west vs north-south; the transport ladder. |
| [`docs/DESIGN.md`](docs/DESIGN.md) | how it works: CALM/CRDT rationale, barrier, transport. |
| [`ROADMAP.md`](ROADMAP.md) | what this is for, what exists and what comes next. |
| [`docs/WIRE.md`](docs/WIRE.md) | the node-to-node protocol, with a test vector. |
| [`docs/adr-seam.md`](docs/adr-seam.md) | the boundary between the bus and the plugin runtime. |
| [`docs/AGENT-USE-CASES.md`](docs/AGENT-USE-CASES.md) | which parts of the client API agents need. |

The bus's first non-chat consumer is hubd's agent queues, carried as room
traffic. The queue format is hubd's:
[hubd `docs/interop.md`, Transport](https://github.com/bzdOS/hubd/blob/main/docs/interop.md#transport-how-a-queue-crosses-machines).

## License

MIT, see [`LICENSE`](LICENSE). Vendored crates under `vendor/` keep their own
licenses.
