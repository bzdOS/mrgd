# Heap survey: structure attribution and cap effect (2026-12-03)

## Purpose

This survey answers where the node's resident memory actually goes on a real copied
data set, and which existing caps change that profile. It does not authorize deployment
or restart.

## Method

The binary `heap-survey` loads a copy of a real node data directory through the normal
replay path:

```sh
cargo run --release --features cluster --bin heap-survey -- <copy-of-node-data-dir>
```

Per profile:

1. `AppState::with_server_name(...)` constructs the state maps and cap settings.
2. `persist::replay_from_dir(...)` replays `rooms/`, `hubd-state/`, `accounts/`, and
   aliases through the same event path as a node start.
3. Peak RSS is sampled after replay and before this tool's own clone-walk accounting.
   Each profile runs as a separate process, so peak RSS is not inherited from a prior
   profile.
4. Structural retained bytes are estimated from the in-memory fields, using public
   accessors where available (`RoomLog::delta()` for room log bytes) and clone-walks for
   timeline, state, redactions, device keys, OTK counts, to-device queues, accounts,
   aliases, and room secrets.

## Environment variables used

Measured profiles set these before process start:

```sh
MATRIX_HS_TIMELINE_MAX_EVENTS=<timeline-cap>
MATRIX_HS_ROOMLOG_MAX_EVENTS=<roomlog-cap>
MATRIX_HS_REDACTIONS_MAX_ENTRIES=<redaction-cap>
```

## Data profile

The copied data set contains a large hub mirror with most bytes concentrated in a few
replicated rooms. The raw top-room breakdown is kept in the private journal, not in the
repo.

Key profile facts:

- 543 mirrored rooms were replayed.
- The two dominant structures are `room_timeline` and `RoomLog`.
- The same mirrored event stream contributes to both structures.
- This profile has zero redaction entries.
- This profile has zero E2EE device-key entries, zero OTK entries, and zero to-device
  queue entries.
- The hubd bridge's own `hubd-state` bookkeeping files are tiny compared with the loaded
  mirror content: about 152 KB total, including card memory, cursor offsets, and queue
  spool files. This tool does not count bridge cursors separately because the bridge's
  resident cost on this data profile is dominated by the mirrored events it caused the
  node to load, not by cursor/spool files.

## Baseline structural attribution

Unlimited timeline cap, unlimited room log cap, redaction cap set but no redaction events:

| Structure | Count | Retained estimate |
| --- | ---: | ---: |
| `room_timeline` | 232,701 | 614.0 MB |
| `RoomLog` | 228,630 | 445.8 MB |
| `room_state` | 2,339 | 1.3 MB |
| `redactions` | 0 | 0.0 MB |
| E2EE device keys | 0 | 0.0 MB |
| E2EE OTK entries | 0 | 0.0 MB |
| to-device queues | 0 | 0.0 MB |

Other small maps on this profile: 8 accounts, 215 aliases, 3 room secrets.

Baseline totals:

| Metric | Value |
| --- | ---: |
| SUM structural | 1061.1 MB |
| PEAK RSS | 1572.0 MB |
| allocator overhead above structural estimate | 510.8 MB |

Interpretation: the node's large RSS is explained by the hub mirror being held as both
client-facing timeline entries and substrate room logs, plus allocator overhead from many
small deserialized strings/values. Redactions and E2EE structures are not material on this
data profile.

## Cap sweep results

Values are retained estimates after load. `PEAK RSS` is observed peak RSS for that profile.

| Profile | `MATRIX_HS_TIMELINE_MAX_EVENTS` | `MATRIX_HS_ROOMLOG_MAX_EVENTS` | `room_timeline` | `RoomLog` | SUM | PEAK RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| unlimited | 0 | 0 | 614.0 MB | 445.8 MB | 1061.1 MB | 1572.0 MB |
| timeline 10000 | 10000 | 0 | 602.6 MB | 445.8 MB | 1049.7 MB | 1532.6 MB |
| timeline 5000 | 5000 | 0 | 477.3 MB | 445.8 MB | 924.4 MB | 1304.3 MB |
| timeline 1000 | 1000 | 0 | 147.9 MB | 445.8 MB | 595.0 MB | 807.7 MB |
| roomlog 10000 | 0 | 10000 | 614.0 MB | 445.8 MB | 1061.1 MB | 1570.7 MB |
| roomlog 5000 | 0 | 5000 | 614.0 MB | 365.9 MB | 981.2 MB | 1576.3 MB |
| timeline 1000 + roomlog 10000 | 1000 | 10000 | 147.9 MB | 445.8 MB | 595.0 MB | 807.4 MB |
| timeline 1000 + roomlog 5000 | 1000 | 5000 | 147.9 MB | 365.9 MB | 515.1 MB | 807.5 MB |

`MATRIX_HS_REDACTIONS_MAX_ENTRIES` was set in the sweep to 500. It produced no measurable
savings on this profile because the redaction count was zero. Device-key, OTK, and
to-device queue counts were also zero, so those caps do not address this profile's RSS.

## Recommended caps

Recommended first step for the current data profile:

```sh
MATRIX_HS_TIMELINE_MAX_EVENTS=1000
```

Expected savings from unlimited baseline:

| Change | Structural savings | PEAK RSS savings | Notes |
| --- | ---: | ---: | --- |
| timeline cap 10000 | 11.4 MB | 39.4 MB | Little effect on this profile. |
| timeline cap 5000 | 136.7 MB | 267.7 MB | Useful, but still large. |
| timeline cap 1000 | 466.1 MB | 764.3 MB | Main practical lever on this profile. |
| roomlog cap 10000 | 0.0 MB | 1.3 MB | Did not trim this profile materially. |
| roomlog cap 5000 | 79.9 MB | -4.3 MB | Lowers final structural bytes, but not peak; peak occurs during load. |
| redaction cap 500 | 0.0 MB | 0.0 MB | No redaction entries in this profile. |

For memory-only control, prefer `MATRIX_HS_TIMELINE_MAX_EVENTS` first. It trims the
timeline during replay and lowers the observed peak. Room-log trimming reduces the final
`RoomLog` footprint but did not reduce peak RSS in the measured profiles; it is also
history-destructive and should not be selected as the first mitigation unless the operator
accepts that trade.

## Recommended sizing for future deploy

Observed baseline peak with no timeline cap: 1572 MB. Observed peak with timeline cap 1000:
807 MB.

If a deploy is later authorized, a conservative `MemoryMax` for a similar mirror profile
with the timeline cap set to 1000 is:

```text
MemoryMax=1280M
```

This leaves roughly 473 MB of headroom over the measured capped peak before OOM. If the
timeline cap is not set, `MemoryMax=1280M` is too low; the uncapped profile already exceeds
1.5 GB at load on this copied data set.

A more conservative deploy target for growth and allocator variance would be:

```text
MemoryMax=1536M
```

with `MATRIX_HS_TIMELINE_MAX_EVENTS=1000`.

## What this does not claim

- It is not a production deployment measurement with HTTP traffic, subscriptions, relay
  streams, or long-running workload.
- It does not prove that E2EE structures are always zero; they are zero on this profile.
- It does not recommend room-log caps as the first mitigation because room-log collection
  discards history and did not lower measured peak RSS materially in these runs.
- It does not include raw top-room identifiers in the repo artifact.
