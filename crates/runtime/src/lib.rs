// START_AI_HEADER
// MODULE: crates/runtime/src/lib.rs
// PURPOSE: Plugin runtime layer over the bus seam. It hosts the server-side
//          Lua scripting engine (on_room_visible, ...) moved out of the
//          homeserver crate, the plugin manifest types with TOML parsing and
//          validation (seam ADR section 2.2), and the locked Lua sandbox for
//          untrusted plugin chunks; later steps add managed plugin (MCP) processes.
// DEPENDENCIES: mlua 0.10 (lua54, vendored, send), optional behind the
//          `scripting` feature (on by default; the inert std-only stub remains
//          via --no-default-features); manifest parsing uses serde + toml, and
//          the semver check is a small local validator (no semver crate).
//          MCP plugin process host (ADR 2.2) behind `mcp` feature.
// PUBLIC_API: scripting::Scripting (load_dir, set_hub_dir, on_room_visible;
//             Lua globals hub_rooms/hub_room_events/hub_journal_tail);
//             manifest::{Manifest, ManifestError, parse_manifest, KNOWN_RIGHTS};
//             catalog::{CatalogIndex, VerifiedPackage, InstalledPackage,
//                       package_digest, verify_package, install_package,
//                       seal_package};
//             sandbox::{new_sandboxed_lua, SandboxClock, run_sandboxed,
//                       run_sandboxed_with, SandboxLimits, SANDBOX_*};
//             mcp::{McpHost, McpPlugin, McpError, MCP_HANDSHAKE_TIMEOUT,
//                   MCP_MAX_MESSAGE_SIZE, MCP_MAX_PLUGINS};
//             hub_sync::{HubSync, HubSyncStatus};
//             hub_invite::{issue, parse, redeem, admits, revoke};
//             hub_git::reconcile_peer_remotes
// END_AI_HEADER

//! Plugin runtime over the bus trait.
//!
//! The scripting host lives in this crate so the homeserver keeps only the
//! call sites (startup `load_dir`, the `on_room_visible` visibility hook); the
//! Lua implementation and the mlua dependency are owned here. Without the
//! `scripting` feature the host is an inert stub with identical API.
//!
//! The `mcp` feature enables the MCP plugin process host (ADR 2.2), which
//! spawns out-of-process plugins over stdio with JSON-RPC 2.0.

pub mod catalog;
pub mod hub;
#[cfg(feature = "scripting")]
mod cpu_time;
#[cfg(feature = "scripting")]
mod hub_plugin;
#[cfg(feature = "scripting")]
mod hub_resources;
#[cfg(feature = "scripting")]
mod hub_scan;
#[cfg(feature = "scripting")]
mod hub_view;
#[cfg(feature = "scripting")]
pub mod embed;
pub(crate) mod git_sync;
pub mod hub_git;
#[cfg(feature = "carrier")]
pub mod hub_invite;
pub mod hub_error;
pub mod hub_sync;
pub mod hub_write;
#[cfg(test)]
mod hub_git_loopback_test;
#[cfg(test)]
mod hub_replic_test;
pub mod manifest;
pub mod mcp;
#[cfg(feature = "scripting")]
pub mod sandbox;
pub mod scripting;
