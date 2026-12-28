// START_AI_HEADER
// MODULE: mrgd-repl/src/lib.rs
// PURPOSE: The replication half of the node: the CRDT-backed room state and its
//          persistence, cluster catch-up, the relay mailbox, node invites, auth
//          and wake. Split out of the server package so a route edit does not
//          rebuild it; the server re-exports every module at its old path.
// END_AI_HEADER

pub use mrgd_core::alloc_bound;
pub mod auth;
pub use mrgd_core::carriers;
#[cfg(feature = "cluster")]
pub mod catchup;
pub use mrgd_core::catchup_policy;
pub use mrgd_core::cluster_env;
pub use mrgd_core::cluster_psk_required;
pub mod error;
#[cfg(feature = "cluster")]
pub mod node_invite;
pub mod journal_repair;
pub mod persist;
pub use mrgd_core::requery_backoff;
#[cfg(feature = "cluster")]
pub mod relay;
#[cfg(feature = "cluster")]
pub mod room_gap;
pub mod state;
pub mod account_journal;
pub mod changes;
pub mod stream_log;
pub use mrgd_core::substrate;
pub use mrgd_core::startup_gate;
pub use mrgd_core::sweep_alloc;
#[cfg(feature = "http-client")]
pub mod wake;
#[cfg(feature = "cluster")]
pub use mrgd_core::zenoh_session;
pub use mrgd_core::zenoh_prefix;

pub use state::AppState;
