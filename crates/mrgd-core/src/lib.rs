// MODULE: mrgd-core/src/lib.rs
// PURPOSE: The node's substrate and its cluster plumbing, as one crate: the CRDT
//          journals and barriers, node auth, key expressions, the zenoh session
//          and carrier helpers, allocation accounting and the re-query backoff.
//          Split out of the server crate so the substrate boundary is a crate
//          boundary; the server re-exports every module at its old path.

pub mod alloc_bound;
pub mod carriers;
pub mod cluster_env;
pub mod catchup_policy;
pub mod cluster_psk_required;
pub mod durable;
pub mod requery_backoff;
pub mod substrate;
pub mod startup_gate;
pub mod sweep_alloc;
pub mod sync;
pub mod test_port;
#[cfg(feature = "cluster")]
pub mod test_util;
pub mod zenoh_session;
pub mod zenoh_prefix;
