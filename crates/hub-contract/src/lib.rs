// START_AI_HEADER
// MODULE: crates/hub-contract/src/lib.rs
// PURPOSE: The contract shared by the hub plugin package and the runtime host,
//          so the projection lives on the plugin side while the host keeps the
//          effects and the hub_* surface. It carries: the generated card data
//          format, the task-card key, deterministic room identity, the fixed
//          room face constants, the seed values every node must agree on, the
//          notice throttle and journal timestamps, and the two seam traits
//          (RoomSink, HubProjection). No policy and no I/O.
// DEPENDENCIES: bus (StateEvent), serde, serde_json
// PUBLIC_API: the modules card, cards_matrix, face, identity, projection,
//             seed, throttle, timestamps
// END_AI_HEADER

pub mod card;
pub mod cards_matrix;
pub mod face;
pub mod identity;
pub mod projection;
pub mod seed;
pub mod throttle;
pub mod timestamps;

pub use bus::StateEvent;
pub use projection::{HubProjection, RoomSink};
