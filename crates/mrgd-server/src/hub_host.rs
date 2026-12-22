// START_AI_HEADER
// MODULE: matrix-hs/src/hub_host.rs
// PURPOSE: The server's side of the hub projection seam: implements
//          runtime::hub::HubHost over AppState, so the hub rules (room identity,
//          card dressing, journal routing) live in the runtime crate while every
//          effect they need (state writes, event inserts, media, accounts,
//          aliases) stays here with the Matrix server that owns it.
// INTENT: ADR seam §2.3/§3.3: the hub plugin's rules leave the server core; the
//          server supplies the effects through this one adapter. One
//          implementation of the rules (crates/runtime/src/hub.rs +
//          crates/hub-rooms), never a second copy in a client.
// DEPENDENCIES: crate::{routes::send::insert_pdu, state::{AppState, StateEvent,
//          now_ms, localpart}, auth}, runtime::hub::{HubHost, StateEvent as
//          HubStateEvent, LogEvent}
// PUBLIC_API: HubState
// END_AI_HEADER

use crate::routes::send::insert_pdu;
use crate::state::AppState;
use ed25519_dalek::SigningKey;
use runtime::catalog::{
    install_package_witnessed, CatalogError, CatalogIndex, InstalledPackage,
};
use runtime::hub::{BusWitnessRoom, HubHost, LogEvent, StateEvent as HubStateEvent};
use runtime::manifest::Manifest;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

fn jbytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

fn jvalue(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

// HubState:start
//   purpose: AppState dressed as the hub projection's host. Every method is a
//            thin forwarding of one effect the projection asks for; no policy
//            lives here.
//   input:  Arc<AppState>
//   output: a HubHost
//   sideEffects: as each forwarded method
// HubState:end
pub struct HubState {
    state: Arc<AppState>,
}

// ensure_hub_projection:start
//   purpose: Install the hub plugin's projection once per process. The
//            runtime host calls it by name; this node (the hubd host here)
//            provides the plugin package's implementation.
//   input:  none
//   output: none
//   sideEffects: sets the runtime's projection registry (first call wins)
// ensure_hub_projection:end
fn ensure_hub_projection() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        runtime::hub::install_projection(Box::new(hub_rooms::HubRoomsProjection));
    });
}

impl HubState {
    pub fn new(state: Arc<AppState>) -> Self {
        ensure_hub_projection();
        HubState { state }
    }

    pub fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    // install_plugin_witnessed:start
    //   purpose: Production entry to a witness-gated catalog install: the
    //            witness room is this node's own Bus (HubState), so publish,
    //            collect and divergence run over the real room WITNESS_ROOM_ID
    //            instead of a test loopback. No policy lives here; verification
    //            and the single install path stay in runtime::catalog.
    //   input:  package dir, plugins dir, catalog index, rights confirm
    //           closure, this node's catalog head (id/head/seq) and witness
    //           key/id.
    //   output: InstalledPackage on success; CatalogError on witness fork or
    //           rollback, room failure, or the underlying install refusal.
    //   sideEffects: appends one witness event to the room; on success copies
    //                the package under plugins_dir.
    // install_plugin_witnessed:end
    pub fn install_plugin_witnessed<F>(
        self: Arc<Self>,
        src: &Path,
        plugins_dir: &Path,
        index: &CatalogIndex,
        confirm: F,
        catalog_id: &str,
        head: &str,
        seq: u64,
        node_key: &SigningKey,
        node_key_id: &str,
    ) -> Result<InstalledPackage, CatalogError>
    where
        F: FnOnce(&Manifest) -> bool,
    {
        let room = BusWitnessRoom::new(self);
        install_package_witnessed(
            src,
            plugins_dir,
            index,
            confirm,
            &room,
            catalog_id,
            head,
            seq,
            node_key,
            node_key_id,
        )
    }
}

// hub_state_snapshot:start
//   purpose: One room's state events copied out of the state map, as the seam's
//            own event type (no server type crosses into the runtime).
//   input:  the state map guard source, room id
//   output: Vec<HubStateEvent>
//   sideEffects: none
// hub_state_snapshot:end
fn hub_state_snapshot(
    map: &std::sync::Mutex<
        std::collections::HashMap<String, Vec<crate::state::StateEvent>>,
    >,
    room_id: &str,
) -> Vec<HubStateEvent> {
    map.lock()
        .map(|rs| {
            rs.get(room_id)
                .map(|v| {
                    v.iter()
                        .map(|e| HubStateEvent {
                            event_type: e.event_type.clone(),
                            state_key: e.state_key.clone(),
                            sender: e.sender.clone(),
                            content: jbytes(&e.content),
                            event_id: e.event_id.clone(),
                            room_id: e.room_id.clone(),
                            origin_server_ts: e.origin_server_ts,
                        })
                        .collect()
                })
                .unwrap_or_default()
        })
        .unwrap_or_default()
}

// hub_room_events:start
//   purpose: One room's timeline as client-event JSON from the server's room log.
//   input:  state, room id
//   output: Vec<Value>
//   sideEffects: none
// hub_room_events:end
fn hub_room_events(state: &AppState, room_id: &str) -> Vec<Value> {
    let rooms = state.lock_rooms();
    let Some(log) = rooms.get(room_id) else {
        return Vec::new();
    };
    log.ordered()
        .iter()
        .filter_map(|p| {
            let mut ev: Value = serde_json::from_slice(&p.content).ok()?;
            if let Some(obj) = ev.as_object_mut() {
                obj.insert("event_id".to_string(), Value::String(p.event_id.clone()));
                obj.insert("sender".to_string(), Value::String(p.sender.clone()));
                obj.insert("ts".to_string(), Value::from(p.ts));
            }
            Some(ev)
        })
        .collect()
}

// hub_store_media:start
//   purpose: Store attachment bytes under a content-derived id and return it.
//   input:  state, room id (namespaces the id), bytes, content type
//   output: the media id ("" on failure)
//   sideEffects: inserts one media entry
// hub_store_media:end
fn hub_store_media(state: &AppState, room_id: &str, data: Vec<u8>, content_type: &str) -> String {
    let id = format!(
        "{}-{}",
        room_id.trim_start_matches('!'),
        &runtime::hub::sha256_hex(&data)[..16]
    );
    if let Err(e) = state.store_media(&id, content_type, data) {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-host: store media {id}: {e}");
        return String::new();
    }
    id
}

// hub_set_lowpriority:start
//   purpose: Upsert the m.lowpriority tag for the hub account on a room.
//   input:  state, room id
//   output: none
//   sideEffects: writes account_data.room_tags
// hub_set_lowpriority:end
fn hub_set_lowpriority(state: &AppState, room_id: &str) {
    let user = format!("@hubd:{}", state.server_name);
    let _ = state.set_room_tag(&user, room_id, "m.lowpriority", json!({"order": 0.0}));
}

impl HubHost for HubState {
    fn server_name(&self) -> &str {
        &self.state.server_name
    }

    fn node_name(&self) -> String {
        runtime::hub::normalise_node_name(&crate::hubd_bridge::node_name())
    }

    fn hlc_now(&self) -> u64 {
        self.state.hlc_now()
    }

    fn apply_state_event(&self, event: HubStateEvent) -> Result<bool, String> {
        self.state.apply_remote_state_event(crate::state::StateEvent {
            event_type: event.event_type,
            state_key: event.state_key,
            sender: event.sender,
            content: jvalue(&event.content),
            event_id: event.event_id,
            room_id: event.room_id,
            origin_server_ts: event.origin_server_ts,
        })
    }

    fn publish_state<'a>(
        &'a self,
        event: &'a HubStateEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        #[cfg(not(feature = "cluster"))]
        {
            let _ = event;
            Box::pin(async {})
        }
        #[cfg(feature = "cluster")]
        {
            let state = self.state.clone();
            let ev = crate::state::StateEvent {
                event_type: event.event_type.clone(),
                state_key: event.state_key.clone(),
                sender: event.sender.clone(),
                content: jvalue(&event.content),
                event_id: event.event_id.clone(),
                room_id: event.room_id.clone(),
                origin_server_ts: event.origin_server_ts,
            };
            Box::pin(async move {
                if let Err(e) = crate::routes::room_state::publish_state_event(&state, &ev).await {
                    mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish state {}: {e}", ev.event_id);
                }
            })
        }
    }

    fn room_state(&self, room_id: &str) -> Vec<HubStateEvent> {
        self.state
            .room_state
            .lock()
            .map(|rs| {
                rs.get(room_id)
                    .map(|v| {
                        v.iter()
                            .map(|e| HubStateEvent {
                                event_type: e.event_type.clone(),
                                state_key: e.state_key.clone(),
                                sender: e.sender.clone(),
                                content: jbytes(&e.content),
                                event_id: e.event_id.clone(),
                                room_id: e.room_id.clone(),
                                origin_server_ts: e.origin_server_ts,
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            })
            .unwrap_or_default()
    }

    fn room_events(&self, room_id: &str) -> Vec<Vec<u8>> {
        hub_room_events(&self.state, room_id)
            .iter()
            .map(jbytes)
            .collect()
    }

    fn event_id(&self, room_id: &str, kind: &str, sender: &str) -> String {
        runtime::hub::hub_event_id(room_id, kind, sender)
    }

    fn store_media(&self, media_id: &str, data: Vec<u8>, content_type: &str) -> String {
        if let Err(e) = self.state.store_media(media_id, content_type, data) {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-host: store media {media_id}: {e}");
            return String::new();
        }
        format!("mxc://{}/{media_id}", self.state.server_name)
    }

    fn drop_media(&self, uri: &str) {
        self.state.drop_media(uri.rsplit('/').next().unwrap_or(uri));
    }

    fn get_media(&self, uri: &str) -> Option<(String, Vec<u8>)> {
        let id = uri.rsplit('/').next().unwrap_or(uri);
        let entry = self.state.get_media(id)?;
        Some((entry.content_type, (*entry.bytes).clone()))
    }

    fn fetch_media<'a>(
        &'a self,
        uri: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<(String, Vec<u8>)>> + Send + 'a>,
    > {
        let state = self.state.clone();
        Box::pin(async move {
            let (server_name, id) = uri
                .strip_prefix("mxc://")
                .and_then(|rest| rest.split_once('/'))
                .unwrap_or(("", uri));
            if let Some(entry) = state.get_media(id) {
                return Some((entry.content_type, (*entry.bytes).clone()));
            }
            // A peer holds what this node never stored: the same cross-node
            // pull the media route does, cached write-through under its
            // original owner.
            let entry =
                crate::routes::media::fetch_media_cross_node(&state, server_name, id).await?;
            Some((entry.content_type, (*entry.bytes).clone()))
        })
    }

    fn register_alias(&self, alias: &str, room_id: &str) {
        self.state.register_managed_alias(alias, room_id);
    }

    fn set_lowpriority_tag(&self, room_id: &str) {
        let user = format!("@hubd:{}", self.state.server_name);
        let _ = self
            .state
            .set_room_tag(&user, room_id, "m.lowpriority", json!({"order": 0.0}));
    }

    fn ensure_room(&self, room_id: &str) {
        self.state.ensure_room_state(room_id);
    }

    fn set_agent_profile(&self, localpart: &str, displayname: &str, avatar_url: &str) {
        self.state.set_agent_profile(localpart, displayname, avatar_url);
    }

    fn register_user(&self, localpart: &str, password: &str, _display: &str) {
        let _ = self.state.register_user(localpart, password, "", false);
    }

    fn hash_password(&self, password: &str) -> Option<String> {
        crate::auth::hash_password(password).ok()
    }

    fn user_device_id(&self, localpart: &str) -> Option<String> {
        self.state
            .users
            .lock()
            .ok()
            .and_then(|u| u.get(localpart).map(|r| r.device_id.clone()))
    }

    fn room_ids(&self) -> Vec<String> {
        self.state
            .rooms
            .lock()
            .map(|r| r.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn room_log(&self, room_id: &str) -> Option<Vec<LogEvent>> {
        let rooms = self.state.rooms.lock().ok()?;
        let log = rooms.get(room_id)?;
        Some(
            log.ordered()
                .iter()
                .map(|p| LogEvent {
                    event_id: p.event_id.clone(),
                    sender: p.sender.clone(),
                    kind: p.kind.clone(),
                    content: p.content.clone(),
                    ts: p.ts,
                    signer_node: p.signer_node.clone(),
                })
                .collect(),
        )
    }

    fn member_state(&self, room_id: &str, user_id: &str) -> Option<Vec<u8>> {
        self.room_state(room_id)
            .into_iter()
            .find(|e| e.event_type == "m.room.member" && e.state_key == user_id)
            .map(|e| e.content)
    }

    fn timeline_senders(&self) -> Vec<(String, String)> {
        let Ok(rt) = self.state.room_timeline.lock() else {
            return Vec::new();
        };
        rt.iter()
            .flat_map(|(room_id, entries)| {
                entries
                    .iter()
                    .map(move |e| (room_id.clone(), e.sender.to_string()))
            })
            .collect()
    }

    fn drain_cluster(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        let state = self.state.clone();
        Box::pin(async move { crate::hubd_bridge::drain_cluster(&state).await })
    }

    fn subscribe_inbound<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        #[cfg(not(feature = "cluster"))]
        {
            Box::pin(async {})
        }
        #[cfg(feature = "cluster")]
        {
            let cluster = self.state.cluster.clone();
            let node = self.state.server_name.clone();
            Box::pin(async move {
                let Some(cluster) = cluster else { return };
                let room = runtime::hub::hub_room_id();
                if std::env::var("MATRIX_HS_DBG").is_ok() {
                    mrgd_core::wall_eprintln!("[matrix-hs] DBG subscribe_inbound node={} room={} start", node, room);
                }
                match cluster.sink_for(&room).await {
                    Ok(_) => {
                        if std::env::var("MATRIX_HS_DBG").is_ok() {
                            mrgd_core::wall_eprintln!("[matrix-hs] DBG subscribe_inbound node={} room={} done (sink ready)", node, room);
                        }
                    }
                    Err(e) => {
                        mrgd_core::wall_eprintln!("[matrix-hs] hub-host: subscribe failed: {e}");
                    }
                }
            })
        }
    }

    fn insert_event<'a>(
        &'a self,
        room_id: &'a str,
        sender: &'a str,
        kind: &'a str,
        content: Vec<u8>,
        extra_fields: Vec<u8>,
        origin_server_ts: Option<u64>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, String>> + Send + 'a>>
    {
        let state = self.state.clone();
        Box::pin(async move {
            insert_pdu(&state, room_id, sender.to_string(), kind.to_string(), content, jvalue(&extra_fields), origin_server_ts)
                .await
                .map(|(id, _)| id)
                .map_err(|e| e.to_string())
        })
    }

// persist_room_secret:start
//   purpose: Persist the room's selective-replication secret sidecar (32 bytes, 0600)
//            beside the room journal so a restart resubscribes before the first catch-up.
//   input:  room_id, secret (32 bytes)
//   output: none (best-effort; failure only logged)
//   sideEffects: writes <data_dir>/rooms/<sanitized>.secret (0600); updates room_secrets map;
//                calls cluster.set_room_secret
// persist_room_secret:end
    fn persist_room_secret(&self, room_id: &str, secret: &[u8]) {
        if let Some(dir) = self.state.persist.data_dir.as_ref() {
            let path = dir.join("rooms").join(format!(
                "{}.secret",
                crate::persist::sanitize_filename(room_id)
            ));
            if let Err(e) = std::fs::write(&path, secret) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-host: selective: secret sidecar for {room_id}: {e}");
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
            }
        }
        if let Ok(mut m) = self.state.room_secrets.lock() {
            m.insert(room_id.to_string(), secret.to_vec());
        }
        #[cfg(feature = "cluster")]
        if let Some(cluster) = self.state.cluster.as_ref() {
            cluster.set_room_secret(room_id, secret.to_vec());
        }
    }
}
