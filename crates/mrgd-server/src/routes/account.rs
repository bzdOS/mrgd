// START_AI_HEADER
// MODULE: matrix-hs/src/routes/account.rs
// PURPOSE: Account-related CS-API endpoints for Stage 2.
//          whoami, capabilities, pushrules, filter, joined_rooms, profile, devices,
//          and deactivate.
// DEPENDENCIES: axum, AppState, auth
// PUBLIC_API: get_whoami, get_capabilities, get_pushrules, post_user_filter,
//             get_user_filter, get_joined_rooms, get_profile, get_displayname,
//             get_devices, post_deactivate, post_logout, post_logout_all,
//             post_user_directory_search
// END_AI_HEADER

use crate::{auth::{self, authenticate}, error::HsError, state::AppState};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

// resolve_user_id_from_token:start
//   purpose: Verify a Bearer token and return the user_id it encodes.
//            ONLY signed "mxt_..." tokens (auth::verify_token, HMAC-SHA256) authenticate.
//            There is NO legacy "tok_<localpart>" acceptance — a forgeable prefix token
//            is not a credential.  Returns None if the token is absent, malformed, or has
//            an invalid MAC; callers convert None to 401 M_UNKNOWN_TOKEN.
//            The returned user_id is the identity minted into the token; rename resolution
//            (AppState.renamed lookup) is the caller's responsibility.
//   input:  token — Bearer token string; secret — HMAC key
//            (server_name retained for signature symmetry; unused since the mint-encoded
//             user_id already carries the server part)
//   output: Option<String> — Matrix user_id ("@user:server") or None
//   sideEffects: none
// resolve_user_id_from_token:end
pub fn resolve_user_id_from_token(
    token: &str,
    secret: &[u8],
    _server_name: &str,
) -> Option<String> {
    // Only signed mxt_ tokens authenticate. No tok_ fallback.
    // Note: epoch is NOT checked here — this is a low-level tokenverify, not full auth.
    // Epoch checking (revocation gate) happens in auth::extract_caller only.
    auth::verify_token(secret, token).map(|(uid, _, _)| uid)
}

// get_whoami:start
//   purpose: Return the user_id for the authenticated user.
//            Verifies the Bearer token via auth::verify_token (signed mxt_ tokens only).
//            Checks AppState.renamed: if the localpart was renamed, returns the NEW
//            user_id so the client discovers its new identity on the next poll.
//            Missing/invalid token → 401 M_UNKNOWN_TOKEN.
//   input:  State(AppState), headers with Authorization: Bearer <token>
//   output: JSON {"user_id":"@<user>:<server>","device_id":"<device_id>"}
//   sideEffects: none (read-only access to AppState.renamed + AppState.users)
// get_whoami:end
pub async fn get_whoami(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, HsError> {
    let (user_id, _device_id) = authenticate(&headers, &state)?;

    // Extract the localpart from the verified user_id.
    let orig_localpart = user_id
        .strip_prefix('@')
        .and_then(|s| s.split(':').next())
        .unwrap_or(&user_id);

    // Check if this localpart was renamed (lost a grow-set conflict).
    let (user_id, device_id) = {
        let renamed = state
            .renamed
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;

        if let Some(new_user_id) = renamed.get(orig_localpart) {
            let new_localpart = new_user_id
                .strip_prefix('@')
                .and_then(|s| s.split(':').next())
                .unwrap_or(orig_localpart);
            let device_id = state
                .users
                .lock()
                .ok()
                .and_then(|u| u.get(new_localpart).map(|r| r.device_id.clone()))
                .unwrap_or_else(|| "DEVICE1".to_string());
            (new_user_id.clone(), device_id)
        } else {
            (user_id.clone(), _device_id)
        }
    };

    Ok(Json(json!({
        "user_id":   user_id,
        "device_id": device_id,
    })))
}

// get_capabilities:start
//   purpose: Return server capabilities for the Matrix client.
//   input:  none
//   output: JSON {"capabilities":{...}}
//   sideEffects: none
// get_capabilities:end
pub async fn get_capabilities() -> Json<Value> {
    Json(json!({
        "capabilities": {
            "m.room_versions": {
                "default": "10",
                "available": {
                    "9":  "stable",
                    "10": "stable",
                    "11": "stable"
                }
            },
            "m.change_password": { "enabled": true }
        }
    }))
}

// get_pushrules:start
//   purpose: Return empty push rules (stub).
//   input:  none
//   output: JSON {"global":{...}}
//   sideEffects: none
// get_pushrules:end
pub async fn get_pushrules() -> Json<Value> {
    Json(json!({
        "global": {
            "content":   [],
            "override":  [],
            "room":      [],
            "sender":    [],
            "underride": []
        }
    }))
}

// post_user_filter:start
//   purpose: Accept a filter upload and return a filter_id (stub).
//   input:  user_id path param, optional JSON body
//   output: JSON {"filter_id":"0"}
//   sideEffects: none
// post_user_filter:end
pub async fn post_user_filter(
    Path(_user_id): Path<String>,
    _body: Option<Json<Value>>,
) -> Json<Value> {
    Json(json!({ "filter_id": "0" }))
}

// get_user_filter:start
//   purpose: Return a stored filter by ID (stub — returns empty filter).
//   input:  user_id, filter_id path params
//   output: JSON {}
//   sideEffects: none
// get_user_filter:end
pub async fn get_user_filter(Path((_user_id, _filter_id)): Path<(String, String)>) -> Json<Value> {
    Json(json!({}))
}

// get_joined_rooms:start
//   purpose: Return the list of room_ids where the authenticated user is a member.
//   input:  State(AppState), headers
//   output: JSON {"joined_rooms":["!room:server",...]}
//   sideEffects: none
// get_joined_rooms:end
pub async fn get_joined_rooms(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, HsError> {
    let (user_id, _device_id) = authenticate(&headers, &state)?;

    let rs = state
        .room_state
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?;

    let mut joined: Vec<String> = Vec::new();
    for (room_id, events) in rs.iter() {
        let is_member = events.iter().any(|ev| {
            ev.event_type == "m.room.member"
                && ev.state_key == user_id
                && ev.content.get("membership").and_then(|v| v.as_str()) == Some("join")
        });
        if is_member {
            joined.push(room_id.clone());
        }
    }

    Ok(Json(json!({ "joined_rooms": joined })))
}

// displayname_of:start
//   purpose: The ONE place that turns a Matrix user id into the displayname both
//            profile routes answer with.  Returns None when the id carries no
//            localpart ("@:server", or a bare server name), so a caller can tell
//            "this user has no displayname" from "this user is called alice".
//            Both /profile/{userId} and /profile/{userId}/displayname go through
//            it, which is what keeps them in agreement: the sub-resource can
//            never disagree with the full profile about the same user.
//   input:  user_id — Matrix user id ("@localpart:server") or a bare name
//   output: Option<String> — the localpart, or None when there is none
//   sideEffects: none (pure)
// displayname_of:end
fn displayname_of(user_id: &str) -> Option<String> {
    let localpart = user_id
        .strip_prefix('@')
        .unwrap_or(user_id)
        .split(':')
        .next()
        .unwrap_or_default();
    if localpart.is_empty() {
        None
    } else {
        Some(localpart.to_string())
    }
}

// profile_lookup:start
//   purpose: The profile store half of the profile routes: (displayname,
//            avatar_url) of a user id from the users map, Some only when the
//            record exists AND carries a profile (synthetic role accounts, see
//            set_agent_profile). Everything else — unknown user, real
//            registration, empty localpart — falls back to the routes' historic
//            localpart behaviour, so existing clients see no change.
//   input:  state, user_id — Matrix user id ("@localpart:server") or a bare name
//   output: Option<(displayname, avatar_url)>
//   sideEffects: none
// profile_lookup:end
fn profile_lookup(state: &crate::AppState, user_id: &str) -> Option<(String, String)> {
    let localpart = displayname_of(user_id)?;
    let users = state.users.lock().ok()?;
    let rec = users.get(&localpart)?;
    Some((
        rec.displayname.clone()?,
        rec.avatar_url.clone()?,
    ))
}

// get_profile:start
//   purpose: Return profile information for a user. A synthetic role account's
//            profile (displayname + avatar_url, see set_agent_profile) is
//            answered as stored; every other user keeps the historic behaviour:
//           JSON {"displayname":"<localpart>"}; an id with no localpart is
//           echoed back as the displayname rather than answered with an empty
//           string, which is what this route has always done for such an id.
//   sideEffects: none
// get_profile:end
pub async fn get_profile(
    State(state): State<Arc<crate::AppState>>,
    Path(user_id): Path<String>,
) -> Json<Value> {
    let mut body = serde_json::Map::new();
    match profile_lookup(&state, &user_id) {
        Some((displayname, avatar_url)) => {
            body.insert("displayname".to_string(), json!(displayname));
            body.insert("avatar_url".to_string(), json!(avatar_url));
        }
        None => {
            let displayname = displayname_of(&user_id).unwrap_or_else(|| user_id.clone());
            body.insert("displayname".to_string(), json!(displayname));
        }
    }
    Json(Value::Object(body))
}

// get_displayname:start
//   purpose: GET /_matrix/client/{v3,r0}/profile/{userId}/displayname — the
//            displayname sub-resource clients call instead of parsing the full
//            profile.  Same source of truth as get_profile, so for every user the
//            two agree on the name; the only difference is the body: a user with a
//            displayname gets {"displayname": …}, a user without one gets {}
//            (the field is absent, not null and not an empty string).  An unknown
//            user is NOT an error here: it answers exactly what the full profile
//            answers for it today, because a client that gets 404 from the
//            sub-resource and 200 from the full profile has to treat the user as
//            present.  Requires no access token, like the full profile.
//   input:  userId path param
//   output: JSON {"displayname": "<name>"} or {}
//   sideEffects: none
// get_displayname:end
pub async fn get_displayname(
    State(state): State<Arc<crate::AppState>>,
    Path(user_id): Path<String>,
) -> Json<Value> {
    match profile_lookup(&state, &user_id)
        .map(|(displayname, _)| displayname)
        .or_else(|| displayname_of(&user_id))
    {
        Some(name) => Json(json!({ "displayname": name })),
        None => Json(json!({})),
    }
}

// get_devices:start
//   purpose: Return the list of devices for the authenticated user.
//   input:  State(AppState), headers with Authorization: Bearer <token>
//   output: JSON {"devices":[{"device_id":"<id>","last_seen_ts":<unix ms, 0 if unknown>}]}
//   sideEffects: authenticate best-effort updates the caller last-seen cache; the list itself is read-only
// get_devices:end
pub async fn get_devices(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, HsError> {
    let (user_id, _) = authenticate(&headers, &state)?;
    let devices = state.listed_devices(&user_id);
    let devices_json: Vec<Value> = devices
        .iter()
        .map(|d| {
            let last_seen_ts = state.device_seen_ts(&user_id, d).unwrap_or(0);
            json!({ "device_id": d, "last_seen_ts": last_seen_ts })
        })
        .collect();
    Ok(Json(json!({ "devices": devices_json })))
}

#[derive(Debug, Deserialize, Default)]
pub struct DeviceDeleteAuth {
    #[serde(rename = "type")]
    auth_type: Option<String>,
    session: Option<String>,
    user: Option<String>,
    password: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct DeleteDevicesBody {
    auth: Option<DeviceDeleteAuth>,
    devices: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Default)]
pub struct DeleteDeviceBody {
    auth: Option<DeviceDeleteAuth>,
}

fn device_delete_uia_challenge(state: &Arc<AppState>) -> Response {
    match state.issue_uia_session() {
        Ok(id) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "flows": [{ "stages": ["m.login.password"] }],
                "params": {},
                "session": id,
            })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "errcode": "M_UNKNOWN", "error": e })),
        )
            .into_response(),
    }
}

async fn verify_device_delete_password(
    state: &Arc<AppState>,
    user_id: &str,
    auth: &DeviceDeleteAuth,
) -> Result<(), Response> {
    if let Some(auth_user) = &auth.user {
        if auth_user != user_id {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "errcode": "M_FORBIDDEN", "error": "device does not belong to this user" })),
            )
                .into_response());
        }
    }
    let session_id = auth.session.as_deref().unwrap_or("");
    let session_valid = match state.consume_uia_session(session_id) {
        Ok(v) => v,
        Err(e) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "errcode": "M_UNKNOWN", "error": e })),
            )
                .into_response())
        }
    };
    if !session_valid {
        return Err(device_delete_uia_challenge(state));
    }
    let password = auth.password.as_deref().unwrap_or("");
    let localpart = user_id
        .strip_prefix('@')
        .and_then(|s| s.split(':').next())
        .unwrap_or(user_id);
    // check_password also refuses a password changed while it was being checked.
    crate::routes::login::check_password(state, localpart, password)
        .await
        .map_err(|e| match e {
            HsError::Forbidden(_) => (
                StatusCode::FORBIDDEN,
                Json(json!({ "errcode": "M_FORBIDDEN", "error": "password does not match" })),
            )
                .into_response(),
            other => other.into_response(),
        })?;
    Ok(())
}

// post_delete_devices:start
//   purpose: POST /_matrix/client/v3/delete_devices — UIA-gated deletion of the
//            caller's own devices. Deletes their access-token validity and
//            to-device queues.
//   input:  State(AppState), headers, JSON body
//   output: 200 {} on success; 401 UIA challenge or M_UNKNOWN_TOKEN
//   sideEffects: removes devices and to-device queues; revokes device tokens
// post_delete_devices:end
pub async fn post_delete_devices(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<DeleteDevicesBody>>,
) -> Response {
    let (user_id, _device_id) = match authenticate(&headers, &state) {
        Ok(caller) => caller,
        Err(HsError::MissingToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_MISSING_TOKEN", "error": "missing access token" })),
            )
                .into_response();
        }
        Err(HsError::UnknownToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "invalid or revoked token", "soft_logout": false })),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "errcode": "M_UNKNOWN", "error": "internal error" })),
            )
                .into_response();
        }
    };

    let body = body.map(|b| b.0).unwrap_or_default();
    let auth = match body.auth {
        None => return device_delete_uia_challenge(&state),
        Some(a) => a,
    };
    if auth.auth_type.as_deref() != Some("m.login.password") {
        return device_delete_uia_challenge(&state);
    }
    if let Err(resp) = verify_device_delete_password(&state, &user_id, &auth).await {
        return resp;
    }

    let mut seen = std::collections::HashSet::new();
    for device_id in body.devices.unwrap_or_default() {
        if !seen.insert(device_id.clone()) {
            continue;
        }
        state.remove_device(&user_id, &device_id);
    }
    // Device-list change: peers sharing a room need device_lists.left/changed,
    // so gossip it the same way deactivate does.
    #[cfg(feature = "cluster")]
    let _ = crate::routes::keys::gossip_device_list_change(&state, &user_id).await;

    (StatusCode::OK, Json(json!({}))).into_response()
}

// delete_device:start
//   purpose: DELETE /_matrix/client/v3/devices/{device_id} — UIA-gated deletion
//            of one of the caller's own devices.
//   input:  State(AppState), Path(device_id), headers, optional JSON body
//   output: 200 {} on success; 401 UIA challenge or M_UNKNOWN_TOKEN
//   sideEffects: removes device and to-device queue; revokes device token
// delete_device:end
pub async fn delete_device(
    State(state): State<Arc<AppState>>,
    Path(device_id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<DeleteDeviceBody>>,
) -> Response {
    let (user_id, _device_id) = match authenticate(&headers, &state) {
        Ok(caller) => caller,
        Err(HsError::MissingToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_MISSING_TOKEN", "error": "missing access token" })),
            )
                .into_response();
        }
        Err(HsError::UnknownToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "invalid or revoked token", "soft_logout": false })),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "errcode": "M_UNKNOWN", "error": "internal error" })),
            )
                .into_response();
        }
    };

    let body = body.map(|b| b.0).unwrap_or_default();
    let auth = match body.auth {
        None => return device_delete_uia_challenge(&state),
        Some(a) => a,
    };
    if auth.auth_type.as_deref() != Some("m.login.password") {
        return device_delete_uia_challenge(&state);
    }
    if let Err(resp) = verify_device_delete_password(&state, &user_id, &auth).await {
        return resp;
    }

    state.remove_device(&user_id, &device_id);
    // Device-list change: peers sharing a room need device_lists.left/changed,
    // so gossip it the same way deactivate does.
    #[cfg(feature = "cluster")]
    let _ = crate::routes::keys::gossip_device_list_change(&state, &user_id).await;
    (StatusCode::OK, Json(json!({}))).into_response()
}

// internal_error:start
//   purpose: The 500 answer of an account action whose step did not happen.
//   input:  what — the step, for the log only
//   output: Response
//   sideEffects: one stderr line
// internal_error:end
fn internal_error(what: &str) -> Response {
    mrgd_core::wall_eprintln!("[matrix-hs] account: {what}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "errcode": "M_UNKNOWN", "error": "internal error" })),
    )
        .into_response()
}

// post_deactivate:start
//   purpose: POST /_matrix/client/v3/account/deactivate — authenticated, then
//            confirmed with the password (UIA, as device deletion). The
//            deactivation is on disk before anything else changes; after the 200
//            no token of the account works, it cannot log in and its name is not
//            given out again. An account nobody knows the password of (hub
//            placeholder, operator-made observer) cannot be deactivated here.
//   input:  State(AppState), headers with Authorization: Bearer <token>, JSON
//           {"auth": {type, session, password}}
//   output: 200 {}; 401 challenge or bad token; 403 wrong password; 500 when any
//           step did not happen
//   sideEffects: account_state.jsonl; users, deactivated, devices, pushers;
//                device-list change gossiped
// post_deactivate:end
pub async fn post_deactivate(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<DeleteDeviceBody>>,
) -> Response {
    let (user_id, _device_id) = match authenticate(&headers, &state) {
        Ok(caller) => caller,
        Err(HsError::MissingToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_MISSING_TOKEN", "error": "missing access token" })),
            ).into_response();
        }
        Err(HsError::UnknownToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "invalid or revoked token", "soft_logout": false })),
            ).into_response();
        }
        Err(e) => return internal_error(&format!("authenticate: {e:?}")),
    };

    let auth = match body.and_then(|b| b.0.auth) {
        Some(a) if a.auth_type.as_deref() == Some("m.login.password") => a,
        _ => return device_delete_uia_challenge(&state),
    };

    let own = crate::state::localpart(&user_id).to_string();
    // A token of a renamed account still carries the old name.
    let held = match state.users.lock() {
        Ok(users) => users.contains_key(&own),
        Err(e) => return internal_error(&format!("users: {e}")),
    };
    let target = match state.renamed.lock() {
        Ok(renamed) => match renamed.get(&own) {
            Some(new) if !held => crate::state::localpart(new).to_string(),
            _ => own.clone(),
        },
        Err(e) => return internal_error(&format!("renamed: {e}")),
    };
    let target_id = format!("@{target}:{}", state.server_name);
    if let Err(resp) = verify_device_delete_password(&state, &target_id, &auth).await {
        return resp;
    }

    // The old name of a renamed account goes first: if the second write fails
    // the account is still whole.
    let mut names = vec![own.clone()];
    if target != own {
        names.push(target.clone());
    }
    for name in &names {
        let record = json!({ "localpart": name, "deactivated": true });
        if let Err(e) = state.persist_account_state(&record) {
            return internal_error(&e);
        }
    }
    for name in &names {
        if !state.deactivate_account(name) {
            return internal_error("deactivate: a lock is poisoned");
        }
    }

    for device in state.list_devices(&target_id).unwrap_or_default() {
        state.remove_device(&target_id, &device);
    }
    match state.push.pushers.lock() {
        Ok(mut pushers) => pushers.retain(|key, _| key.0 != target_id),
        Err(e) => return internal_error(&format!("pushers: {e}")),
    }
    if let Err(e) = state.mark_device_list_changed(&target_id) {
        return internal_error(&format!("device list: {e}"));
    }
    #[cfg(feature = "cluster")]
    if let Err(e) = crate::routes::keys::gossip_device_list_change(&state, &target_id).await {
        return internal_error(&format!("device list gossip: {e:?}"));
    }

    (StatusCode::OK, Json(json!({}))).into_response()
}

// post_logout:start
//   purpose: POST /_matrix/client/v3/logout — authenticated. Revokes the presented
//            device's token through the same revoked_devices store that
//            DELETE /devices/{id} uses (AppState::remove_device); authenticate then
//            rejects the old token with M_UNKNOWN_TOKEN via its device-revoked gate.
//            A later login with the same device_id re-registers it (add_device clears
//            the revoke marker), so same-id re-login keeps working. Before the
//            revocation store landed this endpoint only returned a spec-shaped 200
//            so clients could finish local logout; the single-device SEAM is closed
//            now (all-sessions revocation is post_logout_all).
//   input:  State(AppState), headers with Authorization: Bearer <token>
//   output: 200 {} on success; 401 M_MISSING_TOKEN / M_UNKNOWN_TOKEN on bad auth
//   sideEffects: remove_device(user, device): revokes the token, drops that device's
//                keys / one-time keys and to-device queues, records a device-list change
// post_logout:end
pub async fn post_logout(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    match authenticate(&headers, &state) {
        // Revoke the presented device's token through the same revoked_devices store
        // that DELETE /devices/{id} uses (remove_device); authenticate then rejects the
        // old token with M_UNKNOWN_TOKEN. A later login with the same device_id calls
        // add_device, which clears the revoke marker (re-login of the same id works).
        Ok((user_id, device_id)) => {
            state.remove_device(&user_id, &device_id);
            (StatusCode::OK, Json(json!({}))).into_response()
        },
        Err(HsError::MissingToken(_)) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "errcode": "M_MISSING_TOKEN", "error": "missing access token" }))
        )
            .into_response(),
        Err(HsError::UnknownToken(_)) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "invalid or revoked token", "soft_logout": false }))
        )
            .into_response(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "errcode": "M_UNKNOWN", "error": "internal error" }))
        )
            .into_response(),
    }
}

// post_logout_all:start
//   purpose: POST /_matrix/client/v3/logout/all — authenticated. Kills every session
//            for the caller by raising the local user's revocation epoch. All tokens
//            minted at the old epoch then fail authenticate's epoch gate
//            (token_epoch < record.epoch -> M_UNKNOWN_TOKEN), including the current
//            token; a later login mints tokens at the new epoch. Before the revocation
//            store landed this only returned a spec-shaped 200 so clients got a valid
//            response instead of a 404; the all-sessions SEAM is closed now.
//   input:  State(AppState), headers with Authorization: Bearer <token>
//   output: 200 {} on success; 401 M_MISSING_TOKEN / M_UNKNOWN_TOKEN on bad auth
//   sideEffects: increments the local user's record.epoch by one (users map)
// post_logout_all:end
pub async fn post_logout_all(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    // All sessions are killed by raising the user's revocation epoch. Every token
    // minted at the old epoch then fails the auth.rs epoch gate
    // (token_epoch < record.epoch -> M_UNKNOWN_TOKEN), including the current one.
    let (user_id, _device_id) = match authenticate(&headers, &state) {
        Ok(caller) => caller,
        Err(HsError::MissingToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_MISSING_TOKEN", "error": "missing access token" })),
            )
                .into_response();
        }
        Err(HsError::UnknownToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "invalid or revoked token", "soft_logout": false })),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "errcode": "M_UNKNOWN", "error": "internal error" })),
            )
                .into_response();
        }
    };

    let localpart = user_id
        .strip_prefix('@')
        .and_then(|s| s.split(':').next())
        .unwrap_or(&user_id);
    let epoch = match state.users.lock() {
        Ok(mut users) => users.get_mut(localpart).map(|record| {
            record.epoch = record.epoch.saturating_add(1);
            record.epoch
        }),
        Err(e) => return internal_error(&format!("users: {e}")),
    };
    if let Some(epoch) = epoch {
        let record = json!({ "localpart": localpart, "epoch": epoch });
        if let Err(e) = state.persist_account_state(&record) {
            return internal_error(&e);
        }
    }

    (StatusCode::OK, Json(json!({}))).into_response()
}

// post_user_directory_search:start
//   purpose: POST /_matrix/client/v3/user_directory/search — authenticated.
//            Real clients call this for invite-contact/start-chat typeahead; its
//            total absence (404) surfaced live as a visible "Unrecognized
//            request" toast in FluffyChat and silently blocked the invite flow
//            (no search results ever appear, so there is nothing to tap to
//            confirm an invite). Matches registered, non-deactivated users
//            whose localpart contains search_term (case-insensitive substring;
//            this server has no separate display_name store — see get_profile
//            — so localpart doubles as display_name here too).
//   input:  JSON body {"search_term": str, "limit"?: u64};
//           Authorization: Bearer <mxt_ token>
//   output: 200 {"results": [{"user_id","display_name"}], "limited": bool}
//           401 M_UNKNOWN_TOKEN on missing/invalid token
//   sideEffects: none (read-only)
// post_user_directory_search:end
#[derive(serde::Deserialize)]
pub struct UserDirectorySearchRequest {
    search_term: String,
    limit: Option<usize>,
}

pub async fn post_user_directory_search(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Json<UserDirectorySearchRequest>,
) -> Response {
    let (_user_id, _device_id) = match authenticate(&headers, &state) {
        Ok(caller) => caller,
        Err(HsError::MissingToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_MISSING_TOKEN", "error": "missing access token" })),
            ).into_response();
        }
        Err(HsError::UnknownToken(_)) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "invalid or revoked token", "soft_logout": false })),
            ).into_response();
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "errcode": "M_UNKNOWN", "error": "internal error" })),
            ).into_response();
        }
    };

    let term = body.search_term.to_lowercase();
    let limit = body.limit.unwrap_or(10).max(1);

    let deactivated = state
        .deactivated
        .lock()
        .map(|d| d.clone())
        .unwrap_or_default();
    let mut matches: Vec<(String, String)> = state
        .users
        .lock()
        .map(|users| {
            users
                .keys()
                .filter(|localpart| !deactivated.contains(*localpart))
                .filter(|localpart| localpart.to_lowercase().contains(&term))
                .map(|localpart| {
                    let user_id = format!("@{localpart}:{}", state.server_name);
                    (user_id, localpart.clone())
                })
                .collect()
        })
        .unwrap_or_default();
    matches.sort();

    let limited = matches.len() > limit;
    let results: Vec<Value> = matches
        .into_iter()
        .take(limit)
        .map(|(user_id, display_name)| json!({ "user_id": user_id, "display_name": display_name }))
        .collect();

    (
        StatusCode::OK,
        Json(json!({ "results": results, "limited": limited })),
    )
        .into_response()
}
