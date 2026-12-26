// START_AI_HEADER
// MODULE: matrix-hs/src/routes/hub_state.rs
// PURPOSE: GET /_mrgd/hub_state — the semantic state of the hub as JSON:
//          tasks (id/status), the journal, the role queues and the ✅/❌
//          decisions. Read-only, for operators (see require_operator). The model and
//          its deterministic field order live in the hub-rooms crate; this
//          module is ONLY the I/O wrapper: it reads the hub mirror the hubd
//          bridge already reads (MATRIX_HS_HUBD_HUB_DIR: tasks/journal jsonl
//          files and queues/*.queue.md) as text and hands it to the crate. A
//          second implementation of the model does not exist here.
// DEPENDENCIES: axum, hub_rooms, crate::{auth, error, state}
// PUBLIC_API: get_hub_state
// END_AI_HEADER

use std::path::Path;
use std::sync::Arc;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use hub_rooms::{build_hub_state, HubStateInput};
use serde_json::Value;

use crate::auth::authenticate;
use crate::error::HsError;
use crate::state::AppState;

// read_lines:start
//   purpose: Every line of one file, or nothing when it cannot be read: one
//            unreadable mirror file must not fail the whole state read.
//   input:  path
//   output: the file's lines (empty on any read error)
//   sideEffects: reads the file
// read_lines:end
fn read_lines(path: &Path) -> Vec<String> {
    runtime::hub_write::read_to_string(path)
        .map(|text| text.lines().map(str::to_string).collect())
        .unwrap_or_default()
}

// read_hub_mirror:start
//   purpose: Read the hub mirror into the crate's text input: every
//            tasks.<node>.events.jsonl line, every journal.<node>.jsonl line
//            and every queues/*.queue.md file. File names are sorted, so the
//            input does not depend on readdir order.
//   input:  hub mirror root
//   output: HubStateInput
//   sideEffects: reads files only; writes nothing
// read_hub_mirror:end
fn read_hub_mirror(dir: &Path) -> HubStateInput {
    let mut input = HubStateInput::default();
    let mut names: Vec<String> = runtime::hub_write::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| entry.path().is_file())
                .filter_map(|entry| entry.file_name().to_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    for name in names {
        let path = dir.join(&name);
        if name.starts_with("tasks.") && name.ends_with(".events.jsonl") {
            input.task_events.extend(read_lines(&path));
        } else if name.starts_with("journal.") && name.ends_with(".jsonl") {
            input.journal_lines.extend(read_lines(&path));
        }
    }
    let queues = dir.join("queues");
    let mut queue_names: Vec<String> = runtime::hub_write::read_dir(&queues)
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| entry.path().is_file())
                .filter_map(|entry| entry.file_name().to_str().map(str::to_string))
                .filter(|name| name.ends_with(".queue.md"))
                .collect()
        })
        .unwrap_or_default();
    queue_names.sort();
    for name in queue_names {
        if let Ok(text) = runtime::hub_write::read_to_string(queues.join(&name)) {
            input.queue_files.push((name, text));
        }
    }
    input
}

// CONTRACT: Every /_mrgd/* route is for operators: a valid token whose user is
// on the operator list (MATRIX_HS_HUBD_OPERATORS). No list, no access.
pub(crate) fn require_operator(headers: &HeaderMap, state: &AppState) -> Result<(), HsError> {
    let (user_id, _device_id) = authenticate(headers, state)?;
    let operators = state
        .hub_operators_override()
        .unwrap_or_else(crate::hubd_bridge::operators_from_env);
    if !operators.contains(&user_id) {
        return Err(HsError::Forbidden("the hub is for its operators".to_string()));
    }
    Ok(())
}

// get_hub_state:start
//   purpose: Serve the hub state: authenticate the Bearer token, read the
//            configured hub mirror and answer with the hub-rooms model as
//            JSON. No hub directory configured answers with the empty state;
//            nothing here ever writes to the hub.
//   input:  headers (Authorization), AppState.hub_dir
//   output: Json<Value> of HubState
//   sideEffects: reads the hub mirror files
// get_hub_state:end
pub async fn get_hub_state(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, HsError> {
    require_operator(&headers, &state)?;
    let Some(dir) = state.hub_dir() else {
        return Ok(Json(build_hub_state(&HubStateInput::default()).to_json()));
    };
    // Others write into the hub: no link in it is read.
    runtime::hub_write::hold(&dir);
    let input = tokio::task::spawn_blocking(move || read_hub_mirror(&dir))
        .await
        .map_err(|e| HsError::Internal(format!("hub state read: {e}")))?;
    Ok(Json(build_hub_state(&input).to_json()))
}
