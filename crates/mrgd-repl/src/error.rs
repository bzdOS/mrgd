// START_AI_HEADER
// MODULE: matrix-hs/src/error.rs
// PURPOSE: Error type for the CS-API handlers.  Converts to axum IntoResponse so
//          handlers can use `?` and the HTTP layer returns a well-formed JSON error body
//          compatible with the Matrix error schema (errcode + error).
// DEPENDENCIES: axum, serde_json, thiserror
// PUBLIC_API: HsError
// END_AI_HEADER

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use thiserror::Error;

// HsError:start
//   purpose: Unified error type for all CS-API handlers.
//            Variants map to Matrix-compatible errcode strings and HTTP status codes.
//            Handlers return Result<T, HsError>; axum calls into_response() on Err.
//   input:  variant construction at call site
//   output: HTTP response with JSON body {"errcode":"M_*","error":"..."}
//   sideEffects: none
// HsError:end
#[derive(Debug, Error)]
pub enum HsError {
    #[error("room not found: {0}")]
    RoomNotFound(String),

    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("internal error: {0}")]
    Internal(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("forbidden: {0}")]
    Forbidden(String),

    /// Room alias is already taken by another room (cluster-wide barrier rejected).
    /// Maps to Matrix errcode M_ROOM_IN_USE (HTTP 400).
    #[error("room alias already taken: {0}")]
    RoomInUse(String),

    /// Bearer token is missing, invalid, or has an invalid HMAC signature.
    /// Maps to Matrix errcode M_UNKNOWN_TOKEN (HTTP 401).
    #[error("unknown token: {0}")]
    UnknownToken(String),

    /// No Authorization header at all. Maps to M_MISSING_TOKEN (HTTP 401), which is
    /// what the spec asks for when a token was required and none was sent; a token
    /// that was sent but is bad stays UnknownToken.
    #[error("missing token: {0}")]
    MissingToken(String),

    /// Upload body exceeded the server's configured media size limit.
    /// Maps to Matrix errcode M_TOO_LARGE (HTTP 413).
    #[error("payload too large: {0}")]
    TooLarge(String),

    /// Grow-set writes are paused until the first catch-up with the peer is done
    /// (startup_gate.rs). Maps to 503 M_LIMIT_EXCEEDED with retry_after_ms.
    #[error("starting up, catching up with peer; retry in {0} ms")]
    GateClosed(u64),

    /// A change could not be written to disk. 507 M_UNKNOWN: the client repeats it.
    #[error("not saved: {0}")]
    Storage(String),
}

// startup_gate_response:start
//   purpose: Build the 503 body for a closed startup gate: M_LIMIT_EXCEEDED with retry_after_ms.
//   input:  retry_after_ms
//   output: axum Response (503)
//   sideEffects: none
// startup_gate_response:end
/// 503 body for a closed startup gate. M_LIMIT_EXCEEDED + retry_after_ms is the
/// errcode clients already know to retry on after a delay.
pub fn startup_gate_response(retry_after_ms: u64) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(serde_json::json!({
            "errcode": "M_LIMIT_EXCEEDED",
            "error": "server is starting up and catching up with its peer; retry shortly",
            "retry_after_ms": retry_after_ms,
        })),
    )
        .into_response()
}

/// 507 for a change the disk did not take. The cause (it names server paths)
/// stays in the log.
pub fn storage_response() -> Response {
    (
        StatusCode::INSUFFICIENT_STORAGE,
        Json(json!({ "errcode": "M_UNKNOWN", "error": "the server could not save this; retry later" })),
    )
        .into_response()
}

impl IntoResponse for HsError {
    // HsError::into_response:start
    //   purpose: Map each HsError variant to its HTTP status and Matrix errcode; GateClosed goes
    //            through startup_gate_response.
    //   input:  self: HsError
    //   output: axum Response with {errcode, error}
    //   sideEffects: none
    // HsError::into_response:end
    fn into_response(self) -> Response {
        if let HsError::GateClosed(ms) = &self {
            return startup_gate_response(*ms);
        }
        if let HsError::Storage(_) = &self {
            return storage_response();
        }
        let (status, errcode, msg) = match &self {
            HsError::RoomNotFound(r) => (
                StatusCode::NOT_FOUND,
                "M_NOT_FOUND",
                format!("room not found: {r}"),
            ),
            HsError::BadRequest(m) => (StatusCode::BAD_REQUEST, "M_BAD_JSON", m.clone()),
            HsError::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, "M_UNKNOWN", m.clone()),
            HsError::NotFound(m) => (StatusCode::NOT_FOUND, "M_NOT_FOUND", m.clone()),
            HsError::Forbidden(m) => (StatusCode::FORBIDDEN, "M_FORBIDDEN", m.clone()),
            HsError::RoomInUse(m) => (StatusCode::BAD_REQUEST, "M_ROOM_IN_USE", m.clone()),
            HsError::UnknownToken(m) => {
                let body = json!({ "errcode": "M_UNKNOWN_TOKEN", "error": m.clone(), "soft_logout": false });
                return (StatusCode::UNAUTHORIZED, Json(body)).into_response();
            }
            HsError::MissingToken(m) => (StatusCode::UNAUTHORIZED, "M_MISSING_TOKEN", m.clone()),
            HsError::TooLarge(m) => (StatusCode::PAYLOAD_TOO_LARGE, "M_TOO_LARGE", m.clone()),
            HsError::GateClosed(_) | HsError::Storage(_) => unreachable!("handled above"),
        };
        (status, Json(json!({ "errcode": errcode, "error": msg }))).into_response()
    }
}
