// START_AI_HEADER
// MODULE: crates/runtime/src/hub_error.rs
// PURPOSE: Why opening, joining or syncing a hub failed: a word a client acts
//          on beside the sentence it may show.
// INTENT: The kind is set where the failure arises (the ssh session, the disk,
//         the key file, the checks of a join) and travels with it; nothing
//         reads it out of the sentence. "verdict.kind" of the status is the
//         same word.
// DEPENDENCIES: std, crate::hub_write
// PUBLIC_API: HubError, kind
// END_AI_HEADER

use std::fmt;
use std::io;
use std::path::Path;

/// The values of [`HubError::kind`].
pub mod kind {
    /// The repository was not reached, or the link to it was lost.
    pub const OFFLINE: &str = "offline";
    /// The server was reached for, or talking, and then said nothing.
    pub const SILENT: &str = "silent";
    /// The address cannot be used, or its host name does not resolve.
    pub const ADDRESS: &str = "address";
    /// The server does not accept this device's key.
    pub const REVOKED: &str = "revoked";
    /// The repository side refused.
    pub const REFUSED: &str = "refused";
    /// The server's key is not the one of this connection.
    pub const SERVER_KEY: &str = "server-key";
    /// This device has no room.
    pub const NO_SPACE: &str = "no-space";
    /// The stored device key cannot be opened with the storage key given.
    pub const KEY_LOCKED: &str = "key-locked";
    /// The hub has already joined, or has a history of its own.
    pub const JOINED: &str = "joined";
    /// The connection record (or invite) cannot be read.
    pub const RECORD: &str = "record";
    /// Another join or sync holds the hub.
    pub const BUSY: &str = "busy";
    /// The hub is read-only.
    pub const READ_ONLY: &str = "read-only";
    /// Both sides changed a file; the repository's version was kept.
    pub const CONFLICT: &str = "conflict";
    /// Anything else on this device.
    pub const LOCAL: &str = "local";
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubError {
    /// One of [`kind`].
    pub kind: &'static str,
    pub message: String,
    /// The repository side's own words of a refusal, for the status.
    pub(crate) said: Option<String>,
}

impl HubError {
    pub fn new(kind: &'static str, message: impl Into<String>) -> HubError {
        HubError {
            kind,
            message: message.into(),
            said: None,
        }
    }

    // HubError::io:start
    //   purpose: A failed file operation under the hub.
    //   input:  the path, the error
    //   output: "read-only" for a sealed hub, "no-space" when the file system
    //           has no room for the write, else "local"
    //   sideEffects: none
    // HubError::io:end
    pub(crate) fn io(path: &Path, error: io::Error) -> HubError {
        use io::ErrorKind::{FileTooLarge, QuotaExceeded, StorageFull};
        let kind = if crate::hub_write::is_sealed(path) {
            kind::READ_ONLY
        } else if matches!(error.kind(), StorageFull | QuotaExceeded | FileTooLarge) {
            kind::NO_SPACE
        } else {
            kind::LOCAL
        };
        HubError::new(kind, format!("hub: {}: {error}", path.display()))
    }

    /// The same failure, said with `before` in front.
    pub(crate) fn said_after(mut self, before: &str) -> HubError {
        self.message = format!("{before}{}", self.message);
        self
    }
}

impl fmt::Display for HubError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for HubError {}

/// A failure nothing more is known of is "local".
impl From<String> for HubError {
    fn from(message: String) -> HubError {
        HubError::new(kind::LOCAL, message)
    }
}

impl From<&str> for HubError {
    fn from(message: &str) -> HubError {
        HubError::new(kind::LOCAL, message)
    }
}

impl From<HubError> for String {
    fn from(error: HubError) -> String {
        error.message
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // CONTRACT: A full file system is "no-space", a sealed hub "read-only".
    #[test]
    fn file_errors_get_their_kind() {
        let path = std::env::temp_dir().join(format!("hub-error-{}", std::process::id()));
        let of = |e: io::ErrorKind| HubError::io(&path, e.into()).kind;
        assert_eq!(of(io::ErrorKind::StorageFull), kind::NO_SPACE);
        assert_eq!(of(io::ErrorKind::QuotaExceeded), kind::NO_SPACE);
        assert_eq!(of(io::ErrorKind::NotFound), kind::LOCAL);
        crate::hub_write::seal(&path);
        assert_eq!(of(io::ErrorKind::PermissionDenied), kind::READ_ONLY);
    }
}
