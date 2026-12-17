// START_AI_HEADER
// MODULE: crates/runtime/src/manifest.rs
// PURPOSE: Plugin manifest types for the runtime seam (ADR docs/adr-seam.md
//          section 2.2): the TOML manifest a plugin ships - name, version,
//          matrix identity, room grants with rights, minimum widget set,
//          data state-event types, design package pointer and entry point -
//          plus TOML parsing and validation. This is parse/validate only: no
//          signatures, keys, catalog, network, install or identity/grant
//          machinery (ADR 2.5/2.6 are later slices).
// DEPENDENCIES: serde (derive), toml (parsing); std only otherwise. The
//          semver check is a small local validator - no semver crate.
// PUBLIC_API: Manifest, ManifestError, parse_manifest, KNOWN_RIGHTS,
//             RoomGrant, WidgetSetRef, DesignRef, EntryPoint
// END_AI_HEADER

//! Plugin manifest: typed TOML description of a runtime plugin.
//!
//! The manifest is the static declaration a plugin ships (ADR 2.2). The
//! runtime parses and validates it before any sandbox or MCP process exists;
//! trust, signatures, catalog and identity granting are deliberately not
//! implemented here (ADR 2.5/2.6).

use serde::{Deserialize, Serialize};

#[cfg(feature = "mcp")]
use crate::mcp::McpError;

/// The finite set of rights a plugin may request for a room (ADR 2.2,
/// rooms[] "rights"). The host grants at most these; anything outside the
/// list is rejected at parse time. The names mirror the bus seam actions
/// (subscribe/send/state/media); host power-level granting is ADR 2.6.
pub const KNOWN_RIGHTS: &[&str] = &["subscribe", "send", "state", "media"];

/// A parsed and validated plugin manifest (ADR 2.2 field list).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Manifest {
    /// Plugin name.
    pub name: String,
    /// Plugin version string.
    pub version: String,
    /// Declared Matrix identity of the plugin (ADR 2.6); verified/granted
    /// later, carried here as data only.
    pub matrix_identity: String,
    /// Rooms the plugin needs, each with the rights it requests. Must be
    /// non-empty; see [`RoomGrant`].
    pub rooms: Vec<RoomGrant>,
    /// Minimum widget set this plugin's UI is built against (name + semver).
    pub min_widget_set: WidgetSetRef,
    /// State-event types the plugin's data uses (ADR 2.2 "data"). The exact
    /// event schemas live in the separate data-events document (ADR 7).
    pub data: Vec<String>,
    /// Design package: mxc attachment of the view plus the state pointer to
    /// its version event (ADR 2.2/2.3). Fetched/verified by later slices.
    pub design: DesignRef,
    /// How the plugin code is entered: an in-process Lua module or an MCP
    /// endpoint. The enum tag is `type`; unknown kinds are rejected.
    pub entry: EntryPoint,
}

/// One room declaration: a room selector plus the rights requested in it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RoomGrant {
    /// Room id, alias or declared logical selector. The host creates/invites
    /// the concrete room at install time (ADR 2.6); not validated here.
    pub room: String,
    /// Requested rights; every entry must be in [`KNOWN_RIGHTS`].
    pub rights: Vec<String>,
}

/// A widget-set reference: its name and the required semver version.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct WidgetSetRef {
    pub name: String,
    /// Semver of the minimum widget set; validated by [`is_valid_semver`].
    pub version: String,
}

/// Design package reference: the view attachment (mxc) and a pointer to the
/// state event that carries the current design version (ADR 2.3/3.1).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DesignRef {
    /// mxc URI of the rfw view package attachment.
    pub mxc: String,
    /// State event type of the version pointer.
    pub state_event_type: String,
    /// State key of the version pointer (often the empty string).
    pub state_key: String,
}

/// Renderer pointer for a built widget package (L3 contract): the semver of
/// the widget set the package targets, the sha256 of the exact JSON bytes and
/// the fallback text the client shows for an unknown/unsupported widget. The
/// runtime only produces these honestly; the client-side checks (semver
/// parse, hash verify, size, depth and unknown-name fallback) stay in the
/// renderer and are not duplicated here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pointer {
    /// Semver of the target widget set (the manifest min_widget_set.version).
    #[serde(rename = "widgetSetVersion")]
    pub widget_set_version: String,
    /// Lowercase hex sha256 of the exact package bytes.
    pub sha256: String,
    /// Text/token the renderer falls back to for an unsupported widget.
    #[serde(rename = "fallbackText")]
    pub fallback_text: String,
}

/// Plugin entry point (ADR 2.2): exactly one of a Lua module or an MCP
/// endpoint. Internally tagged by `type`; the accepted tags are
/// `lua_module` and `mcp_endpoint`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type")]
pub enum EntryPoint {
    /// In-process Lua text module (bytecode is forbidden by the runtime,
    /// ADR 2.2); the manifest only names it here.
    #[serde(rename = "lua_module")]
    LuaModule { module: String },
    /// MCP server endpoint for an out-of-process plugin.
    #[serde(rename = "mcp_endpoint")]
    McpEndpoint { endpoint: String },
}

/// Manifest parse/validation failure. The message is intended to be shown
/// to a plugin author (it names the field and the offending value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestError(pub String);

impl std::fmt::Display for ManifestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ManifestError {}

impl From<toml::de::Error> for ManifestError {
    fn from(err: toml::de::Error) -> Self {
        ManifestError(format!("manifest TOML parse error: {err}"))
    }
}

impl Manifest {
    // validate:start
    //   purpose: Run the semantic checks that TOML typing alone cannot
    //            express: non-empty rooms, known rights, widget-set semver.
    //   input:  the deserialized Manifest (fields already type-checked).
    //   output: Ok(()) when valid; ManifestError naming the field/value.
    //   sideEffects: none
    // validate:end
    fn validate(&self) -> Result<(), ManifestError> {
        if self.rooms.is_empty() {
            return Err(ManifestError(
                "manifest validation failed: rooms must contain at least one [[rooms]] grant"
                    .to_string(),
            ));
        }

        for grant in &self.rooms {
            for right in &grant.rights {
                if !KNOWN_RIGHTS.contains(&right.as_str()) {
                    return Err(ManifestError(format!(
                        "manifest validation failed: unknown right {:?} in room {:?}; \
                         known rights are: {}",
                        right,
                        grant.room,
                        KNOWN_RIGHTS.join(", ")
                    )));
                }
            }
        }

        if !is_valid_semver(&self.min_widget_set.version) {
            return Err(ManifestError(format!(
                "manifest validation failed: min_widget_set.version {:?} is not valid semver \
                 (expected MAJOR.MINOR.PATCH)",
                self.min_widget_set.version
            )));
        }

        // Reject mcp_endpoint when the mcp feature is disabled
        #[cfg(not(feature = "mcp"))]
        if let EntryPoint::McpEndpoint { .. } = &self.entry {
            return Err(ManifestError(
                "manifest validation failed: mcp_endpoint entry requires the 'mcp' feature"
                    .to_string(),
            ));
        }

        Ok(())
    }
}

// parse_manifest:start
//   purpose: Parse a plugin manifest TOML document and validate it, the
//            single entry point for manifest loading.
//   input:  TOML text carrying the ADR 2.2 manifest fields.
//   output: the typed Manifest on success; ManifestError with a clear
//           parse or validation message on any invalid class.
//   sideEffects: none (pure parse + validate; no IO, no network)
// parse_manifest:end
pub fn parse_manifest(input: &str) -> Result<Manifest, ManifestError> {
    let manifest: Manifest = toml::from_str(input)?;
    manifest.validate()?;
    Ok(manifest)
}

// is_valid_semver:start
//   purpose: Minimal semver 2.0.0 core check without the semver crate:
//            MAJOR.MINOR.PATCH numeric identifiers, optional -pre and +build.
//   input:  candidate version string.
//   output: true when the core is three numeric dot-separated identifiers
//           and any pre/build identifiers are non-empty [0-9A-Za-z-].
//   sideEffects: none
// is_valid_semver:end
fn is_valid_semver(value: &str) -> bool {
    let s = value.trim();
    if s.is_empty() {
        return false;
    }

    // core[-pre][+build]: split build metadata off first, then pre-release.
    let (core_pre, build) = match s.split_once('+') {
        Some((core_pre, build)) => {
            if build.is_empty() {
                return false;
            }
            (core_pre, Some(build))
        }
        None => (s, None),
    };

    let (core, pre) = match core_pre.split_once('-') {
        Some((core, pre)) => {
            if pre.is_empty() {
                return false;
            }
            (core, Some(pre))
        }
        None => (core_pre, None),
    };

    let core_parts: Vec<&str> = core.split('.').collect();
    if core_parts.len() != 3 {
        return false;
    }
    for part in core_parts {
        if part.is_empty() || !part.chars().all(|c| c.is_ascii_digit()) {
            return false;
        }
        if part.parse::<u64>().is_err() {
            return false;
        }
    }

    if let Some(pre) = pre {
        for id in pre.split('.') {
            if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
                return false;
            }
        }
    }

    if let Some(build) = build {
        for id in build.split('.') {
            if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
                return false;
            }
        }
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID: &str = r#"
name = "demo"
version = "0.1.0"
matrix_identity = "@demo:test"
data = ["m.demo.state", "m.demo.item"]

[[rooms]]
room = "!demo-room-one:test"
rights = ["subscribe", "send", "state"]

[[rooms]]
room = "!demo-room-two:test"
rights = ["subscribe", "state"]

[min_widget_set]
name = "demo-widgets"
version = "0.9.0"

[design]
mxc = "mxc://test/demo-view-0.9.0.rfwtxt"
state_event_type = "m.demo.design_version"
state_key = ""

[entry]
type = "lua_module"
module = "demo"
"#;

    #[test]
    fn valid_manifest_parses() {
        let m = parse_manifest(VALID).expect("valid manifest should parse");
        assert_eq!(m.name, "demo");
        assert_eq!(m.version, "0.1.0");
        assert_eq!(m.matrix_identity, "@demo:test");
        assert_eq!(m.data, vec!["m.demo.state", "m.demo.item"]);
        assert_eq!(m.rooms.len(), 2);
        assert_eq!(m.rooms[0].room, "!demo-room-one:test");
        assert_eq!(
            m.rooms[0].rights,
            vec!["subscribe", "send", "state"]
        );
        assert_eq!(m.min_widget_set.name, "demo-widgets");
        assert_eq!(m.min_widget_set.version, "0.9.0");
        assert_eq!(m.design.mxc, "mxc://test/demo-view-0.9.0.rfwtxt");
        assert_eq!(m.design.state_event_type, "m.demo.design_version");
        assert_eq!(m.design.state_key, "");
        assert_eq!(
            m.entry,
            EntryPoint::LuaModule {
                module: "demo".to_string()
            }
        );
    }

    #[cfg(feature = "mcp")]
    #[test]
    fn mcp_entry_variant_parses() {
        let toml = VALID.replace(
            "type = \"lua_module\"\nmodule = \"demo\"",
            "type = \"mcp_endpoint\"\nendpoint = \"mcp://demo\"",
        );
        let m = parse_manifest(&toml).expect("mcp entry should parse");
        match m.entry {
            EntryPoint::McpEndpoint { endpoint } => {
                assert_eq!(endpoint, "mcp://demo");
            }
            other => panic!("expected mcp_endpoint entry, got {other:?}"),
        }
    }

    #[cfg(not(feature = "mcp"))]
    #[test]
    fn mcp_entry_variant_rejected_without_feature() {
        let toml = VALID.replace(
            "type = \"lua_module\"\nmodule = \"demo\"",
            "type = \"mcp_endpoint\"\nendpoint = \"mcp://demo\"",
        );
        let err = parse_manifest(&toml).expect_err("mcp entry must be rejected without mcp feature");
        assert!(err.to_string().contains("mcp_endpoint entry requires the 'mcp' feature"));
    }

    #[test]
    fn invalid_widget_semver_rejected() {
        let toml = VALID.replace("version = \"0.9.0\"", "version = \"0.9\"");
        let err = parse_manifest(&toml).expect_err("bad semver must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("semver"), "unexpected error: {msg}");
        assert!(msg.contains("0.9"), "error should name the value: {msg}");
    }

    #[test]
    fn invalid_entry_kind_rejected() {
        let toml = VALID.replace("type = \"lua_module\"", "type = \"bogus_kind\"");
        let err = parse_manifest(&toml).expect_err("unknown entry kind must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("bogus_kind") && (msg.contains("lua_module") || msg.contains("entry")),
            "clear entry enum error expected, got: {msg}"
        );
    }

    #[test]
    fn empty_rooms_rejected() {
        let mut m = parse_manifest(VALID).expect("valid baseline");
        m.rooms.clear();
        let err = m
            .validate()
            .expect_err("empty rooms list must be rejected");
        assert!(
            err.to_string().contains("rooms"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn unknown_right_rejected() {
        let toml = VALID.replace("\"send\"", "\"bogus_right\"");
        let err = parse_manifest(&toml).expect_err("unknown right must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("bogus_right"), "error should name the right: {msg}");
        assert!(msg.contains("subscribe"), "error should list known rights: {msg}");
    }

    #[test]
    fn malformed_toml_rejected() {
        let err = parse_manifest("this is not = = valid toml").expect_err("malformed TOML errors");
        assert!(err.to_string().contains("TOML parse error"));
    }

    #[test]
    fn missing_required_field_rejected() {
        let toml = VALID.replace("name = \"demo\"\n", "");
        let err = parse_manifest(&toml).expect_err("missing name must be rejected");
        assert!(
            err.to_string().contains("name") || err.to_string().contains("missing field"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn semver_validator_examples() {
        for ok in ["0.9.0", "1.0.0", "10.20.30", "1.2.3-rc.1", "1.2.3+build.42"] {
            assert!(is_valid_semver(ok), "expected {ok:?} to be valid semver");
        }
        for bad in ["", "0.9", "not-a-version", "0.9.x", "v0.9.0", "1..0", "1.2.3-", "1.2.3+"] {
            assert!(!is_valid_semver(bad), "expected {bad:?} to be invalid semver");
        }
    }
}
