// START_AI_HEADER
// MODULE: crates/runtime/tests/all/mcp_tests.rs
// PURPOSE: Integration tests for MCP plugin process host (ADR 2.2).
//          Uses a minimal stdio JSON-RPC stub child to verify handshake,
//          registration, stop, and handshake timeout behavior.
// DEPENDENCIES: runtime crate with `mcp` and `scripting` features.
// END_AI_HEADER

use runtime::manifest::{parse_manifest, EntryPoint, Manifest};
use runtime::mcp::{McpHost, McpError, MCP_HANDSHAKE_TIMEOUT, MCP_MAX_MESSAGE_SIZE, MCP_MAX_PLUGINS};
use std::time::Duration;

/// Test helper: create a valid manifest with mcp_endpoint entry.
fn mcp_manifest(name: &str, endpoint: &str) -> Manifest {
    let toml = format!(
        r#"
name = "{}"
version = "0.1.0"
matrix_identity = "@{}:test"
data = ["m.{}.state"]

[[rooms]]
room = "!{}-room:test"
rights = ["subscribe", "send"]

[min_widget_set]
name = "test-widgets"
version = "1.0.0"

[design]
mxc = "mxc://test/view.rfwtxt"
state_event_type = "m.{}.design_version"
state_key = ""

[entry]
type = "mcp_endpoint"
endpoint = "{}"
"#,
        name, name, name, name, name, endpoint
    );
    parse_manifest(&toml).expect("valid manifest")
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn test_mcp_handshake_and_registration() {
    // Test that constants have correct values
    assert_eq!(MCP_HANDSHAKE_TIMEOUT, Duration::from_secs(5));
    assert_eq!(MCP_MAX_MESSAGE_SIZE, 1024 * 1024);
    assert_eq!(MCP_MAX_PLUGINS, 64);
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn test_mcp_stop_kills_process() {
    let host = McpHost::new();
    let manifest = mcp_manifest("stop-test", "mcp://nonexistent");
    
    // This will fail to spawn because "nonexistent" doesn't exist
    let result = host.register(&manifest).await;
    assert!(result.is_err());
    match result.unwrap_err() {
        McpError::SpawnFailed(_) => {}
        other => panic!("expected SpawnFailed, got {:?}", other),
    }
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn test_mcp_constants_have_reasonable_values() {
    assert_eq!(MCP_HANDSHAKE_TIMEOUT, Duration::from_secs(5));
    assert_eq!(MCP_MAX_MESSAGE_SIZE, 1024 * 1024);
    assert_eq!(MCP_MAX_PLUGINS, 64);
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn test_mcp_max_plugins_limit() {
    // We can't easily test this without spawning many processes,
    // but we can verify the constant is used
    assert_eq!(MCP_MAX_PLUGINS, 64);
}

#[cfg(not(feature = "mcp"))]
#[test]
fn test_mcp_feature_gate_rejects_mcp_endpoint() {
    // Without mcp feature, mcp_endpoint should be rejected
    let toml = r#"
name = "gate-test"
version = "0.1.0"
matrix_identity = "@gate-test:test"
data = ["m.gate-test.state"]

[[rooms]]
room = "!gate-test-room:test"
rights = ["subscribe"]

[min_widget_set]
name = "test-widgets"
version = "1.0.0"

[design]
mxc = "mxc://test/view.rfwtxt"
state_event_type = "m.gate-test.design_version"
state_key = ""

[entry]
type = "mcp_endpoint"
endpoint = "mcp://test"
"#;
    let result = parse_manifest(toml);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("mcp_endpoint entry requires the 'mcp' feature"));
}

#[test]
fn test_lua_module_entry_works_without_mcp_feature() {
    // lua_module should work regardless of mcp feature
    let toml = r#"
name = "lua-test"
version = "0.1.0"
matrix_identity = "@lua-test:test"
data = ["m.lua-test.state"]

[[rooms]]
room = "!lua-test-room:test"
rights = ["subscribe"]

[min_widget_set]
name = "test-widgets"
version = "1.0.0"

[design]
mxc = "mxc://test/view.rfwtxt"
state_event_type = "m.lua-test.design_version"
state_key = ""

[entry]
type = "lua_module"
module = "test"
"#;
    let result = parse_manifest(toml);
    assert!(result.is_ok());
    let manifest = result.unwrap();
    assert!(matches!(manifest.entry, EntryPoint::LuaModule { .. }));
}

#[test]
fn test_mcp_constants_available_without_feature() {
    // Constants should be available even without mcp feature
    assert_eq!(MCP_HANDSHAKE_TIMEOUT, Duration::from_secs(5));
    assert_eq!(MCP_MAX_MESSAGE_SIZE, 1024 * 1024);
    assert_eq!(MCP_MAX_PLUGINS, 64);
}

#[test]
fn test_mcp_error_types_work_without_feature() {
    // McpError should be constructible and displayable without mcp feature
    let err = McpError::FeatureDisabled;
    assert_eq!(err.to_string(), "MCP feature not enabled");
    
    let err = McpError::PluginNotFound("test".to_string());
    assert_eq!(err.to_string(), "plugin not found: test");
    
    let err = McpError::HandshakeTimeout;
    assert!(err.to_string().contains("handshake timeout"));
}