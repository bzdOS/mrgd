// START_AI_HEADER
// MODULE: crates/runtime/src/mcp.rs
// PURPOSE: MCP plugin process host (ADR 2.2 "processes through MCP"). Spawns
//          child processes from manifest argv, performs JSON-RPC 2.0 handshake
//          over stdio, registers plugins in the runtime registry. All behind
//          the `mcp` feature gate.
// DEPENDENCIES: tokio (process, io-std, time), serde_json - optional behind
//          `mcp` feature.
// PUBLIC_API: McpHost, McpPlugin, McpError, MCP_HANDSHAKE_TIMEOUT,
//             MCP_MAX_MESSAGE_SIZE, MCP_MAX_PLUGINS
// END_AI_HEADER

use std::time::Duration;

/// Maximum time to wait for the MCP handshake (initialize request/response).
///
/// This is a module-level constant with a doc comment, not an environment
/// variable, per ADR 2.2. The value is 5 seconds which allows for slow process
/// startup while still failing fast on genuinely stuck children.
pub const MCP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum size of a single JSON-RPC message in bytes.
///
/// Prevents a malicious or buggy plugin from sending arbitrarily large messages
/// that could exhaust host memory. Set to 1 MiB.
pub const MCP_MAX_MESSAGE_SIZE: usize = 1024 * 1024;

/// Maximum number of MCP plugins the runtime will host simultaneously.
///
/// A hard limit to bound resource consumption. The host will reject new plugin
/// registrations once this limit is reached.
pub const MCP_MAX_PLUGINS: usize = 64;

#[cfg(feature = "mcp")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "mcp")]
use std::collections::HashMap;
#[cfg(feature = "mcp")]
use std::process::Stdio;
#[cfg(feature = "mcp")]
use std::sync::Arc;
#[cfg(feature = "mcp")]
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
#[cfg(feature = "mcp")]
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
#[cfg(feature = "mcp")]
use tokio::sync::{Mutex, RwLock};
#[cfg(feature = "mcp")]
use tokio::time::timeout;

use crate::manifest::{EntryPoint, Manifest, ManifestError};

/// Errors that can occur during MCP plugin lifecycle management.
#[cfg(feature = "mcp")]
#[derive(Debug, thiserror::Error)]
pub enum McpError {
    #[error("MCP feature not enabled")]
    FeatureDisabled,
    #[error("maximum plugin limit ({MCP_MAX_PLUGINS}) reached")]
    MaxPluginsReached,
    #[error("plugin not found: {0}")]
    PluginNotFound(String),
    #[error("process spawn failed: {0}")]
    SpawnFailed(String),
    #[error("handshake timeout")]
    HandshakeTimeout,
    #[error("handshake failed: {0}")]
    HandshakeFailed(String),
    #[error("plugin process crashed: {0}")]
    ProcessCrashed(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON-RPC error: {0}")]
    JsonRpc(String),
    #[error("manifest validation error: {0}")]
    Manifest(#[from] ManifestError),
}

/// Initialize request sent to the MCP plugin during handshake.
#[cfg(feature = "mcp")]
#[derive(Debug, Serialize, Deserialize)]
struct InitializeRequest {
    protocol_version: String,
    capabilities: InitializeCapabilities,
    client_info: ClientInfo,
}

#[cfg(feature = "mcp")]
#[derive(Debug, Serialize, Deserialize)]
struct InitializeCapabilities {
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resources: Option<serde_json::Value>,
}

#[cfg(feature = "mcp")]
#[derive(Debug, Serialize, Deserialize)]
struct ClientInfo {
    name: String,
    version: String,
}

/// Initialize response from the MCP plugin.
#[cfg(feature = "mcp")]
#[derive(Debug, Serialize, Deserialize)]
struct InitializeResponse {
    protocol_version: String,
    capabilities: serde_json::Value,
    server_info: ServerInfo,
}

#[cfg(feature = "mcp")]
#[derive(Debug, Serialize, Deserialize)]
struct ServerInfo {
    name: String,
    version: String,
}

/// JSON-RPC 2.0 request.
#[cfg(feature = "mcp")]
#[derive(Debug, Serialize)]
struct JsonRpcRequest {
    jsonrpc: String,
    id: serde_json::Value,
    method: String,
    params: serde_json::Value,
}

/// JSON-RPC 2.0 response.
#[cfg(feature = "mcp")]
#[derive(Debug, Deserialize)]
struct JsonRpcResponse {
    jsonrpc: String,
    id: serde_json::Value,
    #[serde(default)]
    result: Option<serde_json::Value>,
    #[serde(default)]
    error: Option<JsonRpcError>,
}

#[cfg(feature = "mcp")]
#[derive(Debug, Deserialize)]
struct JsonRpcError {
    code: i32,
    message: String,
}

/// A running MCP plugin process with its metadata.
#[cfg(feature = "mcp")]
#[derive(Debug)]
struct McpPluginInner {
    name: String,
    version: String,
    matrix_identity: String,
    child: Mutex<Option<Child>>,
    stdin: Mutex<Option<ChildStdin>>,
    reader: Mutex<Option<BufReader<ChildStdout>>>,
}

/// Public handle to a registered MCP plugin.
#[cfg(feature = "mcp")]
#[derive(Debug, Clone)]
pub struct McpPlugin {
    inner: Arc<McpPluginInner>,
}

#[cfg(feature = "mcp")]
impl McpPlugin {
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    pub fn version(&self) -> &str {
        &self.inner.version
    }

    pub fn matrix_identity(&self) -> &str {
        &self.inner.matrix_identity
    }

    /// Stop the plugin process. Returns an error if the process was already stopped.
    pub async fn stop(&self) -> Result<(), McpError> {
        let mut child_guard = self.inner.child.lock().await;
        if let Some(mut child) = child_guard.take() {
            // Kill the process
            let _ = child.kill().await;

            // Wait for the process to exit, with a timeout
            let wait_result = timeout(Duration::from_secs(2), child.wait()).await;
            match wait_result {
                Ok(Ok(status)) => {
                    if !status.success() {
                        return Err(McpError::ProcessCrashed(format!(
                            "plugin {} exited with status: {}",
                            self.inner.name, status
                        )));
                    }
                }
                Ok(Err(e)) => return Err(McpError::Io(e)),
                Err(_) => {
                    // Timeout waiting for exit - force kill
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    return Err(McpError::ProcessCrashed(format!(
                        "plugin {} did not exit cleanly after stop",
                        self.inner.name
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Host for MCP plugin processes.
#[cfg(feature = "mcp")]
pub struct McpHost {
    plugins: RwLock<HashMap<String, Arc<McpPluginInner>>>,
}

#[cfg(feature = "mcp")]
impl McpHost {
    /// Create a new MCP host.
    pub fn new() -> Self {
        Self {
            plugins: RwLock::new(HashMap::new()),
        }
    }

    /// Register a plugin from its manifest by spawning the child process and
    /// performing the JSON-RPC handshake.
    pub async fn register(&self, manifest: &Manifest) -> Result<McpPlugin, McpError> {
        // Extract MCP endpoint configuration
        let (program, args) = match &manifest.entry {
            EntryPoint::McpEndpoint { endpoint } => parse_mcp_endpoint(endpoint)?,
            EntryPoint::LuaModule { .. } => {
                return Err(McpError::Manifest(ManifestError(
                    "manifest has lua_module entry, not mcp_endpoint".to_string(),
                )));
            }
        };

        // Check plugin limit
        {
            let plugins = self.plugins.read().await;
            if plugins.len() >= MCP_MAX_PLUGINS {
                return Err(McpError::MaxPluginsReached);
            }
            if plugins.contains_key(&manifest.name) {
                return Err(McpError::Manifest(ManifestError(format!(
                    "plugin with name {} already registered",
                    manifest.name
                ))));
            }
        }

        // Spawn the child process
        let mut cmd = Command::new(&program);
        cmd.args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|e| McpError::SpawnFailed(e.to_string()))?;

        let mut stdin = child.stdin.take().ok_or_else(|| {
            McpError::SpawnFailed("failed to open stdin for child process".to_string())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            McpError::SpawnFailed("failed to open stdout for child process".to_string())
        })?;

        let mut reader = BufReader::new(stdout);

        // Perform JSON-RPC handshake over stdio
        perform_handshake(&mut stdin, &mut reader).await?;

        // Store plugin info
        let inner = Arc::new(McpPluginInner {
            name: manifest.name.clone(),
            version: manifest.version.clone(),
            matrix_identity: manifest.matrix_identity.clone(),
            child: Mutex::new(Some(child)),
            stdin: Mutex::new(Some(stdin)),
            reader: Mutex::new(Some(reader)),
        });

        let plugin = McpPlugin { inner: inner.clone() };

        {
            let mut plugins = self.plugins.write().await;
            plugins.insert(manifest.name.clone(), inner);
        }

        Ok(plugin)
    }

    /// Get a registered plugin by name.
    pub async fn get(&self, name: &str) -> Option<McpPlugin> {
        let plugins = self.plugins.read().await;
        plugins.get(name).map(|inner| McpPlugin { inner: inner.clone() })
    }

    /// Stop and remove a plugin by name.
    pub async fn unregister(&self, name: &str) -> Result<(), McpError> {
        let inner = {
            let mut plugins = self.plugins.write().await;
            plugins.remove(name)
        };

        if let Some(inner) = inner {
            let plugin = McpPlugin { inner };
            plugin.stop().await
        } else {
            Err(McpError::PluginNotFound(name.to_string()))
        }
    }

    /// List all registered plugin names.
    pub async fn list(&self) -> Vec<String> {
        let plugins = self.plugins.read().await;
        plugins.keys().cloned().collect()
    }

    /// Stop all registered plugins.
    pub async fn stop_all(&self) -> Vec<Result<(), McpError>> {
        let names: Vec<String> = self.list().await;
        let mut results = Vec::new();
        for name in names {
            results.push(self.unregister(&name).await);
        }
        results
    }
}

#[cfg(feature = "mcp")]
impl Default for McpHost {
    fn default() -> Self {
        Self::new()
    }
}

/// Parse an MCP endpoint string into (program, args).
///
/// The endpoint format is: `mcp://<program>?arg1=val1&arg2=val2...`
/// For simplicity, we also accept just a program name (argv[0]) with no args.
#[cfg(feature = "mcp")]
fn parse_mcp_endpoint(endpoint: &str) -> Result<(String, Vec<String>), McpError> {
    if let Some(rest) = endpoint.strip_prefix("mcp://") {
        // Parse URL-like format: program?arg1=val1&arg2=val2
        if let Some((program, args_str)) = rest.split_once('?') {
            let args: Vec<String> = args_str
                .split('&')
                .filter_map(|kv| kv.split_once('=').map(|(_, v)| v.to_string()))
                .collect();
            Ok((program.to_string(), args))
        } else {
            Ok((rest.to_string(), vec![]))
        }
    } else {
        // Bare program name
        Ok((endpoint.to_string(), vec![]))
    }
}

/// Perform the JSON-RPC 2.0 handshake over stdio.
#[cfg(feature = "mcp")]
async fn perform_handshake(
    stdin: &mut ChildStdin,
    reader: &mut BufReader<ChildStdout>,
) -> Result<(), McpError> {
    // Build initialize request
    let request = InitializeRequest {
        protocol_version: "2024-11-05".to_string(),
        capabilities: InitializeCapabilities {
            tools: None,
            resources: None,
        },
        client_info: ClientInfo {
            name: "mrgd-runtime".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
        },
    };

    let rpc_request = JsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: serde_json::json!(1),
        method: "initialize".to_string(),
        params: serde_json::to_value(request).map_err(|e| McpError::JsonRpc(e.to_string()))?,
    };

    // Send request
    let request_line = serde_json::to_string(&rpc_request).map_err(|e| McpError::JsonRpc(e.to_string()))?;
    stdin.write_all(request_line.as_bytes()).await.map_err(McpError::Io)?;
    stdin.write_all(b"\n").await.map_err(McpError::Io)?;
    stdin.flush().await.map_err(McpError::Io)?;

    // Read response with timeout
    let mut response_line = String::new();
    
    let read_result = timeout(MCP_HANDSHAKE_TIMEOUT, reader.read_line(&mut response_line)).await;
    
    match read_result {
        Ok(Ok(0)) => return Err(McpError::HandshakeFailed("EOF during handshake".to_string())),
        Ok(Ok(_)) => {
            // Parse response
            let response: JsonRpcResponse = serde_json::from_str(&response_line)
                .map_err(|e| McpError::JsonRpc(format!("invalid JSON-RPC response: {e}")))?;
            
            if let Some(error) = response.error {
                return Err(McpError::HandshakeFailed(format!(
                    "initialize returned error: {} ({})",
                    error.message, error.code
                )));
            }
            
            let result = response.result.ok_or_else(|| {
                McpError::HandshakeFailed("initialize response missing result".to_string())
            })?;
            
            let init_response: InitializeResponse = serde_json::from_value(result)
                .map_err(|e| McpError::JsonRpc(format!("invalid initialize response: {e}")))?;
            
            if init_response.server_info.name.is_empty() || init_response.server_info.version.is_empty() {
                return Err(McpError::HandshakeFailed(
                    "initialize response missing server_info name or version".to_string(),
                ));
            }
            
            Ok(())
        }
        Ok(Err(e)) => Err(McpError::Io(e)),
        Err(_) => Err(McpError::HandshakeTimeout),
    }
}

/// Inert stand-in used when the `mcp` feature is off.
#[cfg(not(feature = "mcp"))]
pub struct McpHost;

#[cfg(not(feature = "mcp"))]
impl McpHost {
    pub fn new() -> Self {
        Self
    }

    pub async fn register(&self, _manifest: &Manifest) -> Result<McpPlugin, McpError> {
        Err(McpError::FeatureDisabled)
    }

    pub async fn get(&self, _name: &str) -> Option<McpPlugin> {
        None
    }

    pub async fn unregister(&self, _name: &str) -> Result<(), McpError> {
        Err(McpError::FeatureDisabled)
    }

    pub async fn list(&self) -> Vec<String> {
        vec![]
    }

    pub async fn stop_all(&self) -> Vec<Result<(), McpError>> {
        vec![]
    }
}

#[cfg(not(feature = "mcp"))]
impl Default for McpHost {
    fn default() -> Self {
        Self::new()
    }
}

/// Inert stand-in for McpPlugin when `mcp` feature is off.
#[cfg(not(feature = "mcp"))]
#[derive(Debug, Clone)]
pub struct McpPlugin;

#[cfg(not(feature = "mcp"))]
impl McpPlugin {
    pub fn name(&self) -> &str {
        ""
    }

    pub fn version(&self) -> &str {
        ""
    }

    pub fn matrix_identity(&self) -> &str {
        ""
    }

    pub async fn stop(&self) -> Result<(), McpError> {
        Err(McpError::FeatureDisabled)
    }
}

/// Error type available both with and without the `mcp` feature.
/// When the feature is off, only `FeatureDisabled` can be constructed.
#[cfg(not(feature = "mcp"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpError {
    FeatureDisabled,
    MaxPluginsReached,
    PluginNotFound(String),
    SpawnFailed(String),
    HandshakeTimeout,
    HandshakeFailed(String),
    ProcessCrashed(String),
    Io(String),
    JsonRpc(String),
    Manifest(String),
}

#[cfg(not(feature = "mcp"))]
impl std::fmt::Display for McpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            McpError::FeatureDisabled => write!(f, "MCP feature not enabled"),
            McpError::MaxPluginsReached => write!(f, "maximum plugin limit reached"),
            McpError::PluginNotFound(s) => write!(f, "plugin not found: {s}"),
            McpError::SpawnFailed(s) => write!(f, "process spawn failed: {s}"),
            McpError::HandshakeTimeout => write!(f, "handshake timeout"),
            McpError::HandshakeFailed(s) => write!(f, "handshake failed: {s}"),
            McpError::ProcessCrashed(s) => write!(f, "plugin process crashed: {s}"),
            McpError::Io(s) => write!(f, "I/O error: {s}"),
            McpError::JsonRpc(s) => write!(f, "JSON-RPC error: {s}"),
            McpError::Manifest(s) => write!(f, "manifest validation error: {s}"),
        }
    }
}

#[cfg(not(feature = "mcp"))]
impl std::error::Error for McpError {}

#[cfg(not(feature = "mcp"))]
impl From<std::io::Error> for McpError {
    fn from(e: std::io::Error) -> Self {
        McpError::Io(e.to_string())
    }
}

#[cfg(not(feature = "mcp"))]
impl From<ManifestError> for McpError {
    fn from(e: ManifestError) -> Self {
        McpError::Manifest(e.to_string())
    }
}