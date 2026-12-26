// START_AI_HEADER
// MODULE: crates/runtime/src/scripting.rs
// PURPOSE: DC++-hub-style server scripting. Loads Lua scripts from a directory
//          at startup (hot-reloadable via load_dir) and dispatches Matrix event
//          hooks to them. The homeserver stays a generic spec-compliant server;
//          all behavioral customization (visibility overrides, command bots,
//          Zenoh bridges, automation rules) lives in Lua, not in Rust.
//
//          Current hook surface:
//            on_room_visible(user_id, room_id) -> bool
//              May a user see a room they are NOT joined to in /sync and
//              sliding_sync? Default false (standard Matrix membership).
//              Used e.g. to give a monitoring account visibility into all rooms.
//            on_message(user_id, room_id, body) -> bool
//            on_command(user_id, room_id, command, args) -> bool
//            on_timer(now_ms) -> bool
//              DC-hub message/command/timer callbacks. Every one enters through
//              with_hook, which re-arms the sandbox clock first; a denied global,
//              a ceiling breach or a Lua error is returned to the host as mlua::Error.
//
//          Outgoing surface (host API only, no Lua network globals):
//            hub_send(room_id, text)
//              Queues an outgoing message in the host outbox. Lua has no socket
//              global; the host drains the outbox with take_sends().
//
//          Read-only hub data surface (no writes, no plugin storage of its own):
//            hub_rooms() -> {{id, name}, ...}          project rooms of the hub dir
//            hub_room_events(room_id) -> {event, ...}  task events of that room
//            hub_journal_tail(room_id, n?) -> {line, ...} journal tail of the room
//            hub_tasks(room_id|slug) -> {event, ...}   tasks of one project
//            hub_presence(secs?) -> {presence, ...}    agents present on the node,
//              with secs only those seen within that many seconds
//            hub_laws(room_id|slug) -> {string, ...}  laws of one project
//            hub_resources(room_id|slug|"") -> {total, items, edges} resource
//              cards as names, kinds and links; "" is the whole hub
//          Any loaded plugin may call these; the rights of its manifest do not
//          restrict reading.
//            hub_widgets_vocab() -> {names={...}, by_role={role={...}}}
//              widget vocabulary parsed from the Markdown file bound via
//              MATRIX_HS_WIDGETS_VOCAB (or set_widgets_vocab); empty when the
//              env is unset or the file is unreadable, so Lua views degrade
//              to a fallback widget
//
//          load_dir accepts a flat directory of *.lua files (original behaviour)
//          or a plugin package directory controlled by manifest.toml
//          (manifest.rs, entry = lua_module); see load_scripts_into.
//
//          Design note: Scripting holds an RwLock<Option<Arc<Lua>>> so it can
//          be Default (empty, hooks return spec defaults) and populated after
//          AppState construction in main.rs::build_state. mlua::Lua is Send+Sync.
// DEPENDENCIES: mlua (lua54), only with the `scripting` feature; without it
//          Scripting is an inert stub with the same API (hooks return defaults).
//          load_dir builds its Lua through sandbox::new_sandboxed_lua so production
//          plugins run with dangerous globals removed and memory/time ceilings.
// END_AI_HEADER

#[cfg(feature = "scripting")]
use crate::hub_view;
#[cfg(feature = "scripting")]
use mlua::{Function, Lua, Value as LuaValue};
#[cfg(feature = "scripting")]
use std::path::{Path, PathBuf};
#[cfg(feature = "scripting")]
use mrgd_core::sync::{Mutex, RwLock};
use std::sync::Arc;

#[cfg(feature = "scripting")]
use crate::manifest::{parse_manifest, EntryPoint};
#[cfg(feature = "scripting")]
use crate::sandbox::{new_sandboxed_lua, SandboxClock, SandboxLimits};

/// Journal lines hub_journal_tail returns when the Lua caller omits the limit.
#[cfg(feature = "scripting")]
const HUB_JOURNAL_TAIL_DEFAULT: usize = 20;

// HubWrite:start
//   purpose: One typed hub write queued by the Lua plugin through hub_send as
//            the payload table {kind, card, value}: kind is answer|reaction
//            and value is yes|no. The hub replicator drains these after
//            materialise and applies them under MATRIX_HS_HUB_DECISIONS.
//   input:  none (plain data)
//   output: plain struct
//   sideEffects: none
// HubWrite:end
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubWrite {
    pub kind: String,
    pub card: String,
    pub value: String,
}

/// One entry in the scripting host outbox: plain outgoing chat text from the
/// original hub_send(room, text) form, or a typed hub write from the table
/// payload form {kind, card, value}.
#[cfg(feature = "scripting")]
#[derive(Clone, Debug)]
enum OutboxItem {
    Text { room: String, text: String },
    Write(HubWrite),
}

// hub_outboxes:start
//   purpose: Route the plugin's typed hub writes to the hub replicator: the
//            per-Scripting outbox handle is registered under the hub directory
//            it serves, so the tick binds to the same hub dir and drains only
//            writes meant for it (tests use distinct fixture dirs in parallel).
//   input:  none (process-local registry)
//   output: none
//   sideEffects: registry entries hold Arc handles to Scripting outboxes
// hub_outboxes:end
#[cfg(feature = "scripting")]
static HUB_OUTBOXES: std::sync::LazyLock<
    Mutex<std::collections::HashMap<PathBuf, Arc<Mutex<Vec<OutboxItem>>>>>,
> = std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

// register_outbox_for:start
//   purpose: Publish one Scripting outbox handle under its current hub_dir so
//            take_hub_writes_for can drain typed writes for that hub without
//            adding a method to the bus host trait.
//   input:  shared hub-dir handle, shared outbox handle
//   output: none
//   sideEffects: inserts or replaces the registry entry for that directory
// register_outbox_for:end
#[cfg(feature = "scripting")]
fn register_outbox_for(
    hub: &Arc<RwLock<Option<PathBuf>>>,
    outbox: &Arc<Mutex<Vec<OutboxItem>>>,
) {
    let Some(dir) = hub_dir_path(hub) else {
        return;
    };
    if let Ok(mut map) = HUB_OUTBOXES.lock() {
        map.insert(dir, Arc::clone(outbox));
    }
}

// take_hub_writes_for:start
//   purpose: Drain only the typed hub writes queued for one hub directory,
//            leaving plain text sends in the Scripting outbox for take_sends.
//   input:  hub directory the replicator tick serves
//   output: typed HubWrite entries in send order; empty when none / scripting off
//   sideEffects: removes the drained Write entries from the registered outbox
// take_hub_writes_for:end
#[cfg(feature = "scripting")]
pub fn take_hub_writes_for(hub_dir: &Path) -> Vec<HubWrite> {
    let handle = HUB_OUTBOXES
        .lock()
        .ok()
        .and_then(|map| map.get(hub_dir).cloned());
    let Some(outbox) = handle else {
        return Vec::new();
    };
    let Ok(mut guard) = outbox.lock() else {
        return Vec::new();
    };
    let mut writes = Vec::new();
    let mut keep = Vec::new();
    for item in guard.drain(..) {
        match item {
            OutboxItem::Write(write) => writes.push(write),
            other => keep.push(other),
        }
    }
    *guard = keep;
    writes
}

// take_hub_writes_for_stub:start
//   purpose: Stub when the scripting feature is off (there is no Lua plugin
//            and therefore no outbox writes to drain).
//   input:  hub directory
//   output: empty vector
//   sideEffects: none
// take_hub_writes_for_stub:end
#[cfg(not(feature = "scripting"))]
pub fn take_hub_writes_for(_hub_dir: &std::path::Path) -> Vec<HubWrite> {
    Vec::new()
}

/// Server-side Lua scripting engine. Lives inside AppState.
///
/// Empty by default (no hooks → standard Matrix behaviour). `load_dir` populates
/// it from `*.lua` files or a manifest-driven plugin package; the held `Lua` is
/// swapped atomically so scripts can be hot-reloaded without rebuilding the
/// server. `hub_dir` binds the read-only `hub_*` globals to a hub directory. Every
/// loaded state is sandboxed (globals locked down, memory ceiling, time hook); `clock`
/// re-arms that time budget before each top-level Lua entry point. `outbox` collects
/// sends made from Lua through the host API, never through a network global.
// CONTRACT: Where the widget vocabulary comes from: a file the server names, or
// the text of the plugin the application handed over.
#[cfg(feature = "scripting")]
#[derive(Clone)]
enum Vocab {
    File(PathBuf),
    Text(Arc<str>),
}

#[cfg(feature = "scripting")]
pub struct Scripting {
    lua: RwLock<Option<Arc<Lua>>>,
    clock: RwLock<Option<SandboxClock>>,
    /// Hub directory the hub_* read surface serves; None = empty answers.
    hub_dir: Arc<RwLock<Option<PathBuf>>>,
    /// Widget-vocabulary file the hub_widgets_vocab surface serves; None = empty answer.
    vocab_path: Arc<RwLock<Option<Vocab>>>,
    /// Outgoing messages and typed hub writes queued by the Lua hub_send
    /// native; drained by the host (take_sends / take_hub_writes).
    outbox: Arc<Mutex<Vec<OutboxItem>>>,
}

#[cfg(feature = "scripting")]
impl Default for Scripting {
    fn default() -> Self {
        Self {
            lua: RwLock::new(None),
            clock: RwLock::new(None),
            hub_dir: Arc::new(RwLock::new(None)),
            vocab_path: Arc::new(RwLock::new(None)),
            outbox: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[cfg(feature = "scripting")]
impl Scripting {
    // load_dir:start
    //   purpose: Load Lua from `dir` into a fresh SANDBOXED state and swap it in: first
    //            the read-only hub_* surface is registered, then the scripts load —
    //            a manifest.toml at `dir` makes it one plugin package
    //            (manifest-controlled), otherwise every flat *.lua file runs and
    //            every immediate subdirectory holding manifest.toml loads as a
    //            package. Missing dir / unreadable files are silently skipped
    //            (the server runs fine with no scripts). MATRIX_HS_HUBD_HUB_DIR,
    //            when set, binds the hub_* surface to that directory.
    //   input:  scripts directory (flat dir or plugin package dir)
    //   output: Ok(()) when loaded (previous state replaced); mlua::Error when a script
    //           violates the sandbox (denied global, memory/time ceiling) or fails to
    //           execute — returned to the host, previous state left in place.
    //   sideEffects: reads files under dir; executes Lua chunks under sandbox limits;
    //                swaps self.lua and self.clock; may bind self.hub_dir from the env
    // load_dir:end
    pub fn load_dir(&self, dir: &str) -> mlua::Result<()> {
        if let Ok(d) = std::env::var("MATRIX_HS_HUBD_HUB_DIR") {
            if !d.trim().is_empty() {
                if let Ok(mut guard) = self.hub_dir.write() {
                    *guard = Some(PathBuf::from(d));
                }
            }
        }
        register_outbox_for(&self.hub_dir, &self.outbox);
        // vocab_env:start
        //   purpose: Bind the hub_widgets_vocab surface's file from the process
        //            env (MATRIX_HS_WIDGETS_VOCAB); unset/empty leaves None so
        //            the surface answers empty and Lua views degrade to a
        //            fallback widget.
        //   input:  none (reads the process env)
        //   output: none
        //   sideEffects: may update self.vocab_path
        // vocab_env:end
        if let Ok(v) = std::env::var("MATRIX_HS_WIDGETS_VOCAB") {
            if !v.trim().is_empty() {
                if let Ok(mut guard) = self.vocab_path.write() {
                    *guard = Some(Vocab::File(PathBuf::from(v)));
                }
            }
        }
        let (lua, clock) = new_sandboxed_lua(SandboxLimits::default())?;
        register_hub_surface(
            &lua,
            Arc::clone(&self.hub_dir),
            Arc::clone(&self.vocab_path),
            Arc::clone(&self.outbox),
        )?;
        clock.arm();
        load_scripts_into(&lua, dir)?;
        if let Ok(mut guard) = self.lua.write() {
            *guard = Some(Arc::new(lua));
        }
        if let Ok(mut guard) = self.clock.write() {
            *guard = Some(clock);
        }
        Ok(())
    }

    // arm_sandbox:start
    //   purpose: Re-arm the loaded state's wall-clock budget before a top-level Lua
    //            entry, so a persistent state does not stay expired from load time.
    //   input:  none (reads the loaded sandbox clock, if any)
    //   output: none
    //   sideEffects: updates the shared deadline timestamp only
    // arm_sandbox:end
    fn arm_sandbox(&self) {
        if let Ok(guard) = self.clock.read() {
            if let Some(clock) = guard.as_ref() {
                clock.arm();
            }
        }
    }

    // set_hub_dir:start
    //   purpose: Point the hub_* read surface at a hub directory explicitly
    //            (programmatic override: tests bind a fixture dir; production
    //            normally relies on MATRIX_HS_HUBD_HUB_DIR read by load_dir).
    //   input:  hub directory path
    //   output: none
    //   sideEffects: updates self.hub_dir; already-loaded Lua states pick the
    //                new directory up on the next hub_* call (shared handle)
    // set_hub_dir:end
    pub fn set_hub_dir(&self, dir: &Path) {
        if let Ok(mut guard) = self.hub_dir.write() {
            *guard = Some(dir.to_path_buf());
        }
        register_outbox_for(&self.hub_dir, &self.outbox);
    }

    // set_widgets_vocab:start
    //   purpose: Point the hub_widgets_vocab surface at a vocabulary file
    //            explicitly (programmatic override: tests bind a fixture file;
    //            production relies on MATRIX_HS_WIDGETS_VOCAB read by load_dir).
    //   input:  vocabulary file path
    //   output: none
    //   sideEffects: updates self.vocab_path; already-loaded Lua states pick
    //                the new file up on the next hub_widgets_vocab call
    //                (shared handle)
    // set_widgets_vocab:end
    pub fn set_widgets_vocab(&self, path: &Path) {
        if let Ok(mut guard) = self.vocab_path.write() {
            *guard = Some(Vocab::File(path.to_path_buf()));
        }
    }

    /// True if any Lua state currently holds the hook (used to short-circuit
    /// the lookup when scripting is disabled / unconfigured).
    fn with_hook<R>(&self, name: &str, with: impl FnOnce(&Function) -> R) -> Option<R> {
        self.arm_sandbox();
        let guard = self.lua.read().ok()?;
        let lua = guard.as_ref()?;
        let f: Function = lua.globals().get(name).ok()?;
        Some(with(&f))
    }

    /// Hook: may `user_id` see `room_id` even though they are not a joined
    /// member? Returns false (spec behaviour) when no script defines the hook
    /// or the call errors. Membership logic in sync/sliding_sync is the
    /// default; this can only EXTEND visibility, never narrow it.
    pub fn on_room_visible(&self, user_id: &str, room_id: &str) -> bool {
        self.with_hook("on_room_visible", |f| {
            f.call::<bool>((user_id, room_id)).unwrap_or(false)
        })
        .unwrap_or(false)
    }

    // on_message:start
    //   purpose: Run the Lua on_message callback in the persistent sandboxed state.
    //            It enters through with_hook, which re-arms the shared clock first,
    //            so an expired earlier call cannot poison this one.
    //   input:  user id, room id, message body.
    //   output: None when scripting is off / no state / no such hook; Some(Ok(bool))
    //           for a normal answer; Some(Err(mlua::Error)) for a denied global,
    //           a memory/time ceiling breach or a Lua error — never a host panic.
    //   sideEffects: re-arms the sandbox clock; the script may call hub_send, which
    //                appends to the host outbox.
    // on_message:end
    pub fn on_message(
        &self,
        user_id: &str,
        room_id: &str,
        body: &str,
    ) -> Option<mlua::Result<bool>> {
        self.with_hook("on_message", |f| f.call::<bool>((user_id, room_id, body)))
    }

    // on_reaction:start
    //   purpose: Run the Lua on_reaction callback (user, room, card, key) in
    //            the persistent sandboxed state, re-arming the shared clock.
    //            The hub plugin maps ✅/❌ to an outbox write via hub_send.
    //   input:  user id, room id, card/task id, reaction key emoji.
    //   output: None when scripting is off / no state / no hook; Some(Ok(bool))
    //           or Some(Err(mlua::Error)) as for on_message.
    //   sideEffects: re-arms the sandbox clock; hub_send from Lua fills the outbox.
    // on_reaction:end
    pub fn on_reaction(
        &self,
        user_id: &str,
        room_id: &str,
        card: &str,
        key: &str,
    ) -> Option<mlua::Result<bool>> {
        self.with_hook("on_reaction", |f| {
            f.call::<bool>((user_id, room_id, card, key))
        })
    }

    // on_command:start
    //   purpose: Run the Lua on_command callback under the same re-armed sandbox.
    //   input:  user id, room id, command name, command arguments.
    //   output: None when no hook; Some(Ok(bool)) or Some(Err(mlua::Error)) as for
    //           on_message; errors reach the host instead of panicking it.
    //   sideEffects: re-arms the sandbox clock; hub_send from Lua fills the outbox.
    // on_command:end
    pub fn on_command(
        &self,
        user_id: &str,
        room_id: &str,
        command: &str,
        args: &str,
    ) -> Option<mlua::Result<bool>> {
        self.with_hook("on_command", |f| {
            f.call::<bool>((user_id, room_id, command, args))
        })
    }

    // on_timer:start
    //   purpose: Run the Lua on_timer callback under the same re-armed sandbox.
    //   input:  the timer's value in milliseconds.
    //   output: None when no hook; Some(Ok(bool)) or Some(Err(mlua::Error)) as for
    //           on_message; errors reach the host instead of panicking it.
    //   sideEffects: re-arms the sandbox clock; hub_send from Lua fills the outbox.
    // on_timer:end
    pub fn on_timer(&self, now_ms: i64) -> Option<mlua::Result<bool>> {
        self.with_hook("on_timer", |f| f.call::<bool>((now_ms,)))
    }

    // take_sends:start
    //   purpose: Drain the outgoing chat messages queued by Lua's hub_send
    //            native in its text form; typed hub writes stay for the hub tick.
    //   input:  none.
    //   output: (room id, text) pairs in call order; empty when nothing was sent.
    //   sideEffects: empties the text entries of the host outbox.
    // take_sends:end
    pub fn take_sends(&self) -> Vec<(String, String)> {
        let Ok(mut guard) = self.outbox.lock() else {
            return Vec::new();
        };
        let mut sends = Vec::new();
        let mut keep = Vec::new();
        for item in guard.drain(..) {
            match item {
                OutboxItem::Text { room, text } => sends.push((room, text)),
                other => keep.push(other),
            }
        }
        *guard = keep;
        sends
    }

    // take_hub_writes:start
    //   purpose: Drain the typed hub writes queued by Lua's hub_send table
    //            payload form on this Scripting instance (tests / direct
    //            callers); text sends stay in the outbox.
    //   input:  none.
    //   output: HubWrite entries in call order.
    //   sideEffects: removes the typed writes from this instance's outbox.
    // take_hub_writes:end
    pub fn take_hub_writes(&self) -> Vec<HubWrite> {
        let Ok(mut guard) = self.outbox.lock() else {
            return Vec::new();
        };
        let mut writes = Vec::new();
        let mut keep = Vec::new();
        for item in guard.drain(..) {
            match item {
                OutboxItem::Write(write) => writes.push(write),
                other => keep.push(other),
            }
        }
        *guard = keep;
        writes
    }

    // CONTRACT: Whether a loaded script draws the hub view.
    #[cfg(feature = "scripting")]
    pub fn has_hub_view(&self) -> bool {
        self.with_hook("hub_widget_view", |_| ()).is_some()
    }

    // hub_view_package:start
    //   purpose: Build the L3 renderer package for one hub view: run the Lua
    //            hub_widget_view hook, convert the returned table to UTF-8 JSON
    //            bytes, sha256 those bytes and assemble the renderer Pointer
    //            (widgetSetVersion from the manifest min_widget_set, fallbackText
    //            the agreed HubFallback/L2 token). Read-only: no events, network
    //            or stand writes; the client-side checks (semver, hash verify,
    //            size, depth and unknown-name fallback) stay in renderer.dart.
    //   input:  room_id, widget_set_version (manifest min_widget_set.version),
    //           fallback_text (HubFallback/L2 string)
    //   output: Some(Ok((bytes, Pointer))) when the hook exists and converts;
    //           None when scripting is off / no Lua state / hook missing;
    //           Err(String) on a Lua call or JSON conversion failure.
    //   sideEffects: none (calls the read-only hub_* Lua surface; in-memory only)
    // hub_view_package:end
    pub fn hub_view_package(
        &self,
        room_id: &str,
        widget_set_version: &str,
        fallback_text: &str,
    ) -> Option<Result<(Vec<u8>, crate::manifest::Pointer), String>> {
        self.with_hook("hub_widget_view", |f: &Function| {
            let run: mlua::Result<(Vec<u8>, crate::manifest::Pointer)> = (|| {
                let view = f.call::<LuaValue>((room_id.to_string(),))?;
                let value = lua_to_json(view)?;
                let bytes =
                    serde_json::to_vec(&value).map_err(|e| mlua::Error::external(e))?;
                let sha = crate::hub::sha256_hex(&bytes);
                let pointer = crate::manifest::Pointer {
                    widget_set_version: widget_set_version.to_string(),
                    sha256: sha,
                    fallback_text: fallback_text.to_string(),
                };
                Ok((bytes, pointer))
            })();
            run.map_err(|e| e.to_string())
        })
    }

    // load_embedded:start
    //   purpose: Load a hub plugin given as text over one hub directory: nothing
    //            is read from the process env or a package dir.
    //   input:  manifest.toml text, module source, widget vocabulary, hub dir,
    //           the caller's primitives, set before the module runs
    //   output: Ok once the module has run
    //   sideEffects: binds hub_dir and the vocabulary; swaps self.lua/self.clock
    // load_embedded:end
    pub(crate) fn load_embedded(
        &self,
        manifest: &str,
        module: &str,
        vocab: Arc<str>,
        dir: &Path,
        natives: impl FnOnce(&Lua) -> mlua::Result<()>,
    ) -> mlua::Result<()> {
        let external = |e: String| mlua::Error::RuntimeError(e);
        let manifest = parse_manifest(manifest).map_err(|e| external(e.to_string()))?;
        self.set_hub_dir(dir);
        if let Ok(mut guard) = self.vocab_path.write() {
            *guard = Some(Vocab::Text(vocab));
        }
        let (lua, clock) = new_sandboxed_lua(SandboxLimits::default())?;
        register_hub_surface(
            &lua,
            Arc::clone(&self.hub_dir),
            Arc::clone(&self.vocab_path),
            Arc::clone(&self.outbox),
        )?;
        lua.globals()
            .set("hub_widget_set_version", manifest.min_widget_set.version.clone())?;
        natives(&lua)?;
        clock.arm();
        lua.load(module).set_name("hub.lua").exec()?;
        *self.lua.write().map_err(|_| external("poisoned".into()))? = Some(Arc::new(lua));
        *self.clock.write().map_err(|_| external("poisoned".into()))? = Some(clock);
        Ok(())
    }

    // CONTRACT: Call a global plugin function (name, table) -> table as JSON.
    pub(crate) fn call_json(
        &self,
        hook: &str,
        name: &str,
        args: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let lua = self
            .lua
            .read()
            .ok()
            .and_then(|g| g.clone())
            .ok_or("no plugin loaded")?;
        let table = json_to_lua(&lua, args).map_err(|e| e.to_string())?;
        self.with_hook(hook, |f| {
            f.call::<LuaValue>((name, table))
                .and_then(lua_to_json)
                .map_err(|e| e.to_string())
        })
        .ok_or_else(|| format!("the plugin has no {hook}"))?
    }
}

// load_scripts_into:start
//   purpose: Populate one Lua state from a scripts directory. A manifest.toml at
//            the directory root makes it a plugin package and only the
//            manifest's entry loads; otherwise every flat *.lua file executes
//            (original behaviour) and every immediate subdirectory that holds a
//            manifest.toml loads as a package beside them.
//   input:  Lua state, directory path
//   output: Ok(()) when every chunk loaded; the first mlua error (denied global,
//           memory/time ceiling, Lua error) is returned to the host instead of a panic
//   sideEffects: reads files under dir; executes Lua chunks (globals only)
// load_scripts_into:end
#[cfg(feature = "scripting")]
fn load_scripts_into(lua: &Lua, dir: &str) -> mlua::Result<()> {
    let root = Path::new(dir);
    if root.join("manifest.toml").is_file() {
        return load_package(lua, root);
    }
    let Ok(entries) = crate::hub_write::read_dir(root) else {
        return Ok(());
    };
    // Name order: a later script replaces a hook of the same name, and the
    // order a directory lists its entries in differs between file systems.
    let mut paths: Vec<_> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            if path.join("manifest.toml").is_file() {
                load_package(lua, &path)?;
            }
        } else if path.extension().and_then(|e| e.to_str()) == Some("lua") {
            if let Ok(src) = crate::hub_write::read_to_string(&path) {
                // exec registers top-level `function on_*` in _G.
                lua.load(&src).set_name(path.to_string_lossy()).exec()?;
            }
        }
    }
    Ok(())
}

// load_package:start
//   purpose: Manifest-controlled load of one plugin package directory: parse
//            manifest.toml (manifest.rs) and execute the lua_module entry's
//            `<module>.lua`. An mcp_endpoint entry is skipped here — that path
//            belongs to the out-of-process host (ADR 2.2) and is not touched
//            here; an invalid manifest is logged and skipped, never fatal.
//   input:  Lua state, package directory containing manifest.toml
//   output: Ok(()) when the module loaded; mlua error from the module chunk is
//           returned to the host (invalid manifest still logged and skipped)
//   sideEffects: reads the package files; executes the module chunk (globals)
// load_package:end
#[cfg(feature = "scripting")]
fn load_package(lua: &Lua, pkg: &Path) -> mlua::Result<()> {
    let Ok(text) = crate::hub_write::read_to_string(pkg.join("manifest.toml")) else {
        return Ok(());
    };
    let manifest = match parse_manifest(&text) {
        Ok(m) => m,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] scripting: package {}: {e}", pkg.display());
            return Ok(());
        }
    };
    if manifest.name == "hub" {
        lua.globals()
            .set("hub_widget_set_version", manifest.min_widget_set.version.clone())?;
    }
    match manifest.entry {
        EntryPoint::LuaModule { module } => {
            let src_path = pkg.join(format!("{module}.lua"));
            if let Ok(src) = crate::hub_write::read_to_string(&src_path) {
                lua.load(&src).set_name(src_path.to_string_lossy()).exec()?;
            }
        }
        EntryPoint::McpEndpoint { .. } => {}
    }
    Ok(())
}

// register_hub_surface:start
//   purpose: Bind the read-only hub_* globals into one Lua state. Each function
//            resolves its source (hub directory / vocabulary file) at CALL time
//            through the shared handles, so set_hub_dir, set_widgets_vocab and
//            hot-reload take effect without re-registration. All four only
//            read hub files; none of them writes.
//   input:  Lua state, shared hub-directory handle, shared vocab-path handle,
//           shared host outbox handle
//   output: Ok(()) when hub_rooms, hub_room_events, hub_journal_tail,
//           hub_tasks, hub_task_cards, hub_resources, hub_presence, hub_laws,
//           hub_widgets_vocab and the native hub_send are set
//   sideEffects: adds the globals; file reads happen only when Lua calls them;
//                hub_send appends to the host outbox, never to a network
// register_hub_surface:end
#[cfg(feature = "scripting")]
fn register_hub_surface(
    lua: &Lua,
    hub: Arc<RwLock<Option<PathBuf>>>,
    vocab: Arc<RwLock<Option<Vocab>>>,
    outbox: Arc<Mutex<Vec<OutboxItem>>>,
) -> mlua::Result<()> {
    let globals = lua.globals();

    let h = Arc::clone(&hub);
    let rooms = lua.create_function(move |lua, ()| {
        let table = lua.create_table()?;
        let Some(dir) = hub_dir_path(&h) else {
            return Ok(table);
        };
        for (i, (id, name)) in read_project_rooms(&dir).into_iter().enumerate() {
            let row = lua.create_table()?;
            row.set("id", id)?;
            row.set("name", name)?;
            table.set(i + 1, row)?;
        }
        Ok(table)
    })?;
    globals.set("hub_rooms", rooms)?;

    let h = Arc::clone(&hub);
    let events = lua.create_function(move |lua, room_id: String| {
        let table = lua.create_table()?;
        let Some(dir) = hub_dir_path(&h) else {
            return Ok(table);
        };
        let scope = hub_view::scope_of(&room_id, false);
        for (i, ev) in hub_view::task_events(&dir, &scope).iter().enumerate() {
            table.set(i + 1, json_to_lua(lua, ev)?)?;
        }
        Ok(table)
    })?;
    globals.set("hub_room_events", events)?;

    let h = Arc::clone(&hub);
    let tail = lua.create_function(move |lua, (room_id, limit): (String, Option<usize>)| {
        let table = lua.create_table()?;
        let Some(dir) = hub_dir_path(&h) else {
            return Ok(table);
        };
        let scope = hub_view::scope_of(&room_id, false);
        let take = limit.unwrap_or(HUB_JOURNAL_TAIL_DEFAULT);
        for (i, ev) in hub_view::journal_tail(&dir, &scope, take).iter().enumerate() {
            table.set(i + 1, json_to_lua(lua, ev)?)?;
        }
        Ok(table)
    })?;
    globals.set("hub_journal_tail", tail)?;

    // tasks_surface:start
    //   purpose: Read-only tasks of one project: the task events recorded for
    //            it (id, status, depends_on, ...), mirroring hub_room_events but
    //            exposed under a task-oriented name for the view. Only reads.
    //   input:  room_id or project slug (string)
    //   output: array of task event objects; empty when no hub dir / no slug
    //   sideEffects: file reads only
    // tasks_surface:end
    let h = Arc::clone(&hub);
    let tasks = lua.create_function(move |lua, arg: String| {
        let table = lua.create_table()?;
        let Some(dir) = hub_dir_path(&h) else {
            return Ok(table);
        };
        let scope = hub_view::scope_of(&arg, true);
        for (i, ev) in hub_view::task_events(&dir, &scope).iter().enumerate() {
            table.set(i + 1, json_to_lua(lua, ev)?)?;
        }
        Ok(table)
    })?;
    globals.set("hub_tasks", tasks)?;

    // CONTRACT: hub_task_cards(room|slug, keys?) -> { total, items = {card...} }:
    // the tasks folded from their events, bounded (see hub_view::task_cards).
    // `keys` names the fields unknown to the core that a card carries in
    // `extra`; without it a card has none.
    let h = Arc::clone(&hub);
    let cards = lua.create_function(move |lua, (arg, keys): (String, Option<Vec<String>>)| {
        let out = lua.create_table()?;
        let cards = match hub_dir_path(&h) {
            Some(dir) => {
                let scope = hub_view::scope_of(&arg, true);
                hub_view::task_cards(&dir, &scope, &keys.unwrap_or_default())
            },
            None => hub_view::Kanban::default(),
        };
        out.set("total", cards.total)?;
        out.set("open", cards.open)?;
        out.set("items", json_to_lua(lua, &serde_json::Value::Array(cards.items))?)?;
        Ok(out)
    })?;
    globals.set("hub_task_cards", cards)?;

    // CONTRACT: hub_resources(room|slug|"") -> { total, items = {{slug, type}},
    // edges = {{from, rel, to}} }; "" is the whole hub. Any loaded plugin may
    // read it, manifest rights do not restrict reading (hub_resources::graph).
    let h = Arc::clone(&hub);
    let resources = lua.create_function(move |lua, arg: Option<String>| {
        let arg = arg.unwrap_or_default();
        let scope = match arg.as_str() {
            "" => hub_view::Scope::All,
            named => hub_view::scope_of(named, true),
        };
        let graph = match hub_dir_path(&h) {
            Some(dir) => crate::hub_resources::graph(&dir, &scope),
            None => serde_json::json!({"total": 0, "items": [], "edges": []}),
        };
        json_to_lua(lua, &graph)
    })?;
    globals.set("hub_resources", resources)?;

    // presence_surface:start
    //   purpose: Read-only presence of agents on this node: reads the
    //            presence/ directory (and presence.jsonl / presence.json) of
    //            the hub dir. Only reads; missing dir degrades to empty.
    //   input:  optional age limit in seconds on a row's last_seen
    //   output: array of presence objects
    //   sideEffects: file reads only
    // presence_surface:end
    let h = Arc::clone(&hub);
    let presence = lua.create_function(move |lua, within: Option<u64>| {
        let table = lua.create_table()?;
        let Some(dir) = hub_dir_path(&h) else {
            return Ok(table);
        };
        let within = within.map(std::time::Duration::from_secs);
        for (i, row) in hub_view::presence(&dir, within).iter().enumerate() {
            table.set(i + 1, json_to_lua(lua, row)?)?;
        }
        Ok(table)
    })?;
    globals.set("hub_presence", presence)?;

    // laws_surface:start
    //   purpose: Read-only laws of one project: the "## Laws" section of its
    //            project card (projects/<slug>.md). Only reads.
    //   input:  room_id or project slug (string)
    //   output: array of law strings; empty when no card / no section
    //   sideEffects: file reads only
    // laws_surface:end
    let h = Arc::clone(&hub);
    let laws = lua.create_function(move |lua, arg: String| {
        let table = lua.create_table()?;
        let Some(dir) = hub_dir_path(&h) else {
            return Ok(table);
        };
        let laws_out: Vec<String> = match hub_view::scope_of(&arg, true) {
            hub_view::Scope::Project(slug) => project_laws(&dir, &slug),
            hub_view::Scope::All => all_laws(&dir),
            hub_view::Scope::Nothing => Vec::new(),
        };
        for (i, law) in laws_out.iter().enumerate() {
            table.set(i + 1, law.clone())?;
        }
        Ok(table)
    })?;
    globals.set("hub_laws", laws)?;

    // vocab_surface:start
    //   purpose: Bind the read-only hub_widgets_vocab global: the widget
    //            vocabulary as {names={...}, by_role={role={...}}} parsed from
    //            the file bound via MATRIX_HS_WIDGETS_VOCAB /
    //            set_widgets_vocab. Resolved at CALL time; unset or unreadable
    //            file gives empty tables so the Lua side can serve the whole
    //            view through a fallback widget.
    //   input:  Lua state, shared vocab-path handle
    //   output: the hub_widgets_vocab global is set
    //   sideEffects: adds one global; the file is read only when Lua calls it
    // vocab_surface:end
    let v = Arc::clone(&vocab);
    let widgets = lua.create_function(move |lua, ()| {
        let outer = lua.create_table()?;
        let names = lua.create_table()?;
        let by_role = lua.create_table()?;
        let entries = v
            .read()
            .ok()
            .and_then(|guard| guard.clone())
            .map(|vocab| match vocab {
                Vocab::File(path) => read_widgets_vocab(&path),
                Vocab::Text(text) => parse_widgets_vocab(&text),
            })
            .unwrap_or_default();
        // Role groups keep first-seen order; names keep parse order.
        let mut groups: Vec<(String, Vec<String>)> = Vec::new();
        for (i, (name, role)) in entries.into_iter().enumerate() {
            names.set(i + 1, name.clone())?;
            match groups.iter_mut().find(|(r, _)| r == &role) {
                Some((_, list)) => list.push(name),
                None => groups.push((role, vec![name])),
            }
        }
        for (role, list) in groups {
            let t = lua.create_table()?;
            for (i, n) in list.into_iter().enumerate() {
                t.set(i + 1, n)?;
            }
            by_role.set(role, t)?;
        }
        outer.set("names", names)?;
        outer.set("by_role", by_role)?;
        Ok(outer)
    })?;
    globals.set("hub_widgets_vocab", widgets)?;

    // hub_send_surface:start
    //   purpose: Bind the outgoing send native: scripts hand either (room id,
    //            text) for a chat message or (room id, {kind, card, value})
    //            for a typed hub write (answer|reaction, yes|no). The host
    //            queues it; Lua keeps no socket/http global — nothing in the
    //            state can open a connection.
    //   input:  Lua state, shared host outbox handle.
    //   output: the hub_send global is set; the native returns Ok(()) on success.
    //   sideEffects: adds one global; a call appends one entry to the host outbox.
    // hub_send_surface:end
    let out = Arc::clone(&outbox);
    let hub_for_send = Arc::clone(&hub);
    let send = lua.create_function(move |_lua, (room, payload): (String, LuaValue)| {
        let item = match payload {
            LuaValue::String(text) => OutboxItem::Text {
                room,
                text: text.to_str()?.to_owned(),
            },
            LuaValue::Table(t) => {
                let kind: String = t.get("kind")?;
                let card: String = t.get("card")?;
                let value: String = t.get("value")?;
                OutboxItem::Write(HubWrite { kind, card, value })
            }
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "hub_send: payload must be text or {kind, card, value}".to_string(),
                ));
            }
        };
        match out.lock() {
            Ok(mut guard) => {
                guard.push(item);
            }
            Err(_) => {
                return Err(mlua::Error::RuntimeError(
                    "hub_send: host outbox lock poisoned".to_string(),
                ));
            }
        }
        register_outbox_for(&hub_for_send, &out);
        Ok(())
    })?;
    globals.set("hub_send", send)?;

    Ok(())
}

/// Keywords that mark the role of a vocabulary line: the first one found in
/// the lowercased line is the role of its widget names; no match = "other".
#[cfg(feature = "scripting")]
const WIDGET_ROLE_KEYWORDS: [&str; 10] = [
    "kanban", "graph", "thread", "presence", "laws", "journal", "attempts", "morning", "whatsnew",
    "agenda",
];

// vocab_parser:start
//   purpose: Parse a Markdown widget vocabulary: every backtick span on a line
//            is a widget name (1..=64 chars after trim, deduped globally in
//            first-seen order); the role of each name is the line's role.
//            Lines without names are skipped; an unreadable file yields an
//            empty list (the Lua side degrades to a fallback widget).
//   input:  vocabulary file path
//   output: (name, role) pairs in first-seen order; empty on read failure
//   sideEffects: one file read; never writes
// vocab_parser:end
#[cfg(feature = "scripting")]
fn read_widgets_vocab(path: &Path) -> Vec<(String, String)> {
    crate::hub_write::read_to_string(path)
        .map(|text| parse_widgets_vocab(&text))
        .unwrap_or_default()
}

// CONTRACT: (name, role) pairs of a vocabulary text, see the parser notes above.
#[cfg(feature = "scripting")]
fn parse_widgets_vocab(text: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for line in text.lines() {
        let lower = line.to_lowercase();
        let role = WIDGET_ROLE_KEYWORDS
            .iter()
            .find(|k| lower.contains(*k))
            .copied()
            .unwrap_or("other")
            .to_string();
        // Odd segments of a backtick split are the spans themselves.
        let mut spans = line.split('`');
        while let Some(_before) = spans.next() {
            let Some(inside) = spans.next() else {
                break;
            };
            let name = inside.trim();
            if name.is_empty() || name.len() > 64 {
                continue;
            }
            if out.iter().any(|(n, _)| n == name) {
                continue;
            }
            out.push((name.to_string(), role.clone()));
        }
    }
    out
}

// hub_dir_path:start
//   purpose: Snapshot the shared hub-directory handle for one hub_* call.
//   input:  shared Arc<RwLock<Option<PathBuf>>>
//   output: Some(path clone) when a directory is bound, None otherwise
//   sideEffects: takes a read lock briefly; no filesystem access
// hub_dir_path:end
#[cfg(feature = "scripting")]
fn hub_dir_path(hub: &Arc<RwLock<Option<PathBuf>>>) -> Option<PathBuf> {
    hub.read().ok().and_then(|guard| guard.clone())
}

// CONTRACT: The lines of a file, one at a time; none when it cannot be read.
#[cfg(feature = "scripting")]
fn lines_of(path: &Path) -> impl Iterator<Item = String> {
    use std::io::BufRead;
    crate::hub_write::open(path)
        .into_iter()
        .flat_map(|f| std::io::BufReader::new(f).lines().map_while(Result::ok))
}

// read_project_rooms:start
//   purpose: The hub's project rooms as (room id, display name): one row per
//            projects/*.md card, id from hub::project_room_id(role_slug(stem)),
//            name from the card's first "# " header else the slug (the same
//            rule hub-rooms project_face dresses the room with). Sorted by id.
//   input:  hub directory
//   output: Vec<(room_id, name)>, empty when projects/ is missing
//   sideEffects: filesystem reads only; never writes
// read_project_rooms:end
#[cfg(feature = "scripting")]
pub(crate) fn read_project_rooms(dir: &Path) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    if let Ok(rd) = crate::hub_write::read_dir(dir.join("projects")) {
        for ent in rd.flatten() {
            let path = ent.path();
            if path.extension().and_then(|x| x.to_str()) != Some("md") {
                continue;
            }
            if !ent.file_type().map(|t| t.is_file()).unwrap_or(false) {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            let slug = crate::hub::role_slug(stem);
            let id = crate::hub::project_room_id(&slug);
            let name = lines_of(&path)
                .find(|l| l.starts_with("# "))
                .map(|l| l[2..].trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| slug.clone());
            out.push((id, name));
        }
    }
    out.sort();
    out
}

// CONTRACT: The "## Laws" bullet lines of one project card, secrets cut.
#[cfg(feature = "scripting")]
fn project_laws(dir: &Path, slug: &str) -> Vec<String> {
    let card = dir.join("projects").join(format!("{slug}.md"));
    lines_of(&card)
        .map(|l| l.trim().to_string())
        .skip_while(|l| !l.eq_ignore_ascii_case("## laws"))
        .skip(1)
        .take_while(|l| !l.starts_with("## "))
        .map(|l| l.trim_start_matches("- ").trim_start_matches("* ").trim().to_string())
        .filter(|l| !l.is_empty())
        .take(100)
        .map(|l| l.chars().take(2000).collect::<String>())
        .map(|l| crate::hub::redact_secrets(&l).chars().take(400).collect())
        .collect()
}

// CONTRACT: Every project's laws for the whole-hub view, each named by its
// project, bounded so the package stays under the client limit.
#[cfg(feature = "scripting")]
fn all_laws(dir: &Path) -> Vec<String> {
    let mut slugs: Vec<String> = crate::hub_write::read_dir(dir.join("projects"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.strip_suffix(".md").map(str::to_string))
        .collect();
    slugs.sort();
    slugs
        .iter()
        .flat_map(|slug| {
            project_laws(dir, slug)
                .into_iter()
                .map(move |law| format!("{slug}: {law}"))
        })
        .take(100)
        .collect()
}

// json_to_lua:start
//   purpose: Present one parsed hub JSON line to Lua as a table/string/number/
//            boolean; JSON null becomes an absent key (nil), objects keep their
//            field names, arrays keep 1-based order.
//   input:  Lua state, one serde_json value
//   output: the equivalent mlua value
//   sideEffects: allocates Lua values only; no I/O
// json_to_lua:end
#[cfg(feature = "scripting")]
pub(crate) fn json_to_lua(lua: &Lua, v: &serde_json::Value) -> mlua::Result<LuaValue> {
    Ok(match v {
        serde_json::Value::Null => LuaValue::Nil,
        serde_json::Value::Bool(b) => LuaValue::Boolean(*b),
        // A whole number stays whole: it reaches the plugin and comes back as 8, not 8.0.
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => LuaValue::Integer(i),
            None => LuaValue::Number(n.as_f64().unwrap_or(f64::NAN)),
        },
        serde_json::Value::String(s) => LuaValue::String(lua.create_string(s)?),
        serde_json::Value::Array(a) => {
            let t = lua.create_table()?;
            for (i, item) in a.iter().enumerate() {
                t.set(i + 1, json_to_lua(lua, item)?)?;
            }
            LuaValue::Table(t)
        }
        serde_json::Value::Object(o) => {
            let t = lua.create_table()?;
            for (k, item) in o {
                t.set(k.as_str(), json_to_lua(lua, item)?)?;
            }
            LuaValue::Table(t)
        }
    })
}

// The most a value returned by a plugin may take once converted.
#[cfg(feature = "scripting")]
const JSON_MAX_DEPTH: usize = 64;
#[cfg(feature = "scripting")]
const JSON_MAX_BYTES: usize = 16 * 1024 * 1024;

// lua_to_json:start
//   purpose: Reverse of json_to_lua for the package builder: a hub_widget_view
//            Lua table becomes serde_json::Value so it can be serialized to the
//            renderer package bytes. Integer-keyed 1..n tables are arrays,
//            string-keyed tables are objects; nil/bool/integer/number/string map
//            directly. The view only carries JSON-friendly data.
//   input:  one owned mlua value returned by the view hook
//   output: the equivalent serde_json value; RuntimeError on a non-JSON Lua type
//           and on a value nested or grown past the limits below: a table that
//           holds itself would overflow the stack, shared tables expand
//   sideEffects: allocates JSON values only; no I/O
// lua_to_json:end
#[cfg(feature = "scripting")]
pub(crate) fn lua_to_json(v: LuaValue) -> mlua::Result<serde_json::Value> {
    let mut left = JSON_MAX_BYTES;
    json_within(v, JSON_MAX_DEPTH, &mut left)
}

// CONTRACT: Take `cost` from what is left of the converted value's size.
#[cfg(feature = "scripting")]
fn spend(left: &mut usize, cost: usize) -> mlua::Result<()> {
    *left = left.checked_sub(cost).ok_or_else(|| {
        mlua::Error::RuntimeError("sandbox: the returned value is too large".to_string())
    })?;
    Ok(())
}

// CONTRACT: lua_to_json with `depth` levels and `left` bytes still allowed.
#[cfg(feature = "scripting")]
fn json_within(v: LuaValue, depth: usize, left: &mut usize) -> mlua::Result<serde_json::Value> {
    spend(left, 8)?;
    if let LuaValue::String(s) = &v {
        spend(left, s.as_bytes().len())?;
    }
    Ok(match v {
        LuaValue::Nil => serde_json::Value::Null,
        LuaValue::Boolean(b) => serde_json::Value::Bool(b),
        LuaValue::Integer(i) => serde_json::Value::from(i),
        LuaValue::Number(n) => serde_json::Number::from_f64(n)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        LuaValue::String(s) => serde_json::Value::String(s.to_str()?.to_owned()),
        LuaValue::Table(t) => {
            let depth = depth.checked_sub(1).ok_or_else(|| {
                mlua::Error::RuntimeError("sandbox: the returned value is nested too deep".into())
            })?;
            let mut pairs: Vec<(LuaValue, LuaValue)> = Vec::new();
            for pair in t.pairs::<LuaValue, LuaValue>() {
                let (k, val) = pair?;
                pairs.push((k, val));
            }
            let all_int_keys = pairs
                .iter()
                .all(|(k, _)| matches!(k, LuaValue::Integer(_)));
            if all_int_keys {
                let mut items: Vec<(i64, LuaValue)> = Vec::new();
                for (k, val) in pairs {
                    if let LuaValue::Integer(i) = k {
                        items.push((i, val));
                    }
                }
                items.sort_by_key(|(i, _)| *i);
                let mut arr = Vec::with_capacity(items.len());
                for (_, val) in items {
                    arr.push(json_within(val, depth, left)?);
                }
                serde_json::Value::Array(arr)
            } else {
                let mut map = serde_json::Map::new();
                for (k, val) in pairs {
                    let key = match k {
                        LuaValue::String(s) => {
                            spend(left, s.as_bytes().len())?;
                            s.to_str()?.to_owned()
                        }
                        LuaValue::Integer(i) => i.to_string(),
                        other => format!("{other:?}"),
                    };
                    map.insert(key, json_within(val, depth, left)?);
                }
                serde_json::Value::Object(map)
            }
        }
        other => {
            return Err(mlua::Error::RuntimeError(format!(
                "hub view contains a non-JSON Lua value: {other:?}"
            )));
        }
    })
}

/// Inert stand-in used when the `scripting` feature is off: no Lua, hooks
/// return the spec defaults.
#[cfg(not(feature = "scripting"))]
#[derive(Default)]
pub struct Scripting;

#[cfg(not(feature = "scripting"))]
impl Scripting {
    /// No-op without the `scripting` feature.
    pub fn load_dir(&self, _dir: &str) -> Result<(), String> {
        Ok(())
    }

    /// No-op without the `scripting` feature (there is no hub_* surface).
    pub fn set_hub_dir(&self, _dir: &std::path::Path) {}

    /// Always false (standard Matrix membership) without the `scripting` feature.
    pub fn on_room_visible(&self, _user_id: &str, _room_id: &str) -> bool {
        false
    }

    /// No package builder without the `scripting` feature (no Lua view).
    pub fn has_hub_view(&self) -> bool {
        false
    }

    pub fn hub_view_package(
        &self,
        _room_id: &str,
        _widget_set_version: &str,
        _fallback_text: &str,
    ) -> Option<Result<(Vec<u8>, crate::manifest::Pointer), String>> {
        None
    }
}

// test:hub_plugin_package_reads_fixture_hub:start
//   purpose: RED->GREEN for the hub data slice: the manifest-driven package
//            tests/fixtures/hub_plugin loads through load_dir, its module executes, and the
//            hub_* natives read a TEST hub directory the test itself creates —
//            project rooms (id/name), the room's task events and the room's
//            journal tail — with no writes anywhere.
//   input:  fixture hub dir (projects/*.md, journal.*.jsonl,
//           tasks.*.events.jsonl) built in the test; package dir resolved from
//           CARGO_MANIFEST_DIR/tests/fixtures/hub_plugin.
//   output: Lua asserts pass and the chunk returns "ok".
//   sideEffects: creates and removes the fixture temp dir; reads the package
//                and the fixture; no hub, no network, no env changes.
// test:hub_plugin_package_reads_fixture_hub:end
#[cfg(all(test, feature = "scripting"))]
mod tests {
    use super::*;

    fn eval<R: mlua::FromLuaMulti>(s: &Scripting, src: &str) -> mlua::Result<R> {
        s.arm_sandbox();
        let guard = s.lua.read().expect("lua lock");
        let lua = guard.as_ref().expect("lua state loaded");
        lua.load(src).set_name("hub-plugin-test").eval()
    }

    // test:production_load_dir_enforces_sandbox:start
    //   purpose: The real production load_dir path runs plugins under the sandbox: a
    //            script using os.time() and a busy infinite loop each return an mlua
    //            error to the host instead of panicking; a normal script runs and a
    //            rewritten script takes effect on hot-reload.
    //   input:  temp dirs with the three Lua sources, written by the test.
    //   output: Err(mlua::Error) for the two violations; normal hook answers; reload
    //           swaps the hook; no panic in any case.
    //   sideEffects: creates and removes temp dirs; no hub, no network, no env changes.
    // test:production_load_dir_enforces_sandbox:end
    #[test]
    fn production_load_dir_enforces_sandbox() {
        let base =
            test_dir::TestDir::new(format!("mhs_sandbox_guard_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);

        let denied = base.join("denied");
        std::fs::create_dir_all(&denied).unwrap();
        std::fs::write(denied.join("bad.lua"), "return os.time()\n").unwrap();
        let s = Scripting::default();
        let err = s
            .load_dir(denied.to_str().unwrap())
            .expect_err("os.time() must be denied by the sandbox");
        assert!(
            !err.to_string().is_empty(),
            "denied global must carry an mlua error"
        );

        let runaway = base.join("runaway");
        std::fs::create_dir_all(&runaway).unwrap();
        std::fs::write(runaway.join("loop.lua"), "while true do end\n").unwrap();
        let err = s
            .load_dir(runaway.to_str().unwrap())
            .expect_err("busy loop must be interrupted by the sandbox");
        assert!(
            err.to_string().contains("time limit"),
            "expected a time-limit error, got: {err}"
        );

        let good = base.join("good");
        std::fs::create_dir_all(&good).unwrap();
        let hook = good.join("hook.lua");
        std::fs::write(
            &hook,
            "function on_room_visible(u, r) return u == '@a:localhost' end\n",
        )
        .unwrap();
        s.load_dir(good.to_str().unwrap())
            .expect("normal script must load under the sandbox");
        assert!(s.on_room_visible("@a:localhost", "!r:localhost"));
        assert!(!s.on_room_visible("@b:localhost", "!r:localhost"));

        std::fs::write(
            &hook,
            "function on_room_visible(u, r) return u == '@b:localhost' end\n",
        )
        .unwrap();
        s.load_dir(good.to_str().unwrap())
            .expect("hot-reload must load under the sandbox");
        assert!(!s.on_room_visible("@a:localhost", "!r:localhost"));
        assert!(s.on_room_visible("@b:localhost", "!r:localhost"));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn hub_plugin_package_reads_fixture_hub() {
        let hub = test_dir::TestDir::new(format!("mhs_hubplugin_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&hub);
        std::fs::create_dir_all(hub.join("projects")).unwrap();
        std::fs::write(
            hub.join("projects").join("alpha.md"),
            "# Alpha Project\n\n## Digest\nalpha rules.\n",
        )
        .unwrap();
        std::fs::write(hub.join("projects").join("beta.md"), "# Beta\n").unwrap();
        std::fs::write(
            hub.join("journal.nodeone.jsonl"),
            [
                r#"{"ts":100,"project":"alpha","agent":"a","kind":"note","text":"alpha-1"}"#,
                r#"{"ts":101,"project":"beta","agent":"b","kind":"note","text":"beta-1"}"#,
                r#"{"ts":102,"project":"alpha","agent":"a","kind":"done","text":"alpha-2"}"#,
                r#"{"ts":103,"project":"alpha","agent":"a","kind":"note","text":"alpha-3"}"#,
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();
        std::fs::write(
            hub.join("tasks.nodeone.events.jsonl"),
            [
                r#"{"ev":"add","id":"t1","project":"alpha"}"#,
                r#"{"ev":"close","id":"t1","project":"alpha"}"#,
                r#"{"ev":"add","id":"t2","project":"beta"}"#,
                r#"{"ev":"add","id":"t3"}"#,
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();

        let pkg = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hub_plugin");
        let s = Scripting::default();
        s.load_dir(pkg.to_str().expect("utf-8 package path"))
            .expect("test package must load under the sandbox");
        s.set_hub_dir(&hub);

        let summary = eval::<String>(
            &s,
            r#"
            assert(type(hub_plugin_overview) == "function",
                "package module must have executed")
            local rooms = hub_rooms()
            assert(#rooms == 2, "expected 2 rooms, got " .. #rooms)
            local byid = {}
            for _, r in ipairs(rooms) do byid[r.id] = r.name end
            assert(byid["!hub-alpha:hubd"] == "Alpha Project",
                "alpha name: " .. tostring(byid["!hub-alpha:hubd"]))
            assert(byid["!hub-beta:hubd"] == "Beta",
                "beta name: " .. tostring(byid["!hub-beta:hubd"]))
            local ev = hub_room_events("!hub-alpha:hubd")
            assert(#ev == 2, "alpha events: " .. #ev)
            assert(ev[1].ev == "add" and ev[1].id == "t1", "first event fields")
            local evb = hub_room_events("!hub-beta:hubd")
            assert(#evb == 1 and evb[1].id == "t2", "beta events: " .. #evb)
            assert(#hub_room_events("!hub-nope:hubd") == 0, "unknown room")
            local tail = hub_journal_tail("!hub-alpha:hubd", 2)
            assert(#tail == 2, "tail len: " .. #tail)
            assert(tail[1].text == "alpha-2" and tail[2].text == "alpha-3",
                "tail text: " .. tostring(tail[1] and tail[1].text))
            local full = hub_journal_tail("!hub-alpha:hubd")
            assert(#full == 3, "default tail: " .. #full)
            local ov = hub_plugin_overview("!hub-alpha:hubd")
            assert(ov.rooms == 2 and ov.events == 2 and ov.tail == 3,
                "overview counts: " .. tostring(ov.rooms) .. "/" ..
                tostring(ov.events) .. "/" .. tostring(ov.tail))
            assert(ov.room_names ==
                "!hub-alpha:hubd=Alpha Project,!hub-beta:hubd=Beta",
                "room_names: " .. tostring(ov.room_names))
            return "ok"
            "#,
        )
        .expect("lua assertions must pass");
        assert_eq!(summary, "ok");

        let _ = std::fs::remove_dir_all(&hub);
    }


    // test:hub_view_package_builds_pointer:start
    //   purpose: Variant A package+pointer: the Rust builder runs hub_widget_view
    //            on the synthetic fixture, serializes the view to UTF-8 JSON
    //            bytes, hashes them and returns Pointer with the manifest
    //            widget-set version and a non-empty fallback text. Round-trip:
    //            bytes parse back to a widgets array carrying type/data, and the
    //            pointer sha256 equals sha256_hex of the exact bytes.
    //   input:  fixture hub dir + synthetic vocab; the fixture manifest.toml
    //           for the expected widget-set version.
    //   output: assertions pass; builder returns bytes and a Pointer.
    //   sideEffects: creates/removes a temp dir; reads the package + manifest;
    //                no hub, no network, no env changes.
    // test:hub_view_package_builds_pointer:end
    #[test]
    fn hub_view_package_builds_pointer() {
        let dir = test_dir::TestDir::new(format!("mhs_pkg_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let hub = dir.join("hub");
        std::fs::create_dir_all(hub.join("projects")).unwrap();
        std::fs::write(hub.join("projects").join("alpha.md"), "# Alpha Project\n").unwrap();
        std::fs::write(
            hub.join("tasks.nodeone.events.jsonl"),
            [
                r#"{"ev":"add","id":"t1","project":"alpha"}"#,
                r#"{"ev":"close","id":"t1","project":"alpha"}"#,
                r#"{"ev":"add","id":"t2","project":"alpha"}"#,
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();
        std::fs::write(
            hub.join("journal.nodeone.jsonl"),
            r#"{"ts":100,"project":"alpha","kind":"note","text":"a1"}"#.to_string() + "\n",
        )
        .unwrap();
        let vocab = dir.join("VOCAB.md");
        std::fs::write(
            &vocab,
            "# Synthetic widget vocabulary (package test)\n\
             Board: `FakeBoard` and `FakeBoardCard` — kanban\n\
             Mesh: `FakeMesh` — graph\n\
             Log: `FakeLog` — journal\n\
             Tries: `FakeAttempts` — attempts\n\
             Chip: `FakePresenceChip` — presence\n\
             Fallback: `HubFallback`\n",
        )
        .unwrap();

        let pkg = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hub_plugin");
        let s = Scripting::default();
        s.load_dir(pkg.to_str().expect("utf-8 package path"))
            .expect("test package must load under the sandbox");
        s.set_hub_dir(&hub);
        s.set_widgets_vocab(&vocab);

        // widget-set version comes from the real plugin manifest, not hardcoded.
        let manifest_text =
            std::fs::read_to_string(pkg.join("manifest.toml")).expect("read hub manifest");
        let manifest =
            crate::manifest::parse_manifest(&manifest_text).expect("hub manifest parses");
        let version = manifest.min_widget_set.version.clone();

        let (bytes, pointer) = s
            .hub_view_package("!hub-alpha:hubd", &version, "HubFallback")
            .expect("hub_widget_view hook exists")
            .expect("package builds");

        // round-trip view -> bytes -> JSON structure
        let pkg_json: serde_json::Value =
            serde_json::from_slice(&bytes).expect("package bytes are JSON");
        let top = pkg_json
            .get("data")
            .expect("package has top-level data");
        assert_eq!(top.get("view").and_then(|v| v.as_str()), Some("HubWhole"));
        assert_eq!(
            top.get("by_role").and_then(|b| b.get("kanban")).and_then(|v| v.as_str()),
            Some("FakeBoard")
        );
        let widgets = pkg_json
            .get("widgets")
            .and_then(|w| w.as_array())
            .expect("package has a widgets array");
        assert_eq!(widgets.len(), 5, "one widget per part with content");
        for w in widgets {
            let ty = w.get("type").and_then(|t| t.as_str()).unwrap_or("");
            assert!(!ty.is_empty(), "every widget has a type: {w}");
        }

        // a data-bearing role carries its part under `data`; fallback roles omit it.
        let kanban = widgets
            .iter()
            .find(|w| w.get("role").and_then(|r| r.as_str()) == Some("kanban"))
            .expect("kanban widget present");
        assert_eq!(kanban.get("type").and_then(|t| t.as_str()), Some("FakeBoard"));
        let data = kanban.get("data").expect("kanban widget has data");
        assert_eq!(data.get("tasks").and_then(|t| t.as_i64()), Some(2));

        let has_fallback = widgets
            .iter()
            .any(|w| w.get("type").and_then(|t| t.as_str()) == Some("HubFallback"));
        assert!(has_fallback, "synthetic vocab leaves some roles to HubFallback");

        // pointer honesty: hash over the exact bytes, manifest version, non-empty text.
        assert_eq!(pointer.sha256, crate::hub::sha256_hex(&bytes));
        assert_eq!(pointer.sha256.len(), 64);
        assert!(pointer.sha256.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(pointer.widget_set_version, version);
        assert!(!pointer.fallback_text.is_empty());
        assert_eq!(pointer.fallback_text, "HubFallback");

        let _ = std::fs::remove_dir_all(&dir);
    }




    // test:hub_widgets_vocab_synthetic:start
    //   purpose: The vocab surface on a SYNTHETIC dictionary (fictional names
    //            only): names keep parse order, roles group first-seen, a line
    //            without a keyword lands in "other", and an unreadable file
    //            degrades to empty names/by_role (fallback view).
    //   input:  a tempdir vocab file written by the test; set_widgets_vocab
    //   output: Lua asserts pass and the chunks return "ok"
    //   sideEffects: creates and removes the temp dir; no env changes
    // test:hub_widgets_vocab_synthetic:end
    #[test]
    fn hub_widgets_vocab_synthetic() {
        let dir = test_dir::TestDir::new(format!("mhs_vocab_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("VOCAB.md");
        std::fs::write(
            &file,
            "# Fake widget vocabulary (synthetic test fixture)\n\
             Board columns: `FakeKanbanCol` and `FakeKanbanCard` — kanban\n\
             Mesh view: `FakeGraphPath` — graph\n\
             Rows: `FakeRowList`\n",
        )
        .unwrap();

        let s = Scripting::default();
        s.load_dir("").expect("empty dir is a sandbox no-op");
        s.set_widgets_vocab(&file);
        let summary = eval::<String>(
            &s,
            r#"
            local v = hub_widgets_vocab()
            assert(type(v) == "table", "vocab table")
            assert(#v.names == 4, "names: " .. #v.names)
            assert(v.names[1] == "FakeKanbanCol" and v.names[2] == "FakeKanbanCard"
                and v.names[3] == "FakeGraphPath" and v.names[4] == "FakeRowList",
                "name order")
            assert(v.by_role.kanban[1] == "FakeKanbanCol"
                and v.by_role.kanban[2] == "FakeKanbanCard", "kanban role")
            assert(v.by_role.graph[1] == "FakeGraphPath", "graph role")
            assert(v.by_role.other[1] == "FakeRowList", "other role")
            return "ok"
            "#,
        )
        .expect("synthetic vocab assertions must pass");
        assert_eq!(summary, "ok");

        s.set_widgets_vocab(&dir.join("NOPE.md"));
        let summary = eval::<String>(
            &s,
            r#"
            local v = hub_widgets_vocab()
            assert(#v.names == 0, "unreadable file gives empty names")
            local roles = 0
            for _ in pairs(v.by_role) do roles = roles + 1 end
            assert(roles == 0, "unreadable file gives empty by_role")
            return "ok"
            "#,
        )
        .expect("unreadable file must degrade to an empty vocab");
        assert_eq!(summary, "ok");

        let _ = std::fs::remove_dir_all(&dir);
    }

    // test:hub_widgets_vocab_env_binding:start
    //   purpose: The production bind path: load_dir picks MATRIX_HS_WIDGETS_VOCAB
    //            up (set -> vocab present; removed -> empty vocab). The only
    //            test that touches this env var, both sides inside one body so
    //            parallel tests never see a half-state.
    //   input:  tempdir vocab file + empty scripts dir; the process env
    //   output: names count 1 then 0
    //   sideEffects: sets and removes MATRIX_HS_WIDGETS_VOCAB; temp dir removed
    // test:hub_widgets_vocab_env_binding:end
    #[test]
    fn hub_widgets_vocab_env_binding() {
        let dir = test_dir::TestDir::new(format!("mhs_vocabenv_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("VOCAB.md");
        std::fs::write(&file, "Chips: `FakePresenceChip` — presence\n").unwrap();
        let empty = dir.join("scripts");
        std::fs::create_dir_all(&empty).unwrap();

        std::env::set_var("MATRIX_HS_WIDGETS_VOCAB", &file);
        let s = Scripting::default();
        s.load_dir(empty.to_str().expect("utf-8 dir"))
            .expect("empty dir is a sandbox no-op");
        let n = eval::<usize>(
            &s,
            r#"
            local v = hub_widgets_vocab()
            assert(v.by_role.presence[1] == "FakePresenceChip", "env-bound vocab")
            return #v.names
            "#,
        )
        .expect("env-bound vocab must load");
        assert_eq!(n, 1);

        std::env::remove_var("MATRIX_HS_WIDGETS_VOCAB");
        let s2 = Scripting::default();
        s2.load_dir(empty.to_str().expect("utf-8 dir"))
            .expect("empty dir is a sandbox no-op");
        let n = eval::<usize>(
            &s2,
            r#"
            local v = hub_widgets_vocab()
            assert(#v.names == 0, "unset env gives empty vocab")
            return #v.names
            "#,
        )
        .expect("unset env must give an empty vocab");
        assert_eq!(n, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // test:hub_widgets_vocab_conformance_real_file:start
    //   purpose: Conformance against the REAL vocabulary file, run only when
    //            MATRIX_HS_WIDGETS_VOCAB points at it (acceptance checklist);
    //            never runs in the plain test pass. Checks the parser actually
    //            understood the real file (non-empty) and every returned name
    //            occurs in the raw text. No real widget names are hardcoded.
    //   input:  the env-bound real vocabulary file
    //   output: panic when the env is unset; asserts otherwise
    //   sideEffects: reads the real file only
    // test:hub_widgets_vocab_conformance_real_file:end
    #[test]
    #[ignore = "needs the real vocabulary file: set MATRIX_HS_WIDGETS_VOCAB"]
    fn hub_widgets_vocab_conformance_real_file() {
        let Some(path) = std::env::var_os("MATRIX_HS_WIDGETS_VOCAB") else {
            panic!("set MATRIX_HS_WIDGETS_VOCAB to the real vocab file to run conformance");
        };
        let path = PathBuf::from(path);
        let raw = std::fs::read_to_string(&path).expect("vocab file must be readable");
        let s = Scripting::default();
        s.load_dir("").expect("empty dir is a sandbox no-op");
        s.set_widgets_vocab(&path);
        let joined = eval::<String>(
            &s,
            r#"
            local v = hub_widgets_vocab()
            assert(#v.names > 0, "the real vocabulary must parse non-empty")
            assert(type(v.by_role) == "table", "by_role present")
            return table.concat(v.names, "\x01")
            "#,
        )
        .expect("real vocab must load");
        for name in joined.split('\x01') {
            assert!(
                raw.contains(name),
                "returned name must occur in the raw file: {name}"
            );
        }
    }


    // test:script_callbacks_run_under_sandbox:start
    //   purpose: Guard the D7 callback seam: os.time() and a busy loop used from
    //            on_message/on_timer return mlua::Error to the host instead of a
    //            panic, and a normal callback delivers an outgoing send through
    //            the host API (no Lua network global).
    //   input:  temp dirs with the three Lua sources, written by the test.
    //   output: Err for the two violations; normal hooks answer and the outbox
    //           holds the three delivered (room, text) pairs; no panic anywhere.
    //   sideEffects: creates and removes temp dirs; no hub, no network, no env changes.
    // test:script_callbacks_run_under_sandbox:end
    #[test]
    fn script_callbacks_run_under_sandbox() {
        let base =
            test_dir::TestDir::new(format!("mhs_callbacks_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);

        let denied = base.join("denied_time");
        std::fs::create_dir_all(&denied).unwrap();
        std::fs::write(
            denied.join("hook.lua"),
            "function on_message(u, r, b) return os.time() > 0 end\n",
        )
        .unwrap();
        let denied_host = Scripting::default();
        denied_host
            .load_dir(denied.to_str().unwrap())
            .expect("denied-time script must still load");
        let res = denied_host
            .on_message("@a:localhost", "!r:localhost", "ping")
            .expect("on_message hook exists");
        assert!(res.is_err(), "os.time() in a callback must error to the host: {res:?}");

        let runaway = base.join("runaway");
        std::fs::create_dir_all(&runaway).unwrap();
        std::fs::write(
            runaway.join("hook.lua"),
            "function on_timer(now) while true do end end\n",
        )
        .unwrap();
        let runaway_host = Scripting::default();
        runaway_host
            .load_dir(runaway.to_str().unwrap())
            .expect("runaway script must still load");
        let res = runaway_host.on_timer(0).expect("on_timer hook exists");
        let err = res.expect_err("busy loop in a callback must error to the host");
        assert!(err.to_string().contains("time limit"), "expected time-limit error: {err}");

        let good = base.join("good");
        std::fs::create_dir_all(&good).unwrap();
        std::fs::write(
            good.join("hook.lua"),
            "function on_message(u, r, b) hub_send(r, 'msg:'..b) return true end\n\
             function on_command(u, r, c, a) hub_send(r, 'cmd:'..c) return true end\n\
             function on_timer(now) hub_send('timer', tostring(now)) return true end\n",
        )
        .unwrap();
        let good_host = Scripting::default();
        good_host
            .load_dir(good.to_str().unwrap())
            .expect("normal script must load under the sandbox");
        assert_eq!(
            good_host
                .on_message("@a:localhost", "!r:localhost", "hi")
                .expect("on_message hook exists")
                .expect("on_message must not error"),
            true
        );
        assert_eq!(
            good_host
                .on_command("@a:localhost", "!r:localhost", "join", "x")
                .expect("on_command hook exists")
                .expect("on_command must not error"),
            true
        );
        assert_eq!(
            good_host
                .on_timer(42)
                .expect("on_timer hook exists")
                .expect("on_timer must not error"),
            true
        );
        let sends = good_host.take_sends();
        assert_eq!(sends.len(), 3, "three callbacks must deliver three sends: {sends:?}");
        assert_eq!(sends[0], ("!r:localhost".to_string(), "msg:hi".to_string()));
        assert_eq!(sends[1], ("!r:localhost".to_string(), "cmd:join".to_string()));
        assert_eq!(sends[2], ("timer".to_string(), "42".to_string()));

        let _ = std::fs::remove_dir_all(&base);
    }
}

#[cfg(all(test, feature = "scripting"))]
mod conversion_tests {
    use super::lua_to_json;
    use mlua::{Lua, Value as LuaValue};

    #[test]
    fn a_hostile_value_is_refused() {
        let lua = Lua::new();
        for src in [
            "local t = {} t.me = t return t",
            "local t = {1} for _ = 1, 60 do t = {t, t} end return t",
            "local s, t = string.rep('a', 1024 * 1024), {} for i = 1, 64 do t[i] = s end return t",
        ] {
            let value: LuaValue = lua.load(src).eval().unwrap();
            assert!(lua_to_json(value).is_err(), "{src}");
        }
        let value: LuaValue = lua.load("return {a = {1, 2}, b = 'x'}").eval().unwrap();
        assert_eq!(
            lua_to_json(value).unwrap().to_string(),
            r#"{"a":[1,2],"b":"x"}"#
        );
    }
}
