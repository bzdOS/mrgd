// START_AI_HEADER
// MODULE: crates/runtime/src/embed.rs
// PURPOSE: The hub inside a client application: one handle on a hub directory in
//          the application's own data, the hub plugin (handed over by the application,
//          or a newer one the hub carries), its view and actions, and the
//          replication call beside them. No
//          server, no login and no external program.
// INTENT: What the view shows and what an action does live in the plugin
//          (hub.lua); this module only gives it the primitives that write the
//          hub's files in their usual format, so replication carries them as is.
// DEPENDENCIES: crate::hub_plugin, crate::hub, crate::hub_sync, hub_view, mlua
// PUBLIC_API: HubNode, PluginPackage
// END_AI_HEADER

#[cfg(not(feature = "carrier"))]
use crate::hub_error::kind;
pub use crate::hub_error::HubError;
use crate::hub_error::HubError as Error;
use crate::hub_plugin::{Natives, Plugin};
use crate::hub_sync::{HubSync, HubSyncStatus};
use crate::hub_view;
use crate::scripting::{json_to_lua, lua_to_json, read_project_rooms};
use mlua::{Lua, Value as LuaValue};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use mrgd_core::sync::{Mutex, RwLock};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// The project a new hub starts with, so its view is not empty.
const FIRST_PROJECT: &str = "home";

// CONTRACT: The hub plugin an application hands over at open: the texts of its
// manifest.toml, hub.lua and widgets.md. This crate ships none of its own.
#[derive(Clone, Debug)]
pub struct PluginPackage {
    pub manifest: String,
    pub module: String,
    pub vocab: String,
}

impl PluginPackage {
    // CONTRACT: An empty part is refused by name before anything is created.
    fn check(&self) -> Result<(), HubError> {
        let parts = [
            ("manifest.toml", &self.manifest),
            ("hub.lua", &self.module),
            ("widgets.md", &self.vocab),
        ];
        match parts.iter().find(|(_, text)| text.trim().is_empty()) {
            Some((name, _)) => Err(format!("hub: plugin: {name} is empty").into()),
            None => Ok(()),
        }
    }
}

// CONTRACT: One open hub. `call` is serialised: two actions never allocate the
// same task id or interleave a line.
pub struct HubNode {
    /// Finishes a join that was cut off. First: it stops before the rest goes.
    #[cfg(feature = "hub-git")]
    retrier: crate::hub_sync::join::Retrier,
    plugin: Arc<Plugin>,
    sync: Arc<HubSync>,
    dir: PathBuf,
    /// The name records are written under; joining a repository changes it.
    node: Arc<RwLock<String>>,
    writing: Arc<Mutex<()>>,
    /// Held while this process is the hub's writer, see hub_sync::recover.
    #[cfg(feature = "hub-git")]
    _owner: Option<crate::hub_sync::recover::Owner>,
}

impl HubNode {
    // HubNode::open:start
    //   purpose: Open the hub in `dir`, creating it (with one project) when there
    //            is none, with the application's plugin; the hub's newer one is loaded on a
    //            thread of its own and serves once it has drawn its view.
    //   input:  directory in the application's data, this node's name, plugin
    //   output: HubNode, or why it could not be opened
    //   sideEffects: may create dir, dir/projects and the first project card
    // HubNode::open:end
    pub fn open(dir: &Path, node: &str, package: PluginPackage) -> Result<HubNode, HubError> {
        Self::open_with_store_key(dir, node, None, package)
    }

    // HubNode::open_with_store_key:start
    //   purpose: `open`, with the 32 bytes the device key of a repository
    //            connection is sealed with. None keeps the key as given, and the
    //            status says "key_storage": "plain". A wrong one opens the hub;
    //            sync says the key cannot be read and keeps the connection.
    //   input:  hub directory, node name, storage key from secure storage, plugin
    //   output: the node
    //   sideEffects: as `open`; seals a key kept in the open
    // HubNode::open_with_store_key:end
    pub fn open_with_store_key(
        dir: &Path,
        node: &str,
        store_key: Option<[u8; 32]>,
        package: PluginPackage,
    ) -> Result<HubNode, HubError> {
        package.check()?;
        if node.is_empty()
            || !node
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        {
            return Err(format!("hub: bad node name {node:?}").into());
        }
        let fail = |e: std::io::Error| Error::io(dir, e);
        // The directory is filled from a repository: its links are not followed.
        crate::hub_write::hold(dir);
        crate::hub_write::create_dir_all(&dir.join("projects")).map_err(fail)?;
        // Before anything reads or writes the repository.
        #[cfg(feature = "hub-git")]
        let owner =
            crate::hub_sync::recover::own(dir, crate::hub_sync::join::history_is_ours(dir))?;
        if read_project_rooms(dir).is_empty() {
            ensure_project(dir, FIRST_PROJECT).map_err(fail)?;
        }
        #[cfg(feature = "hub-git")]
        let node = crate::hub_sync::remote::linked_node(dir).unwrap_or_else(|| node.to_string());
        let node = Arc::new(RwLock::new(node.to_string()));
        let natives: Natives = {
            let (dir, node) = (dir.to_path_buf(), node.clone());
            Arc::new(move |lua, gate| register_writes(lua, &dir, &node, &gate))
        };
        let plugin = Plugin::new(
            &package.manifest,
            &package.module,
            &package.vocab,
            dir,
            natives,
        )
            .map_err(|e| format!("hub: plugin: {e}"))?;
        #[cfg_attr(not(feature = "hub-git"), allow(unused_mut))]
        let mut sync = HubSync::new(dir);
        #[cfg(feature = "hub-git")]
        {
            sync.store_key = store_key;
            if let Some(key) = &store_key {
                crate::hub_sync::remote::seal_stored_key(dir, key);
            }
        }
        #[cfg(not(feature = "hub-git"))]
        let _ = store_key;
        let plugin = Arc::new(plugin);
        let sync = Arc::new(sync);
        #[cfg(feature = "hub-git")]
        let retrier = {
            let (plugin, files) = (plugin.clone(), sync.files());
            crate::hub_sync::join::Retrier::start(sync.clone(), node.clone(), move || {
                plugin.reload(&files)
            })
        };
        let hub = HubNode {
            #[cfg(feature = "hub-git")]
            retrier,
            plugin,
            writing: sync.files(),
            sync,
            dir: dir.to_path_buf(),
            node,
            #[cfg(feature = "hub-git")]
            _owner: owner,
        };
        // Drawing a package's view folds the whole hub: not before `open` answers.
        // Without the thread the built-in serves until the next `sync`.
        let (plugin, files) = (hub.plugin.clone(), hub.writing.clone());
        let _ = std::thread::Builder::new()
            .name("hub-plugin-load".into())
            .spawn(move || plugin.reload(&files));
        Ok(hub)
    }

    // HubNode::rooms:start
    //   purpose: The projects, the one written to last first:
    //            `[{"id","slug","name","open","at"}]`, "open" its open tasks and
    //            "at" the time of its newest record in unix seconds, null for a
    //            project nothing was written about.
    //   input:  none
    //   output: JSON array
    //   sideEffects: reads the hub files
    // HubNode::rooms:end
    pub fn rooms(&self) -> Result<String, String> {
        let (ids, names): (Vec<String>, Vec<String>) =
            read_project_rooms(&self.dir).into_iter().unzip();
        let slugs: Vec<String> = ids
            .iter()
            .map(|id| {
                crate::hub::project_slug_from_room_id(id)
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        let activity = hub_view::activity(&self.dir, &slugs);
        let mut rows: Vec<_> = ids
            .into_iter()
            .zip(slugs)
            .zip(names)
            .zip(activity)
            .collect();
        // Stable: projects written to at the same time stay in name order.
        rows.sort_by_key(|(_, (_, at))| std::cmp::Reverse(*at));
        let rooms: Vec<Value> = rows
            .into_iter()
            .map(|(((id, slug), name), (open, at))| {
                json!({ "id": id, "slug": slug, "name": name, "open": open, "at": at })
            })
            .collect();
        Ok(Value::Array(rooms).to_string())
    }

    // CONTRACT: Processor time the hub's packages have used on this node, on
    // threads of their own: what the time limit counts, for tests.
    #[doc(hidden)]
    pub fn package_time(&self) -> std::time::Duration {
        self.plugin.package_time()
    }

    /// The room's view package (format: the client's widget contract).
    pub fn view(&self, room_id: &str) -> Result<String, String> {
        self.plugin
            .view(room_id)
            .map_err(|e| format!("hub: view: {e}"))
    }

    /// A hub action of the plugin: task_add, task_set, task_list, report,
    /// whatsnew, presence, and what the running plugin adds. Arguments and
    /// answer are JSON.
    pub fn call(&self, tool: &str, args_json: &str) -> Result<String, String> {
        let args: Value = serde_json::from_str(args_json)
            .map_err(|e| format!("hub: {tool}: bad arguments: {e}"))?;
        if !args.is_object() {
            return Err(format!("hub: {tool}: arguments must be an object"));
        }
        let _one = self.writing.lock().map_err(|_| "hub: poisoned")?;
        self.plugin.call(tool, args).map(|v| v.to_string())
    }

    /// Bring the hub in line with the configured peers, then take the plugin it
    /// now carries; answers like `status`.
    pub fn sync(&self) -> Result<String, HubError> {
        #[cfg(feature = "hub-git")]
        let synced = match crate::hub_sync::join::pending(&self.dir) {
            true => self.sync.finish_join(&self.node),
            false => self.sync.sync(),
        };
        #[cfg(not(feature = "hub-git"))]
        let synced = self.sync.sync();
        self.plugin.reload(&self.writing);
        synced.map(|s| self.status_json(&s))
    }

    // HubNode::join:start
    //   purpose: Attach the hub and load it: from a git repository when the
    //            record has "url" ({"url","host_key","node","key"}; a load that is
    //            cut off goes on by itself, see `status`), from a node
    //            when it is that node's invite. Later `sync` calls bring only
    //            what is new; `status` shows done and total while it runs.
    //   input:  connection record or invite, JSON
    //   output: status JSON, or why it failed
    //   sideEffects: network and the hub directory
    // HubNode::join:end
    pub fn join(&self, record: &str) -> Result<String, HubError> {
        let status = self.attach(record)?;
        self.plugin.reload(&self.writing);
        Ok(self.status_json(&status))
    }

    fn attach(&self, record: &str) -> Result<HubSyncStatus, HubError> {
        #[cfg(feature = "hub-git")]
        if crate::hub_sync::remote::names_repository(record) {
            let joined = self.sync.join_repository(&self.node, record);
            // A join cut off here is taken up by the retrier.
            self.retrier.look();
            return joined;
        }
        #[cfg(feature = "carrier")]
        {
            let _one = self.writing.lock().map_err(|_| "hub: poisoned")?;
            let node = self.node.read().map_err(|_| "hub: poisoned")?.clone();
            self.sync.join(&node, record)
        }
        #[cfg(not(feature = "carrier"))]
        {
            let _ = record;
            Err(Error::new(
                kind::RECORD,
                "hub: join: not a connection record",
            ))
        }
    }

    /// `{"state":"offline"|"synced"|"syncing"|"joining","at":<unix secs|null>,
    /// "joined":<taken from a fleet node>}`, and for a
    /// hub taken from a fleet node also, while a call runs, "phase"
    /// ("connect"|"download"|"unpack"), "received" (bytes taken from the
    /// server; their total is not known beforehand) and, unpacking, "done" and
    /// "total" files; a hub taken from a repository by `join` that was cut off
    /// is "joining": the node takes it up by itself, also after a restart, with
    /// "attempt" (number of the running or last one) and "retry_at" (unix secs
    /// of the next, null while one runs), "phase" and "received" being those of
    /// the last one while it waits; a join that ended in "revoked" or "refused",
    /// or whose repository never answered, is "offline" and waits for `join`
    /// or `sync`. "unsent" and "verdict" (`{"node","head","ok","reason","kind"}`, what
    /// became of this device's commits). "kind" is there when "ok" is false:
    /// one of `hub_error::kind`, the word the failed `join` or `sync` carried
    /// ("refused" with "reason" as the repository said it). It stays across
    /// restarts until an exchange succeeds. "plugin" is
    /// `{"version","from":"app"|"hub","reason"}`: what runs, and why it is not
    /// the hub's package when the hub has one.
    pub fn status(&self) -> String {
        self.status_json(&self.sync.status())
    }

    fn status_json(&self, status: &HubSyncStatus) -> String {
        let at = status
            .last_success()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs());
        let mut answer = self.sync.details();
        // A join that goes on by itself names its own state.
        answer
            .entry("state")
            .or_insert_with(|| json!(status.state()));
        answer.insert("at".into(), json!(at));
        answer.insert("plugin".into(), self.plugin.info().json());
        Value::Object(answer).to_string()
    }
}

fn ensure_project(dir: &Path, slug: &str) -> std::io::Result<()> {
    let card = dir.join("projects").join(format!("{slug}.md"));
    // An empty card is what a full disk used to leave.
    if card.metadata().is_ok_and(|m| m.len() > 0) {
        return Ok(());
    }
    let mut name = slug.to_string();
    if let Some(first) = name.get_mut(0..1) {
        first.make_ascii_uppercase();
    }
    crate::hub_write::write(&card, format!("# {name}\n"))
}

// CONTRACT: Append one JSON line with a single write, so a reader or a merge
// never sees half of it from this process.
fn append_line(path: &Path, row: &Value) -> std::io::Result<()> {
    crate::hub_write::append(path, format!("{row}\n")).map(|_| ())
}

// CONTRACT: Now in UTC as (year, month, day, hour, minute, second).
fn utc_now() -> (i64, u64, u64, u64, u64, u64) {
    civil(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
    )
}

// CONTRACT: Unix seconds in UTC as (year, month, day, hour, minute, second).
fn civil(secs: u64) -> (i64, u64, u64, u64, u64, u64) {
    let (days, rest) = ((secs / 86_400) as i64, secs % 86_400);
    // Civil date from days since 1970-01-01, counted from 0000-03-01.
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u64;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u64;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day, rest / 3600, rest % 3600 / 60, rest % 60)
}

/// The hub's stamp form, "YYYY-MM-DD HH:MM".
fn stamp() -> String {
    minute(utc_now())
}

fn minute((y, mo, d, h, mi, _): (i64, u64, u64, u64, u64, u64)) -> String {
    format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}")
}

// stamp_after:start
//   purpose: The stamp of a change to a task this node has already read: one
//            that the fold, here and on every node, puts after what was read,
//            also within one minute and when the other clock is ahead.
//   input:  the task's latest event, this node's name, the clock's stamp
//   output: the clock's stamp, or the latest one, or the minute after it
//   sideEffects: none
// stamp_after:end
fn stamp_after(last: &crate::hub_scan::Stamp, node: &str, now: String) -> String {
    let ts: &str = &last.ts;
    if now.as_str() > ts {
        return now;
    }
    // The same minute goes by node name, then by line within one node's log.
    if node > &*last.node || (node == &*last.node && node == &*last.family) {
        return ts.to_string();
    }
    match crate::hub_scan::stamp_ms(ts) {
        0 => now,
        ms => minute(civil(ms / 1000 + 60)),
    }
}

// CONTRACT: The next free id of this node, "<node>-<n>".
fn next_id(dir: &Path, node: &str) -> String {
    let prefix = format!("{node}-");
    let folded = crate::hub_scan::tasks(dir);
    let last = folded
        .events
        .iter()
        .filter_map(|ev| ev.task.strip_prefix(&prefix)?.parse::<u64>().ok())
        .max()
        .unwrap_or(0);
    format!("{prefix}{}", last + 1)
}

// register_writes:start
//   purpose: The write primitives only an embedded hub has (the server's plugin
//            surface stays read-only): hub_node, hub_now, hub_new_id,
//            hub_ensure_project, hub_write_task, hub_write_journal,
//            hub_write_presence and hub_task_card.
//   input:  the plugin's Lua state, hub directory, node name, the write gate
//   output: Ok when the globals are set
//   sideEffects: the functions write files under dir when the plugin calls them
//                and the gate is open
// register_writes:end
fn register_writes(
    lua: &Lua,
    dir: &Path,
    node: &Arc<RwLock<String>>,
    gate: &Arc<AtomicBool>,
) -> mlua::Result<()> {
    fn open(gate: &AtomicBool) -> mlua::Result<()> {
        if gate.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(mlua::Error::RuntimeError(
            "hub: this action is not declared as writing".into(),
        ))
    }
    fn name(node: &RwLock<String>) -> String {
        node.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
    fn row_of(v: &LuaValue) -> mlua::Result<serde_json::Map<String, Value>> {
        match lua_to_json(v.clone())? {
            Value::Object(o) => Ok(o),
            _ => Err(mlua::Error::RuntimeError("hub: expected a table".into())),
        }
    }
    let io = |e: std::io::Error| mlua::Error::RuntimeError(format!("hub: write: {e}"));
    let globals = lua.globals();

    let n = node.clone();
    globals.set("hub_node", lua.create_function(move |_, ()| Ok(name(&n)))?)?;
    globals.set("hub_now", lua.create_function(|_, ()| Ok(stamp()))?)?;
    let (d, n) = (dir.to_path_buf(), node.clone());
    globals.set(
        "hub_new_id",
        lua.create_function(move |_, ()| Ok(next_id(&d, &name(&n))))?,
    )?;

    let d = dir.to_path_buf();
    let g = gate.clone();
    let project = lua.create_function(move |_, name: String| {
        open(&g)?;
        let slug = crate::hub::role_slug(&name);
        ensure_project(&d, &slug).map_err(io)?;
        Ok(slug)
    })?;
    globals.set("hub_ensure_project", project)?;

    let (d, n) = (dir.to_path_buf(), node.clone());
    let g = gate.clone();
    let task = lua.create_function(move |_, ev: LuaValue| {
        open(&g)?;
        let n = name(&n);
        let mut row = row_of(&ev)?;
        row.insert("node".into(), json!(n));
        let folded = crate::hub_scan::tasks(&d);
        let ts = match row
            .get("id")
            .and_then(Value::as_str)
            .and_then(|id| folded.tasks.get(id))
        {
            Some(task) => stamp_after(&task.last, &n, stamp()),
            None => stamp(),
        };
        row.insert("ts".into(), json!(ts));
        let path = d.join(format!("tasks.{n}.events.jsonl"));
        append_line(&path, &Value::Object(row)).map_err(io)
    })?;
    globals.set("hub_write_task", task)?;

    let (d, n) = (dir.to_path_buf(), node.clone());
    let g = gate.clone();
    let journal = lua.create_function(move |_, entry: LuaValue| {
        open(&g)?;
        let mut row = row_of(&entry)?;
        row.insert("ts".into(), json!(stamp()));
        let path = d.join(format!("journal.{}.jsonl", name(&n)));
        append_line(&path, &Value::Object(row)).map_err(io)
    })?;
    globals.set("hub_write_journal", journal)?;

    let (d, n) = (dir.to_path_buf(), node.clone());
    let g = gate.clone();
    let presence = lua.create_function(move |_, row: LuaValue| {
        open(&g)?;
        let n = name(&n);
        let mut row = row_of(&row)?;
        let agent = row.get("agent").and_then(Value::as_str).unwrap_or(&n);
        let file = format!("{}.json", crate::hub::role_slug(agent));
        let (y, mo, day, h, mi, s) = utc_now();
        row.insert("node".into(), json!(n));
        row.insert(
            "last_seen".into(),
            json!(format!("{y:04}-{mo:02}-{day:02}T{h:02}:{mi:02}:{s:02}Z")),
        );
        crate::hub_write::create_dir_all(&d.join("presence")).map_err(io)?;
        crate::hub_write::write(
            &d.join("presence").join(file),
            Value::Object(row).to_string(),
        )
        .map_err(io)
    })?;
    globals.set("hub_write_presence", presence)?;

    let d = dir.to_path_buf();
    // hub_task_card(id, keys?): `keys` as for hub_task_cards.
    let card = lua.create_function(move |lua, (id, keys): (String, Option<Vec<String>>)| {
        match hub_view::task_card(&d, &id, &keys.unwrap_or_default()) {
            Some(card) => json_to_lua(lua, &card),
            None => Ok(LuaValue::Nil),
        }
    })?;
    globals.set("hub_task_card", card)
}

#[cfg(test)]
mod stamp_tests {
    use super::stamp_after;
    use crate::hub_scan::Stamp;
    use serde_json::Value;

    // The cases where the writing node sorts under its own name: the others
    // are writes by origin, which only hubd makes.
    #[test]
    fn the_stamps_of_the_fixture() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/hub_fold.json")).unwrap();
        for case in fixture["stamps"].as_array().unwrap() {
            if case["node"] != case["log"] {
                continue;
            }
            let part = |i: &str| case["last"][i].as_str().unwrap_or("").into();
            let last = Stamp {
                ts: part("ts"),
                node: part("node"),
                family: part("log"),
            };
            let text = |k: &str| case[k].as_str().unwrap();
            let got = stamp_after(&last, text("node"), text("clock").to_string());
            assert_eq!(got, text("ts"), "{}", text("name"));
        }
    }
}
