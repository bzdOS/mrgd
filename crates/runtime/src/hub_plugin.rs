// START_AI_HEADER
// MODULE: crates/runtime/src/hub_plugin.rs
// PURPOSE: Which hub plugin runs inside an application: the one the application
//          hands over ("built-in" below), or a newer one the hub itself carries
//          in plugins/hub/ and replication brings. A package from the hub is foreign code: the sandbox, size
//          limits, no links, rights not wider than the built-in's, writes only
//          inside an action the built-in declares as writing, and a deadline on
//          a thread of its own. A package that overran is remembered on this device and
//          not run again. Anything wrong with it leaves a working plugin in place.
// INTENT: The view and the actions of the hub change without a new build.
// DEPENDENCIES: crate::scripting, crate::manifest, crate::sandbox, crate::hub,
//               crate::hub_write, libc (unix)
// PUBLIC_API (crate): Plugin, Info, Natives
// END_AI_HEADER

use crate::manifest::{parse_manifest, EntryPoint, Manifest};
use crate::cpu_time;
use crate::sandbox::SANDBOX_TIME_LIMIT;
use crate::scripting::Scripting;
use mlua::Lua;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use mrgd_core::sync::{Mutex, RwLock};
use std::sync::{mpsc, Arc, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

const MANIFEST_LIMIT: u64 = 64 * 1024;
const MODULE_LIMIT: u64 = 512 * 1024;
const VOCAB_LIMIT: u64 = 64 * 1024;
/// How long past the sandbox's own limit a call is waited for: enough for the
/// interrupt to arrive; what cannot be interrupted is left behind.
const GRACE: Duration = Duration::from_secs(1);
/// How often a waiting caller looks at what its thread has used.
const LOOK: Duration = Duration::from_millis(100);
/// A call that neither ends nor uses its processor time is given up after this.
const STALLED: Duration = Duration::from_secs(120);
/// The room whose view a new package must produce before it is taken.
const WHOLE_HUB: &str = "!hubd-hub:hubd";
/// Hashes of the packages that overran here, one per line. Beside link.json:
/// inside .git, so it is this device's own and is never replicated.
const OVERRAN_FILE: &str = ".git/mrgd-remote/plugin-overran";

/// The write primitives of the host, bound to a fresh state before the plugin's
/// code runs; they refuse while the gate is shut.
pub(crate) type Natives = Arc<dyn Fn(&Lua, Arc<AtomicBool>) -> mlua::Result<()> + Send + Sync>;

struct Package {
    manifest: String,
    module: String,
    vocab: String,
}

impl Package {
    fn hash(&self) -> String {
        let all = format!(
            "{}:{}{}:{}{}",
            self.manifest.len(),
            self.manifest,
            self.module.len(),
            self.module,
            self.vocab
        );
        crate::hub::sha256_hex(all.as_bytes())
    }
}

struct Loaded {
    scripting: Scripting,
    version: String,
    widget_set_version: String,
    from_hub: bool,
    hash: String,
    /// Open only while an action that may write runs.
    gate: Arc<AtomicBool>,
    /// The actions a package from the hub may write in: those the built-in
    /// declares with `"writes": true`. The built-in writes in any action.
    writes: HashSet<String>,
    /// One entry into the state at a time, so a view never sees the open gate.
    running: Mutex<()>,
    /// It overran; its state may still be held by the thread left behind.
    dead: AtomicBool,
}

enum Stopped {
    Overran,
    Failed(String),
}

/// What runs and why it is not the hub's package, when the hub has one.
pub(crate) struct Info {
    version: String,
    from_hub: bool,
    reason: Option<String>,
}

impl Info {
    pub(crate) fn json(&self) -> Value {
        let mut answer = json!({
            "version": self.version,
            "from": if self.from_hub { "hub" } else { "app" },
        });
        if let Some(reason) = &self.reason {
            answer["reason"] = json!(reason);
        }
        answer
    }
}

struct State {
    current: Arc<Loaded>,
    reason: Option<String>,
    /// Packages that overran: not run again until the hub holds other bytes.
    condemned: HashSet<String>,
}

pub(crate) struct Plugin {
    dir: PathBuf,
    natives: Natives,
    built_in: Manifest,
    embedded: Arc<Loaded>,
    /// The writing actions of the built-in, read from its view when a package
    /// from the hub first needs them.
    declared: OnceLock<HashSet<String>>,
    state: RwLock<State>,
    reloading: Mutex<()>,
    /// Processor microseconds the hub's packages have used on their threads.
    spent: AtomicU64,
}

fn held<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(|e| e.into_inner())
}

// version_of:start
//   purpose: A package version as it is ordered: one to three whole numbers
//            joined by dots, a missing one is 0 ("1" = "1.0.0").
//   input:  the manifest's version
//   output: the three numbers, or why it is not a version
//   sideEffects: none
// version_of:end
fn version_of(text: &str) -> Result<[u64; 3], String> {
    let bad = || format!("version {text:?} is not MAJOR[.MINOR[.PATCH]]");
    let mut out = [0u64; 3];
    for (i, part) in text.split('.').enumerate() {
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(bad());
        }
        *out.get_mut(i).ok_or_else(bad)? = part.parse().map_err(|_| bad())?;
    }
    Ok(out)
}

// read_package:start
//   purpose: The package the hub carries: three files with fixed names, regular
//            files in real directories, each within its limit.
//   input:  hub directory
//   output: None when the hub carries none; why it cannot be read otherwise
//   sideEffects: reads plugins/hub/
// read_package:end
fn read_package(hub: &Path) -> Result<Option<Package>, String> {
    let mut dir = hub.to_path_buf();
    for name in ["plugins", "hub"] {
        dir.push(name);
        match std::fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(format!("{name} is not a directory")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("{name}: {e}")),
        }
    }
    let file = |name: &str, limit: u64| -> Result<String, String> {
        let path = dir.join(name);
        let fail = |e: std::io::Error| format!("{name}: {e}");
        if !std::fs::symlink_metadata(&path).map_err(fail)?.is_file() {
            return Err(format!("{name} is not a regular file"));
        }
        let mut text = String::new();
        crate::hub_write::open(&path)
            .map_err(fail)?
            .take(limit + 1)
            .read_to_string(&mut text)
            .map_err(fail)?;
        if text.len() as u64 > limit {
            return Err(format!("{name} is larger than {limit} bytes"));
        }
        Ok(text)
    };
    Ok(Some(Package {
        manifest: file("manifest.toml", MANIFEST_LIMIT)?,
        module: file("hub.lua", MODULE_LIMIT)?,
        vocab: file("widgets.md", VOCAB_LIMIT)?,
    }))
}

enum Refused {
    /// The built-in is as new or newer: it takes over.
    NotNewer(String),
    /// The hub's package cannot be used: what runs stays.
    Unfit(String),
}

// judge:start
//   purpose: Whether this build may run a package: the hub plugin, strictly
//            newer than the built-in, a widget set the build has, no room or
//            right the built-in does not ask for.
//   input:  the package's manifest, the built-in manifest
//   output: the parsed manifest, or why it is refused
//   sideEffects: none
// judge:end
fn judge(text: &str, built_in: &Manifest) -> Result<Manifest, Refused> {
    let unfit = Refused::Unfit;
    let manifest = parse_manifest(text).map_err(|e| unfit(e.to_string()))?;
    if manifest.name != built_in.name {
        return Err(unfit(format!("it is the package {:?}", manifest.name)));
    }
    let version = version_of(&manifest.version).map_err(unfit)?;
    if version <= version_of(&built_in.version).map_err(unfit)? {
        return Err(Refused::NotNewer(format!(
            "version {} is not newer than the built-in {}",
            manifest.version, built_in.version
        )));
    }
    let (wanted, have) = (&manifest.min_widget_set, &built_in.min_widget_set);
    if wanted.name != have.name
        || version_of(&wanted.version).map_err(unfit)? > version_of(&have.version).map_err(unfit)?
    {
        return Err(unfit(format!(
            "it needs {} {}, this build has {} {}",
            wanted.name, wanted.version, have.name, have.version
        )));
    }
    for grant in &manifest.rooms {
        let allowed = built_in.rooms.iter().find(|r| r.room == grant.room);
        if !allowed.is_some_and(|a| grant.rights.iter().all(|r| a.rights.contains(r))) {
            return Err(unfit(format!(
                "it asks for rights in {:?} the built-in does not have",
                grant.room
            )));
        }
    }
    if !matches!(&manifest.entry, EntryPoint::LuaModule { module } if module == "hub") {
        return Err(unfit("its entry is not the Lua module \"hub\"".into()));
    }
    Ok(manifest)
}

fn view_of(loaded: &Loaded, room: &str) -> Result<String, String> {
    let (bytes, _) = loaded
        .scripting
        .hub_view_package(room, &loaded.widget_set_version, "HubFallback")
        .ok_or("the plugin has no view")??;
    String::from_utf8(bytes).map_err(|e| e.to_string())
}

// CONTRACT: The ids the view declares with "writes": true.
fn writing_actions(view: &str) -> HashSet<String> {
    let view: Value = serde_json::from_str(view).unwrap_or(Value::Null);
    view["actions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|a| a["writes"] == json!(true))
        .filter_map(|a| a["id"].as_str().map(str::to_string))
        .collect()
}

// load:start
//   purpose: A fresh state with the package in it; one from the hub is proven
//            by drawing the view of the whole hub.
//   input:  manifest, its text with module and vocabulary, hub directory, host
//           primitives, its hash, and for a package from the hub the actions it
//           may write in (None for the built-in)
//   output: the loaded plugin, or why its code failed
//   sideEffects: runs the package's code with the write gate shut
// load:end
fn load(
    manifest: &Manifest,
    text: (&str, &str, &str),
    hub: &Path,
    natives: &Natives,
    may_write: Option<HashSet<String>>,
    hash: String,
) -> Result<Loaded, String> {
    let from_hub = may_write.is_some();
    let (manifest_text, module, vocab) = text;
    let scripting = Scripting::default();
    let gate = Arc::new(AtomicBool::new(false));
    scripting
        .load_embedded(manifest_text, module, vocab.into(), hub, |lua| {
            natives(lua, Arc::clone(&gate))?;
            if from_hub {
                // Nothing drains the outbox of a foreign package.
                lua.globals().raw_set("hub_send", mlua::Value::Nil)?;
                // Loops in C over any range, past the hook and the memory limit.
                lua.globals()
                    .get::<mlua::Table>("table")?
                    .raw_set("move", mlua::Value::Nil)?;
            }
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    let mut loaded = Loaded {
        scripting,
        version: manifest.version.clone(),
        widget_set_version: manifest.min_widget_set.version.clone(),
        from_hub,
        hash,
        gate,
        writes: HashSet::new(),
        running: Mutex::new(()),
        dead: AtomicBool::new(false),
    };
    if let Some(may_write) = may_write {
        view_of(&loaded, WHOLE_HUB)?;
        loaded.writes = may_write;
    }
    Ok(loaded)
}

// demote:start
//   purpose: A loop inside a C function cannot be stopped: leave its thread
//            only the processor time nothing else wants.
//   input:  the handle of a thread still held
//   output: none
//   sideEffects: lowers that thread's scheduling class (Linux, Android) or
//                priority (Apple); elsewhere nothing
// demote:end
fn demote(thread: &std::thread::JoinHandle<()>) {
    #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
    {
        use std::os::unix::thread::JoinHandleExt;
        // SAFETY: an all-zero sched_param is valid, and the handle is held, so
        // the thread id is not reused.
        unsafe {
            #[allow(unused_mut)]
            let mut param: libc::sched_param = std::mem::zeroed();
            #[cfg(not(target_vendor = "apple"))]
            let policy = libc::SCHED_IDLE;
            #[cfg(target_vendor = "apple")]
            let policy = {
                param.sched_priority = libc::sched_get_priority_min(libc::SCHED_OTHER);
                libc::SCHED_OTHER
            };
            libc::pthread_setschedparam(thread.as_pthread_t() as _, policy, &param);
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    let _ = thread;
}

// CONTRACT: The packages that overran on this device, by hash.
fn overran_before(hub: &Path) -> HashSet<String> {
    crate::hub_write::read_to_string(hub.join(OVERRAN_FILE))
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

// CONTRACT: Keep the hashes across restarts; a hub without .git has no place
// of its own for them and keeps them while the process lives.
fn remember_overran(hub: &Path, hashes: &HashSet<String>) {
    let file = hub.join(OVERRAN_FILE);
    if !hub.join(".git").is_dir() {
        return;
    }
    if let Some(dir) = file.parent() {
        let text: String = hashes.iter().map(|h| format!("{h}\n")).collect();
        let _ = crate::hub_write::create_dir_all(dir)
            .and_then(|()| crate::hub_write::write(&file, text));
    }
}

// within:start
//   purpose: Run foreign code on a thread of its own and stop waiting for it
//            when it has used the sandbox's processor time: a loop inside a C
//            function has no hook. A busy device only makes the wait longer.
//   input:  the work
//   output: what it returned, or how it stopped
//   sideEffects: a thread; one that overran is left behind at idle priority;
//                adds the processor time waited for to `spent`
// within:end
fn within<T: Send + 'static>(
    spent: &AtomicU64,
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, Stopped> {
    let (tx, rx) = mpsc::channel();
    let count = |used: Duration| {
        spent.fetch_add(used.as_micros() as u64, Ordering::Relaxed);
    };
    let started = Instant::now();
    let thread = std::thread::Builder::new()
        .name("hub-plugin".into())
        .spawn(move || {
            let from = cpu_time::current();
            let done = work();
            let _ = tx.send((done, cpu_time::current().saturating_sub(from)));
        })
        .map_err(|e| Stopped::Failed(e.to_string()))?;
    loop {
        let answer = rx.recv_timeout(LOOK);
        if let Ok((_, used)) = &answer {
            count(*used);
        }
        return match answer {
            Ok((Ok(value), _)) => Ok(value),
            Ok((Err(_), used)) if used >= SANDBOX_TIME_LIMIT => Err(Stopped::Overran),
            Ok((Err(e), _)) => Err(Stopped::Failed(e)),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let used = cpu_time::of(&thread).unwrap_or_else(|| started.elapsed());
                if used < SANDBOX_TIME_LIMIT + GRACE && started.elapsed() < STALLED {
                    continue;
                }
                count(used);
                demote(&thread);
                Err(Stopped::Overran)
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                Err(Stopped::Failed("the plugin call panicked".into()))
            }
        };
    }
}

// enter:start
//   purpose: One entry into a loaded plugin, with the write gate as the entry
//            needs it: the built-in runs here, a package from the hub under
//            the deadline.
//   input:  the plugin, whether it may write, the work
//   output: the work's result, or how it stopped
//   sideEffects: what the work does; the gate is shut again afterwards
// enter:end
fn enter<T: Send + 'static>(
    spent: &AtomicU64,
    loaded: &Arc<Loaded>,
    writes: bool,
    work: impl FnOnce(&Loaded) -> Result<T, String> + Send + 'static,
) -> Result<T, Stopped> {
    let _one = held(&loaded.running);
    if loaded.dead.load(Ordering::Acquire) {
        return Err(Stopped::Overran);
    }
    loaded.gate.store(writes, Ordering::Release);
    let done = if loaded.from_hub {
        let theirs = Arc::clone(loaded);
        within(spent, move || work(&theirs))
    } else {
        work(loaded).map_err(Stopped::Failed)
    };
    loaded.gate.store(false, Ordering::Release);
    done
}

impl Plugin {
    // Plugin::new:start
    //   purpose: Load the built-in plugin; `reload` then looks at the hub's.
    //   input:  built-in manifest, module and vocabulary, hub dir, primitives
    //   output: Plugin, or why the built-in does not load
    //   sideEffects: runs the built-in's code
    // Plugin::new:end
    pub(crate) fn new(
        manifest: &str,
        module: &str,
        vocab: &str,
        dir: &Path,
        natives: Natives,
    ) -> Result<Plugin, String> {
        let built_in = parse_manifest(manifest).map_err(|e| e.to_string())?;
        let text = (manifest, module, vocab);
        let embedded = Arc::new(load(&built_in, text, dir, &natives, None, String::new())?);
        Ok(Plugin {
            dir: dir.to_path_buf(),
            natives,
            built_in,
            state: RwLock::new(State {
                current: Arc::clone(&embedded),
                reason: None,
                condemned: overran_before(dir),
            }),
            embedded,
            declared: OnceLock::new(),
            reloading: Mutex::new(()),
            spent: AtomicU64::new(0),
        })
    }

    fn current(&self) -> Arc<Loaded> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        Arc::clone(&state.current)
    }

    fn set(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.state.write().unwrap_or_else(|e| e.into_inner()));
    }

    // CONTRACT: Processor time the hub's packages have used so far.
    pub(crate) fn package_time(&self) -> Duration {
        Duration::from_micros(self.spent.load(Ordering::Relaxed))
    }

    pub(crate) fn info(&self) -> Info {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        Info {
            version: state.current.version.clone(),
            from_hub: state.current.from_hub,
            reason: state.reason.clone(),
        }
    }

    // Plugin::reload:start
    //   purpose: Take what the hub carries now: the old state serves until the
    //            new one has loaded and drawn its view.
    //   input:  the lock of the hub's writers, held while the files are read
    //   output: none; `info` says what runs and why
    //   sideEffects: may swap the running plugin
    // Plugin::reload:end
    pub(crate) fn reload(&self, files: &Mutex<()>) {
        let _one = held(&self.reloading);
        let found = {
            let _still = held(files);
            read_package(&self.dir)
        };
        let package = match found {
            Ok(Some(package)) => package,
            Ok(None) => {
                return self.set(|s| {
                    s.current = Arc::clone(&self.embedded);
                    s.reason = None;
                })
            }
            Err(why) => return self.refuse(why),
        };
        let hash = package.hash();
        let current = self.current();
        if current.from_hub && current.hash == hash {
            return self.set(|s| s.reason = None);
        }
        let manifest = match judge(&package.manifest, &self.built_in) {
            Ok(manifest) => manifest,
            Err(Refused::Unfit(why)) => return self.refuse(why),
            Err(Refused::NotNewer(why)) => {
                return self.set(|s| {
                    s.current = Arc::clone(&self.embedded);
                    s.reason = Some(format!("the hub's package: {why}"));
                })
            }
        };
        let version = manifest.version.clone();
        let condemned = {
            let state = self.state.read().unwrap_or_else(|e| e.into_inner());
            state.condemned.contains(&hash)
        };
        if condemned {
            return self.refuse(format!("version {version} ran past the time limit"));
        }
        let may_write = match self.writing_of_built_in() {
            Ok(actions) => actions,
            Err(why) => return self.refuse(format!("version {version}: {why}")),
        };
        let (dir, natives, theirs) = (self.dir.clone(), self.natives.clone(), hash.clone());
        let loaded = within(&self.spent, move || {
            let text = (&*package.manifest, &*package.module, &*package.vocab);
            load(&manifest, text, &dir, &natives, Some(may_write), theirs)
        });
        match loaded {
            Ok(loaded) => self.set(|s| {
                s.current = Arc::new(loaded);
                s.reason = None;
            }),
            Err(Stopped::Failed(why)) => self.refuse(format!("version {version}: {why}")),
            Err(Stopped::Overran) => self.set(|s| {
                s.condemned.insert(hash);
                remember_overran(&self.dir, &s.condemned);
                s.reason = Some(format!(
                    "the hub's package: version {version} ran past the time limit"
                ));
            }),
        }
    }

    // CONTRACT: The actions the built-in declares as writing, or why its view
    // cannot be read; a package from the hub does not extend them.
    fn writing_of_built_in(&self) -> Result<HashSet<String>, String> {
        if let Some(actions) = self.declared.get() {
            return Ok(actions.clone());
        }
        let view = enter(&self.spent, &self.embedded, false, |l| view_of(l, WHOLE_HUB));
        match view {
            Ok(view) => Ok(self.declared.get_or_init(|| writing_actions(&view)).clone()),
            Err(Stopped::Failed(why)) => Err(format!("the built-in view: {why}")),
            Err(Stopped::Overran) => Err("the built-in view overran".into()),
        }
    }

    fn refuse(&self, why: String) {
        self.set(|s| s.reason = Some(format!("the hub's package: {why}")));
    }

    // CONTRACT: A package that overran gives way to the built-in for good.
    fn condemn(&self, loaded: &Arc<Loaded>) {
        loaded.dead.store(true, Ordering::Release);
        loaded.gate.store(false, Ordering::Release);
        self.set(|s| {
            s.condemned.insert(loaded.hash.clone());
            remember_overran(&self.dir, &s.condemned);
            if Arc::ptr_eq(&s.current, loaded) {
                s.current = Arc::clone(&self.embedded);
                s.reason = Some(format!(
                    "the hub's package: version {} ran past the time limit",
                    loaded.version
                ));
            }
        });
    }

    // Plugin::view:start
    //   purpose: The view of one room; a package from the hub that fails or
    //            overruns is answered for by the built-in.
    //   input:  room id
    //   output: the view package, JSON
    //   sideEffects: may condemn the hub's package
    // Plugin::view:end
    pub(crate) fn view(&self, room_id: &str) -> Result<String, String> {
        let loaded = self.current();
        let room = room_id.to_string();
        match enter(&self.spent, &loaded, false, move |l| view_of(l, &room)) {
            Ok(view) => return Ok(view),
            Err(Stopped::Failed(why)) if !loaded.from_hub => return Err(why),
            Err(Stopped::Failed(why)) => self.refuse(why),
            Err(Stopped::Overran) => self.condemn(&loaded),
        }
        let room = room_id.to_string();
        match enter(&self.spent, &self.embedded, false, move |l| view_of(l, &room)) {
            Ok(view) => Ok(view),
            Err(Stopped::Failed(why)) => Err(why),
            Err(Stopped::Overran) => Err("the built-in view overran".into()),
        }
    }

    // Plugin::call:start
    //   purpose: One action of the running plugin; a package from the hub writes
    //            only in an action the built-in declares as writing. An action that
    //            overran is not repeated elsewhere: it may have written already.
    //   input:  action id, arguments
    //   output: the answer, or why the action failed
    //   sideEffects: the action's writes; may condemn the hub's package
    // Plugin::call:end
    pub(crate) fn call(&self, tool: &str, args: Value) -> Result<Value, String> {
        let loaded = self.current();
        let writes = !loaded.from_hub || loaded.writes.contains(tool);
        let name = tool.to_string();
        let done = enter(&self.spent, &loaded, writes, move |l| {
            l.scripting.call_json("hub_call", &name, &args)
        });
        match done {
            Ok(value) => Ok(value),
            Err(Stopped::Failed(why)) => Err(why),
            Err(Stopped::Overran) => {
                self.condemn(&loaded);
                Err(format!("hub: {tool}: the plugin ran past the time limit"))
            }
        }
    }
}

#[cfg(test)]
mod hub_plugin_tests {
    use super::version_of;

    #[cfg(target_os = "linux")]
    #[test]
    fn a_thread_left_behind_gets_only_idle_time() {
        use std::os::unix::thread::JoinHandleExt;
        let (stop, wait) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            let _ = wait.recv();
        });
        super::demote(&thread);
        let (mut policy, mut param) = (-1, unsafe { std::mem::zeroed() });
        let id = thread.as_pthread_t() as _;
        assert_eq!(
            unsafe { libc::pthread_getschedparam(id, &mut policy, &mut param) },
            0
        );
        assert_eq!(policy, libc::SCHED_IDLE);
        drop(stop);
        thread.join().expect("thread");
    }

    // A device busy with other work looks like this to the caller: the time
    // passes and the plugin's thread gets little of it.
    #[test]
    fn waiting_without_processor_time_is_not_overrunning() {
        let done = super::within(&Default::default(), || {
            std::thread::sleep(super::SANDBOX_TIME_LIMIT + 2 * super::GRACE);
            Ok::<_, String>(7)
        });
        assert!(matches!(done, Ok(7)));
    }

    #[test]
    fn versions_are_ordered_by_numbers() {
        let v = |t| version_of(t).unwrap();
        assert_eq!(v("1"), v("1.0.0"));
        assert!(v("1.10") > v("1.9.9") && v("2") > v("1.10"));
        for bad in ["", "1.", "1.2.3.4", "v2", "-1", "1.x"] {
            assert!(version_of(bad).is_err(), "{bad}");
        }
    }
}
