// START_AI_HEADER
// MODULE: crates/hub-rooms/src/card.rs
// PURPOSE: The task-card key of a hub room: the meta bag every task-root event
//          (root, self-link edit, later status edit) carries under
//          PROJECT_CONTENT_KEY. One constructor for the server and a chat-client
//          core, so a card written by either side is recognised by the other and
//          a second implementation of the key cannot drift. I/O-free.
// DEPENDENCIES: serde_json
// PUBLIC_API: PROJECT_CONTENT_KEY, TASK_ROOT_KIND, task_root_key
// END_AI_HEADER

use serde_json::{json, Value};

/// Content key of a task card event inside a hub room (the hubd vendor bag).
pub const PROJECT_CONTENT_KEY: &str = "net.hubd.hub";

/// The `kind` of every task card event: the root and its edits alike.
pub const TASK_ROOT_KIND: &str = "task-root";

// task_root_key:start
//   purpose: Build the card key of one task-root event:
//            {kind:"task-root", project, task, version, root}. `root` is the
//            root event id: absent on the root itself (version 0), present on
//            every edit that names it. Fields are written in one fixed order,
//            so the same arguments always serialise to the same bytes.
//   input:  project slug, task id, version, root event id (None on the root)
//   output: the meta bag as a JSON object
//   sideEffects: none
// task_root_key:end
pub fn task_root_key(project: &str, task: &str, version: u64, root: Option<&str>) -> Value {
    let mut key = json!({
        "kind": TASK_ROOT_KIND,
        "project": project,
        "task": task,
        "version": version,
    });
    if let (Some(root), Some(fields)) = (root, key.as_object_mut()) {
        fields.insert("root".to_string(), Value::String(root.to_string()));
    }
    key
}

#[cfg(test)]
mod tests {
    use super::*;

    // test:root_key_has_no_root_field:start
    //   purpose: The root event (version 0) carries no root id yet.
    //   input:  task_root_key("mrgd", "t-1", 0, None)
    //   output: {"kind":"task-root","project":"mrgd","task":"t-1","version":0}
    //   sideEffects: none
    // test:root_key_has_no_root_field:end
    #[test]
    fn root_key_has_no_root_field() {
        assert_eq!(
            task_root_key("mrgd", "t-1", 0, None),
            json!({"kind": "task-root", "project": "mrgd", "task": "t-1", "version": 0})
        );
    }

    // test:edit_key_names_its_root:start
    //   purpose: An edit carries the root id and its own version.
    //   input:  task_root_key("mrgd", "t-1", 2, Some("$ev"))
    //   output: the same bag with "root":"$ev"
    //   sideEffects: none
    // test:edit_key_names_its_root:end
    #[test]
    fn edit_key_names_its_root() {
        assert_eq!(
            task_root_key("mrgd", "t-1", 2, Some("$ev")),
            json!({"kind": "task-root", "project": "mrgd", "task": "t-1", "version": 2, "root": "$ev"})
        );
    }

    // test:key_serialisation_is_stable:start
    //   purpose: The same arguments serialise identically, and the field order
    //            is deterministic (not dependent on call order).
    //   input:  two calls with the same arguments
    //   output: equal serialised strings
    //   sideEffects: none
    // test:key_serialisation_is_stable:end
    #[test]
    fn key_serialisation_is_stable() {
        let a = task_root_key("p", "t", 1, Some("$r"));
        let b = task_root_key("p", "t", 1, Some("$r"));
        assert_eq!(serde_json::to_string(&a).unwrap(), serde_json::to_string(&b).unwrap());
        assert_eq!(PROJECT_CONTENT_KEY, "net.hubd.hub");
        assert_eq!(TASK_ROOT_KIND, "task-root");
    }
}
