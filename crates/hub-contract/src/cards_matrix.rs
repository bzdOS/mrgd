// GENERATED FILE - DO NOT EDIT.
// Source: docs/cards-matrix.schema.json
// Regenerate: python3 scripts/gen-cards-matrix.py
// Check:      python3 scripts/gen-cards-matrix.py --check

// START_AI_HEADER
// MODULE: crates/hub-contract/src/cards_matrix.rs
// PURPOSE: The data format of hubd cards over Matrix, generated from
//          docs/cards-matrix.schema.json: identifiers, event kinds and one
//          typed payload per event kind. The hubd plugin and a client core
//          share these types, so the same bag is read the same way on both
//          sides and a second hand-written reader cannot drift. I/O-free.
// DEPENDENCIES: serde, serde_json (tests only)
// PUBLIC_API: CONTENT_KEY, STATE_EVENT_TYPE, JOURNAL_EVENT_TYPE,
//             MAX_EVENT_BYTES, SCHEMA_FNV1A64, kind, SectionPointer,
//             TaskCard, TaskEdit, ProjectSection, JournalEntry
// END_AI_HEADER

// cards_matrix_constants:start
//   purpose: Identifiers and budgets of the card data format, copied from
//            the schema's x-mrgd-constants.
//   input:  none
//   output: constants
//   sideEffects: none
// cards_matrix_constants:end
pub const CONTENT_KEY: &str = "net.hubd.hub";
pub const STATE_EVENT_TYPE: &str = "net.hubd.card";
pub const JOURNAL_EVENT_TYPE: &str = "net.hubd.journal";
pub const MAX_EVENT_BYTES: usize = 65536;
pub const SCHEMA_FNV1A64: u64 = 0x43641cb55a887aeb;

/// `kind` values of the payloads, one per generated type.
pub mod kind {
    pub const TASK: &str = "task";
    pub const TASK_EDIT: &str = "task-edit";
    pub const SECTION: &str = "section";
    pub const JOURNAL: &str = "journal";
}

// section_pointer:start
//   purpose: Pointer to a section body that does not fit one event: the text is an mxc attachment, the state event keeps the version, the hash and the byte count so a client can verify it before rendering.
//   input:  serde deserialization of the schema object
//   output: the typed payload
//   sideEffects: none
// section_pointer:end
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SectionPointer {
    /// mxc:// URI of the section text attachment.
    pub mxc_uri: String,
    /// sha256 of the attachment bytes, lowercase hex.
    pub sha256: String,
    /// Attachment size in bytes.
    pub bytes: u64,
    /// Media type of the attachment, e.g. text/markdown.
    pub content_type: String,
}

// task_card:start
//   purpose: State event (state_key = task id): the latest version of one task card. Every edit is also a timeline taskEdit carrying the same version, so the room state is the winner and the timeline is the history.
//   input:  serde deserialization of the schema object
//   output: the typed payload
//   sideEffects: none
// task_card:end
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TaskCard {
    /// Always "task".
    pub kind: String,
    pub project: String,
    pub task: String,
    pub version: u64,
    /// One of: "open", "done".
    pub status: String,
    /// Event id of the task root event; absent on the root itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    pub title: String,
    /// One-line text a client without rfw renders.
    pub fallback_text: String,
}

// task_edit:start
//   purpose: Timeline event (kind task-edit): one edit of a task card. The history lives in the timeline; the latest version lives in the room state.
//   input:  serde deserialization of the schema object
//   output: the typed payload
//   sideEffects: none
// task_edit:end
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TaskEdit {
    /// Always "task-edit".
    pub kind: String,
    pub project: String,
    pub task: String,
    pub version: u64,
    pub root: String,
    /// One of: "open", "done".
    pub status: String,
    pub diff: String,
    pub fallback_text: String,
}

// project_section:start
//   purpose: State event (state_key = section heading): the latest version of one section of a project card. Exactly one of body (inline, fits the budget) or pointer (mxc attachment plus version) carries the text.
//   input:  serde deserialization of the schema object
//   output: the typed payload
//   sideEffects: none
// project_section:end
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProjectSection {
    /// Always "section".
    pub kind: String,
    /// Card path relative to the hub root.
    pub path: String,
    pub section: String,
    pub version: u64,
    pub order: u64,
    /// Tombstone: the section was removed from the card.
    pub gone: bool,
    /// Event id this edit was written against; empty when no previous section event was known.
    pub base: String,
    /// sha256 of the full section text.
    pub hash: String,
    pub fallback_text: String,
    /// The whole section text, when it fits one event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer: Option<SectionPointer>,
}

// journal_entry:start
//   purpose: Timeline event (kind journal): one hub journal line with its structured fields in the net.hubd.hub bag and a plain text body fallback.
//   input:  serde deserialization of the schema object
//   output: the typed payload
//   sideEffects: none
// journal_entry:end
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JournalEntry {
    /// Always "journal".
    pub kind: String,
    pub project: String,
    /// Journal kind: note, task, done, decision, blocked, verdict, ...
    pub entry_kind: String,
    /// Source stamp of the journal line, milliseconds since the epoch.
    pub ts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    pub text: String,
    pub fallback_text: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    // test:kind_constants:start
    //   purpose: Every kind constant is the schema's own string.
    //   input:  none
    //   output: assertions
    //   sideEffects: none
    // test:kind_constants:end
    #[test]
    fn kind_constants() {
        assert_eq!(kind::TASK, "task");
        assert_eq!(kind::TASK_EDIT, "task-edit");
        assert_eq!(kind::SECTION, "section");
        assert_eq!(kind::JOURNAL, "journal");
    }

    // test:section_pointer_example_0:start
    //   purpose: The schema example deserializes into the generated type,
    //            serializes back to the same object and fits the event budget.
    //   input:  the example from the schema
    //   output: assertions
    //   sideEffects: none
    // test:section_pointer_example_0:end
    #[test]
    fn section_pointer_example_0() {
        let example = r#"{
    "mxc_uri": "mxc://hub.example/section-0001",
    "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
    "bytes": 98304,
    "content_type": "text/markdown"
}"#;
        let value: serde_json::Value = serde_json::from_str(example).unwrap();
        let typed: SectionPointer = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&typed).unwrap(), value);
        assert!(serde_json::to_vec(&value).unwrap().len() <= MAX_EVENT_BYTES);
    }

    // test:task_card_example_0:start
    //   purpose: The schema example deserializes into the generated type,
    //            serializes back to the same object and fits the event budget.
    //   input:  the example from the schema
    //   output: assertions
    //   sideEffects: none
    // test:task_card_example_0:end
    #[test]
    fn task_card_example_0() {
        let example = r#"{
    "kind": "task",
    "project": "demo",
    "task": "demo-7",
    "version": 3,
    "status": "open",
    "root": "$root",
    "title": "Card format",
    "fallback_text": "demo-7 open: Card format"
}"#;
        let value: serde_json::Value = serde_json::from_str(example).unwrap();
        let typed: TaskCard = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(typed.kind, "task");
        assert!(["open", "done"].contains(&typed.status.as_str()));
        assert_eq!(serde_json::to_value(&typed).unwrap(), value);
        assert!(serde_json::to_vec(&value).unwrap().len() <= MAX_EVENT_BYTES);
    }

    // test:task_edit_example_0:start
    //   purpose: The schema example deserializes into the generated type,
    //            serializes back to the same object and fits the event budget.
    //   input:  the example from the schema
    //   output: assertions
    //   sideEffects: none
    // test:task_edit_example_0:end
    #[test]
    fn task_edit_example_0() {
        let example = r#"{
    "kind": "task-edit",
    "project": "demo",
    "task": "demo-7",
    "version": 3,
    "root": "$root",
    "status": "done",
    "diff": "status: open -> done",
    "fallback_text": "demo-7 v3 done"
}"#;
        let value: serde_json::Value = serde_json::from_str(example).unwrap();
        let typed: TaskEdit = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(typed.kind, "task-edit");
        assert!(["open", "done"].contains(&typed.status.as_str()));
        assert_eq!(serde_json::to_value(&typed).unwrap(), value);
        assert!(serde_json::to_vec(&value).unwrap().len() <= MAX_EVENT_BYTES);
    }

    // test:project_section_example_0:start
    //   purpose: The schema example deserializes into the generated type,
    //            serializes back to the same object and fits the event budget.
    //   input:  the example from the schema
    //   output: assertions
    //   sideEffects: none
    // test:project_section_example_0:end
    #[test]
    fn project_section_example_0() {
        let example = r###"{
    "kind": "section",
    "path": "projects/demo.md",
    "section": "## Digest",
    "version": 4,
    "order": 1,
    "gone": false,
    "base": "$prev",
    "hash": "1111111111111111111111111111111111111111111111111111111111111111",
    "fallback_text": "Digest: demo is green",
    "body": "demo is green"
}"###;
        let value: serde_json::Value = serde_json::from_str(example).unwrap();
        let typed: ProjectSection = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(typed.kind, "section");
        assert_eq!(serde_json::to_value(&typed).unwrap(), value);
        assert!(serde_json::to_vec(&value).unwrap().len() <= MAX_EVENT_BYTES);
    }

    // test:project_section_example_1:start
    //   purpose: The schema example deserializes into the generated type,
    //            serializes back to the same object and fits the event budget.
    //   input:  the example from the schema
    //   output: assertions
    //   sideEffects: none
    // test:project_section_example_1:end
    #[test]
    fn project_section_example_1() {
        let example = r###"{
    "kind": "section",
    "path": "projects/demo.md",
    "section": "## Facts",
    "version": 5,
    "order": 2,
    "gone": false,
    "base": "$prev",
    "hash": "2222222222222222222222222222222222222222222222222222222222222222",
    "fallback_text": "Facts: long section attached",
    "pointer": {
        "mxc_uri": "mxc://hub.example/section-0002",
        "sha256": "2222222222222222222222222222222222222222222222222222222222222222",
        "bytes": 70000,
        "content_type": "text/markdown"
    }
}"###;
        let value: serde_json::Value = serde_json::from_str(example).unwrap();
        let typed: ProjectSection = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(typed.kind, "section");
        assert_eq!(serde_json::to_value(&typed).unwrap(), value);
        assert!(serde_json::to_vec(&value).unwrap().len() <= MAX_EVENT_BYTES);
    }

    // test:journal_entry_example_0:start
    //   purpose: The schema example deserializes into the generated type,
    //            serializes back to the same object and fits the event budget.
    //   input:  the example from the schema
    //   output: assertions
    //   sideEffects: none
    // test:journal_entry_example_0:end
    #[test]
    fn journal_entry_example_0() {
        let example = r#"{
    "kind": "journal",
    "project": "demo",
    "entry_kind": "note",
    "ts": 1766000000000,
    "task": "demo-7",
    "agent": "dev",
    "text": "schema checked",
    "fallback_text": "demo-7 note: schema checked"
}"#;
        let value: serde_json::Value = serde_json::from_str(example).unwrap();
        let typed: JournalEntry = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(typed.kind, "journal");
        assert_eq!(serde_json::to_value(&typed).unwrap(), value);
        assert!(serde_json::to_vec(&value).unwrap().len() <= MAX_EVENT_BYTES);
    }

}
