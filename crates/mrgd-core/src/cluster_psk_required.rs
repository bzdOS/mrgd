// START_AI_HEADER
// MODULE: src/cluster_psk_required.rs
// PURPOSE: Decision whether a node may start given cluster mode and the key-announcement PSK.
//          Cluster mode without a PSK is refused; single-node mode is unaffected. The PSK may
//          be pointed at by MATRIX_HS_KEYS_PSK_FILE, which is gated first (regular file, not a
//          symlink, owned by the service user, 0600, non-empty) and named in the refusal when
//          unusable. Never echoes the PSK value.
// DEPENDENCIES: std, substrate::crdt, substrate::encrypted_crdt, libc (effective uid)
// PUBLIC_API: keys_psk_or_refuse, keys_sink_for, psk_file_refusal, psk_file_check, psk_file_note,
//             PskFileFacts
// END_AI_HEADER

// keys_psk_or_refuse:start
//   purpose: Returns the trimmed PSK to use, `Ok(None)` for single-node mode without one, or an
//            error text naming the variable (never its value) when cluster mode has no usable
//            PSK. A note about MATRIX_HS_KEYS_PSK_FILE, when the caller has one, is appended to
//            the refusal so "PSK_FILE is set" never ends as a bare "PSK is not set".
//   input:  cluster; psk (MATRIX_HS_KEYS_PSK); psk_file_note (from psk_file_note/psk_file_check)
//   output: Result<Option<String>, String>
//   sideEffects: none
//   usedBy: main
// keys_psk_or_refuse:end
pub fn keys_psk_or_refuse(
    cluster: bool,
    psk: Option<&str>,
    psk_file_note: Option<&str>,
) -> Result<Option<String>, String> {
    let psk = psk.map(str::trim).filter(|p| !p.is_empty());
    match (cluster, psk) {
        (_, Some(p)) => Ok(Some(p.to_string())),
        (false, None) => Ok(None),
        (true, None) => {
            let mut msg = String::from(
                "refusing to start in cluster mode: MATRIX_HS_KEYS_PSK is not set \
                 or empty, key announcements would travel unencrypted; set it to a shared secret",
            );
            if let Some(note) = psk_file_note {
                msg.push_str("; ");
                msg.push_str(note);
            }
            Err(msg)
        }
    }
}

/// Sink for key announcements: encrypting when a PSK is given, the base sink otherwise.
pub fn keys_sink_for(
    base: std::sync::Arc<dyn crate::substrate::crdt::CrdtSink>,
    psk: Option<&str>,
) -> std::sync::Arc<dyn crate::substrate::crdt::CrdtSink + Send + Sync> {
    match psk {
        Some(p) => std::sync::Arc::new(crate::substrate::encrypted_crdt::EncryptedCrdtSink::new(
            base,
            crate::substrate::encrypted_crdt::derive_scope_key(p),
        )),
        None => base,
    }
}

/// Metadata facts of a PSK file, as one stat reports them; the content is not part of this.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PskFileFacts {
    pub is_symlink: bool,
    pub is_regular: bool,
    pub owner_uid: u32,
    pub mode: u32,
    pub len: u64,
}

// psk_file_refusal:start
//   purpose: Gate on MATRIX_HS_KEYS_PSK_FILE before it is used: a missing path, a symlink, a
//            non-regular file, an owner other than the service user, a mode other than 0600 or
//            an empty file is refused with a reason that names the variable, never the key.
//   input:  facts (None = the path does not exist); service_uid (the account the node runs as)
//   output: Some(reason) on refusal, None when the metadata may pass
//   sideEffects: none
//   usedBy: psk_file_check
// psk_file_refusal:end
pub fn psk_file_refusal(facts: Option<PskFileFacts>, service_uid: u32) -> Option<String> {
    let Some(f) = facts else {
        return Some("MATRIX_HS_KEYS_PSK_FILE is set but the file does not exist".to_string());
    };
    if f.is_symlink {
        return Some("MATRIX_HS_KEYS_PSK_FILE is a symlink".to_string());
    }
    if !f.is_regular {
        return Some("MATRIX_HS_KEYS_PSK_FILE is not a regular file".to_string());
    }
    if f.owner_uid != service_uid {
        return Some("MATRIX_HS_KEYS_PSK_FILE is not owned by the service user".to_string());
    }
    if f.mode & 0o777 != 0o600 {
        return Some("MATRIX_HS_KEYS_PSK_FILE mode is not 0600".to_string());
    }
    if f.len == 0 {
        return Some("MATRIX_HS_KEYS_PSK_FILE is empty".to_string());
    }
    None
}

// psk_file_check:start
//   purpose: Apply psk_file_refusal to the real file behind MATRIX_HS_KEYS_PSK_FILE and make
//            sure it opens and holds something that is not only whitespace. Reads the file to
//            answer that, keeps none of it and never prints it. Owner and mode are Unix checks:
//            where they cannot be made, the file is refused, never passed unchecked.
//   input:  path (the value of MATRIX_HS_KEYS_PSK_FILE)
//   output: Ok(()) when the file may be loaded by the unit, Err(reason) naming the variable
//   sideEffects: stats, opens and reads the file; reads the effective uid
//   usedBy: psk_file_note, main
// psk_file_check:end
#[cfg(unix)]
pub fn psk_file_check(path: &str) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    let service_uid = unsafe { libc::geteuid() };
    let md = match std::fs::symlink_metadata(path) {
        Ok(md) => md,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(psk_file_refusal(None, service_uid).expect("a missing file is refused"));
        }
        Err(e) => return Err(format!("MATRIX_HS_KEYS_PSK_FILE cannot be read: {e}")),
    };
    let facts = PskFileFacts {
        is_symlink: md.file_type().is_symlink(),
        is_regular: md.file_type().is_file(),
        owner_uid: md.uid(),
        mode: md.mode(),
        len: md.len(),
    };
    if let Some(why) = psk_file_refusal(Some(facts), service_uid) {
        return Err(why);
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("MATRIX_HS_KEYS_PSK_FILE cannot be read: {e}"))?;
    if text.trim().is_empty() {
        return Err("MATRIX_HS_KEYS_PSK_FILE is empty or blank".to_string());
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn psk_file_check(_path: &str) -> Result<(), String> {
    Err(
        "MATRIX_HS_KEYS_PSK_FILE cannot be used on this platform: its owner and mode cannot be \
         checked here; pass the key in MATRIX_HS_KEYS_PSK"
            .to_string(),
    )
}

// psk_file_note:start
//   purpose: One line about a set MATRIX_HS_KEYS_PSK_FILE for the cluster refusal: why the file
//            is unusable, or that it is fine but was not loaded into MATRIX_HS_KEYS_PSK (the
//            binary reads the inline variable only; the rc.d start wrapper loads the file).
//   input:  path (the value of MATRIX_HS_KEYS_PSK_FILE)
//   output: the note text, never the key
//   sideEffects: psk_file_check (stats and reads the file)
//   usedBy: main
// psk_file_note:end
pub fn psk_file_note(path: &str) -> String {
    match psk_file_check(path) {
        Ok(()) => "MATRIX_HS_KEYS_PSK_FILE is set and readable, but MATRIX_HS_KEYS_PSK is empty: \
                   the unit must load the file into the environment (the rc.d start wrapper \
                   does this)"
            .to_string(),
        Err(why) => format!("{why}; fix the file or unset MATRIX_HS_KEYS_PSK_FILE"),
    }
}

// The tests build files with Unix modes and symlinks.
#[cfg(all(test, unix))]
mod tests {
    use super::keys_sink_for;
    use crate::substrate::crdt::{CrdtSink, MemCrdtSink};
    use std::sync::Arc;

    #[test]
    fn sink_with_psk_encrypts_and_without_passes_through() {
        let plain = b"announcement-plaintext".to_vec();
        let (a, b) = MemCrdtSink::pair();
        let (a, b): (Arc<dyn CrdtSink>, Arc<dyn CrdtSink>) = (Arc::new(a), Arc::new(b));
        let enc = keys_sink_for(a.clone(), Some("unit-test-psk"));
        enc.publish("k", plain.clone()).unwrap();
        let wire = b.drain("k").unwrap();
        assert_eq!(wire.len(), 1);
        assert_ne!(wire[0], plain);
        assert!(wire[0].len() > plain.len());
        let (c, d) = MemCrdtSink::pair();
        let (c, d): (Arc<dyn CrdtSink>, Arc<dyn CrdtSink>) = (Arc::new(c), Arc::new(d));
        keys_sink_for(c, None).publish("k", plain.clone()).unwrap();
        assert_eq!(d.drain("k").unwrap(), vec![plain]);
    }

    use super::{keys_psk_or_refuse, psk_file_check, psk_file_note, psk_file_refusal, PskFileFacts};

    #[test]
    fn cluster_without_psk_is_refused_naming_variable_only() {
        for v in [None, Some(""), Some("   ")] {
            let e = keys_psk_or_refuse(true, v, None).unwrap_err();
            assert!(e.contains("MATRIX_HS_KEYS_PSK"));
            if let Some(s) = v {
                assert!(s.is_empty() || !e.contains(s));
            }
        }
    }

    #[test]
    fn cluster_with_psk_starts() {
        let got = keys_psk_or_refuse(true, Some(" test-psk-value "), None).unwrap();
        assert_eq!(got.as_deref(), Some("test-psk-value"));
    }

    #[test]
    fn single_node_without_psk_starts() {
        assert_eq!(keys_psk_or_refuse(false, None, None).unwrap(), None);
        assert_eq!(keys_psk_or_refuse(false, Some(""), None).unwrap(), None);
    }

    #[test]
    fn cluster_refusal_carries_the_file_note() {
        let note = "MATRIX_HS_KEYS_PSK_FILE is set but the file does not exist";
        let e = keys_psk_or_refuse(true, None, Some(note)).unwrap_err();
        assert!(e.contains(note), "the refusal must carry the file note: {e}");
        assert_eq!(
            keys_psk_or_refuse(true, Some("inline-psk"), Some(note)).unwrap(),
            Some("inline-psk".to_string()),
            "the inline key wins over the file note"
        );
        assert_eq!(
            keys_psk_or_refuse(false, None, Some(note)).unwrap(),
            None,
            "single-node mode is unaffected by the file"
        );
    }

    // CONTRACT: Unique per-test scratch dir (pid + counter), removed first so a rerun starts clean.
    fn scratch(tag: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU32, Ordering};
        static N: AtomicU32 = AtomicU32::new(0);
        let p = std::env::temp_dir().join(format!(
            "mrgd-pskfile-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    // CONTRACT: Write one test PSK file with an explicit mode; the body is a fake key, never a real one.
    fn write_psk(path: &std::path::Path, body: &str, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, body).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn psk_file_gate_accepts_owned_0600_nonempty() {
        let d = scratch("ok");
        let f = d.join("psk.keys");
        write_psk(&f, "  test-file-psk-value\n", 0o600);
        assert_eq!(psk_file_check(f.to_str().unwrap()), Ok(()));
        let note = psk_file_note(f.to_str().unwrap());
        assert!(note.contains("MATRIX_HS_KEYS_PSK_FILE"));
        assert!(!note.contains("test-file-psk-value"), "the key leaked: {note}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn psk_file_gate_refuses_missing() {
        let d = scratch("missing");
        let e = psk_file_check(d.join("none").to_str().unwrap()).unwrap_err();
        assert!(e.contains("MATRIX_HS_KEYS_PSK_FILE"), "{e}");
        assert!(e.contains("does not exist"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn psk_file_gate_refuses_foreign_owner() {
        let me = unsafe { libc::geteuid() };
        let facts = PskFileFacts {
            is_symlink: false,
            is_regular: true,
            owner_uid: me.wrapping_add(1),
            mode: 0o600,
            len: 65,
        };
        let why = psk_file_refusal(Some(facts), me).unwrap();
        assert!(why.contains("owned by the service user"), "{why}");
    }

    #[test]
    fn psk_file_gate_refuses_empty_and_blank() {
        let d = scratch("empty");
        let empty = d.join("empty");
        write_psk(&empty, "", 0o600);
        assert!(psk_file_check(empty.to_str().unwrap())
            .unwrap_err()
            .contains("empty"));
        let blank = d.join("blank");
        write_psk(&blank, " \n\n", 0o600);
        assert!(psk_file_check(blank.to_str().unwrap())
            .unwrap_err()
            .contains("blank"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn psk_file_gate_refuses_symlink() {
        let d = scratch("link");
        let good = d.join("good");
        write_psk(&good, "test-file-psk-value\n", 0o600);
        let link = d.join("link");
        std::os::unix::fs::symlink(&good, &link).unwrap();
        let e = psk_file_check(link.to_str().unwrap()).unwrap_err();
        assert!(e.contains("symlink"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn psk_file_gate_refuses_loose_mode() {
        let d = scratch("mode");
        let f = d.join("loose");
        write_psk(&f, "test-file-psk-value\n", 0o644);
        let e = psk_file_check(f.to_str().unwrap()).unwrap_err();
        assert!(e.contains("0600"), "{e}");
        assert!(!e.contains("test-file-psk-value"), "the key leaked: {e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn psk_file_gate_refuses_directory() {
        let d = scratch("dir");
        let e = psk_file_check(d.to_str().unwrap()).unwrap_err();
        assert!(e.contains("not a regular file"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }
}
