// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/seal.rs
// PURPOSE: The device key at rest: encrypted with the storage key the
//          application keeps in its platform's secure storage.
// INTENT: Without a storage key the file is the OpenSSH key as given, readable
//         by its owner only, and the status says "plain". With one the plain key
//         is never written; one left by an earlier start is sealed and its old
//         bytes overwritten. A wrong storage key changes nothing on disk.
// DEPENDENCIES: chacha20poly1305, crate::hub_write
// PUBLIC_API (crate): StoreKey, write, adopt, read, storage
// END_AI_HEADER

use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::path::Path;

use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};

use crate::hub_write;

pub(crate) type StoreKey = [u8; 32];

/// First bytes of a sealed file; the nonce and the ciphertext follow.
const MAGIC: &[u8] = b"mrgd-sealed-key-1\n";
const NONCE: usize = 12;

fn at(path: &Path) -> impl Fn(std::io::Error) -> String + '_ {
    move |e| format!("hub: {}: {e}", path.display())
}

// write_private:start
//   purpose: A file only its owner reads, on disk when this returns. On Windows
//            the application's data directory already belongs to one user.
//   input:  path, content
//   output: Ok
//   sideEffects: replaces the file
// write_private:end
pub(crate) fn write_private(path: &Path, content: &[u8]) -> Result<(), String> {
    hub_write::check(path).map_err(at(path))?;
    let _ = hub_write::remove_file(path);
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .and_then(|mut file| file.write_all(content).and_then(|()| file.sync_all()))
        .map_err(at(path))
}

fn seal(store_key: &StoreKey, plain: &[u8]) -> Result<Vec<u8>, String> {
    let cipher = ChaCha20Poly1305::new(Key::from_slice(store_key));
    let nonce = ChaCha20Poly1305::generate_nonce(&mut OsRng);
    let sealed = cipher
        .encrypt(&nonce, plain)
        .map_err(|_| "hub: the device key could not be sealed".to_string())?;
    Ok([MAGIC, nonce.as_slice(), &sealed].concat())
}

// write:start
//   purpose: Keep the device key: sealed when there is a storage key.
//   input:  path, storage key, the key in OpenSSH form
//   output: Ok
//   sideEffects: replaces the file
// write:end
pub(crate) fn write(path: &Path, store_key: Option<&StoreKey>, key: &str) -> Result<(), String> {
    match store_key {
        Some(store_key) => write_private(path, &seal(store_key, key.as_bytes())?),
        None => write_private(path, key.as_bytes()),
    }
}

// adopt:start
//   purpose: Seal a key kept in the open. The sealed file takes its place first,
//            so a kill at any point leaves one readable key; then the old bytes
//            are overwritten. A file system that writes elsewhere (copy on
//            write, flash) may still hold them.
//   input:  path, storage key
//   output: Ok; nothing to do for a missing or a sealed file
//   sideEffects: replaces the file
// adopt:end
pub(crate) fn adopt(path: &Path, store_key: &StoreKey) -> Result<(), String> {
    let plain = match std::fs::read(path) {
        Ok(stored) if stored.starts_with(MAGIC) => return Ok(()),
        Ok(plain) => plain,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(at(path)(e)),
    };
    hub_write::check(path).map_err(at(path))?;
    let mut old = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(at(path))?;
    let next = path.with_extension("new");
    write_private(&next, &seal(store_key, &plain)?)?;
    std::fs::rename(&next, path).map_err(at(path))?;
    old.write_all(&vec![0; plain.len()])
        .and_then(|()| old.sync_all())
        .map_err(at(path))
}

// read:start
//   purpose: The device key in OpenSSH form.
//   input:  path, storage key
//   output: the key, or why it cannot be had, without repeating any of it
//   sideEffects: none
// read:end
pub(crate) fn read(path: &Path, store_key: Option<&StoreKey>) -> Result<String, String> {
    let stored = std::fs::read(path).map_err(at(path))?;
    let plain = match stored.strip_prefix(MAGIC) {
        None => stored,
        Some(rest) => {
            let store_key = store_key.ok_or(
                "hub: the device key is sealed and no storage key was given; the connection is kept",
            )?;
            let (nonce, sealed) = rest
                .split_at_checked(NONCE)
                .ok_or("hub: the sealed device key is cut short")?;
            ChaCha20Poly1305::new(Key::from_slice(store_key))
                .decrypt(Nonce::from_slice(nonce), sealed)
                .map_err(|_| {
                    "hub: the storage key does not open the device key; the connection is kept"
                })?
        }
    };
    String::from_utf8(plain).map_err(|_| "hub: the device key is not text".into())
}

/// How the key lies on disk: "plain", "sealed", or None when there is none.
pub(crate) fn storage(path: &Path) -> Option<&'static str> {
    let stored = std::fs::read(path).ok()?;
    Some(match stored.starts_with(MAGIC) {
        true => "sealed",
        false => "plain",
    })
}
