// START_AI_HEADER
// MODULE: crates/runtime/src/catalog.rs
// PURPOSE: Offline signed-plugin catalog (read-only showcase slice). A catalog
//          is a local directory of signed package subdirectories plus an
//          index.toml mapping signer key-id to its Ed25519 public key. The
//          runtime verifies a detached base64 signature over the package
//          digest (sorted "path\nsha256(file)\n" lines, manifest.toml and
//          signer.txt included, signature.txt excluded as the signature
//          itself), refuses install on any mismatch, and only then presents
//          the manifest rights for confirmation before copying the package
//          into the plugins directory. Updates are a re-install of a higher
//          signed version followed by the existing load_dir hot-reload. No
//          network, no hub writes: the showcase only lists and verifies.
// DEPENDENCIES: ed25519-dalek (verify/sign), sha2 (per-file digest), base64
//          (signature and key encoding), serde + toml (index.toml), and the
//          crate's own manifest parser/validator.
// PUBLIC_API: CatalogIndex::load, VerifiedPackage, InstalledPackage,
//          package_digest, sign_digest, seal_package, verify_package,
//          install_package
// END_AI_HEADER

//! Signed local catalog: verify-before-install for offline plugin packages.
//!
//! The catalog is a directory on disk (a git checkout of signed packages),
//! never a network service. Each package directory carries the plugin files
//! plus two signature metadata files: `signer.txt` (the key-id) and
//! `signature.txt` (the base64 detached Ed25519 signature). The catalog root
//! has an `index.toml` mapping each trusted key-id to its base64 public key.
//!
//! The first catalog package is the shipped `hub` plugin; its record version
//! is read from that plugin's manifest rather than copied here. The real
//! signing keypair and the live signed index are provisioned at catalog
//! rollout and the private key is never committed; tests generate a fresh
//! keypair in a temp directory.

use crate::manifest::{parse_manifest, Manifest, ManifestError};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

const SIGNATURE_FILE: &str = "signature.txt";
const SIGNER_FILE: &str = "signer.txt";
const MANIFEST_FILE: &str = "manifest.toml";

/// Everything that can go wrong loading an index, verifying a package or
/// installing one. The message is shown to the operator (it names the file,
/// key-id and the reason); a failed verification always carries a reason.
#[derive(Debug)]
pub struct CatalogError(pub String);

impl CatalogError {
    fn io(path: &Path, e: std::io::Error) -> Self {
        CatalogError(format!("{}: {e}", path.display()))
    }
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CatalogError {}

impl From<std::io::Error> for CatalogError {
    fn from(e: std::io::Error) -> Self {
        CatalogError(e.to_string())
    }
}

impl From<ManifestError> for CatalogError {
    fn from(e: ManifestError) -> Self {
        CatalogError(e.0)
    }
}

/// The trusted key index: key-id -> raw 32-byte Ed25519 public key. Loaded
/// from the catalog's `index.toml` (`[keys]` table of key-id to base64 key).
#[derive(Debug, Clone, Default)]
pub struct CatalogIndex {
    keys: BTreeMap<String, [u8; 32]>,
}

#[derive(Deserialize)]
struct IndexToml {
    #[serde(default)]
    keys: BTreeMap<String, String>,
}

// catalog_index_load:start
//   purpose: Parse a catalog index.toml into the trusted key-id -> public key
//            map, decoding and length-checking every base64 Ed25519 key.
//   input:  path to the catalog index.toml on the local catalog copy.
//   output: CatalogIndex with all keys decoded; CatalogError naming the file,
//           key-id and decode/length reason on any malformed entry.
//   sideEffects: reads one file; no network, no writes.
// catalog_index_load:end
impl CatalogIndex {
    pub fn load(path: &Path) -> Result<Self, CatalogError> {
        let text = std::fs::read_to_string(path).map_err(|e| CatalogError::io(path, e))?;
        let raw: IndexToml =
            toml::from_str(&text).map_err(|e| CatalogError(format!("index {}: {e}", path.display())))?;
        let mut keys = BTreeMap::new();
        for (id, b64) in raw.keys {
            let decoded = STANDARD.decode(b64.trim()).map_err(|e| {
                CatalogError(format!("index {}: key {id:?} base64 decode: {e}", path.display()))
            })?;
            let arr: [u8; 32] = decoded.as_slice().try_into().map_err(|_| {
                CatalogError(format!(
                    "index {}: key {id:?} must decode to 32 bytes, got {}",
                    path.display(),
                    decoded.len()
                ))
            })?;
            keys.insert(id, arr);
        }
        Ok(CatalogIndex { keys })
    }
}

// collect_files:start
//   purpose: Recursively list the regular files of a package for digesting,
//            as (forward-slash relative path, absolute path), skipping the
//            detached signature file which cannot be part of the payload it
//            signs. Directories are descended; non-file entries are ignored.
//   input:  directory being walked, the package root used to compute relative
//           paths, and the accumulator vector.
//   output: Ok(()) with every payload file appended; CatalogError with the
//           path on an unreadable directory entry.
//   sideEffects: reads directory metadata only; does not read file contents.
// collect_files:end
fn collect_files(
    dir: &Path,
    base: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> Result<(), CatalogError> {
    let entries = std::fs::read_dir(dir).map_err(|e| CatalogError::io(dir, e))?;
    for ent in entries {
        let ent = ent.map_err(|e| CatalogError::io(dir, e))?;
        let path = ent.path();
        let file_type = ent.file_type().map_err(|e| CatalogError::io(&path, e))?;
        if file_type.is_dir() {
            collect_files(&path, base, out)?;
        } else if file_type.is_file() {
            let rel = path
                .strip_prefix(base)
                .map_err(|e| CatalogError(format!("relative path for {}: {e}", path.display())))?;
            let rel_str = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            // The detached signature signs the payload; it is not itself payload.
            if rel_str == SIGNATURE_FILE {
                continue;
            }
            out.push((rel_str, path));
        }
    }
    Ok(())
}

// package_digest:start
//   purpose: Compute the signed package digest: for every payload file in
//            path order, the concatenation of "relative/path\n<sha256 hex>\n",
//            manifest.toml and signer.txt included, signature.txt excluded.
//   input:  package directory path.
//   output: the deterministic digest string (also the message that is signed
//           and verified); CatalogError if a file cannot be read.
//   sideEffects: reads every payload file; no writes, no network.
// package_digest:end
pub fn package_digest(dir: &Path) -> Result<String, CatalogError> {
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    collect_files(dir, dir, &mut files)?;
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut out = String::new();
    for (rel, path) in files {
        let bytes = std::fs::read(&path).map_err(|e| CatalogError::io(&path, e))?;
        let mut hasher = Sha256::new();
        hasher.update(&bytes);
        let hex: String = hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        out.push_str(&rel);
        out.push('\n');
        out.push_str(&hex);
        out.push('\n');
    }
    Ok(out)
}

// sign_digest:start
//   purpose: Produce the detached Ed25519 signature over a package digest and
//            return it as base64 (the contents of signature.txt). Signing is
//            publisher-side tooling; the runtime mainly verifies, and no
//            private key is stored in this tree.
//   input:  the digest string from package_digest and the publisher signing key.
//   output: base64 standard encoding of the 64-byte detached signature.
//   sideEffects: none (pure computation over the inputs).
// sign_digest:end
pub fn sign_digest(digest: &str, key: &SigningKey) -> String {
    let signature: Signature = key.sign(digest.as_bytes());
    STANDARD.encode(signature.to_bytes())
}

// seal_package:start
//   purpose: Publisher step that turns a package directory into a signed
//            catalog package: write signer.txt (key-id) first so the key-id is
//            covered by the digest, compute the digest, sign it, then write
//            signature.txt. Re-sealing an already-signed package overwrites
//            the metadata and excludes the stale signature from the digest.
//   input:  package directory, the signer key-id, and the publisher signing key.
//   output: Ok(()) with signer.txt and signature.txt written; CatalogError on
//           any IO failure.
//   sideEffects: writes two files in the package directory only; no network.
// seal_package:end
pub fn seal_package(dir: &Path, key_id: &str, key: &SigningKey) -> Result<(), CatalogError> {
    let signer_path = dir.join(SIGNER_FILE);
    std::fs::write(&signer_path, key_id.as_bytes())
        .map_err(|e| CatalogError::io(&signer_path, e))?;

    let digest = package_digest(dir)?;
    let signature_b64 = sign_digest(&digest, key);

    let signature_path = dir.join(SIGNATURE_FILE);
    std::fs::write(&signature_path, signature_b64.as_bytes())
        .map_err(|e| CatalogError::io(&signature_path, e))?;
    Ok(())
}

/// A package whose signature and manifest have both been validated. The
/// manifest rights are what the installer presents for confirmation.
#[derive(Debug, Clone)]
pub struct VerifiedPackage {
    pub manifest: Manifest,
    pub key_id: String,
    pub digest: String,
}

// verify_package:start
//   purpose: Verify a catalog package before any install trust decision: read
//            signer.txt and signature.txt, resolve the key-id in the index,
//            recompute the package digest and check the Ed25519 signature. The
//            manifest is parsed and its rights returned only after the
//            signature is valid, so an unsigned/tampered manifest is never
//            trusted. Every failure is a CatalogError carrying the reason.
//   input:  package directory and the trusted CatalogIndex.
//   output: VerifiedPackage (manifest, key-id, digest) on success;
//           CatalogError for missing metadata, unknown signer, bad key,
//           malformed signature, digest/signature mismatch, or bad manifest.
//   sideEffects: reads package and index files; no writes, no network.
// verify_package:end
pub fn verify_package(
    dir: &Path,
    index: &CatalogIndex,
) -> Result<VerifiedPackage, CatalogError> {
    let signer_path = dir.join(SIGNER_FILE);
    let key_id = std::fs::read_to_string(&signer_path)
        .map_err(|e| CatalogError::io(&signer_path, e))?
        .trim()
        .to_string();
    if key_id.is_empty() {
        return Err(CatalogError(format!(
            "{} is empty: expected a signer key-id",
            signer_path.display()
        )));
    }

    let signature_path = dir.join(SIGNATURE_FILE);
    let signature_b64 = std::fs::read_to_string(&signature_path)
        .map_err(|e| CatalogError::io(&signature_path, e))?;
    let signature_bytes = STANDARD.decode(signature_b64.trim()).map_err(|e| {
        CatalogError(format!("{}: base64 decode: {e}", signature_path.display()))
    })?;
    let signature = Signature::from_slice(&signature_bytes)
        .map_err(|e| CatalogError(format!("{}: malformed signature: {e}", signature_path.display())))?;

    let public_key = index.keys.get(&key_id).ok_or_else(|| {
        CatalogError(format!(
            "package {} install refused: unknown signer key-id {key_id:?} (not in catalog index)",
            dir.display()
        ))
    })?;
    let verifying_key = VerifyingKey::from_bytes(public_key).map_err(|e| {
        CatalogError(format!(
            "package {} install refused: invalid public key for {key_id:?}: {e}",
            dir.display()
        ))
    })?;

    let digest = package_digest(dir)?;
    verifying_key
        .verify(digest.as_bytes(), &signature)
        .map_err(|_| {
            CatalogError(format!(
                "package {} install refused: signature verification failed for signer {key_id:?}; \
                 the package was modified or is not signed by a trusted key",
                dir.display()
            ))
        })?;

    let manifest_path = dir.join(MANIFEST_FILE);
    let manifest_text =
        std::fs::read_to_string(&manifest_path).map_err(|e| CatalogError::io(&manifest_path, e))?;
    let manifest = parse_manifest(&manifest_text)?;

    Ok(VerifiedPackage {
        manifest,
        key_id,
        digest,
    })
}

/// The result of a successful install: the verified package metadata and the
/// directory the package was copied into (`<plugins_dir>/<manifest.name>`).
#[derive(Debug, Clone)]
pub struct InstalledPackage {
    pub verified: VerifiedPackage,
    pub destination: PathBuf,
}

// install_package:start
//   purpose: Install one signed package from a local catalog copy into the
//            plugins directory with no network. Verification runs first and
//            any failure aborts before a single file is copied. The confirm
//            closure is then shown the verified manifest (its room rights) and
//            must return true; a false result aborts the install. On approval
//            the whole package (including signature metadata) is copied over
//            `<plugins_dir>/<name>/`, overwriting an existing version so a
//            later load_dir hot-reload picks up the new files.
//   input:  source package directory, destination plugins root, trusted index,
//            and a FnOnce(&Manifest) -> bool rights confirmation callback.
//   output: InstalledPackage with destination and verified metadata;
//           CatalogError on verification failure, denied rights or copy error.
//   sideEffects: on success creates/overwrites files under plugins_dir only;
//                no network, no hub writes.
// install_package:end
pub fn install_package<F>(
    src: &Path,
    plugins_dir: &Path,
    index: &CatalogIndex,
    confirm: F,
) -> Result<InstalledPackage, CatalogError>
where
    F: FnOnce(&Manifest) -> bool,
{
    let verified = verify_package(src, index)?;

    let name = verified.manifest.name.clone();
    let version = verified.manifest.version.clone();
    if !confirm(&verified.manifest) {
        return Err(CatalogError(format!(
            "install of {name} {version} refused: manifest rights were not confirmed"
        )));
    }

    let destination = plugins_dir.join(&name);
    copy_package(src, &destination)?;

    Ok(InstalledPackage {
        verified,
        destination,
    })
}

// copy_package:start
//   purpose: Recursively copy a verified package directory into its plugin
//            destination, creating directories and overwriting existing files
//            so an update replaces the previous version's contents.
//   input:  source package directory and destination plugin directory.
//   output: Ok(()) when every entry was copied; CatalogError with both paths
//           on an IO failure.
//   sideEffects: creates directories and copies/overwrites files under dst.
// copy_package:end
fn copy_package(src: &Path, dst: &Path) -> Result<(), CatalogError> {
    std::fs::create_dir_all(dst).map_err(|e| CatalogError::io(dst, e))?;
    let entries = std::fs::read_dir(src).map_err(|e| CatalogError::io(src, e))?;
    for ent in entries {
        let ent = ent.map_err(|e| CatalogError::io(src, e))?;
        let from = ent.path();
        let to = dst.join(ent.file_name());
        let file_type = ent.file_type().map_err(|e| CatalogError::io(&from, e))?;
        if file_type.is_dir() {
            copy_package(&from, &to)?;
        } else if file_type.is_file() {
            std::fs::copy(&from, &to).map_err(|e| {
                CatalogError(format!("copy {} -> {}: {e}", from.display(), to.display()))
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod catalog_tests {
    use super::*;
    use rand::RngCore;

    const KEY_ID: &str = "test-key-1";

    const MANIFEST_TEMPLATE: &str = r#"
name = "demo"
version = "__VERSION__"
matrix_identity = "@demo:localhost"
data = ["m.demo.state"]

[[rooms]]
room = "!demo:localhost"
rights = ["subscribe", "send"]

[min_widget_set]
name = "demo-widgets"
version = "1.0.0"

[design]
mxc = "mxc://localhost/demo.rfwtxt"
state_event_type = "m.demo.design_version"
state_key = ""

[entry]
type = "lua_module"
module = "demo"
"#;

    fn temp_base(tag: &str) -> PathBuf {
        let d =
            std::env::temp_dir().join(format!("mhs_catalog_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn generate_key() -> SigningKey {
        // ThreadRng is an infallible in-memory CSPRNG (unlike OsRng's fallible
        // TryRngCore), so RngCore::fill_bytes is available without unwrapping
        // an OS error. The seed lives only in this test's temp process.
        let mut seed = [0u8; 32];
        let mut rng = rand::rng();
        rng.fill_bytes(&mut seed);
        SigningKey::from_bytes(&seed)
    }

    fn manifest_toml(version: &str) -> String {
        MANIFEST_TEMPLATE.replace("__VERSION__", version)
    }

    fn demo_lua(visible_user: &str) -> String {
        format!(
            "function on_room_visible(u, r)\n  return u == '{visible_user}'\nend\n",
            visible_user = visible_user
        )
    }

    struct Fixture {
        package_dir: PathBuf,
        index_path: PathBuf,
    }

    // build_catalog:start
    //   purpose: Create a temp local catalog: a signed demo package at version
    //            with a Lua hook returning true for visible_user, plus an
    //            index.toml trusting the generated key. The signing key is
    //            freshly generated by the test and lives only in tempdir.
    //   input:  temp base dir, package version, Lua marker user, key-id, key.
    //   output: Fixture with the package dir and index path.
    //   sideEffects: writes a temp catalog tree; removed by the caller.
    // build_catalog:end
    fn build_catalog(
        base: &Path,
        version: &str,
        visible_user: &str,
        key_id: &str,
        key: &SigningKey,
    ) -> Fixture {
        let package_dir = base.join("catalog").join("packages").join("demo");
        std::fs::create_dir_all(package_dir.join("assets")).unwrap();
        std::fs::write(package_dir.join(MANIFEST_FILE), manifest_toml(version)).unwrap();
        std::fs::write(package_dir.join("demo.lua"), demo_lua(visible_user)).unwrap();
        std::fs::write(
            package_dir.join("assets").join("view.txt"),
            format!("catalog view {version}\n"),
        )
        .unwrap();
        seal_package(&package_dir, key_id, key).expect("test package seals");

        let index_path = base.join("catalog").join("index.toml");
        let public_b64 = STANDARD.encode(key.verifying_key().to_bytes());
        std::fs::write(
            &index_path,
            format!("[keys]\n\"{key_id}\" = \"{public_b64}\"\n"),
        )
        .unwrap();

        Fixture {
            package_dir,
            index_path,
        }
    }

    // test:catalog_install:start
    //   purpose: Acceptance for the offline install slice. A package from a
    //            local catalog copy installs with no network when its signature
    //            verifies and the manifest rights are confirmed; unknown
    //            signer, denied rights and a tampered payload are each refused
    //            with a reason and copy no files.
    //   input:  temp catalog with a generated keypair; install_package against
    //            temp plugins dirs.
    //   output: Ok install with files copied and rights shown on the happy
    //            path; named CatalogError refusals and no destination copy for
    //            each failure path.
    //   sideEffects: creates and removes temp dirs only; no network, no hub.
    // test:catalog_install:end
    #[test]
    fn catalog_install() {
        let base = temp_base("install");
        let key = generate_key();
        let fx = build_catalog(&base, "1.0.0", "@v1:localhost", KEY_ID, &key);
        let index = CatalogIndex::load(&fx.index_path).expect("catalog index loads");

        let plugins = base.join("plugins");
        let mut shown_rights: Option<Vec<crate::manifest::RoomGrant>> = None;
        let installed = install_package(&fx.package_dir, &plugins, &index, |m| {
            assert_eq!(m.name, "demo");
            shown_rights = Some(m.rooms.clone());
            true
        })
        .expect("valid signed package installs after rights confirmation");

        let dest = &installed.destination;
        assert!(dest.join(MANIFEST_FILE).is_file(), "manifest copied");
        assert!(dest.join("demo.lua").is_file(), "lua module copied");
        assert!(dest.join("signature.txt").is_file(), "signature copied");
        assert!(dest.join("signer.txt").is_file(), "signer copied");
        let rooms = shown_rights.expect("rights confirmation closure was called");
        assert_eq!(rooms.len(), 1, "one room grant shown");
        assert_eq!(rooms[0].room, "!demo:localhost");
        assert!(rooms[0].rights.contains(&"subscribe".to_string()));
        assert!(rooms[0].rights.contains(&"send".to_string()));

        // Unknown signer: an index that trusts a different key-id refuses.
        let other_key = generate_key();
        let wrong_index_path = base.join("index-wrong.toml");
        let other_public = STANDARD.encode(other_key.verifying_key().to_bytes());
        std::fs::write(
            &wrong_index_path,
            format!("[keys]\n\"other-key\" = \"{other_public}\"\n"),
        )
        .unwrap();
        let wrong_index = CatalogIndex::load(&wrong_index_path).unwrap();
        let plugins_unknown = base.join("plugins-unknown");
        let err = install_package(&fx.package_dir, &plugins_unknown, &wrong_index, |_| true)
            .expect_err("unknown signer must be refused");
        assert!(
            err.to_string().contains("unknown signer"),
            "unexpected error: {err}"
        );
        assert!(
            !plugins_unknown.join("demo").exists(),
            "no files copied for unknown signer"
        );

        // Rights not confirmed: signature is valid but the operator declines.
        let plugins_deny = base.join("plugins-deny");
        let err = install_package(&fx.package_dir, &plugins_deny, &index, |_| false)
            .expect_err("declined rights must abort the install");
        assert!(
            err.to_string().contains("not confirmed"),
            "unexpected error: {err}"
        );
        assert!(
            !plugins_deny.join("demo").exists(),
            "no files copied when rights are declined"
        );

        // Tampered payload: a file changed after sealing breaks verification.
        std::fs::write(
            fx.package_dir.join("demo.lua"),
            "function on_room_visible() return false end\n",
        )
        .unwrap();
        let plugins_tamper = base.join("plugins-tamper");
        let err = install_package(&fx.package_dir, &plugins_tamper, &index, |_| true)
            .expect_err("tampered package must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("signature") || msg.contains("verification"),
            "refusal must name the signature failure: {msg}"
        );
        assert!(
            !plugins_tamper.join("demo").exists(),
            "no files copied for a bad signature"
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    // test:catalog_reload:start
    //   purpose: Acceptance for the update/reload slice. Installing a signed v1
    //            package and loading the plugins dir makes its hook active;
    //            bumping the catalog to a re-signed v2, re-installing and
    //            re-calling load_dir (the same hot-reload SIGHUP triggers in
    //            production) swaps the running plugin to the new version.
    //   input:  temp catalog; v1 then a re-signed v2; Scripting load_dir.
    //   output: v1 hook answers for the v1 marker only; after the v2 update
    //            and reload the v2 marker answers and v1 does not; the
    //            installed manifest on disk carries each version.
    //   sideEffects: creates and removes temp dirs; executes Lua in the
    //            sandbox; no network, no hub writes.
    // test:catalog_reload:end
    #[cfg(feature = "scripting")]
    #[test]
    fn catalog_reload() {
        use crate::scripting::Scripting;

        let base = temp_base("reload");
        let key = generate_key();
        let fx = build_catalog(&base, "1.0.0", "@v1:localhost", KEY_ID, &key);
        let index = CatalogIndex::load(&fx.index_path).expect("catalog index loads");
        let plugins = base.join("plugins");

        install_package(&fx.package_dir, &plugins, &index, |_| true)
            .expect("signed v1 package installs");

        let scripting = Scripting::default();
        scripting
            .load_dir(plugins.to_str().expect("utf-8 plugins path"))
            .expect("v1 package loads under the sandbox");
        assert!(
            scripting.on_room_visible("@v1:localhost", "!demo:localhost"),
            "v1 hook active after install"
        );
        assert!(
            !scripting.on_room_visible("@v2:localhost", "!demo:localhost"),
            "v2 marker inactive on v1"
        );
        let installed_manifest =
            std::fs::read_to_string(plugins.join("demo").join(MANIFEST_FILE)).unwrap();
        assert!(
            installed_manifest.contains("version = \"1.0.0\""),
            "installed manifest is v1"
        );

        // Bump the catalog package to v2 and re-sign with the same trusted key.
        let pkg = &fx.package_dir;
        std::fs::write(pkg.join(MANIFEST_FILE), manifest_toml("2.0.0")).unwrap();
        std::fs::write(pkg.join("demo.lua"), demo_lua("@v2:localhost")).unwrap();
        std::fs::write(pkg.join("assets").join("view.txt"), "catalog view 2.0.0\n").unwrap();
        seal_package(pkg, KEY_ID, &key).expect("v2 package re-seals");

        install_package(pkg, &plugins, &index, |_| true)
            .expect("signed v2 update installs");

        let installed_manifest =
            std::fs::read_to_string(plugins.join("demo").join(MANIFEST_FILE)).unwrap();
        assert!(
            installed_manifest.contains("version = \"2.0.0\""),
            "installed manifest bumped to v2"
        );

        scripting
            .load_dir(plugins.to_str().expect("utf-8 plugins path"))
            .expect("hot-reload loads v2");
        assert!(
            scripting.on_room_visible("@v2:localhost", "!demo:localhost"),
            "v2 hook active after reload"
        );
        assert!(
            !scripting.on_room_visible("@v1:localhost", "!demo:localhost"),
            "v1 hook gone after reload"
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    // test:catalog_hub_record_reads_manifest:start
    //   purpose: The first catalog package is the shipped hub plugin. Its
    //            catalog record version comes from that plugin's manifest;
    //            this read-only test parses the real manifest so the version
    //            is never copied into the catalog module (no duplicate source
    //            of truth). No signature is produced here: the live signing
    //            key is a separate rollout step and is never committed.
    //   input:  plugins/hub/manifest.toml resolved from CARGO_MANIFEST_DIR.
    //   output: parse_manifest accepts it and the name/version are read from
    //            the file; the test only reads the plugin tree.
    //   sideEffects: none beyond reading one file.
    // test:catalog_hub_record_reads_manifest:end
    #[test]
    fn catalog_hub_record_reads_manifest() {
        let manifest_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugins/hub/manifest.toml");
        let text = std::fs::read_to_string(&manifest_path)
            .expect("shipped plugins/hub/manifest.toml is readable");
        let manifest = parse_manifest(&text).expect("the shipped hub manifest is valid");
        assert_eq!(manifest.name, "hub");
        assert!(
            !manifest.version.is_empty(),
            "catalog record version is read from the manifest, not copied"
        );
    }
}
