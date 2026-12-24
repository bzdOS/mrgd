// START_AI_HEADER
// MODULE: crates/hub-contract/build.rs
// PURPOSE: The build gate that keeps the card data types equal to their
//          schema. The generated file embeds an FNV-1a hash of the schema
//          bytes it was made from; this check compares that hash with the
//          current schema, and when python3 is available it also reruns the
//          generator in --check mode for a full equality check. A schema edit
//          without regeneration is a build error, not a silent drift.
// DEPENDENCIES: std
// PUBLIC_API: none
// END_AI_HEADER

use std::path::{Path, PathBuf};
use std::process::Command;

// fnv1a64:start
//   purpose: 64-bit FNV-1a over bytes, the same function the generator uses.
//   input:  byte slice
//   output: the hash
//   sideEffects: none
// fnv1a64:end
fn fnv1a64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

// main:start
//   purpose: Fail the build when the committed generated file no longer
//            belongs to the committed schema.
//   input:  docs/cards-matrix.schema.json, src/cards_matrix.rs
//   output: ()
//   sideEffects: prints cargo rerun hints and warnings
// main:end
fn main() {
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let root = manifest.parent().and_then(Path::parent).unwrap().to_path_buf();
    let schema_path = root.join("docs").join("cards-matrix.schema.json");
    let generated_path = manifest.join("src").join("cards_matrix.rs");

    println!("cargo:rerun-if-changed={}", schema_path.display());
    println!("cargo:rerun-if-changed={}", generated_path.display());

    let schema = std::fs::read(&schema_path).unwrap_or_else(|e| {
        panic!("cards-matrix: read {}: {e}", schema_path.display())
    });
    let generated = std::fs::read_to_string(&generated_path).unwrap_or_else(|e| {
        panic!("cards-matrix: read {}: {e}", generated_path.display())
    });

    let bound = format!("pub const SCHEMA_FNV1A64: u64 = 0x{:016x};", fnv1a64(&schema));
    if !generated.contains(&bound) {
        panic!(
            "cards-matrix: {} was not generated from the current {}; \
             run python3 scripts/gen-cards-matrix.py",
            generated_path.display(),
            schema_path.display()
        );
    }

    match Command::new("python3")
        .arg(root.join("scripts").join("gen-cards-matrix.py"))
        .arg("--check")
        .current_dir(&root)
        .status()
    {
        Ok(status) if status.success() => {}
        Ok(status) => panic!(
            "cards-matrix: generator --check failed ({status}); \
             run python3 scripts/gen-cards-matrix.py"
        ),
        Err(e) => println!(
            "cargo:warning=cards-matrix: python3 not available ({e}); \
             only the schema hash binding was checked"
        ),
    }
}
