#!/usr/bin/env python3
"""Generate the hubd card data types from the JSON Schema.

The schema (docs/cards-matrix.schema.json) is the single source of truth for
the card data format; this script turns it into
crates/hub-contract/src/cards_matrix.rs. The build (crates/hub-contract/build.rs)
checks that the generated file still belongs to the schema: it compares the
FNV-1a hash embedded here with the schema file, and runs this script with
--check when python3 is available.

Usage:
  python3 scripts/gen-cards-matrix.py           # write the generated file
  python3 scripts/gen-cards-matrix.py --check   # exit 1 when it is out of date
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "docs" / "cards-matrix.schema.json"
OUTPUT = ROOT / "crates" / "hub-contract" / "src" / "cards_matrix.rs"


def fnv1a64(data: bytes) -> int:
    h = 0xCBF29CE484222325
    for b in data:
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def kind_ident(value: str) -> str:
    return re.sub(r"[^0-9A-Za-z]+", "_", value).strip("_").upper()


def camel(name: str) -> str:
    return name[:1].upper() + name[1:]


def rust_type(prop: dict, required: bool) -> str:
    if "$ref" in prop:
        base = camel(prop["$ref"].rsplit("/", 1)[-1])
    elif "const" in prop and "type" not in prop:
        const = prop["const"]
        base = {str: "String", int: "u64", bool: "bool"}[type(const)]
    elif "enum" in prop and "type" not in prop:
        base = "String"
    elif prop.get("type") == "string":
        base = "String"
    elif prop.get("type") == "integer":
        base = "u64"
    elif prop.get("type") == "boolean":
        base = "bool"
    elif prop.get("type") == "array":
        item = prop.get("items", {})
        inner = rust_type(item, True)
        base = f"Vec<{inner}>"
    else:
        raise SystemExit(f"gen-cards-matrix: unsupported property {prop!r}")
    return base if required else f"Option<{base}>"


def value_asserts(struct_name: str, properties: dict) -> list:
    lines = []
    for name, prop in properties.items():
        if "const" in prop:
            lines.append(
                f'        assert_eq!(typed.{name}, {json.dumps(prop["const"])});'
            )
        elif "enum" in prop:
            allowed = ", ".join(json.dumps(v) for v in prop["enum"])
            lines.append(
                f"        assert!([{allowed}].contains(&typed.{name}.as_str()));"
            )
    return lines


def generate(schema_bytes: bytes, schema: dict) -> str:
    consts = schema.get("x-mrgd-constants", {})
    defs = schema.get("$defs", {})

    out = []
    out.append("// GENERATED FILE - DO NOT EDIT.")
    out.append("// Source: docs/cards-matrix.schema.json")
    out.append("// Regenerate: python3 scripts/gen-cards-matrix.py")
    out.append("// Check:      python3 scripts/gen-cards-matrix.py --check")
    out.append("")
    out.append("// START_AI_HEADER")
    out.append("// MODULE: crates/hub-contract/src/cards_matrix.rs")
    out.append("// PURPOSE: The data format of hubd cards over Matrix, generated from")
    out.append("//          docs/cards-matrix.schema.json: identifiers, event kinds and one")
    out.append("//          typed payload per event kind. The hubd plugin and a client core")
    out.append("//          share these types, so the same bag is read the same way on both")
    out.append("//          sides and a second hand-written reader cannot drift. I/O-free.")
    out.append("// DEPENDENCIES: serde, serde_json (tests only)")
    out.append("// PUBLIC_API: CONTENT_KEY, STATE_EVENT_TYPE, JOURNAL_EVENT_TYPE,")
    out.append("//             MAX_EVENT_BYTES, SCHEMA_FNV1A64, kind, SectionPointer,")
    out.append("//             TaskCard, TaskEdit, ProjectSection, JournalEntry")
    out.append("// END_AI_HEADER")
    out.append("")

    out.append("// cards_matrix_constants:start")
    out.append("//   purpose: Identifiers and budgets of the card data format, copied from")
    out.append("//            the schema's x-mrgd-constants.")
    out.append("//   input:  none")
    out.append("//   output: constants")
    out.append("//   sideEffects: none")
    out.append("// cards_matrix_constants:end")
    for name, value in consts.items():
        ty = "usize" if isinstance(value, int) else "&str"
        out.append(f"pub const {name}: {ty} = {json.dumps(value)};")
    out.append(
        f"pub const SCHEMA_FNV1A64: u64 = 0x{fnv1a64(schema_bytes):016x};"
    )
    out.append("")
    out.append("/// `kind` values of the payloads, one per generated type.")
    out.append("pub mod kind {")
    for def_name, definition in defs.items():
        kind = definition.get("properties", {}).get("kind", {}).get("const")
        if kind is None:
            continue
        out.append(f'    pub const {kind_ident(kind)}: &str = {json.dumps(kind)};')
    out.append("}")
    out.append("")

    for def_name, definition in defs.items():
        if definition.get("type") != "object":
            continue
        struct_name = camel(def_name)
        anchor = snake(struct_name)
        required = set(definition.get("required", []))
        properties = definition.get("properties", {})
        description = " ".join(definition.get("description", "").split())
        out.append(f"// {anchor}:start")
        out.append(f"//   purpose: {description or struct_name}")
        out.append("//   input:  serde deserialization of the schema object")
        out.append("//   output: the typed payload")
        out.append("//   sideEffects: none")
        out.append(f"// {anchor}:end")
        out.append("#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]")
        out.append(f"pub struct {struct_name} {{")
        for name, prop in properties.items():
            is_required = name in required
            doc = " ".join(prop.get("description", "").split())
            if "const" in prop:
                doc = (doc + " ").strip() + f" Always {json.dumps(prop['const'])}."
            elif "enum" in prop:
                doc = (doc + " ").strip() + " One of: " + ", ".join(
                    json.dumps(v) for v in prop["enum"]
                ) + "."
            if doc:
                out.append(f"    /// {doc.strip()}")
            if not is_required:
                out.append('    #[serde(default, skip_serializing_if = "Option::is_none")]')
            out.append(f"    pub {name}: {rust_type(prop, is_required)},")
        out.append("}")
        out.append("")

    out.append("#[cfg(test)]")
    out.append("mod tests {")
    out.append("    use super::*;")
    out.append("")
    out.append("    // test:kind_constants:start")
    out.append("    //   purpose: Every kind constant is the schema's own string.")
    out.append("    //   input:  none")
    out.append("    //   output: assertions")
    out.append("    //   sideEffects: none")
    out.append("    // test:kind_constants:end")
    out.append("    #[test]")
    out.append("    fn kind_constants() {")
    for def_name, definition in defs.items():
        kind = definition.get("properties", {}).get("kind", {}).get("const")
        if kind is None:
            continue
        out.append(
            f'        assert_eq!(kind::{kind_ident(kind)}, {json.dumps(kind)});'
        )
    out.append("    }")
    out.append("")
    for def_name, definition in defs.items():
        if definition.get("type") != "object":
            continue
        struct_name = camel(def_name)
        for index, example in enumerate(definition.get("examples", [])):
            anchor = f"test:{snake(struct_name)}_example_{index}"
            raw = json.dumps(example, indent=4)
            hashes = max(
                (len(m.group(0)) - 1 for m in re.finditer(r'"#+', raw)),
                default=0,
            )
            delim = "#" * (hashes + 1)
            out.append(f"    // {anchor}:start")
            out.append("    //   purpose: The schema example deserializes into the generated type,")
            out.append("    //            serializes back to the same object and fits the event budget.")
            out.append("    //   input:  the example from the schema")
            out.append("    //   output: assertions")
            out.append("    //   sideEffects: none")
            out.append(f"    // {anchor}:end")
            out.append("    #[test]")
            out.append(f"    fn {snake(struct_name)}_example_{index}() {{")
            out.append(f'        let example = r{delim}"{raw}"{delim};')
            out.append("        let value: serde_json::Value = serde_json::from_str(example).unwrap();")
            out.append(
                f"        let typed: {struct_name} = serde_json::from_value(value.clone()).unwrap();"
            )
            out.extend(value_asserts(struct_name, definition.get("properties", {})))
            out.append(
                "        assert_eq!(serde_json::to_value(&typed).unwrap(), value);"
            )
            out.append(
                "        assert!(serde_json::to_vec(&value).unwrap().len() <= MAX_EVENT_BYTES);"
            )
            out.append("    }")
            out.append("")
    out.append("}")
    out.append("")
    return "\n".join(out)


def main() -> int:
    schema_bytes = SCHEMA.read_bytes()
    schema = json.loads(schema_bytes)
    rendered = generate(schema_bytes, schema)
    if "--check" in sys.argv[1:]:
        current = OUTPUT.read_text() if OUTPUT.exists() else ""
        if current != rendered:
            print(
                f"gen-cards-matrix: {OUTPUT.relative_to(ROOT)} is out of date "
                f"with {SCHEMA.relative_to(ROOT)}",
                file=sys.stderr,
            )
            return 1
        print("gen-cards-matrix: generated = schema")
        return 0
    OUTPUT.write_text(rendered)
    print(f"gen-cards-matrix: wrote {OUTPUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
