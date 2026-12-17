// START_AI_HEADER
// MODULE: crates/hub-rooms/src/timestamps.rs
// PURPOSE: Source stamp of one journal line for the replay clock. The hub
//          journal stamps ts as "YYYY-MM-DD HH:MM" (older writers as epoch ms);
//          both resolve, otherwise every replayed line would fall back to the
//          replay clock and produce a restart burst of notices. Pure parsing.
// DEPENDENCIES: serde_json
// PUBLIC_API: parse_timestamp_ms, journal_line_ts
// END_AI_HEADER

use serde_json::Value;

// looks_like_timestamp:start
//   purpose: Shape check for hubd's "YYYY-MM-DD HH:MM" stamp (16 ASCII bytes,
//            digits and fixed separators) before slicing it.
//   input:  candidate string
//   output: true when the fixed shape matches
//   sideEffects: none
// looks_like_timestamp:end
fn looks_like_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 16 {
        return false;
    }
    let digit = |i: usize| b[i].is_ascii_digit();
    digit(0)
        && digit(1)
        && digit(2)
        && digit(3)
        && b[4] == b'-'
        && digit(5)
        && digit(6)
        && b[7] == b'-'
        && digit(8)
        && digit(9)
        && b[10] == b' '
        && digit(11)
        && digit(12)
        && b[13] == b':'
        && digit(14)
        && digit(15)
}

// parse_timestamp_ms:start
//   purpose: Inverse of the "YYYY-MM-DD HH:MM" hubd stamp: the unix-millis
//            value whose formatted form is the input, or None on a wrong shape
//            or an out-of-range field.
//   input:  ts string
//   output: Option<epoch ms>
//   sideEffects: none
// parse_timestamp_ms:end
pub fn parse_timestamp_ms(ts: &str) -> Option<u64> {
    if !looks_like_timestamp(ts) {
        return None;
    }
    let y: i64 = ts[0..4].parse().ok()?;
    let m: u32 = ts[5..7].parse().ok()?;
    let d: u32 = ts[8..10].parse().ok()?;
    let hh: i64 = ts[11..13].parse().ok()?;
    let mm: i64 = ts[14..16].parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    if !(0..=23).contains(&hh) || !(0..=59).contains(&mm) {
        return None;
    }
    // days from civil (Howard Hinnant inverse)
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) as u64 + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = (era as i64 * 146_097 + doe as i64 - 719_468) as i64;
    let secs = days * 86_400 + hh * 3600 + mm * 60;
    if secs < 0 {
        return None;
    }
    Some((secs as u64) * 1000)
}

// journal_line_ts:start
//   purpose: Source ts of one parsed journal line: numeric epoch ms or the
//            hubd string stamp. Only a line without a readable stamp stays on
//            the caller's fallback clock.
//   input:  parsed journal line JSON
//   output: Some(epoch ms) when the stamp parses, None otherwise
//   sideEffects: none
// journal_line_ts:end
pub fn journal_line_ts(parsed: &Value) -> Option<u64> {
    match parsed.get("ts") {
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => parse_timestamp_ms(s),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // test:string_stamp_resolves:start
    //   purpose: The hubd "YYYY-MM-DD HH:MM" stamp resolves to epoch ms.
    //   input:  {"ts":"2026-12-04 15:09"}
    //   output: Some(1_796_396_940_000)
    //   sideEffects: none
    // test:string_stamp_resolves:end
    #[test]
    fn string_stamp_resolves() {
        let line = json!({ "ts": "2026-12-04 15:09" });
        assert_eq!(journal_line_ts(&line), Some(1_796_396_940_000));
    }

    // test:numeric_stamp_resolves:start
    //   purpose: Older writers stamp epoch ms directly.
    //   input:  {"ts":1796396940123}
    //   output: Some(1_796_396_940_123)
    //   sideEffects: none
    // test:numeric_stamp_resolves:end
    #[test]
    fn numeric_stamp_resolves() {
        let line = json!({ "ts": 1_796_396_940_123u64 });
        assert_eq!(journal_line_ts(&line), Some(1_796_396_940_123));
    }

    // test:missing_or_malformed_stamp_is_none:start
    //   purpose: No stamp or a wrong shape stays on the caller's fallback.
    //   input:  {}; {"ts":"not-a-stamp"}
    //   output: None, None
    //   sideEffects: none
    // test:missing_or_malformed_stamp_is_none:end
    #[test]
    fn missing_or_malformed_stamp_is_none() {
        assert_eq!(journal_line_ts(&json!({})), None);
        assert_eq!(journal_line_ts(&json!({ "ts": "not-a-stamp" })), None);
    }
}
