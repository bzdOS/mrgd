// START_AI_HEADER
// MODULE: src/catchup_policy.rs
// PURPOSE: Pure catch-up size/cap policy helpers shared by cluster catch-up code
//          and always-compiled tests.
// PUBLIC_API: CATCHUP_MAX_RESPONSE_BYTES_DEFAULT, CATCHUP_OVERSIZED_MARKER,
//             catchup_oversized_refusal
// END_AI_HEADER

pub const CATCHUP_MAX_RESPONSE_BYTES_DEFAULT: usize = 4 * 1024 * 1024;
pub const CATCHUP_OVERSIZED_MARKER: &[u8] = b"CATCHUP_OVERSIZED_RESPONSE";

// catchup_oversized_refusal:start
//   purpose: Decide whether a catch-up reply body must be refused for size.
//            Returns the explicit refusal marker when the body exceeds the cap or
//            is already the oversized marker; None when the body is acceptable.
//            A zero max_response_bytes disables the size cap.
//   input:  bytes — reply payload; max_response_bytes — 0 disables the cap
//   output: Option<&'static [u8]> — Some(marker) on refusal, None on accept
//   sideEffects: none
// catchup_oversized_refusal:end
pub fn catchup_oversized_refusal(
    bytes: &[u8],
    max_response_bytes: usize,
) -> Option<&'static [u8]> {
    if bytes == CATCHUP_OVERSIZED_MARKER {
        return Some(CATCHUP_OVERSIZED_MARKER);
    }
    if max_response_bytes > 0 && bytes.len() > max_response_bytes {
        return Some(CATCHUP_OVERSIZED_MARKER);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catchup_cap_oversized_refused() {
        let oversized = vec![0u8; 128];
        let refused = catchup_oversized_refusal(&oversized, 64);
        assert_eq!(
            refused,
            Some(CATCHUP_OVERSIZED_MARKER),
            "oversized catch-up response must be refused explicitly with marker"
        );

        let marker = CATCHUP_OVERSIZED_MARKER.to_vec();
        let refused_marker = catchup_oversized_refusal(&marker, 1024);
        assert_eq!(
            refused_marker,
            Some(CATCHUP_OVERSIZED_MARKER),
            "explicit oversized marker must be refused, never parsed as content"
        );

        let ok = catchup_oversized_refusal(&[1, 2, 3], 64);
        assert_eq!(ok, None, "small response should pass");
    }
}
