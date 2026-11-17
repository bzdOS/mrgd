// START_AI_HEADER
// MODULE: src/cluster_psk_required.rs
// PURPOSE: Decision whether a node may start given cluster mode and the key-announcement PSK.
//          Cluster mode without a PSK is refused; single-node mode is unaffected. Pure: reads
//          nothing from the process, prints nothing, never echoes the PSK value.
// DEPENDENCIES: std only
// PUBLIC_API: keys_psk_or_refuse
// END_AI_HEADER

/// Returns the trimmed PSK to use, `Ok(None)` for single-node mode without one, or an error
/// text naming the variable (never its value) when cluster mode has no usable PSK.
pub fn keys_psk_or_refuse(cluster: bool, psk: Option<&str>) -> Result<Option<String>, String> {
    let psk = psk.map(str::trim).filter(|p| !p.is_empty());
    match (cluster, psk) {
        (_, Some(p)) => Ok(Some(p.to_string())),
        (false, None) => Ok(None),
        (true, None) => Err("refusing to start in cluster mode: MATRIX_HS_KEYS_PSK is not set \
             or empty, key announcements would travel unencrypted; set it to a shared secret"
            .to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::keys_psk_or_refuse;

    #[test]
    fn cluster_without_psk_is_refused_naming_variable_only() {
        for v in [None, Some(""), Some("   ")] {
            let e = keys_psk_or_refuse(true, v).unwrap_err();
            assert!(e.contains("MATRIX_HS_KEYS_PSK"));
            if let Some(s) = v {
                assert!(s.is_empty() || !e.contains(s));
            }
        }
    }

    #[test]
    fn cluster_with_psk_starts() {
        let got = keys_psk_or_refuse(true, Some(" test-psk-value ")).unwrap();
        assert_eq!(got.as_deref(), Some("test-psk-value"));
    }

    #[test]
    fn single_node_without_psk_starts() {
        assert_eq!(keys_psk_or_refuse(false, None).unwrap(), None);
        assert_eq!(keys_psk_or_refuse(false, Some("")).unwrap(), None);
    }
}
