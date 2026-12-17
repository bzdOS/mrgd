// zenoh_prefix_scope:start
//   purpose: Scope a default key base by the isolation prefix (MATRIX_HS_ZENOH_PREFIX).
//            The prefix's first path segment is the isolation namespace: it replaces
//            the base's first segment and the family path is kept
//            ("mrgd/matrix/keys" with prefix "mrgd-e1223/..." -> "mrgd-e1223/matrix/keys").
//            A base already rooted in that namespace is returned unchanged, so a
//            deployment that sets the per-family prefixes explicitly keeps them.
//            With the env unset or empty the base is returned unchanged.
//   input:  base — default key base (e.g. "mrgd/matrix/keys")
//   output: String — scoped base
//   sideEffects: none
// zenoh_prefix_scope:end
pub fn scope_base(base: &str) -> String {
    let isolation = match std::env::var("MATRIX_HS_ZENOH_PREFIX") {
        Ok(p) if !p.is_empty() => p,
        _ => return base.to_string(),
    };
    scope_with(base, &isolation)
}

fn scope_with(base: &str, isolation: &str) -> String {
    let root = isolation.split('/').next().unwrap_or(isolation);
    match base.split_once('/') {
        Some((first, rest)) if first != root => format!("{root}/{rest}"),
        None if base != root => root.to_string(),
        _ => base.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::scope_with;

    #[test]
    fn re_roots_an_unscoped_base() {
        assert_eq!(
            scope_with("mrgd/matrix/keys", "mrgd-e1223/matrix/room"),
            "mrgd-e1223/matrix/keys"
        );
        assert_eq!(
            scope_with("mrgd/coupling/barrier", "mrgd-e1223/matrix/room"),
            "mrgd-e1223/coupling/barrier"
        );
    }

    #[test]
    fn keeps_a_base_in_the_same_namespace() {
        assert_eq!(
            scope_with("mrgd/torlong/keys", "mrgd/torlong/room"),
            "mrgd/torlong/keys"
        );
        assert_eq!(
            scope_with("mrgd-e1223/matrix/keys", "mrgd-e1223/matrix/room"),
            "mrgd-e1223/matrix/keys"
        );
    }

    #[test]
    fn single_segment_base_takes_the_namespace() {
        assert_eq!(scope_with("mrgd", "mrgd-e1223/room"), "mrgd-e1223");
        assert_eq!(scope_with("mrgd", "mrgd/room"), "mrgd");
    }
}
