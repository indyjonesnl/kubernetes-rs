//! `k8s.io/apimachinery/pkg/util/resourceversion` (`resourceversion.go`, release-1.35).

/// `resourceversion.isWellFormed`: a positive integer with no leading zero.
fn is_well_formed(s: &str) -> bool {
    !s.is_empty() && !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit())
}

/// `resourceversion.CompareResourceVersion`: `-1`/`0`/`1`, or the
/// `InvalidResourceVersion` message for a malformed input.
pub fn compare_resource_version(a: &str, b: &str) -> Result<i32, String> {
    for rv in [a, b] {
        if !is_well_formed(rv) {
            return Err(format!("resource version is not well formed: {rv}"));
        }
    }
    // Shorter is less; equal length compares lexically.
    Ok(match a.len().cmp(&b.len()).then_with(|| a.cmp(b)) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Greater => 1,
    })
}
