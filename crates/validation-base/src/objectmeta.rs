//! Name helpers shared by the validators.
//! Upstream: `k8s.io/apimachinery/pkg/api/validation/objectmeta.go` (release-1.35).

use std::collections::HashMap;

use crate::field::{Error, ErrorList, Path};
use crate::metav1::{is_dns1123_label, is_dns1123_subdomain};

/// Upstream `maskTrailingDash`: when a trailing dash is present and the name
/// is longer than one character, drop the dash and append `'a'`. The off-by-
/// one `name[:len-2] + "a"` in Go is preserved here — replacing the trailing
/// dash with `'a'` and dropping the previous byte too. That oddity is part of
/// the upstream contract (a final `'-'` is always legal on generateName).
pub fn mask_trailing_dash(name: &str) -> String {
    if name.len() > 1 && name.ends_with('-') {
        // Go: name[:len(name)-2] + "a" — drops 2 bytes off the end then
        // appends 'a'. Replicate exactly.
        let mut s = name.to_string();
        s.pop();
        s.pop();
        s.push('a');
        s
    } else {
        name.to_string()
    }
}

/// Upstream `NameIsDNSSubdomain`. A [`ValidateNameFunc`] for names that must
/// be DNS subdomains.
pub fn name_is_dns_subdomain(name: &str, prefix: bool) -> Vec<String> {
    let name = if prefix {
        mask_trailing_dash(name)
    } else {
        name.to_string()
    };
    is_dns1123_subdomain(&name)
}

/// `validate.LongName` (apimachinery/pkg/api/validate/strfmt.go:68-77), the
/// name check of the declaratively validated kinds (ReplicationController,
/// DeviceClass) passed to `ValidateObjectMetaWithOpts`.
pub fn validate_long_name(fld_path: &Path, name: &str) -> ErrorList {
    crate::metav1::is_dns1123_subdomain_content(name)
        .into_iter()
        .map(|msg| {
            Error::invalid(fld_path, name.to_string(), msg).with_origin("format=k8s-long-name")
        })
        .collect()
}

/// Upstream `NameIsDNSLabel`. A [`ValidateNameFunc`] for names that must be
/// DNS-1123 labels.
pub fn name_is_dns_label(name: &str, prefix: bool) -> Vec<String> {
    let name = if prefix {
        mask_trailing_dash(name)
    } else {
        name.to_string()
    };
    is_dns1123_label(&name)
}

/// Total allowed byte size of all annotations on an object. Mirrors upstream
/// `TotalAnnotationSizeLimitB` (256 KiB).
pub const TOTAL_ANNOTATION_SIZE_LIMIT_B: usize = 256 * 1024;

/// Upstream `ValidateAnnotationsSize`. Returns an `Err` description when the
/// combined annotation byte size exceeds the limit, `None` otherwise.
pub fn validate_annotations_size(annotations: &HashMap<String, String>) -> Option<String> {
    let total: usize = annotations.iter().map(|(k, v)| k.len() + v.len()).sum();
    if total > TOTAL_ANNOTATION_SIZE_LIMIT_B {
        Some(format!(
            "annotations size {total} is larger than limit {TOTAL_ANNOTATION_SIZE_LIMIT_B}"
        ))
    } else {
        None
    }
}
