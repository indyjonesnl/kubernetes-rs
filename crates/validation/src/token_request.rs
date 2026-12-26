//! `pkg/apis/authentication/validation/validation.go`.

use kubernetes_rs_validation_base::field::{Error, ErrorList, Path};

/// `ValidateTokenRequest` (validation.go:29-40) over the defaulted
/// `spec.expirationSeconds`.
pub fn validate_token_request(expiration_seconds: i64) -> ErrorList {
    let path = Path::new("spec").child("expirationSeconds");
    let mut errs = Vec::new();
    if expiration_seconds < 600 {
        errs.push(Error::invalid(
            &path,
            expiration_seconds,
            "may not specify a duration less than 10 minutes",
        ));
    }
    if expiration_seconds > (1_i64 << 32) {
        errs.push(Error::invalid(
            &path,
            expiration_seconds,
            "may not specify a duration larger than 2^32 seconds",
        ));
    }
    errs
}
