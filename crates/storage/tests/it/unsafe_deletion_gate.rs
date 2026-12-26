//! `AllowUnsafeMalformedObjectDeletion` for one test. The registry is
//! process-wide, so a test that holds a [`Gate`] is `#[serial_test::serial]`.

/// The gate is on; dropping this puts it back to its default (off), as
/// `featuregatetesting.SetFeatureGateDuringTest` does.
pub struct Gate;

fn set(on: bool) {
    kubernetes_rs_common::feature_gates::set_from_map(&[(
        "AllowUnsafeMalformedObjectDeletion".to_string(),
        on,
    )])
    .unwrap()
}

pub fn enabled() -> Gate {
    set(true);
    Gate
}

impl Drop for Gate {
    fn drop(&mut self) {
        set(false);
    }
}
