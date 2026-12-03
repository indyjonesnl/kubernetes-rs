//! Request/response mapping of the TokenRequest client
//! (client_builder_dynamic.go:200-218).

use chrono::{TimeZone, Utc};
use kubernetes_rs_controller_manager::controllers::sa_token_api::*;
use std::time::Duration;

#[test]
fn token_request_carries_only_the_expiration() {
    let tr = token_request(3600);
    let v = serde_json::to_value(&tr).unwrap();
    assert_eq!(v["spec"]["expirationSeconds"], 3600);
    assert_eq!(v["kind"], "TokenRequest");
    assert!(v["spec"].get("boundObjectRef").is_none());
}

#[test]
fn lifetime_is_expiration_minus_now_clamped() {
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    assert_eq!(
        lifetime_until("2026-01-01T01:00:00Z", now),
        Duration::from_secs(3600)
    );
    // Already expired or unparsable: zero (the source then pins to the minimum).
    assert_eq!(lifetime_until("2025-12-31T00:00:00Z", now), Duration::ZERO);
    assert_eq!(lifetime_until("", now), Duration::ZERO);
}
