//! `SetDefaults_ServiceAccountTokenProjection` (pkg/apis/core/v1/defaults.go:276),
//! reached from `SetObjectDefaults_Pod` (zz_generated.defaults.go:278).

use kubernetes_rs_common::defaults::default_volume_source_modes;
use kubernetes_rs_common::resources::PodSpec;

#[test]
fn projected_service_account_token_expiration_defaults_to_one_hour() {
    let mut spec: PodSpec = serde_json::from_value(serde_json::json!({
        "containers": [{"name": "c", "image": "i"}],
        "volumes": [{"name": "v", "projected": {"sources": [
            {"serviceAccountToken": {"path": "a"}},
            {"serviceAccountToken": {"path": "b", "expirationSeconds": 7200}},
            {"configMap": {"name": "cm"}}
        ]}}]
    }))
    .unwrap();
    default_volume_source_modes(&mut spec);
    let sources = spec.volumes.unwrap()[0]
        .projected
        .clone()
        .unwrap()
        .sources
        .unwrap();
    assert_eq!(
        sources[0]
            .service_account_token
            .as_ref()
            .unwrap()
            .expiration_seconds,
        Some(3600)
    );
    assert_eq!(
        sources[1]
            .service_account_token
            .as_ref()
            .unwrap()
            .expiration_seconds,
        Some(7200)
    );
    assert!(sources[2].service_account_token.is_none());
}
