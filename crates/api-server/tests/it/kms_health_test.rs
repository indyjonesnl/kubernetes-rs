//! `addHealthChecksWithoutLivez` (apiserver/pkg/server/options/etcd.go): the
//! `kms-providers` check is on healthz and readyz, never on livez.

use kubernetes_rs_api_server::encryption_kms::{install_health_check, HealthProbe};
use kubernetes_rs_test_support::harness::TestApiServer;
use std::sync::Arc;

#[tokio::test]
async fn kms_providers_is_checked_on_healthz_and_readyz_only() {
    let s = TestApiServer::new();
    let (st, _, _, _) = s
        .send_with_headers("GET", "/healthz/kms-providers", &[], None)
        .await;
    assert_eq!(st.as_u16(), 404, "no encryption configuration");

    install_health_check(Vec::new(), true);
    for (path, status) in [
        ("/healthz/kms-providers", 200),
        ("/readyz/kms-providers", 200),
        ("/livez/kms-providers", 404),
    ] {
        let (st, _, _, _) = s.send_with_headers("GET", path, &[], None).await;
        assert_eq!(st.as_u16(), status, "{path}");
    }
}

/// KMS v1 without automatic reload: a check per plugin, not on livez either.
#[tokio::test]
async fn each_kms_v1_provider_has_its_own_check() {
    struct Healthy;
    impl HealthProbe for Healthy {
        fn check(&self) -> Result<(), String> {
            Ok(())
        }
    }
    let s = TestApiServer::new();
    install_health_check(vec![Arc::new(Healthy), Arc::new(Healthy)], false);
    for (path, status) in [
        ("/healthz/kms-provider-0", 200),
        ("/readyz/kms-provider-1", 200),
        ("/healthz/kms-providers", 404),
        ("/livez/kms-provider-0", 404),
    ] {
        let (st, _, _, _) = s.send_with_headers("GET", path, &[], None).await;
        assert_eq!(st.as_u16(), status, "{path}");
    }
}
