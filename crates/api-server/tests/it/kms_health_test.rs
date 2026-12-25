//! `addHealthChecksWithoutLivez` (apiserver/pkg/server/options/etcd.go): the
//! `kms-providers` check is on healthz and readyz, never on livez.

use kubernetes_rs_api_server::encryption_kms::install_health_check;
use kubernetes_rs_test_support::harness::TestApiServer;

#[tokio::test]
async fn kms_providers_is_checked_on_healthz_and_readyz_only() {
    let s = TestApiServer::new();
    let (st, _, _, _) = s
        .send_with_headers("GET", "/healthz/kms-providers", &[], None)
        .await;
    assert_eq!(st.as_u16(), 404, "no encryption configuration");

    install_health_check(Vec::new());
    for (path, status) in [
        ("/healthz/kms-providers", 200),
        ("/readyz/kms-providers", 200),
        ("/livez/kms-providers", 404),
    ] {
        let (st, _, _, _) = s.send_with_headers("GET", path, &[], None).await;
        assert_eq!(st.as_u16(), status, "{path}");
    }
}
