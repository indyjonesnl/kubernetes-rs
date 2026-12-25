//! `healthz.InstallPathHandlerWithHealthyFunc` (apiserver/pkg/server/healthz/
//! healthz.go) registers with `PathRecorderMux.Handle`, whose `pathHandler`
//! never looks at the method: every method runs the checks.

use kubernetes_rs_test_support::harness::TestApiServer;

#[tokio::test]
async fn health_endpoints_answer_every_method() {
    let s = TestApiServer::new();
    for path in [
        "/healthz",
        "/healthz/ping",
        "/livez",
        "/livez/ping",
        "/readyz/ping",
    ] {
        for method in ["POST", "PUT", "PATCH", "DELETE", "OPTIONS"] {
            let (st, _, body, _) = s.send_with_headers(method, path, &[], None).await;
            assert_eq!(st.as_u16(), 200, "{method} {path}");
            assert_eq!(String::from_utf8(body).unwrap(), "ok", "{method} {path}");
        }
    }
}
