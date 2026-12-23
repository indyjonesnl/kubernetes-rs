//! `/debug/api_priority_and_fairness/*` on the kube-apiserver router.
//!
//! Upstream: `apf_controller_debug.go` `Install(c, pathRecorderMux)` takes the
//! controller as an argument and registers `UnlistedHandleFunc` routes, so the
//! dump source is per server and the routes go through the normal handler
//! chain (authentication, authorization of the non-resource URL).

use std::sync::Arc;

use kubernetes_rs_api_server::flow_control_debug::{
    ApfDebug, DUMP_PRIORITY_LEVELS_PATH, DUMP_QUEUES_PATH,
};
use kubernetes_rs_common::authz::AlwaysDenyAuthorizer;
use kubernetes_rs_test_support::harness::TestApiServer;

struct Fixed(&'static str);

impl ApfDebug for Fixed {
    fn dump_priority_levels(&self) -> String {
        format!("levels {}", self.0)
    }
    fn dump_queues(&self) -> String {
        format!("queues {}", self.0)
    }
    fn dump_requests(&self, include_request_details: bool) -> String {
        format!("requests {} {include_request_details}", self.0)
    }
}

/// `len(r.URL.Query().Get(queryIncludeRequestDetails)) > 0`.
#[tokio::test]
async fn dump_requests_reads_include_request_details() {
    let api = TestApiServer::builder()
        .apf_debug(Arc::new(Fixed("a")))
        .build();
    let p = kubernetes_rs_api_server::flow_control_debug::DUMP_REQUESTS_PATH;
    for (q, want) in [
        ("", "false"),
        ("?includeRequestDetails=1", "true"),
        ("?includeRequestDetails=", "false"),
    ] {
        let (status, body, _) = api.send_raw("GET", &format!("{p}{q}"), None, None).await;
        assert_eq!(status.as_u16(), 200);
        assert_eq!(
            String::from_utf8(body).unwrap(),
            format!("requests a {want}")
        );
    }
}

fn text(body: Vec<u8>) -> String {
    String::from_utf8(body).unwrap()
}

#[tokio::test]
async fn routes_serve_the_injected_dumps() {
    let api = TestApiServer::builder()
        .apf_debug(Arc::new(Fixed("a")))
        .build();
    let (status, body, _) = api
        .send_raw("GET", DUMP_PRIORITY_LEVELS_PATH, None, None)
        .await;
    assert_eq!(status.as_u16(), 200);
    assert_eq!(text(body), "levels a");
    let (status, body, _) = api.send_raw("GET", DUMP_QUEUES_PATH, None, None).await;
    assert_eq!(status.as_u16(), 200);
    assert_eq!(text(body), "queues a");
}

/// `c.FlowControl == nil`: nothing is installed.
#[tokio::test]
async fn routes_absent_when_flow_control_is_off() {
    let api = TestApiServer::new();
    assert_eq!(api.get(DUMP_PRIORITY_LEVELS_PATH).await.0.as_u16(), 404);
    assert_eq!(api.get(DUMP_QUEUES_PATH).await.0.as_u16(), 404);
}

/// Two servers in one process keep their own state (no process-global).
#[tokio::test]
async fn two_instances_do_not_share_state() {
    let a = TestApiServer::builder()
        .apf_debug(Arc::new(Fixed("a")))
        .build();
    let b = TestApiServer::builder()
        .apf_debug(Arc::new(Fixed("b")))
        .build();
    let plain = TestApiServer::new();
    let (_, body, _) = b
        .send_raw("GET", DUMP_PRIORITY_LEVELS_PATH, None, None)
        .await;
    assert_eq!(text(body), "levels b");
    let (_, body, _) = a
        .send_raw("GET", DUMP_PRIORITY_LEVELS_PATH, None, None)
        .await;
    assert_eq!(text(body), "levels a");
    assert_eq!(plain.get(DUMP_QUEUES_PATH).await.0.as_u16(), 404);
}

/// The routes are authorized non-resource URLs, not exempt.
#[tokio::test]
async fn routes_are_authorized_not_exempt() {
    let api = TestApiServer::builder()
        .apf_debug(Arc::new(Fixed("a")))
        .authorizer(Arc::new(AlwaysDenyAuthorizer))
        .build();
    assert_eq!(api.get(DUMP_PRIORITY_LEVELS_PATH).await.0.as_u16(), 403);
    assert_eq!(api.get(DUMP_QUEUES_PATH).await.0.as_u16(), 403);
}

/// Through the real authn + RBAC pipeline an anonymous caller has no
/// `nonResourceURLs` rule for `/debug/api_priority_and_fairness/*`.
#[tokio::test]
async fn anonymous_is_refused_under_rbac() {
    let api = TestApiServer::builder()
        .apf_debug(Arc::new(Fixed("a")))
        .no_client_credentials()
        .rbac()
        .build();
    let (status, _, _) = api
        .send_raw("GET", DUMP_PRIORITY_LEVELS_PATH, None, None)
        .await;
    assert!(
        matches!(status.as_u16(), 401 | 403),
        "anonymous got {status}"
    );
}
