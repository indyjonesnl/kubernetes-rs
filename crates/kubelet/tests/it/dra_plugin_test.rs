//! Port of `pkg/kubelet/cm/dra/plugin/registration_test.go`
//! (`TestRegistrationHandler`, registration half) and `dra_plugin_test.go`
//! (`TestGetDRAPlugin`, `TestGRPCMethods`, `TestGRPCWithTimeoutEnforced`,
//! `TestGRPCConnIsReused`), with a fake DRA driver (a real gRPC server on a
//! unix socket) in the role of `fakeGRPCServer`.

use kubernetes_rs_kubelet::dra_plugin::{
    v1, v1beta1, validate_supported_services, DraPluginManager, DEFAULT_CLIENT_CALL_TIMEOUT,
    DRA_PLUGIN_SERVICE_V1, DRA_PLUGIN_SERVICE_V1BETA1,
};
use kubernetes_rs_kubelet::pluginmanager::cache::PluginHandler;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tonic::{Request, Response, Status};

/// `fakeGRPCServer`, serving the v1 service.
#[derive(Clone, Default)]
struct FakeV1 {
    /// `timeoutFakeGRPCServer`: when set, `NodePrepareResources` blocks until
    /// notified and records that the request carried a deadline.
    block: Option<Arc<Notify>>,
    saw_deadline: Arc<std::sync::atomic::AtomicBool>,
}

#[tonic::async_trait]
impl v1::dra_plugin_server::DraPlugin for FakeV1 {
    async fn node_prepare_resources(
        &self,
        request: Request<v1::NodePrepareResourcesRequest>,
    ) -> Result<Response<v1::NodePrepareResourcesResponse>, Status> {
        if let Some(block) = &self.block {
            self.saw_deadline.store(
                request.metadata().get("grpc-timeout").is_some(),
                std::sync::atomic::Ordering::SeqCst,
            );
            block.notified().await;
            return Ok(Response::new(Default::default()));
        }
        Ok(Response::new(v1::NodePrepareResourcesResponse {
            claims: [(
                "claim-uid".to_string(),
                v1::NodePrepareResourceResponse {
                    devices: vec![v1::Device {
                        request_names: vec!["test-request".into()],
                        cdi_device_ids: vec!["test-cdi-id".into()],
                        share_id: Some("share".into()),
                        ..Default::default()
                    }],
                    error: String::new(),
                },
            )]
            .into(),
        }))
    }

    async fn node_unprepare_resources(
        &self,
        _request: Request<v1::NodeUnprepareResourcesRequest>,
    ) -> Result<Response<v1::NodeUnprepareResourcesResponse>, Status> {
        Ok(Response::new(Default::default()))
    }
}

/// The same driver, serving only the v1beta1 service.
#[derive(Clone, Default)]
struct FakeV1Beta1;

#[tonic::async_trait]
impl v1beta1::dra_plugin_server::DraPlugin for FakeV1Beta1 {
    async fn node_prepare_resources(
        &self,
        request: Request<v1beta1::NodePrepareResourcesRequest>,
    ) -> Result<Response<v1beta1::NodePrepareResourcesResponse>, Status> {
        // Echo the claim name back as the request name.
        let claims = request
            .into_inner()
            .claims
            .into_iter()
            .map(|c| {
                (
                    c.uid,
                    v1beta1::NodePrepareResourceResponse {
                        devices: vec![v1beta1::Device {
                            request_names: vec![c.name],
                            pool_name: "pool".into(),
                            device_name: "dev".into(),
                            cdi_device_ids: vec!["test-cdi-id".into()],
                        }],
                        error: String::new(),
                    },
                )
            })
            .collect();
        Ok(Response::new(v1beta1::NodePrepareResourcesResponse {
            claims,
        }))
    }

    async fn node_unprepare_resources(
        &self,
        request: Request<v1beta1::NodeUnprepareResourcesRequest>,
    ) -> Result<Response<v1beta1::NodeUnprepareResourcesResponse>, Status> {
        let claims = request
            .into_inner()
            .claims
            .into_iter()
            .map(|c| {
                (
                    c.uid,
                    v1beta1::NodeUnprepareResourceResponse {
                        error: "unprepare failed".into(),
                    },
                )
            })
            .collect();
        Ok(Response::new(v1beta1::NodeUnprepareResourcesResponse {
            claims,
        }))
    }
}

fn listen(socket: &Path) -> tokio_stream::wrappers::UnixListenerStream {
    tokio_stream::wrappers::UnixListenerStream::new(tokio::net::UnixListener::bind(socket).unwrap())
}

fn serve_v1(fake: FakeV1, socket: &Path) -> tokio::task::JoinHandle<()> {
    let incoming = listen(socket);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(v1::dra_plugin_server::DraPluginServer::new(fake))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    })
}

fn serve_v1beta1(socket: &Path) -> tokio::task::JoinHandle<()> {
    let incoming = listen(socket);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(v1beta1::dra_plugin_server::DraPluginServer::new(
                FakeV1Beta1,
            ))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    })
}

fn svc(s: &[&str]) -> Vec<String> {
    s.iter().map(|s| s.to_string()).collect()
}

fn claim_req() -> v1::NodePrepareResourcesRequest {
    v1::NodePrepareResourcesRequest {
        claims: vec![v1::Claim {
            namespace: "dummy-namespace".into(),
            uid: "dummy-uid".into(),
            name: "dummy-claim".into(),
        }],
    }
}

/// `TestRegistrationHandler`: the table of supported-service lists.
#[tokio::test]
async fn registration_validates_supported_services() {
    let tmp = tempfile::tempdir().unwrap();
    let endpoint_a = tmp.path().join("a.sock").to_str().unwrap().to_string();
    let endpoint_b = tmp.path().join("b.sock").to_str().unwrap().to_string();
    let _a = serve_v1(FakeV1::default(), Path::new(&endpoint_a));
    let _b = serve_v1(FakeV1::default(), Path::new(&endpoint_b));

    // (description, driver, supported services, expected chosen service)
    let cases: Vec<(&str, &str, Vec<String>, Option<&str>)> = vec![
        ("no-services", "pluginB", vec![], None),
        (
            "current-service",
            "pluginB",
            svc(&[DRA_PLUGIN_SERVICE_V1]),
            Some(DRA_PLUGIN_SERVICE_V1),
        ),
        (
            "two-services",
            "pluginB",
            svc(&[DRA_PLUGIN_SERVICE_V1, "v1alpha1.NodeHealth"]),
            Some(DRA_PLUGIN_SERVICE_V1),
        ),
        (
            "old-service",
            "pluginB",
            svc(&[DRA_PLUGIN_SERVICE_V1BETA1]),
            Some(DRA_PLUGIN_SERVICE_V1BETA1),
        ),
        // Legacy behavior of picking v1alpha4 is no longer supported.
        ("version", "pluginB", svc(&["1.0.0"]), None),
        (
            "replace",
            "pluginA",
            svc(&[DRA_PLUGIN_SERVICE_V1]),
            Some(DRA_PLUGIN_SERVICE_V1),
        ),
    ];
    for (description, driver, services, chosen) in cases {
        let mgr = DraPluginManager::new();
        // Simulate one existing plugin A.
        mgr.register_plugin("pluginA", &endpoint_a, &svc(&[DRA_PLUGIN_SERVICE_V1]), None)
            .await
            .unwrap();

        let validated = mgr.validate_plugin(driver, &endpoint_b, &services);
        assert_eq!(validated.is_ok(), chosen.is_some(), "{description}");
        if validated.is_err() {
            assert!(mgr.get(driver).is_none() || driver == "pluginA");
            let err = mgr
                .register_plugin(driver, &endpoint_b, &services, None)
                .await
                .unwrap_err();
            assert!(
                err.contains(&format!(
                    "invalid supported gRPC versions of DRA driver plugin {driver} at endpoint {endpoint_b}"
                )),
                "{description}: {err}"
            );
            continue;
        }
        if driver != "pluginA" {
            assert!(
                mgr.get(driver).is_none(),
                "{description}: not registered yet"
            );
        }
        mgr.register_plugin(driver, &endpoint_b, &services, None)
            .await
            .unwrap();
        let plugin = mgr.get(driver).expect("plugin should be registered");
        assert_eq!(plugin.driver_name(), driver, "{description}");
        assert_eq!(plugin.endpoint(), endpoint_b, "{description}");
        assert_eq!(Some(plugin.chosen_service()), chosen, "{description}");

        // Deregistering twice: the second call is a nop.
        mgr.deregister_plugin(driver, &endpoint_b).await;
        mgr.deregister_plugin(driver, &endpoint_b).await;
        if driver != "pluginA" {
            assert!(mgr.get(driver).is_none(), "{description}: removed");
        }
    }
}

#[test]
fn validate_supported_services_picks_first_supported_in_plugin_order() {
    assert_eq!(
        validate_supported_services(&svc(&[
            "x",
            DRA_PLUGIN_SERVICE_V1BETA1,
            DRA_PLUGIN_SERVICE_V1
        ]))
        .unwrap(),
        DRA_PLUGIN_SERVICE_V1BETA1
    );
    let err = validate_supported_services(&[]).unwrap_err();
    assert_eq!(
        err,
        "empty list of supported gRPC services (aka supported versions)"
    );
    let err = validate_supported_services(&svc(&["1.0.0"])).unwrap_err();
    assert!(
        err.starts_with("none of services supported by the plugin"),
        "{err}"
    );
}

/// One plugin instance cannot hijack the endpoint of another instance.
#[tokio::test]
async fn registering_the_same_endpoint_twice_fails() {
    let mgr = DraPluginManager::new();
    mgr.register_plugin("d", "/tmp/x.sock", &svc(&[DRA_PLUGIN_SERVICE_V1]), None)
        .await
        .unwrap();
    let err = mgr
        .register_plugin("d", "/tmp/x.sock", &svc(&[DRA_PLUGIN_SERVICE_V1]), None)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "endpoint /tmp/x.sock already registered for DRA driver plugin d"
    );
    // The most recently added plugin wins `get`.
    mgr.register_plugin("d", "/tmp/y.sock", &svc(&[DRA_PLUGIN_SERVICE_V1]), None)
        .await
        .unwrap();
    assert_eq!(mgr.get("d").unwrap().endpoint(), "/tmp/y.sock");
    mgr.remove("d", "/tmp/y.sock");
    assert_eq!(mgr.get("d").unwrap().endpoint(), "/tmp/x.sock");
}

/// `TestGetDRAPlugin`.
#[tokio::test]
async fn get_plugin() {
    let mgr = DraPluginManager::new();
    assert_eq!(mgr.get_plugin("").unwrap_err(), "DRA driver name is empty");
    assert_eq!(
        mgr.get_plugin("driver-name-not-found-in-the-list")
            .unwrap_err(),
        "DRA driver driver-name-not-found-in-the-list is not registered"
    );
    mgr.add(
        "dummy-driver",
        "/tmp/dra.sock",
        "",
        DEFAULT_CLIENT_CALL_TIMEOUT,
    )
    .unwrap();
    assert!(mgr.get_plugin("dummy-driver").is_ok());
}

/// `TestGRPCMethods`.
#[tokio::test]
async fn grpc_methods() {
    // (description, served service, chosen service, expected error substring)
    let cases = [
        (
            "v1beta1",
            DRA_PLUGIN_SERVICE_V1BETA1,
            DRA_PLUGIN_SERVICE_V1BETA1,
            "",
        ),
        ("v1", DRA_PLUGIN_SERVICE_V1, DRA_PLUGIN_SERVICE_V1, ""),
        // In practice, such a mismatch between plugin and kubelet should not happen.
        (
            "mismatch",
            DRA_PLUGIN_SERVICE_V1,
            DRA_PLUGIN_SERVICE_V1BETA1,
            "Unimplemented",
        ),
        // In practice, kubelet wouldn't choose an invalid service.
        (
            "internal-error",
            DRA_PLUGIN_SERVICE_V1,
            "some-other-service",
            "unsupported chosen service",
        ),
    ];
    for (description, served, chosen, expect_error) in cases {
        let tmp = tempfile::tempdir().unwrap();
        let socket = tmp.path().join("dra.sock");
        let _server = if served == DRA_PLUGIN_SERVICE_V1 {
            serve_v1(FakeV1::default(), &socket)
        } else {
            serve_v1beta1(&socket)
        };
        let mgr = DraPluginManager::new();
        mgr.add(
            "dummy-driver",
            socket.to_str().unwrap(),
            chosen,
            DEFAULT_CLIENT_CALL_TIMEOUT,
        )
        .unwrap();
        let plugin = mgr.get_plugin("dummy-driver").unwrap();

        let prepare = plugin.node_prepare_resources(claim_req()).await;
        let unprepare = plugin
            .node_unprepare_resources(v1::NodeUnprepareResourcesRequest {
                claims: claim_req().claims,
            })
            .await;
        if expect_error.is_empty() {
            let resp = prepare.unwrap_or_else(|e| panic!("{description}: {e}"));
            assert!(!resp.claims.is_empty(), "{description}");
            unprepare.unwrap_or_else(|e| panic!("{description}: {e}"));
        } else {
            for err in [prepare.err().unwrap(), unprepare.err().unwrap()] {
                assert!(
                    format!("{err:?} {err}").contains(expect_error),
                    "{description}: {err:?}"
                );
            }
        }
    }
}

/// v1 messages pass through unchanged (including `share_id`).
#[tokio::test]
async fn v1_prepare_response_is_returned_as_is() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("dra.sock");
    let _server = serve_v1(FakeV1::default(), &socket);
    let mgr = DraPluginManager::new();
    mgr.add(
        "d",
        socket.to_str().unwrap(),
        DRA_PLUGIN_SERVICE_V1,
        DEFAULT_CLIENT_CALL_TIMEOUT,
    )
    .unwrap();
    let resp = mgr
        .get_plugin("d")
        .unwrap()
        .node_prepare_resources(claim_req())
        .await
        .unwrap();
    let dev = &resp.claims["claim-uid"].devices[0];
    assert_eq!(dev.request_names, ["test-request"]);
    assert_eq!(dev.cdi_device_ids, ["test-cdi-id"]);
    assert_eq!(dev.share_id.as_deref(), Some("share"));
}

/// `V1Beta1ClientWrapper`: requests are converted to v1beta1 and responses
/// back to v1.
#[tokio::test]
async fn v1beta1_plugin_is_called_through_conversion() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("dra.sock");
    let _server = serve_v1beta1(&socket);
    let mgr = DraPluginManager::new();
    mgr.add(
        "d",
        socket.to_str().unwrap(),
        DRA_PLUGIN_SERVICE_V1BETA1,
        DEFAULT_CLIENT_CALL_TIMEOUT,
    )
    .unwrap();
    let plugin = mgr.get_plugin("d").unwrap();

    let resp = plugin.node_prepare_resources(claim_req()).await.unwrap();
    let dev = &resp.claims["dummy-uid"].devices[0];
    assert_eq!(dev.request_names, ["dummy-claim"]);
    assert_eq!(dev.pool_name, "pool");
    assert_eq!(dev.device_name, "dev");
    assert_eq!(dev.cdi_device_ids, ["test-cdi-id"]);
    assert_eq!(dev.share_id, None);

    let resp = plugin
        .node_unprepare_resources(v1::NodeUnprepareResourcesRequest {
            claims: claim_req().claims,
        })
        .await
        .unwrap();
    assert_eq!(resp.claims["dummy-uid"].error, "unprepare failed");
}

/// `TestGRPCConnIsReused`: concurrent calls share the plugin's one connection.
#[tokio::test]
async fn concurrent_calls_share_the_plugin_connection() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("dra.sock");
    let _server = serve_v1(FakeV1::default(), &socket);
    let mgr = Arc::new(DraPluginManager::new());
    mgr.add(
        "dummy-driver",
        socket.to_str().unwrap(),
        DRA_PLUGIN_SERVICE_V1,
        DEFAULT_CLIENT_CALL_TIMEOUT,
    )
    .unwrap();
    let mut calls = Vec::new();
    for _ in 0..2 {
        let mgr = mgr.clone();
        calls.push(tokio::spawn(async move {
            mgr.get_plugin("dummy-driver")
                .unwrap()
                .node_prepare_resources(claim_req())
                .await
        }));
    }
    for call in calls {
        call.await.unwrap().unwrap();
    }
}

/// `TestGRPCWithTimeoutEnforced`: a blocked driver makes the call fail with
/// `DeadlineExceeded` after the plugin's client call timeout, and the request
/// carried a deadline.
#[tokio::test]
async fn grpc_call_timeout_is_enforced() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("dra.sock");
    let block = Arc::new(Notify::new());
    let fake = FakeV1 {
        block: Some(block.clone()),
        ..Default::default()
    };
    let saw_deadline = fake.saw_deadline.clone();
    let _server = serve_v1(fake, &socket);

    let timeout = Duration::from_secs(1);
    let mgr = DraPluginManager::new();
    mgr.add(
        "dummy-driver",
        socket.to_str().unwrap(),
        DRA_PLUGIN_SERVICE_V1,
        timeout,
    )
    .unwrap();
    let plugin = mgr.get_plugin("dummy-driver").unwrap();

    // At most 3*timeout to account for flakes in CI.
    let err = tokio::time::timeout(3 * timeout, plugin.node_prepare_resources(claim_req()))
        .await
        .expect("expected the grpc caller to return after the timeout had elapsed")
        .expect_err("expected the grpc method to return an error");
    assert_eq!(err.code(), tonic::Code::DeadlineExceeded, "{err:?}");
    block.notify_one();
    assert!(
        saw_deadline.load(std::sync::atomic::Ordering::SeqCst),
        "expected the request to carry a deadline"
    );
}

/// `RegisterPlugin(..., nil)` uses `defaultClientCallTimeout`, a non-nil
/// timeout overrides it.
#[tokio::test]
async fn register_plugin_client_timeout() {
    let mgr = DraPluginManager::new();
    mgr.register_plugin("d", "/tmp/a.sock", &svc(&[DRA_PLUGIN_SERVICE_V1]), None)
        .await
        .unwrap();
    assert_eq!(
        mgr.get("d").unwrap().client_call_timeout(),
        DEFAULT_CLIENT_CALL_TIMEOUT
    );
    mgr.register_plugin(
        "d",
        "/tmp/b.sock",
        &svc(&[DRA_PLUGIN_SERVICE_V1]),
        Some(Duration::from_secs(3)),
    )
    .await
    .unwrap();
    assert_eq!(
        mgr.get("d").unwrap().client_call_timeout(),
        Duration::from_secs(3)
    );
    assert_eq!(DEFAULT_CLIENT_CALL_TIMEOUT, Duration::from_secs(45));
}

/// Poll `cond` until it holds (the connection monitor reconnects every second).
async fn eventually(what: &str, cond: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `DRAPluginManager.get` (dra_plugin_manager.go:284-311) prefers the newest
/// plugin whose connection is up, and falls back to the newest registered one
/// only when none is connected: a newer plugin that has not connected yet (a
/// rolling upgrade) must not shadow the older, healthy instance.
#[tokio::test]
async fn get_prefers_connected_plugin() {
    let tmp = tempfile::tempdir().unwrap();
    let socket_a = tmp.path().join("a.sock");
    let socket_b = tmp.path().join("b.sock");
    let endpoint_a = socket_a.to_str().unwrap().to_string();
    let endpoint_b = socket_b.to_str().unwrap().to_string();
    let services = svc(&[DRA_PLUGIN_SERVICE_V1]);

    let mgr = DraPluginManager::new();
    let _server_a = serve_v1(FakeV1::default(), &socket_a);
    mgr.register_plugin("d", &endpoint_a, &services, None)
        .await
        .unwrap();
    // B registers but nothing listens on its socket yet.
    mgr.register_plugin("d", &endpoint_b, &services, None)
        .await
        .unwrap();

    // The connection is established without any call being made
    // (`conn.Connect()`), and A is preferred over the newer, unconnected B.
    eventually("plugin A connects", || {
        mgr.get("d").is_some_and(|p| p.connected())
    })
    .await;
    assert_eq!(mgr.get("d").unwrap().endpoint(), endpoint_a);

    // B comes up: it is connected and the newest, so it takes over.
    let _server_b = serve_v1(FakeV1::default(), &socket_b);
    eventually("plugin B takes over", || {
        mgr.get("d").is_some_and(|p| p.endpoint() == endpoint_b)
    })
    .await;
    assert!(mgr.get("d").unwrap().connected());

    // With B deregistered, A is again the only (and connected) plugin.
    mgr.deregister_plugin("d", &endpoint_b).await;
    assert_eq!(mgr.get("d").unwrap().endpoint(), endpoint_a);
}

/// `get` falls back to the newest plugin when none is connected
/// ("No plugin connected, using latest one").
#[tokio::test]
async fn get_falls_back_to_latest_when_none_connected() {
    let tmp = tempfile::tempdir().unwrap();
    let endpoint_a = tmp.path().join("a.sock").to_str().unwrap().to_string();
    let endpoint_b = tmp.path().join("b.sock").to_str().unwrap().to_string();
    let services = svc(&[DRA_PLUGIN_SERVICE_V1]);
    let mgr = DraPluginManager::new();
    mgr.register_plugin("d", &endpoint_a, &services, None)
        .await
        .unwrap();
    mgr.register_plugin("d", &endpoint_b, &services, None)
        .await
        .unwrap();
    let plugin = mgr.get("d").unwrap();
    assert!(!plugin.connected());
    assert_eq!(plugin.endpoint(), endpoint_b);
}
