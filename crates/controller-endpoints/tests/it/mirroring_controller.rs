//! Port of endpointslicemirroring_controller_test.go, and the conformance spec
//! test/e2e/network/endpointslicemirroring.go driven through the running
//! controller.

use kubernetes_rs_common::resources::{EndpointSlice, Endpoints, Service};
use kubernetes_rs_controller_endpoints::endpointslicemirroring::{
    utils::should_mirror, EndpointSliceMirroringController,
};
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const MANAGED_BY: &str = "endpointslicemirroring-controller.k8s.io";

fn endpoints(metadata: Value, addresses: usize) -> Endpoints {
    let ips: Vec<Value> = (0..addresses)
        .map(|i| json!({"ip": format!("10.0.{}.{}", i / 250, i % 250 + 1)}))
        .collect();
    let mut base = json!({"name": "ep", "namespace": "ns"});
    for (k, v) in metadata.as_object().into_iter().flatten() {
        base[k] = v.clone();
    }
    serde_json::from_value(
        json!({"apiVersion": "v1", "kind": "Endpoints", "metadata": base,
        "subsets": [{"ports": [{"port": 80}], "addresses": ips}]}),
    )
    .unwrap()
}

fn service(selector: Option<Value>) -> Service {
    let mut spec = json!({"ports": [{"name": "example", "port": 80, "protocol": "TCP"}]});
    if let Some(selector) = selector {
        spec["selector"] = selector;
    }
    serde_json::from_value(json!({"apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "ep", "namespace": "ns"}, "spec": spec}))
    .unwrap()
}

fn existing(managed_by: &str) -> EndpointSlice {
    serde_json::from_value(
        json!({"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": {"name": "ep-old", "namespace": "ns", "labels": {
            "kubernetes.io/service-name": "ep",
            "endpointslice.kubernetes.io/managed-by": managed_by}},
        "addressType": "IPv4", "ports": [], "endpoints": []}),
    )
    .unwrap()
}

async fn slices(storage: &MemoryStorage) -> Vec<EndpointSlice> {
    storage
        .list(&build_prefix("endpointslices", Some("ns")))
        .await
        .unwrap()
}

/// (name, Endpoints, Service, existing slice manager, slices after)
type SyncCase<'a> = (&'a str, Endpoints, Option<Service>, Option<&'a str>, usize);

/// `TestSyncEndpoints`.
#[tokio::test]
async fn sync_endpoints_table() {
    let skip = |v: &str| json!({"labels": {"endpointslice.kubernetes.io/skip-mirror": v}});
    let leader = json!({"annotations": {"control-plane.alpha.kubernetes.io/leader": "x"}});
    let cases: Vec<SyncCase> = vec![
        (
            "no addresses",
            endpoints(json!({}), 0),
            Some(service(None)),
            None,
            0,
        ),
        (
            "skip-mirror true",
            endpoints(skip("true"), 1),
            Some(service(None)),
            None,
            0,
        ),
        (
            "skip-mirror false",
            endpoints(skip("false"), 1),
            Some(service(None)),
            None,
            1,
        ),
        (
            "leader election",
            endpoints(leader, 1),
            Some(service(None)),
            None,
            0,
        ),
        ("no Service", endpoints(json!({}), 1), None, None, 0),
        (
            "selector",
            endpoints(json!({}), 1),
            Some(service(Some(json!({"a": "b"})))),
            None,
            0,
        ),
        (
            "empty selector",
            endpoints(json!({}), 1),
            Some(service(Some(json!({})))),
            None,
            0,
        ),
        (
            "cleanup of ours",
            endpoints(json!({}), 1),
            None,
            Some(MANAGED_BY),
            0,
        ),
        (
            "another manager's slice",
            endpoints(json!({}), 0),
            Some(service(None)),
            Some("other"),
            1,
        ),
        (
            "1000 addresses",
            endpoints(json!({}), 1000),
            Some(service(None)),
            None,
            1,
        ),
        (
            "1001 addresses",
            endpoints(json!({}), 1001),
            Some(service(None)),
            None,
            1,
        ),
    ];
    for (name, endpoints, service, manager, want) in cases {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create(&build_key("endpoints", Some("ns"), "ep"), &endpoints)
            .await
            .unwrap();
        if let Some(service) = service {
            storage
                .create(&build_key("services", Some("ns"), "ep"), &service)
                .await
                .unwrap();
        }
        if let Some(manager) = manager {
            let key = build_key("endpointslices", Some("ns"), "ep-old");
            storage.create(&key, &existing(manager)).await.unwrap();
        }
        let controller = EndpointSliceMirroringController::new(storage.clone());
        controller.sync_endpoints("ns/ep").await.unwrap();
        let slices = slices(&storage).await;
        assert_eq!(slices.len(), want, "{name}");
        assert!(slices.iter().all(|s| s.endpoints.len() <= 1000), "{name}");
    }
}

/// `TestShouldMirror`.
#[test]
fn should_mirror_table() {
    for (metadata, want) in [
        (json!({}), true),
        (
            json!({"labels": {"endpointslice.kubernetes.io/skip-mirror": "true"}}),
            false,
        ),
        (
            json!({"labels": {"endpointslice.kubernetes.io/skip-mirror": "nope"}}),
            true,
        ),
        (
            json!({"annotations": {"control-plane.alpha.kubernetes.io/leader": ""}}),
            false,
        ),
    ] {
        assert_eq!(
            should_mirror(&endpoints(metadata.clone(), 1)),
            want,
            "{metadata}"
        );
    }
}

/// `TestEndpointSlicesMirroredForService`.
#[tokio::test]
async fn mirrored_slices_need_both_labels() {
    let storage = Arc::new(MemoryStorage::new());
    for (name, namespace, service_name, manager) in [
        ("match", "ns", "ep", MANAGED_BY),
        ("wrong-manager", "ns", "ep", "other"),
        ("wrong-service", "ns", "other", MANAGED_BY),
        ("wrong-namespace", "other", "ep", MANAGED_BY),
    ] {
        let mut slice = existing(manager);
        slice.metadata.name = name.to_string();
        slice.metadata.namespace = Some(namespace.to_string());
        slice
            .metadata
            .labels
            .get_or_insert_with(Default::default)
            .insert("kubernetes.io/service-name".into(), service_name.into());
        let key = build_key("endpointslices", Some(namespace), name);
        storage.create(&key, &slice).await.unwrap();
    }
    let controller = EndpointSliceMirroringController::new(storage);
    let found = controller.mirrored_slices("ns", "ep").await.unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].metadata.name, "match");
}

/// Polls like the e2e spec: every slice of the Service, until `done`.
async fn wait_for(
    storage: &MemoryStorage,
    what: &str,
    done: impl Fn(&[EndpointSlice]) -> bool,
) -> Vec<EndpointSlice> {
    for _ in 0..600 {
        let slices = slices(storage).await;
        if done(&slices) {
            return slices;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out: {what}: {:?}", slices(storage).await);
}

fn holds(slices: &[EndpointSlice], ip: &str) -> bool {
    slices.len() == 1
        && slices[0].ports.len() == 1
        && slices[0].ports[0].port == Some(80)
        && slices[0].endpoints.len() == 1
        && slices[0].endpoints[0].addresses == [ip]
}

/// "should mirror a custom Endpoints resource through create update and
/// delete" [Conformance].
#[tokio::test]
async fn conformance_mirror_create_update_delete() {
    let storage = Arc::new(MemoryStorage::new());
    let running =
        tokio::spawn(Arc::new(EndpointSliceMirroringController::new(storage.clone())).run());
    let service_key = build_key("services", Some("ns"), "ep");
    let endpoints_key = build_key("endpoints", Some("ns"), "ep");

    storage.create(&service_key, &service(None)).await.unwrap();
    let mut custom = endpoints(json!({}), 1);
    custom = storage.create(&endpoints_key, &custom).await.unwrap();
    wait_for(&storage, "create", |s| holds(s, "10.0.0.1")).await;

    custom.subsets[0].addresses.as_mut().unwrap()[0].ip = "10.2.3.4".to_string();
    storage.update(&endpoints_key, &custom).await.unwrap();
    let mirrored = wait_for(&storage, "update", |s| holds(s, "10.2.3.4")).await;

    // A mirrored slice deleted by someone else comes back.
    let name = mirrored[0].metadata.name.clone();
    let slice_key = build_key("endpointslices", Some("ns"), &name);
    storage.delete(&slice_key).await.unwrap();
    wait_for(&storage, "recreate", |s| {
        holds(s, "10.2.3.4") && s[0].metadata.name != name
    })
    .await;

    // A Service that gains a selector loses its mirrored slices, and gets them
    // back when the selector goes.
    let mut with_selector = service(Some(json!({"a": "b"})));
    storage.update(&service_key, &with_selector).await.unwrap();
    wait_for(&storage, "selector added", |s| s.is_empty()).await;
    with_selector.spec.selector = None;
    storage.update(&service_key, &with_selector).await.unwrap();
    wait_for(&storage, "selector removed", |s| holds(s, "10.2.3.4")).await;

    storage.delete(&endpoints_key).await.unwrap();
    wait_for(&storage, "delete", |s| s.is_empty()).await;
    running.abort();
}
