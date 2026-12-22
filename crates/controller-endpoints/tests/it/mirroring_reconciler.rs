//! Port of `TestReconcile`
//! (pkg/controller/endpointslicemirroring/reconciler_test.go),
//! `TestRecycleSlices` (reconciler_helpers_test.go) and utils_test.go.

use kubernetes_rs_common::resources::{EndpointAddress, EndpointSlice, Endpoints};
use kubernetes_rs_controller_endpoints::endpointslice_tracker::EndpointSliceTracker;
use kubernetes_rs_controller_endpoints::endpointslicemirroring::metrics;
use kubernetes_rs_controller_endpoints::endpointslicemirroring::reconciler::{
    recycle_slices, Reconciler, SlicesByAction,
};
use kubernetes_rs_controller_endpoints::endpointslicemirroring::utils::{
    address_to_endpoint, new_endpoint_slice,
};
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

const LAST_APPLIED: &str = "kubectl.kubernetes.io/last-applied-configuration";
const TRIGGER_TIME: &str = "endpoints.kubernetes.io/last-change-trigger-time";

fn http(port: u16) -> Value {
    json!({"name": "http", "port": port, "protocol": "TCP"})
}

fn https(port: u16) -> Value {
    json!({"name": "https", "port": port, "protocol": "UDP"})
}

fn addr(ip: &str, host: &str, node: &str) -> Value {
    json!({"ip": ip, "hostname": host, "nodeName": node})
}

/// The two subsets most multi-port cases use.
fn two_subsets() -> Value {
    json!([
        {"ports": [http(80), https(443)], "addresses": [
            addr("10.0.0.1", "pod-1", "node-1"), addr("10.0.0.2", "pod-2", "node-2")]},
        {"ports": [http(3000), https(3001)], "addresses": [
            addr("10.0.1.1", "pod-11", "node-1"), addr("10.0.1.2", "pod-12", "node-2"),
            addr("10.0.1.3", "pod-13", "node-3")]},
    ])
}

fn one_subset() -> Value {
    json!([{"ports": [http(80)], "addresses": [{"ip": "10.0.0.1", "hostname": "pod-1"}]}])
}

fn slice(ports: Value, endpoints: Value, annotations: Value, owner_uid: Option<&str>) -> Value {
    let mut metadata =
        json!({"name": "test-ep-1", "namespace": "test", "annotations": annotations});
    if let Some(uid) = owner_uid {
        metadata["ownerReferences"] = json!([
            {"apiVersion": "v1", "kind": "Endpoints", "name": "test-ep", "uid": uid}]);
    }
    json!({"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": metadata, "addressType": "IPv4", "ports": ports, "endpoints": endpoints})
}

fn ready(ip: &str, host: &str) -> Value {
    json!({"addresses": [ip], "hostname": host, "conditions": {"ready": true}})
}

#[derive(Default)]
struct Want {
    slices: usize,
    /// create, update, delete
    changes: [u64; 3],
    added: f64,
    updated: f64,
    removed: f64,
    skipped: f64,
    /// Desired endpoints, as the gauge reports them.
    endpoints: f64,
}

fn counters() -> [u64; 3] {
    ["create", "update", "delete"].map(|op| {
        metrics::ENDPOINT_SLICE_CHANGES
            .with_label_values(&[op])
            .get()
    })
}

fn sums() -> [f64; 4] {
    [
        &metrics::ENDPOINTS_ADDED_PER_SYNC,
        &metrics::ENDPOINTS_UPDATED_PER_SYNC,
        &metrics::ENDPOINTS_REMOVED_PER_SYNC,
        &metrics::ADDRESSES_SKIPPED_PER_SYNC,
    ]
    .map(|h| h.with_label_values::<&str>(&[]).get_sample_sum())
}

struct Case {
    name: &'static str,
    subsets: Value,
    labels: Value,
    annotations: Value,
    uid: &'static str,
    deleting: bool,
    max: usize,
    existing: Vec<Value>,
    want: Want,
}

impl Default for Case {
    fn default() -> Self {
        Self {
            name: "",
            subsets: json!([]),
            labels: json!({}),
            annotations: json!({}),
            uid: "",
            deleting: false,
            max: 1000,
            existing: vec![],
            want: Want::default(),
        }
    }
}

fn endpoints_of(case: &Case) -> Endpoints {
    let mut metadata = json!({"name": "test-ep", "namespace": "test", "uid": case.uid,
        "labels": case.labels, "annotations": case.annotations});
    if case.deleting {
        metadata["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    }
    serde_json::from_value(json!({"apiVersion": "v1", "kind": "Endpoints",
        "metadata": metadata, "subsets": case.subsets}))
    .unwrap()
}

/// `n` slices that are all newly created from `endpoints` addresses.
fn created(slices: usize, endpoints: usize) -> Want {
    Want {
        slices,
        changes: [slices as u64, 0, 0],
        added: endpoints as f64,
        endpoints: endpoints as f64,
        ..Default::default()
    }
}

fn cases() -> Vec<Case> {
    let ports2 = || json!([http(80), https(443)]);
    let subset =
        |addresses: Value| json!([{"ports": [http(80), https(443)], "addresses": addresses}]);
    let pair = || {
        json!([
            addr("10.0.0.1", "pod-1", "node-1"),
            addr("10.0.0.2", "pod-2", "node-2")
        ])
    };
    let v6 = |a: &str| format!("2001:db8:{a}:3333:4444:5555:6666:7777");
    let unchanged = || Want {
        slices: 1,
        endpoints: 1.0,
        ..Default::default()
    };
    let updated = || Want {
        slices: 1,
        changes: [0, 1, 0],
        endpoints: 1.0,
        ..Default::default()
    };
    vec![
        Case {
            name: "no subsets",
            ..Default::default()
        },
        Case {
            name: "no addresses",
            subsets: json!([{"ports": [http(80)]}]),
            ..Default::default()
        },
        Case {
            name: "1 subset, port and address",
            subsets: json!([{"ports": [http(80)], "addresses": [addr("10.0.0.1", "pod-1", "node-1")]}]),
            want: created(1, 1),
            ..Default::default()
        },
        Case {
            name: "2 subsets, different port and address",
            subsets: json!([
                {"ports": [http(80)], "addresses": [addr("10.0.0.1", "pod-1", "node-1")]},
                {"ports": [https(443)], "addresses": [addr("10.0.0.2", "pod-2", "node-1")]}]),
            want: created(2, 2),
            ..Default::default()
        },
        Case {
            name: "2 subsets, different port and same address",
            subsets: json!([
                {"ports": [http(80)], "addresses": [addr("10.0.0.1", "pod-1", "node-1")]},
                {"ports": [https(443)], "addresses": [addr("10.0.0.1", "pod-1", "node-1")]}]),
            want: created(1, 1),
            ..Default::default()
        },
        Case {
            name: "2 subsets, different address and same port",
            subsets: json!([
                {"ports": [http(80)], "addresses": [addr("10.0.0.1", "pod-1", "node-1")]},
                {"ports": [http(80)], "addresses": [addr("10.0.0.2", "pod-2", "node-1")]}]),
            want: created(1, 2),
            ..Default::default()
        },
        Case {
            name: "pending deletion",
            subsets: one_subset(),
            deleting: true,
            // The metrics are recorded before the create is withheld.
            want: Want {
                added: 1.0,
                endpoints: 1.0,
                ..Default::default()
            },
            ..Default::default()
        },
        Case {
            name: "existing slice with same fields",
            subsets: one_subset(),
            uid: "d8f2c1f6",
            existing: vec![slice(
                json!([http(80)]),
                json!([ready("10.0.0.1", "pod-1")]),
                json!({}),
                Some("d8f2c1f6"),
            )],
            want: unchanged(),
            ..Default::default()
        },
        Case {
            name: "existing slice of an earlier Endpoints",
            subsets: one_subset(),
            uid: "d8f2c1f6",
            existing: vec![slice(
                json!([http(80)]),
                json!([ready("10.0.0.1", "pod-1")]),
                json!({}),
                Some("fb91e798"),
            )],
            want: updated(),
            ..Default::default()
        },
        Case {
            name: "existing slice with an additional annotation",
            subsets: one_subset(),
            existing: vec![slice(
                json!([http(80)]),
                json!([ready("10.0.0.1", "pod-1")]),
                json!({"foo": "bar"}),
                None,
            )],
            want: updated(),
            ..Default::default()
        },
        Case {
            name: "existing slice lacking a label",
            subsets: one_subset(),
            labels: json!({"foo": "bar"}),
            existing: vec![slice(
                json!([http(80)]),
                json!([ready("10.0.0.1", "pod-1")]),
                json!({}),
                None,
            )],
            want: updated(),
            ..Default::default()
        },
        Case {
            name: "2 ports and 2 addresses",
            subsets: subset(pair()),
            want: created(1, 2),
            ..Default::default()
        },
        Case {
            name: "2 not ready addresses",
            subsets: json!([{"ports": ports2(), "notReadyAddresses": pair()}]),
            want: created(1, 2),
            ..Default::default()
        },
        Case {
            name: "2 ready and 2 not ready addresses",
            subsets: json!([{"ports": ports2(),
                "addresses": [addr("10.1.1.1", "pod-11", "node-1"), addr("10.1.1.2", "pod-12", "node-2")],
                "notReadyAddresses": pair()}]),
            want: created(1, 4),
            ..Default::default()
        },
        Case {
            name: "2 subsets",
            subsets: two_subsets(),
            want: created(2, 5),
            ..Default::default()
        },
        Case {
            name: "2 subsets, existing empty slice",
            subsets: two_subsets(),
            existing: vec![slice(ports2(), json!([]), json!({}), None)],
            want: Want {
                slices: 2,
                changes: [1, 1, 0],
                added: 5.0,
                endpoints: 5.0,
                ..Default::default()
            },
            ..Default::default()
        },
        Case {
            name: "2 subsets, existing slice with some addresses",
            subsets: two_subsets(),
            existing: vec![slice(
                ports2(),
                json!([
                {"addresses": ["10.0.0.2"], "hostname": "pod-2"},
                {"addresses": ["10.0.0.1", "10.0.0.3"], "hostname": "pod-1"}]),
                json!({}),
                None,
            )],
            want: Want {
                slices: 2,
                changes: [1, 1, 0],
                added: 4.0,
                updated: 1.0,
                removed: 1.0,
                endpoints: 5.0,
                ..Default::default()
            },
            ..Default::default()
        },
        Case {
            name: "2 subsets, existing slice identical to one",
            subsets: two_subsets(),
            existing: vec![slice(
                ports2(),
                json!([
                {"addresses": ["10.0.0.1"], "hostname": "pod-1", "nodeName": "node-1", "conditions": {"ready": true}},
                {"addresses": ["10.0.0.2"], "hostname": "pod-2", "nodeName": "node-2", "conditions": {"ready": true}}]),
                json!({}),
                None,
            )],
            want: Want {
                slices: 2,
                changes: [1, 0, 0],
                added: 3.0,
                endpoints: 5.0,
                ..Default::default()
            },
            ..Default::default()
        },
        Case {
            name: "dual stack",
            subsets: json!([
                {"ports": ports2(), "addresses": [
                    addr(&v6("2222"), "pod-1", "node-1"), addr("10.0.0.2", "pod-2", "node-2")]},
                {"ports": [http(3000), https(3001)], "addresses": [
                    addr("10.0.1.1", "pod-11", "node-1"), addr("10.0.1.2", "pod-12", "node-2"),
                    addr(&v6("3333"), "pod-13", "node-3")]}]),
            want: created(4, 5),
            ..Default::default()
        },
        Case {
            name: "ipv6 only",
            subsets: json!([
                {"ports": ports2(), "addresses": [
                    addr(&v6("1111"), "pod-1", "node-1"), addr(&v6("2222"), "pod-2", "node-2")]},
                {"ports": [http(3000), https(3001)], "addresses": [
                    addr(&v6("3333"), "pod-11", "node-1"), addr(&v6("4444"), "pod-12", "node-2"),
                    addr(&v6("5555"), "pod-13", "node-3")]}]),
            want: created(2, 5),
            ..Default::default()
        },
        Case {
            name: "some invalid addresses",
            subsets: json!([
                {"ports": ports2(), "addresses": [
                    addr(&v6("1111"), "pod-1", "node-1"), addr("this-is-not-an-ip", "pod-2", "node-2")]},
                {"ports": [http(3000), https(3001)], "addresses": [
                    addr("this-is-also-not-an-ip", "pod-11", "node-1"), addr(&v6("4444"), "pod-12", "node-2"),
                    addr(&v6("5555"), "pod-13", "node-3")]}]),
            want: Want {
                skipped: 2.0,
                ..created(2, 3)
            },
            ..Default::default()
        },
        Case {
            name: "all invalid addresses",
            subsets: subset(json!([
                addr("not-an-ip1", "pod-1", "node-1"),
                addr("not-an-ip2", "pod-2", "node-2")
            ])),
            want: Want {
                skipped: 2.0,
                ..Default::default()
            },
            ..Default::default()
        },
        Case {
            name: "a subset exceeding maxEndpointsPerSubset",
            subsets: two_subsets(),
            max: 2,
            want: Want {
                skipped: 1.0,
                ..created(2, 4)
            },
            ..Default::default()
        },
        Case {
            name: "last-applied-configuration is not mirrored",
            subsets: one_subset(),
            annotations: json!({LAST_APPLIED: "{}", TRIGGER_TIME: "now", "foo": "bar"}),
            want: created(1, 1),
            ..Default::default()
        },
        Case {
            name: "last-applied-configuration is removed from an existing slice",
            subsets: one_subset(),
            existing: vec![slice(
                json!([http(80)]),
                json!([ready("10.0.0.1", "pod-1")]),
                json!({LAST_APPLIED: "{}"}),
                None,
            )],
            want: updated(),
            ..Default::default()
        },
        Case {
            name: "a port set that is gone",
            subsets: one_subset(),
            existing: vec![slice(
                json!([http(81)]),
                json!([ready("10.0.0.1", "pod-1")]),
                json!({}),
                None,
            )],
            // recycleSlices: the create reuses the slice that would be deleted.
            want: Want {
                slices: 1,
                changes: [0, 1, 0],
                added: 1.0,
                endpoints: 1.0,
                ..Default::default()
            },
            ..Default::default()
        },
    ]
}

#[tokio::test]
async fn reconcile_table() {
    for case in cases() {
        let storage = Arc::new(MemoryStorage::new());
        let mut existing = Vec::new();
        for value in &case.existing {
            let slice: EndpointSlice = serde_json::from_value(value.clone()).unwrap();
            let key = build_key("endpointslices", Some("test"), &slice.metadata.name);
            existing.push(storage.create(&key, &slice).await.unwrap());
        }
        let endpoints = endpoints_of(&case);
        let reconciler = Reconciler::new(
            storage.clone(),
            Arc::new(EndpointSliceTracker::new()),
            case.max,
        );
        let (changes_before, sums_before) = (counters(), sums());

        reconciler.reconcile(&endpoints, existing).await.unwrap();

        let changes = counters();
        let sums = sums();
        let delta = |i: usize| sums[i] - sums_before[i];
        let name = case.name;
        let want = &case.want;
        assert_eq!(
            std::array::from_fn::<u64, 3, _>(|i| changes[i] - changes_before[i]),
            want.changes,
            "{name}: create/update/delete"
        );
        assert_eq!(
            [delta(0), delta(1), delta(2), delta(3)],
            [want.added, want.updated, want.removed, want.skipped],
            "{name}: added/updated/removed/skipped"
        );
        let gauge = |g: &prometheus::GaugeVec| g.with_label_values::<&str>(&[]).get();
        assert_eq!(
            gauge(&metrics::ENDPOINTS_DESIRED),
            want.endpoints,
            "{name}: endpoints_desired"
        );

        let slices: Vec<EndpointSlice> = storage
            .list(&build_prefix("endpointslices", Some("test")))
            .await
            .unwrap();
        assert_eq!(slices.len(), want.slices, "{name}: slices");
        for slice in &slices {
            assert!(slice.metadata.name.starts_with("test-ep"), "{name}");
            let annotations = slice.metadata.annotations.clone().unwrap_or_default();
            assert!(!annotations.contains_key(LAST_APPLIED), "{name}");
            assert!(!annotations.contains_key(TRIGGER_TIME), "{name}");
            assert!(slice.endpoints.len() <= case.max, "{name}");
        }
    }
}

#[tokio::test]
async fn invalid_and_excess_addresses_are_reported_as_events() {
    let storage = Arc::new(MemoryStorage::new());
    let case = Case {
        subsets: json!([{"ports": [http(80)], "addresses": [
            {"ip": "10.0.0.1"}, {"ip": "bad"}, {"ip": "10.0.0.2"}]}]),
        max: 1,
        ..Default::default()
    };
    let reconciler = Reconciler::new(
        storage.clone(),
        Arc::new(EndpointSliceTracker::new()),
        case.max,
    );
    reconciler
        .reconcile(&endpoints_of(&case), vec![])
        .await
        .unwrap();

    let events: Vec<Value> = storage
        .list(&build_prefix("events", Some("test")))
        .await
        .unwrap();
    let reasons: Vec<&str> = events.iter().filter_map(|e| e["reason"].as_str()).collect();
    assert!(reasons.contains(&"TooManyAddressesToMirror"), "{reasons:?}");
}

fn typed(name: &str, address_type: &str) -> EndpointSlice {
    EndpointSlice::new(name, address_type)
}

/// `TestRecycleSlices`, plus the two-family case upstream's name comparison
/// gets wrong.
#[test]
fn recycle_replaces_creates_with_updates_of_the_same_address_type() {
    let names = |s: &[EndpointSlice]| -> Vec<(String, String)> {
        s.iter()
            .map(|s| (s.metadata.name.clone(), s.address_type.clone()))
            .collect()
    };
    let pair = |n: &str, t: &str| (n.to_string(), t.to_string());

    let mut actions = SlicesByAction {
        to_create: vec![typed("", "IPv4"), typed("", "IPv6")],
        to_update: vec![],
        to_delete: vec![
            typed("old-v6", "IPv6"),
            typed("old-v4b", "IPv4"),
            typed("extra", "IPv4"),
        ],
    };
    recycle_slices(&mut actions);
    assert!(actions.to_create.is_empty());
    assert_eq!(
        names(&actions.to_update),
        [pair("old-v4b", "IPv4"), pair("old-v6", "IPv6")]
    );
    assert_eq!(names(&actions.to_delete), [pair("extra", "IPv4")]);

    let mut actions = SlicesByAction {
        to_create: vec![typed("", "IPv4")],
        to_update: vec![],
        to_delete: vec![typed("old-v6", "IPv6")],
    };
    recycle_slices(&mut actions);
    assert_eq!(names(&actions.to_create), [pair("", "IPv4")]);
    assert_eq!(names(&actions.to_delete), [pair("old-v6", "IPv6")]);
}

/// `TestNewEndpointSlice`.
#[test]
fn new_endpoint_slice_mirrors_metadata() {
    let endpoints: Endpoints =
        serde_json::from_value(json!({"apiVersion": "v1", "kind": "Endpoints",
        "metadata": {"name": "foo", "namespace": "test", "uid": "u1",
            "labels": {"a": "b", "kubernetes.io/service-name": "other"},
            "annotations": {"c": "d", LAST_APPLIED: "{}", TRIGGER_TIME: "now"}},
        "subsets": []}))
        .unwrap();

    let slice = new_endpoint_slice(&endpoints, vec![], "IPv4", None);
    assert_eq!(slice.metadata.generate_name.as_deref(), Some("foo-"));
    assert!(slice.metadata.name.is_empty());
    assert_eq!(slice.metadata.namespace.as_deref(), Some("test"));
    let labels = slice.metadata.labels.unwrap();
    assert_eq!(labels.len(), 3);
    assert_eq!(labels["a"], "b");
    assert_eq!(labels["kubernetes.io/service-name"], "foo");
    assert_eq!(
        labels["endpointslice.kubernetes.io/managed-by"],
        "endpointslicemirroring-controller.k8s.io"
    );
    assert_eq!(
        slice.metadata.annotations.unwrap(),
        [("c".to_string(), "d".to_string())].into()
    );
    let owner = &slice.metadata.owner_references.unwrap()[0];
    assert_eq!(
        (
            owner.api_version.as_str(),
            owner.kind.as_str(),
            owner.name.as_str(),
            owner.uid.as_str()
        ),
        ("v1", "Endpoints", "foo", "u1")
    );
    assert_eq!(owner.controller, Some(true));
    assert_eq!(owner.block_owner_deletion, Some(true));

    let named = new_endpoint_slice(&endpoints, vec![], "IPv4", Some("foo-abc"));
    assert_eq!(named.metadata.name, "foo-abc");
    assert_eq!(named.metadata.generate_name, None);
}

/// `TestAddressToEndpoint`, plus the address normalization.
#[test]
fn address_to_endpoint_copies_the_address() {
    let address: EndpointAddress = serde_json::from_value(json!({"ip": "10.1.2.3",
        "hostname": "foo", "nodeName": "node-abc",
        "targetRef": {"apiVersion": "v1", "kind": "Pod", "name": "p"}}))
    .unwrap();
    let (endpoint, address_type) = address_to_endpoint(&address, true).unwrap();
    assert_eq!(address_type, "IPv4");
    assert_eq!(endpoint.addresses, ["10.1.2.3"]);
    assert_eq!(endpoint.hostname.as_deref(), Some("foo"));
    assert_eq!(endpoint.node_name.as_deref(), Some("node-abc"));
    assert_eq!(endpoint.target_ref.unwrap().name.as_deref(), Some("p"));
    let conditions = endpoint.conditions.unwrap();
    assert_eq!(
        (conditions.ready, conditions.serving, conditions.terminating),
        (Some(true), None, None)
    );

    let of = |ip: &str| {
        let address: EndpointAddress = serde_json::from_value(json!({"ip": ip})).unwrap();
        address_to_endpoint(&address, true).map(|(e, t)| (e.addresses[0].clone(), t))
    };
    assert_eq!(
        of("2001:DB8:0:0::1"),
        Some(("2001:db8::1".to_string(), "IPv6"))
    );
    assert_eq!(
        of("::ffff:10.0.0.1"),
        Some(("10.0.0.1".to_string(), "IPv4"))
    );
    assert_eq!(of("not-an-ip"), None);
}
