//! LeaseCandidate on the generic Store (`pkg/registry/coordination/leasecandidate`),
//! served as `coordination.k8s.io/v1beta1` only under the
//! `CoordinatedLeaderElection` feature gate.

use axum::http::StatusCode;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const LCS: &str = "/apis/coordination.k8s.io/v1beta1/namespaces/default/leasecandidates";

fn lc(name: &str, lease: &str) -> Value {
    json!({
        "apiVersion": "coordination.k8s.io/v1beta1",
        "kind": "LeaseCandidate",
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"leaseName": lease, "binaryVersion": "1.35.0",
                 "emulationVersion": "1.35.0", "strategy": "OldestEmulationVersion"}
    })
}

/// With the gate off (the v1.35 default) the storage was never installed.
#[tokio::test]
#[serial_test::serial]
async fn lease_candidate_every_verb_is_a_404_while_the_gate_is_off() {
    let _gate = with_feature(Feature::CoordinatedLeaderElection, false);
    let api = TestApiServer::new();
    let (s, body) = api.post(LCS, &lc("c", "l")).await;
    assert_eq!(s, StatusCode::NOT_FOUND, "{body}");
    let (s, body) = api.get(LCS).await;
    assert_eq!(s, StatusCode::NOT_FOUND, "{body}");
}

/// Create, get, list, validation (`ValidateLeaseCandidate`) and the immutable
/// `spec.leaseName` (`ValidateLeaseCandidateUpdate`).
#[tokio::test]
#[serial_test::serial]
async fn lease_candidate_crud_validation_and_immutable_lease_name() {
    let _gate = with_feature(Feature::CoordinatedLeaderElection, true);
    let api = TestApiServer::new();
    let (s, created) = api.post(LCS, &lc("c", "l")).await;
    assert_eq!(s, StatusCode::CREATED, "{created}");
    assert_eq!(created["apiVersion"], "coordination.k8s.io/v1beta1");

    let (s, got) = api.get(&format!("{LCS}/c")).await;
    assert_eq!(s, StatusCode::OK, "{got}");
    let (s, list) = api.get(LCS).await;
    assert_eq!(s, StatusCode::OK, "{list}");
    assert_eq!(list["kind"], "LeaseCandidateList");
    assert_eq!(list["items"].as_array().unwrap().len(), 1);

    // binaryVersion is required.
    let mut bad = lc("bad", "l");
    bad["spec"]["binaryVersion"] = json!("");
    let (s, body) = api.post(LCS, &bad).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    let mut put = lc("c", "other");
    put["metadata"]["resourceVersion"] = created["metadata"]["resourceVersion"].clone();
    let (s, body) = api.put(&format!("{LCS}/c"), &put).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("leaseName"),
        "{body}"
    );

    let (s, body) = api.delete(&format!("{LCS}/c")).await;
    assert_eq!(s, StatusCode::OK, "{body}");
}

const ALL: &str = "/apis/coordination.k8s.io/v1beta1/leasecandidates";

/// Cluster-wide LIST, PUT (mutable field), PATCH, DELETE collection.
#[tokio::test]
#[serial_test::serial]
async fn lease_candidate_cluster_list_put_patch_and_delete_collection() {
    let _gate = with_feature(Feature::CoordinatedLeaderElection, true);
    let api = TestApiServer::new();
    let (s, created) = api.post(LCS, &lc("a", "l")).await;
    assert_eq!(s, StatusCode::CREATED, "{created}");
    let (s, _) = api.post(LCS, &lc("b", "l")).await;
    assert_eq!(s, StatusCode::CREATED);

    let (s, list) = api.get(ALL).await;
    assert_eq!(s, StatusCode::OK, "{list}");
    assert_eq!(list["items"].as_array().unwrap().len(), 2);

    let mut put = lc("a", "l");
    put["metadata"]["resourceVersion"] = created["metadata"]["resourceVersion"].clone();
    put["spec"]["binaryVersion"] = json!("1.36.0");
    let (s, body) = api.put(&format!("{LCS}/a"), &put).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["spec"]["binaryVersion"], "1.36.0");

    let (s, body) = api
        .patch(
            &format!("{LCS}/a"),
            &json!({"spec": {"binaryVersion": "1.37.0"}}),
        )
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["spec"]["binaryVersion"], "1.37.0");

    let (s, body) = api.delete(LCS).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let (_, list) = api.get(ALL).await;
    assert!(list["items"].as_array().unwrap().is_empty(), "{list}");
}

/// ValidateListOptions applies to every watch entry point: sendInitialEvents
/// without resourceVersionMatch=NotOlderThan, and an unsupported
/// resourceVersionMatch, are rejected.
#[tokio::test]
#[serial_test::serial]
async fn lease_candidate_watch_validates_list_options() {
    let _gate = with_feature(Feature::CoordinatedLeaderElection, true);
    let api = TestApiServer::new();
    let bad = [
        "watch=true&sendInitialEvents=true&resourceVersion=0",
        "watch=true&resourceVersion=1&resourceVersionMatch=Exact",
        // Non-canonical watch spellings are still a watch upstream.
        "watch=&resourceVersion=1&resourceVersionMatch=Exact",
        "watch=garbage&resourceVersion=1&resourceVersionMatch=Exact",
    ];
    let bases = [
        LCS.to_string(),
        ALL.to_string(),
        "/apis/coordination.k8s.io/v1beta1/watch/namespaces/default/leasecandidates".to_string(),
        "/apis/coordination.k8s.io/v1beta1/watch/leasecandidates".to_string(),
    ];
    for base in &bases {
        for q in bad {
            let (s, body) = api.get(&format!("{base}?{q}")).await;
            assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{base}?{q} -> {body}");
        }
    }
}

/// watch=0 / watch=false / watch=FALSE is a LIST: list validation applies
/// (Exact with a resourceVersion is valid, sendInitialEvents is forbidden).
#[tokio::test]
#[serial_test::serial]
async fn lease_candidate_watch_false_spellings_are_validated_as_a_list() {
    let _gate = with_feature(Feature::CoordinatedLeaderElection, true);
    let api = TestApiServer::new();
    for w in ["0", "false", "FALSE"] {
        let (s, body) = api
            .get(&format!(
                "{LCS}?watch={w}&resourceVersion=1&resourceVersionMatch=Exact"
            ))
            .await;
        assert_ne!(s, StatusCode::UNPROCESSABLE_ENTITY, "watch={w}: {body}");
        let (s, body) = api
            .get(&format!("{LCS}?watch={w}&sendInitialEvents=true"))
            .await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "watch={w}: {body}");
    }
}
