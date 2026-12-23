//! `--etcd-servers-overrides`: an overridden resource lives on its own etcd,
//! with its own revisions. The routing test soft-skips without Docker.

use kubernetes_rs_storage::etcd::EtcdStorage;
use kubernetes_rs_storage::etcd_overrides::{
    configured_overrides, distinct_server_lists, override_index, with_request_resource,
    ServerOverride,
};
use kubernetes_rs_storage::{Storage, StorageBackend, StorageConfig};
use serde_json::{json, Value};
use testcontainers::{
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
    GenericImage, ImageExt,
};

#[test]
fn an_override_serves_its_group_resource_only() {
    let targets = [("", "*"), ("", "events"), ("apps", "deployments")];
    let index = |key| override_index(targets.iter().copied(), key);
    assert_eq!(index("/registry/events/ns/e"), Some(1));
    assert_eq!(index("/registry/pods/ns/p"), Some(0));
    assert_eq!(index("/registry/deployments/"), Some(2));
    assert_eq!(index("/registry/jobs/ns/j"), None);
    // custom resources and the health key stay on the default servers
    assert_eq!(index("/registry/example_com_events/ns/e"), None);
    assert_eq!(index("/registry/health"), None);
}

fn entry(resource: &str, servers: &[&str]) -> ServerOverride {
    ServerOverride {
        group: String::new(),
        resource: resource.into(),
        servers: servers.iter().map(|s| s.to_string()).collect(),
    }
}

/// `TestAddEtcdHealthEndpoint` (server/options/etcd_test.go): "Health checks
/// should not have duplicated servers from etcd-servers-overrides".
#[test]
fn health_checks_are_one_per_distinct_server_list() {
    let overrides = [
        entry("events", &["a", "b"]),
        entry("pods", &["b", "a"]),
        entry("secrets", &["c"]),
    ];
    assert_eq!(distinct_server_lists(overrides.iter()), vec![0, 2]);
}

/// `SetEtcdLocation` keeps one location per group/resource, so `Configs` has
/// one entry for it.
#[test]
fn a_repeated_resource_is_one_storage_destination() {
    let overrides = [
        entry("events", &["a"]),
        entry("pods", &["b"]),
        entry("events", &["c"]),
    ];
    assert_eq!(configured_overrides(overrides.iter()), vec![1, 2]);
}

/// Every group of `ResourceEncodingOverrides`
/// (pkg/kubeapiserver/default_storage_factory_builder.go) and the other
/// built-ins the table once lacked, by name and by `group/*`.
/// `storagemigration.k8s.io/storagemigrations` in that list names no resource:
/// the served one is `storageversionmigrations`.
#[test]
fn built_in_resources_follow_their_override() {
    for (group, resource) in [
        ("admissionregistration.k8s.io", "mutatingadmissionpolicies"),
        (
            "admissionregistration.k8s.io",
            "mutatingadmissionpolicybindings",
        ),
        (
            "admissionregistration.k8s.io",
            "validatingwebhookconfigurations",
        ),
        ("certificates.k8s.io", "podcertificaterequests"),
        ("flowcontrol.apiserver.k8s.io", "flowschemas"),
        ("node.k8s.io", "runtimeclasses"),
        ("scheduling.k8s.io", "workloads"),
        ("storage.k8s.io", "csistoragecapacities"),
        ("storagemigration.k8s.io", "storageversionmigrations"),
    ] {
        let key = format!("/registry/{resource}/x");
        for wanted in [resource, "*"] {
            let index = override_index([(group, wanted)].into_iter(), &key);
            assert_eq!(index, Some(0), "{group}/{wanted}");
        }
    }
}

/// The allocators are stored with `services`; APIServices and
/// CustomResourceDefinitions have storage of their own that takes no override.
#[test]
fn storage_config_is_not_always_the_key_segment() {
    for key in [
        "/registry/ranges/serviceips",
        "/registry/ranges/servicenodeports",
    ] {
        for wanted in ["services", "*"] {
            let index = override_index([("", wanted)].into_iter(), key);
            assert_eq!(index, Some(0), "{key} {wanted}");
        }
    }
    for (group, resource) in [
        ("apiregistration.k8s.io", "apiservices"),
        ("apiextensions.k8s.io", "customresourcedefinitions"),
    ] {
        let key = format!("/registry/{resource}/x");
        for wanted in [resource, "*"] {
            assert_eq!(override_index([(group, wanted)].into_iter(), &key), None);
        }
    }
}

async fn start_etcd() -> Option<(testcontainers::ContainerAsync<GenericImage>, String)> {
    let result = GenericImage::new("quay.io/coreos/etcd", "v3.5.17")
        .with_exposed_port(2379.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready to serve client requests"))
        .with_cmd([
            "/usr/local/bin/etcd",
            "--listen-client-urls=http://0.0.0.0:2379",
            "--advertise-client-urls=http://127.0.0.1:2379",
        ])
        .start()
        .await;
    match result {
        Ok(c) => {
            let port = c.get_host_port_ipv4(2379.tcp()).await.unwrap();
            Some((c, format!("http://127.0.0.1:{port}")))
        }
        Err(e) => {
            if std::env::var("STORAGE_CONTRACT_REQUIRE_DOCKER").as_deref() == Ok("1") {
                panic!("failed to start etcd: {e}");
            }
            eprintln!("skipping etcd servers overrides test: {e}");
            None
        }
    }
}

#[tokio::test]
async fn an_overridden_resource_is_stored_and_revisioned_on_its_own_servers() {
    let Some((_main, main_url)) = start_etcd().await else {
        return;
    };
    let Some((_events, events_url)) = start_etcd().await else {
        return;
    };
    let storage = StorageBackend::new(StorageConfig::Etcd {
        endpoints: vec![main_url.clone()],
        tls: None,
    })
    .await
    .unwrap()
    .with_etcd_server_overrides(
        vec![ServerOverride {
            group: String::new(),
            resource: "events".into(),
            servers: vec![events_url.clone()],
        }],
        std::time::Duration::ZERO,
        None,
    )
    .await
    .unwrap();

    let object = |name: &str| json!({"metadata": {"name": name, "namespace": "ns"}});
    for i in 0..3 {
        let name = format!("p{i}");
        let key = format!("/registry/pods/ns/{name}");
        storage.create(&key, &object(&name)).await.unwrap();
    }
    storage
        .create("/registry/events/ns/e", &object("e"))
        .await
        .unwrap();

    let events = EtcdStorage::new(vec![events_url]).await.unwrap();
    let main = EtcdStorage::new(vec![main_url]).await.unwrap();
    assert_eq!(
        events
            .list::<Value>("/registry/events/")
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(events
        .list::<Value>("/registry/pods/")
        .await
        .unwrap()
        .is_empty());
    assert!(main
        .list::<Value>("/registry/events/")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        storage
            .list::<Value>("/registry/events/")
            .await
            .unwrap()
            .len(),
        1
    );

    let events_rev = events.current_revision().await.unwrap();
    let main_rev = main.current_revision().await.unwrap();
    assert_ne!(events_rev, main_rev);
    assert_eq!(
        storage
            .current_revision_of("/registry/events/")
            .await
            .unwrap(),
        events_rev
    );
    assert_eq!(storage.current_revision().await.unwrap(), main_rev);
    // a request for the resource reads its store's revision
    let in_request = with_request_resource("events.k8s.io", "events", storage.current_revision());
    assert_eq!(in_request.await.unwrap(), events_rev);
}
