//! `--etcd-prefix` against a real etcd (`etcd3/store.go` `New`:
//! `pathPrefix := path.Join("/", prefix)`): keys land under the cleaned
//! prefix, lists and watches addressed with the `/registry` keys of the rest
//! of the code base map to and from it. Soft-skips without Docker.

use futures::StreamExt;
use kubernetes_rs_storage::{etcd::EtcdStorage, Storage, WatchEvent};
use serde_json::{json, Value};
use testcontainers::{
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
    GenericImage, ImageExt, TestcontainersError,
};

#[tokio::test]
async fn etcd_prefix_is_path_joined_and_applied_to_keys_lists_and_watches() {
    let result = GenericImage::new("quay.io/coreos/etcd", "v3.5.17")
        .with_exposed_port(2379.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready to serve client requests"))
        .with_cmd([
            "/usr/local/bin/etcd",
            "--name=etcd-prefix",
            "--data-dir=/etcd-data",
            "--listen-client-urls=http://0.0.0.0:2379",
            "--advertise-client-urls=http://0.0.0.0:2379",
        ])
        .start()
        .await;
    let c = match result {
        Ok(c) => c,
        Err(TestcontainersError::Client(testcontainers::core::client::ClientError::Init(e))) => {
            eprintln!("skipping live etcd prefix test: Docker unavailable ({e})");
            return;
        }
        Err(e) => panic!("failed to start etcd test container: {e}"),
    };
    let ep = format!(
        "http://{}:{}",
        c.get_host().await.unwrap(),
        c.get_host_port_ipv4(2379).await.unwrap()
    );
    // "/other/../tenant//" is `/tenant`, as `path.Join("/", prefix)`.
    let storage = EtcdStorage::new(vec![ep.clone()])
        .await
        .unwrap()
        .with_key_prefix("/other/../tenant//");

    let mut watch = storage.watch("/registry/pods/").await.unwrap();
    storage
        .create(
            "/registry/pods/default/a",
            &json!({"metadata": {"name": "a"}}),
        )
        .await
        .unwrap();

    // The raw etcd key is under /tenant, not /registry.
    let mut raw = etcd_client::Client::connect([ep], None).await.unwrap();
    let got = raw.get("/tenant/pods/default/a", None).await.unwrap();
    assert_eq!(got.kvs().len(), 1, "key stored under /tenant");
    assert!(raw
        .get("/registry/pods/default/a", None)
        .await
        .unwrap()
        .kvs()
        .is_empty());

    // Reads and lists use the caller's /registry keys.
    let v: Value = storage.get("/registry/pods/default/a").await.unwrap();
    assert_eq!(v["metadata"]["name"], "a");
    let list: Vec<Value> = storage.list("/registry/pods/").await.unwrap();
    assert_eq!(list.len(), 1);

    // A sibling resource under the same prefix stays out of the pods list.
    storage
        .create("/registry/nodes/n1", &json!({"metadata": {"name": "n1"}}))
        .await
        .unwrap();
    let pods: Vec<Value> = storage.list("/registry/pods/").await.unwrap();
    assert_eq!(pods.len(), 1);

    // Watch events carry the key mapped back to /registry.
    match watch.next().await.expect("event").unwrap() {
        WatchEvent::Added(key, _) => assert_eq!(key, "/registry/pods/default/a"),
        other => panic!("unexpected event {other:?}"),
    }
}
