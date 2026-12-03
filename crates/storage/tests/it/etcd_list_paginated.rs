//! `EtcdStorage::list_paginated` is a native ranged read (`etcd3/store.go`
//! `GetList`: `WithLimit`, continue key `lastKey+"\x00"`, `withRev` pinned from
//! the first page), not a full-prefix read sliced in memory. Soft-skips
//! without Docker (same contract as `etcd_unix_socket.rs`).

use kubernetes_rs_storage::{etcd::EtcdStorage, Storage};
use serde_json::{json, Value};
use testcontainers::{
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
    GenericImage, ImageExt, TestcontainersError,
};

#[tokio::test]
async fn etcd_native_pagination_is_pinned_and_bounded() {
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
    let container = match result {
        Ok(c) => c,
        Err(TestcontainersError::Client(testcontainers::core::client::ClientError::Init(e))) => {
            if std::env::var("STORAGE_CONTRACT_REQUIRE_DOCKER").as_deref() == Ok("1") {
                panic!("Docker unavailable ({e}) but STORAGE_CONTRACT_REQUIRE_DOCKER=1");
            }
            eprintln!("skipping etcd list_paginated test: Docker unavailable ({e})");
            return;
        }
        Err(e) => panic!("failed to start etcd: {e}"),
    };
    let port = container.get_host_port_ipv4(2379.tcp()).await.unwrap();
    let storage = EtcdStorage::new(vec![format!("http://127.0.0.1:{port}")])
        .await
        .unwrap();

    for i in 0..5 {
        storage
            .create(
                &format!("/registry/pg/ns/o{i}"),
                &json!({"metadata": {"name": format!("o{i}"), "namespace": "ns"}}),
            )
            .await
            .unwrap();
    }
    // A sibling prefix must never leak into the range.
    storage
        .create("/registry/pgx/ns/z", &json!({"metadata": {"name": "z"}}))
        .await
        .unwrap();

    let (p1, t1): (Vec<Value>, _) = storage
        .list_paginated("/registry/pg/", 2, None)
        .await
        .unwrap();
    assert_eq!(p1.len(), 2);
    let t1 = t1.expect("more pages");

    // A write after page 1 must not appear: the walk is pinned to page 1's rv.
    storage
        .create(
            "/registry/pg/ns/o9",
            &json!({"metadata": {"name": "o9", "namespace": "ns"}}),
        )
        .await
        .unwrap();

    let mut names: Vec<String> = p1
        .iter()
        .map(|v| v["metadata"]["name"].as_str().unwrap().to_string())
        .collect();
    let mut tok = Some(t1);
    while let Some(t) = tok {
        let (p, n): (Vec<Value>, _) = storage
            .list_paginated("/registry/pg/", 2, Some(&t))
            .await
            .unwrap();
        names.extend(
            p.iter()
                .map(|v| v["metadata"]["name"].as_str().unwrap().to_string()),
        );
        tok = n;
    }
    assert_eq!(names, ["o0", "o1", "o2", "o3", "o4"]);

    // A continue key outside the requested range is rejected.
    let bad = kubernetes_rs_storage::encode_default_token("/registry/other/x", 1);
    assert!(storage
        .list_paginated::<Value>("/registry/pg/", 2, Some(&bad))
        .await
        .is_err());
}
