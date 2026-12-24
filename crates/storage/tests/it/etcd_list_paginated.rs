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

pub(crate) async fn start_etcd() -> Option<(testcontainers::ContainerAsync<GenericImage>, String)> {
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
        Err(TestcontainersError::Client(testcontainers::core::client::ClientError::Init(e))) => {
            if std::env::var("STORAGE_CONTRACT_REQUIRE_DOCKER").as_deref() == Ok("1") {
                panic!("Docker unavailable ({e}) but STORAGE_CONTRACT_REQUIRE_DOCKER=1");
            }
            eprintln!("skipping etcd list_paginated test: Docker unavailable ({e})");
            None
        }
        Err(e) => panic!("failed to start etcd: {e}"),
    }
}

fn name(v: &Value) -> String {
    v["metadata"]["name"].as_str().unwrap().to_string()
}

async fn seed(storage: &EtcdStorage, prefix: &str, n: usize) {
    for i in 0..n {
        storage
            .create(
                &format!("{prefix}ns/o{i}"),
                &json!({"metadata": {"name": format!("o{i}"), "namespace": "ns"}}),
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn etcd_native_pagination_is_pinned_and_bounded() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url]).await.unwrap();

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

    // A start key that climbs out of the prefix is rejected by
    // `DecodeContinue` (path.Clean check); a clean one is always read under
    // the prefix, never outside it.
    let bad = kubernetes_rs_storage::encode_default_token("../other/x", 1);
    assert!(storage
        .list_paginated::<Value>("/registry/pg/", 2, Some(&bad))
        .await
        .is_err());
}

/// `GetList`: `hasMore` is `len(Kvs) < Count`, so a page that exactly drains
/// the range carries no continue token; `limit == 0` is the unlimited read.
#[tokio::test]
async fn etcd_exact_limit_has_no_token_and_zero_limit_is_unlimited() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url]).await.unwrap();
    seed(&storage, "/registry/ex/", 4).await;

    let (p, t): (Vec<Value>, _) = storage
        .list_paginated("/registry/ex/", 4, None)
        .await
        .unwrap();
    assert_eq!(p.len(), 4);
    assert!(t.is_none(), "limit == remaining must not issue a token");

    let (p1, t1): (Vec<Value>, _) = storage
        .list_paginated("/registry/ex/", 2, None)
        .await
        .unwrap();
    assert_eq!(p1.len(), 2);
    let (p2, t2): (Vec<Value>, _) = storage
        .list_paginated("/registry/ex/", 2, Some(&t1.unwrap()))
        .await
        .unwrap();
    assert_eq!(p2.len(), 2);
    assert!(
        t2.is_none(),
        "last exactly-full page must not issue a token"
    );

    let (all, t): (Vec<Value>, _) = storage
        .list_paginated("/registry/ex/", 0, None)
        .await
        .unwrap();
    assert_eq!(all.len(), 4);
    assert!(t.is_none());
}

/// `GetList` aborts on the first undecodable value
/// (`defaultListErrorAggregatorFactory`); it must not return a partial list.
#[tokio::test]
async fn etcd_malformed_object_fails_the_list() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    seed(&storage, "/registry/bad/", 2).await;
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();
    raw.put("/registry/bad/ns/zz", "not json", None)
        .await
        .unwrap();
    let err = storage
        .list_paginated::<Value>("/registry/bad/", 10, None)
        .await
        .unwrap_err();
    assert!(
        kubernetes_rs_storage::codec::is_decode_error(&err),
        "{err:?}"
    );
}

/// The unpaginated reads abort too (`GetList`, etcd3/store.go:821-839).
#[tokio::test]
async fn etcd_malformed_object_fails_the_unpaginated_lists() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    seed(&storage, "/registry/badall/", 2).await;
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();
    raw.put("/registry/badall/ns/zz", "{not json", None)
        .await
        .unwrap();
    let revision = storage.current_revision().await.unwrap();
    for r in [
        storage.list::<Value>("/registry/badall/").await,
        storage
            .list_at_revision::<Value>("/registry/badall/", revision)
            .await,
    ] {
        assert!(
            matches!(r, Err(kubernetes_rs_common::Error::Serialization(_))),
            "{r:?}"
        );
    }
}

/// With `AllowUnsafeMalformedObjectDeletion` on, a LIST reads on past corrupt
/// values and names them all, also across pages (`GetList`,
/// etcd3/store.go:821-846, 887-890). Process-wide gate: nextest runs each test
/// in its own process.
#[tokio::test]
async fn etcd_corrupt_objects_are_all_reported_with_the_gate_on() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let gate = |on| {
        kubernetes_rs_common::feature_gates::set_from_map(&[(
            "AllowUnsafeMalformedObjectDeletion".to_string(),
            on,
        )])
        .unwrap()
    };
    gate(true);
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    seed(&storage, "/registry/pods/", 2).await;
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();
    raw.put("/registry/pods/ns/a", "{not json", None)
        .await
        .unwrap();
    // not UTF-8 either: aggregated like any other value that cannot be read
    raw.put("/registry/pods/ns/z", vec![0xff_u8, 0xfe, b'{'], None)
        .await
        .unwrap();
    for r in [
        storage.list::<Value>("/registry/pods/").await,
        storage
            .list_paginated::<Value>("/registry/pods/", 3, None)
            .await
            .map(|p| p.0),
    ] {
        let Err(kubernetes_rs_common::Error::Status(status)) = r else {
            panic!("{r:?}");
        };
        assert_eq!(status.reason.as_deref(), Some("StorageReadError"));
        let causes = status.details.unwrap().causes.unwrap();
        let fields: Vec<_> = causes.iter().filter_map(|c| c.field.as_deref()).collect();
        assert_eq!(fields, ["/registry/pods/ns/a", "/registry/pods/ns/z"]);
    }
    // A full page evaluates no further value, so `z` is not reached.
    let Err(kubernetes_rs_common::Error::Status(status)) = storage
        .list_paginated::<Value>("/registry/pods/", 2, None)
        .await
    else {
        panic!("expected a Status");
    };
    assert_eq!(status.details.unwrap().causes.unwrap().len(), 1);
    gate(false);
}

fn set_unsafe_deletion_gate(on: bool) {
    kubernetes_rs_common::feature_gates::set_from_map(&[(
        "AllowUnsafeMalformedObjectDeletion".to_string(),
        on,
    )])
    .unwrap()
}

async fn put_corrupt(url: &str, prefix: &str, n: usize) {
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();
    for i in 0..n {
        raw.put(format!("{prefix}c{i:03}"), "{not json", None)
            .await
            .unwrap();
    }
}

/// `corruptObjErrAggregator` over several ranged reads: 100 causes are all
/// reported, the 101st turns into the truncation sentinel.
#[tokio::test]
async fn etcd_corrupt_objects_are_truncated_after_100_across_pages() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    set_unsafe_deletion_gate(true);
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    for (prefix, corrupt, causes, truncated) in [
        ("/registry/configmaps/", 100, 100, false),
        ("/registry/pods/", 103, 101, true),
    ] {
        put_corrupt(&url, prefix, corrupt).await;
        let Err(kubernetes_rs_common::Error::Status(status)) =
            storage.list_paginated::<Value>(prefix, 7, None).await
        else {
            panic!("expected a Status");
        };
        let got = status.details.unwrap().causes.unwrap();
        assert_eq!(got.len(), causes);
        assert_eq!(
            got.last().unwrap().reason.as_deref() == Some("FieldValueTooMany"),
            truncated
        );
    }
    set_unsafe_deletion_gate(false);
}

/// With the gate off the first corrupt value aborts, also one that a later
/// ranged read reaches.
#[tokio::test]
async fn etcd_corrupt_object_on_a_later_page_aborts_with_the_gate_off() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    seed(&storage, "/registry/pods/", 2).await;
    put_corrupt(&url, "/registry/pods/ns/z", 1).await;
    let (first, token) = storage
        .list_paginated::<Value>("/registry/pods/", 2, None)
        .await
        .unwrap();
    assert_eq!(first.len(), 2);
    let r = storage
        .list_paginated::<Value>("/registry/pods/", 2, token.as_deref())
        .await;
    assert!(
        matches!(r, Err(kubernetes_rs_common::Error::Serialization(_))),
        "{r:?}"
    );
}

/// `GetList` reads under the prepared key: `--etcd-prefix` applies to a
/// paged LIST as to any other.
#[tokio::test]
async fn etcd_paginated_list_reads_under_the_etcd_prefix() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url])
        .await
        .unwrap()
        .with_key_prefix("/tenant");
    seed(&storage, "/registry/pods/", 3).await;
    let (first, token) = storage
        .list_paginated::<Value>("/registry/pods/", 2, None)
        .await
        .unwrap();
    let (rest, next) = storage
        .list_paginated::<Value>("/registry/pods/", 2, token.as_deref())
        .await
        .unwrap();
    let names: Vec<String> = first.iter().chain(&rest).map(name).collect();
    assert_eq!(names, ["o0", "o1", "o2"]);
    assert!(next.is_none());
}

/// A pinned continue whose revision was compacted is the resumable 410
/// (`handleCompactedErrorForPaging`); resuming with its `rv = -1` token reads
/// at the current revision and completes the walk.
#[tokio::test]
async fn etcd_compaction_between_pages_is_resumable() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    seed(&storage, "/registry/cp/", 5).await;

    let (p1, t1): (Vec<Value>, _) = storage
        .list_paginated("/registry/cp/", 2, None)
        .await
        .unwrap();
    assert_eq!(p1.len(), 2);
    let t1 = t1.unwrap();

    // Advance the revision, then compact past page 1's pin.
    storage
        .create(
            "/registry/cp/ns/o9",
            &json!({"metadata": {"name": "o9", "namespace": "ns"}}),
        )
        .await
        .unwrap();
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();
    let head = raw
        .get("/registry/cp/", None)
        .await
        .unwrap()
        .header()
        .unwrap()
        .revision();
    raw.compact(head, None).await.unwrap();

    let err = storage
        .list_paginated::<Value>("/registry/cp/", 2, Some(&t1))
        .await
        .unwrap_err();
    let token = match err {
        kubernetes_rs_common::Error::GoneWithContinue { continue_token, .. } => continue_token,
        other => panic!("expected GoneWithContinue, got {other:?}"),
    };
    let d = kubernetes_rs_storage::decode_default_token(&token).unwrap();
    assert_eq!(d.compacted_at, Some(-1));
    assert_eq!(d.start_key, "ns/o1\0");

    let mut names: Vec<String> = p1.iter().map(name).collect();
    let mut tok = Some(token);
    while let Some(t) = tok {
        let (p, n): (Vec<Value>, _) = storage
            .list_paginated("/registry/cp/", 2, Some(&t))
            .await
            .unwrap();
        names.extend(p.iter().map(name));
        tok = n;
    }
    assert_eq!(names, ["o0", "o1", "o2", "o3", "o4", "o9"]);
}
