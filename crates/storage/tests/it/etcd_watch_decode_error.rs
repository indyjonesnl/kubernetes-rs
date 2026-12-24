//! A stored value the codec cannot decode ends an etcd watch: nothing that
//! follows it is delivered, from the same response or a later one
//! (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go`: `prepareObjs`
//! returns the error, `serialProcessEvents` calls `sendError` and returns).
//! Needs Docker (soft-skips, as the other etcd tests do).

use crate::etcd_list_paginated::start_etcd;
use futures::StreamExt;
use kubernetes_rs_storage::{etcd::EtcdStorage, Storage, WatchEvent, WatchStream};
use std::time::Duration;

const PREFIX: &str = "/registry/configmaps/";

fn object(name: &str) -> String {
    format!(r#"{{"metadata":{{"name":"{name}","namespace":"ns"}}}}"#)
}

async fn next(watch: &mut WatchStream) -> Option<kubernetes_rs_common::Result<WatchEvent>> {
    tokio::time::timeout(Duration::from_secs(10), watch.next())
        .await
        .expect("the watch neither delivered nor ended")
}

async fn assert_ends_at_the_corrupt_value(mut watch: WatchStream) {
    let first = next(&mut watch).await;
    assert!(
        matches!(&first, Some(Ok(WatchEvent::Added(key, _))) if key.ends_with("/a")),
        "{first:?}"
    );
    let second = next(&mut watch).await;
    assert!(matches!(second, Some(Err(_))), "{second:?}");
    let after = next(&mut watch).await;
    assert!(after.is_none(), "delivered after the error: {after:?}");
}

#[tokio::test]
async fn etcd_watch_delivers_nothing_after_an_undecodable_value() {
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();
    let from = storage.current_revision().await.unwrap();
    let live = storage.watch(PREFIX).await.unwrap();

    let mut bad = kubernetes_rs_storage::codec::PROTO_MAGIC.to_vec();
    bad.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff]);
    for (name, value) in [
        ("a", object("a").into_bytes()),
        ("b", bad),
        ("c", object("c").into_bytes()),
    ] {
        raw.put(format!("{PREFIX}ns/{name}"), value, None)
            .await
            .unwrap();
    }
    assert_ends_at_the_corrupt_value(live).await;

    // All three writes replayed to a watch that starts behind them.
    let replay = storage.watch_from_revision(PREFIX, from + 1).await.unwrap();
    assert_ends_at_the_corrupt_value(replay).await;
}
