//! `metadata::get` / `metadata::list` against an in-process HTTP server
//! (client-go metadata/metadata.go `Get` :181, `List` :220, and its
//! metadata_test.go native-vs-fallback decode cases).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::metadata;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn server(body: Value) -> String {
    let body = body.to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    url
}

async fn get(body: Value) -> Result<Value, String> {
    let url = server(body).await;
    let c = ApiClient::new(&url, false, None).unwrap();
    metadata::get(&c, "/api/v1/pods/p")
        .await
        .map_err(|e| e.to_string())
}

async fn list(body: Value) -> Result<Value, String> {
    let url = server(body).await;
    let c = ApiClient::new(&url, false, None).unwrap();
    metadata::list(&c, "/api/v1/pods")
        .await
        .map_err(|e| e.to_string())
}

#[tokio::test]
async fn get_native_returned_as_is_without_likelihood_check() {
    // No uid/name/...: the fallback would reject it, the native path must not.
    let body = json!({
        "apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadata",
        "metadata": {"labels": {"a": "b"}}
    });
    assert_eq!(get(body.clone()).await.unwrap(), body);
}

#[tokio::test]
async fn get_fallback_reduces_full_resource_and_clears_type_meta() {
    let got = get(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "labels": {"a": "b"}},
        "spec": {"containers": []}
    }))
    .await
    .unwrap();
    assert_eq!(
        got,
        json!({"metadata": {"name": "p", "namespace": "ns", "labels": {"a": "b"}}})
    );
}

#[tokio::test]
async fn get_fallback_rejects_invalid_metadata() {
    let err = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {}}))
        .await
        .unwrap_err();
    assert!(
        err.contains("object does not appear to match the ObjectMeta schema"),
        "{err}"
    );
    let err = get(json!({"apiVersion": "v1", "kind": "Pod", "spec": {}}))
        .await
        .unwrap_err();
    assert!(err.contains("does not appear to match"), "{err}");
}

#[tokio::test]
async fn get_fallback_wrongly_typed_metadata_is_decode_error() {
    let err = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": 5}}))
        .await
        .unwrap_err();
    assert!(
        err.contains("unable to decode returned object as PartialObjectMetadata"),
        "{err}"
    );
}

#[tokio::test]
async fn get_unexpected_meta_kind_errors() {
    let err = get(json!({"apiVersion": "meta.k8s.io/v1", "kind": "Table"}))
        .await
        .unwrap_err();
    assert!(
        err.contains("unexpected object, expected PartialObjectMetadata but got Table"),
        "{err}"
    );
}

#[tokio::test]
async fn list_native_returned_as_is() {
    let body = json!({
        "apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadataList",
        "metadata": {"resourceVersion": "9", "continue": "tok"},
        "items": [{"apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadata",
                   "metadata": {"name": "a"}}]
    });
    assert_eq!(list(body.clone()).await.unwrap(), body);
}

#[tokio::test]
async fn list_fallback_keeps_item_type_meta_and_clears_list_type_meta() {
    let got = list(json!({
        "apiVersion": "v1", "kind": "PodList",
        "metadata": {"resourceVersion": "42", "continue": "next"},
        "items": [{"apiVersion": "v1", "kind": "Pod",
                   "metadata": {"name": "a"}, "spec": {"x": 1}}]
    }))
    .await
    .unwrap();
    assert_eq!(
        got,
        json!({
            "metadata": {"resourceVersion": "42", "continue": "next"},
            "items": [{"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "a"}}]
        })
    );
}

#[tokio::test]
async fn list_fallback_missing_or_null_items_is_ok() {
    let got =
        list(json!({"apiVersion": "v1", "kind": "PodList", "metadata": {"resourceVersion": "1"}}))
            .await
            .unwrap();
    assert_eq!(got["metadata"]["resourceVersion"], "1");
    assert!(
        list(json!({"apiVersion": "v1", "kind": "PodList", "items": null}))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn list_fallback_non_array_items_is_decode_error() {
    let err = list(json!({"apiVersion": "v1", "kind": "PodList", "items": "nope"}))
        .await
        .unwrap_err();
    assert!(
        err.contains("unable to decode returned object as PartialObjectMetadataList"),
        "{err}"
    );
}

#[tokio::test]
async fn list_fallback_wrongly_typed_item_metadata_is_decode_error() {
    let err = list(json!({
        "apiVersion": "v1", "kind": "PodList",
        "items": [{"metadata": {"labels": "x"}}]
    }))
    .await
    .unwrap_err();
    assert!(err.contains("unable to decode"), "{err}");
}

#[tokio::test]
async fn unregistered_meta_kind_takes_the_fallback() {
    let body = json!({"apiVersion": "meta.k8s.io/v1", "kind": "Bogus", "metadata": {"name": "p"}});
    assert_eq!(get(body).await.unwrap(), json!({"metadata": {"name": "p"}}));
    let got = list(json!({
        "apiVersion": "meta.k8s.io/v1", "kind": "BogusList",
        "items": [{"metadata": {"name": "a"}}]
    }))
    .await
    .unwrap();
    assert_eq!(got["items"][0]["metadata"]["name"], "a");
}

#[tokio::test]
async fn registered_unexpected_kinds_error_on_get_and_list() {
    for (av, kind) in [
        ("meta.k8s.io/v1", "Table"),
        ("meta.k8s.io/v1beta1", "PartialObjectMetadata"),
        ("v1", "Status"),
    ] {
        let body = json!({"apiVersion": av, "kind": kind, "metadata": {"name": "p"}});
        let err = list(body).await.unwrap_err();
        assert!(err.contains("unexpected object"), "{av} {kind}: {err}");
    }
    let err = get(json!({"apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadataList"}))
        .await
        .unwrap_err();
    assert!(err.contains("unexpected object"), "{err}");
}

fn malformed_metadata() -> Vec<Value> {
    vec![
        json!({"name": "p", "creationTimestamp": "garbage"}),
        json!({"name": "p", "creationTimestamp": 5}),
        json!({"name": "p", "deletionTimestamp": "not-a-time"}),
        json!({"name": "p", "managedFields": "invalid"}),
        json!({"name": "p", "managedFields": [{"time": "garbage"}]}),
        json!({"name": "p", "managedFields": [{"manager": 1}]}),
        json!({"name": "p", "generation": "x"}),
        json!({"name": "p", "deletionGracePeriodSeconds": "x"}),
        json!({"name": "p", "labels": {"a": 1}}),
        json!({"name": "p", "annotations": ["a"]}),
        json!({"name": "p", "finalizers": "f"}),
        json!({"name": "p", "ownerReferences": [{"controller": "yes"}]}),
    ]
}

#[tokio::test]
async fn malformed_object_meta_is_a_decode_error_on_get_and_list_fallback() {
    for m in malformed_metadata() {
        let err = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": m.clone()}))
            .await
            .unwrap_err();
        assert!(err.contains("unable to decode"), "{m}: {err}");
        let err = list(
            json!({"apiVersion": "v1", "kind": "PodList", "items": [{"metadata": m.clone()}]}),
        )
        .await
        .unwrap_err();
        assert!(err.contains("unable to decode"), "{m}: {err}");
    }
}

#[tokio::test]
async fn valid_timestamps_null_and_managed_fields_round_trip() {
    let m = json!({
        "name": "p", "creationTimestamp": "2026-01-01T00:00:00Z", "deletionTimestamp": null,
        "managedFields": [{"manager": "m", "operation": "Update", "apiVersion": "v1",
            "time": "2026-01-01T00:00:00Z", "fieldsType": "FieldsV1", "fieldsV1": {"f:a": {}}}]
    });
    let got = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": m.clone()}))
        .await
        .unwrap();
    let mut want = m;
    want.as_object_mut().unwrap().remove("deletionTimestamp");
    assert_eq!(got, json!({"metadata": want}));
}

#[tokio::test]
async fn missing_or_empty_api_version_is_rejected_on_get_and_list() {
    for av in [None, Some(""), Some("meta.k8s.io/")] {
        let mut b = json!({"kind": "Pod", "metadata": {"name": "p"}});
        if let Some(av) = av {
            b["apiVersion"] = json!(av);
        }
        let err = get(b.clone()).await.unwrap_err();
        assert!(
            err.starts_with("Object 'apiVersion' is missing in '"),
            "{av:?}: {err}"
        );
        let err = list(b).await.unwrap_err();
        assert!(
            err.contains("Object 'apiVersion' is missing"),
            "{av:?}: {err}"
        );
    }
    let err = get(json!({"apiVersion": "v1", "metadata": {"name": "p"}}))
        .await
        .unwrap_err();
    assert!(err.contains("Object 'Kind' is missing"), "{err}");
}

#[tokio::test]
async fn zero_creation_timestamp_does_not_count_as_likely_metadata() {
    for m in [
        json!({"creationTimestamp": "0001-01-01T00:00:00Z"}),
        json!({"creationTimestamp": "0001-01-01T01:00:00+01:00"}),
        json!({"creationTimestamp": null, "name": "", "uid": ""}),
    ] {
        let err = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": m.clone()}))
            .await
            .unwrap_err();
        assert!(err.contains("does not appear to match"), "{m}: {err}");
    }
    assert!(get(json!({"apiVersion": "v1", "kind": "Pod",
            "metadata": {"creationTimestamp": "2026-01-01T00:00:00Z"}}))
    .await
    .is_ok());
    assert!(get(json!({"apiVersion": "v1", "kind": "Pod",
            "metadata": {"creationTimestamp": "0001-01-01T00:00:00Z", "name": "p"}}))
    .await
    .is_ok());
}

#[tokio::test]
async fn unknown_metadata_fields_are_dropped_on_the_fallback() {
    let got = get(json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "bogusField": 1, "clusterName": "x"}}))
    .await
    .unwrap();
    assert_eq!(got, json!({"metadata": {"name": "p"}}));
    let got = list(json!({"apiVersion": "v1", "kind": "PodList",
        "items": [{"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "a", "bogus": true}}]}))
    .await
    .unwrap();
    assert_eq!(got["items"][0]["metadata"], json!({"name": "a"}));
}

#[tokio::test]
async fn internal_version_registered_kinds_error_and_unregistered_fall_back() {
    for kind in ["Table", "TableOptions", "ListOptions", "WatchEvent"] {
        let body = json!({"apiVersion": "meta.k8s.io/__internal", "kind": kind});
        let err = get(body.clone()).await.unwrap_err();
        assert!(err.contains("unexpected object"), "{kind}: {err}");
        let err = list(body).await.unwrap_err();
        assert!(err.contains("unexpected object"), "{kind}: {err}");
    }
    // PatchOptions is registered in v1 only, not in the internal version.
    let got = get(
        json!({"apiVersion": "meta.k8s.io/__internal", "kind": "PatchOptions",
        "metadata": {"name": "p"}}),
    )
    .await
    .unwrap();
    assert_eq!(got, json!({"metadata": {"name": "p"}}));
}

#[tokio::test]
async fn go_omitempty_rules_apply_to_object_meta_on_get_fallback() {
    let got = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {
        "name": "p", "generateName": "", "namespace": "", "selfLink": "", "uid": "",
        "resourceVersion": "", "generation": 0,
        "creationTimestamp": "0001-01-01T00:00:00Z", "deletionTimestamp": null,
        "labels": {}, "annotations": {}, "finalizers": [], "ownerReferences": [],
        "managedFields": []
    }}))
    .await
    .unwrap();
    assert_eq!(got, json!({"metadata": {"name": "p"}}));

    // Pointer fields omit only nil: a present 0 is kept; a non-nil zero
    // Time marshals as null.
    let got = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {
        "name": "p", "deletionGracePeriodSeconds": 0,
        "deletionTimestamp": "0001-01-01T00:00:00Z"
    }}))
    .await
    .unwrap();
    assert_eq!(
        got,
        json!({"metadata": {"name": "p", "deletionGracePeriodSeconds": 0, "deletionTimestamp": null}})
    );
}

#[tokio::test]
async fn go_omitempty_rules_apply_to_nested_entries() {
    let got = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {
        "name": "p",
        // OwnerReference's string fields have no omitempty; its pointers do.
        "ownerReferences": [{}, {"controller": false, "blockOwnerDeletion": false, "name": "o"}],
        "managedFields": [{"manager": "", "operation": "", "apiVersion": "",
            "fieldsType": "", "subresource": "", "time": null, "fieldsV1": null}]
    }}))
    .await
    .unwrap();
    let empty_ref = json!({"apiVersion": "", "kind": "", "name": "", "uid": ""});
    assert_eq!(
        got["metadata"]["ownerReferences"],
        json!([empty_ref, {"apiVersion": "", "kind": "", "name": "o", "uid": "",
            "controller": false, "blockOwnerDeletion": false}])
    );
    assert_eq!(got["metadata"]["managedFields"], json!([{}]));
}

#[tokio::test]
async fn timestamps_serialize_like_metav1_time() {
    let got = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {
        "name": "p", "creationTimestamp": "2026-01-01T01:00:00.123+01:00"
    }}))
    .await
    .unwrap();
    assert_eq!(
        got["metadata"]["creationTimestamp"],
        json!("2026-01-01T00:00:00Z")
    );
}

#[tokio::test]
async fn go_omitempty_rules_apply_to_list_meta_and_items() {
    let got = list(json!({"apiVersion": "v1", "kind": "PodList",
        "metadata": {"selfLink": "", "resourceVersion": "", "continue": "", "remainingItemCount": 0},
        "items": []}))
    .await
    .unwrap();
    assert_eq!(
        got,
        json!({"metadata": {"remainingItemCount": 0}, "items": []})
    );
    // `items` has no omitempty: a nil slice is `null`.
    let got = list(json!({"apiVersion": "v1", "kind": "PodList"}))
        .await
        .unwrap();
    assert_eq!(got, json!({"metadata": {}, "items": null}));
    // Items: metadata is a struct (always emitted), empty TypeMeta omitted.
    let got = list(json!({"apiVersion": "v1", "kind": "PodList",
        "items": [{"apiVersion": "", "kind": "", "metadata": {"name": "", "generation": 0}}]}))
    .await
    .unwrap();
    assert_eq!(got["items"], json!([{"metadata": {}}]));
}
