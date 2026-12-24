//! `corruptObjErrAggregator` (etcd3/corrupt_obj_deleter.go).
use kubernetes_rs_common::Error;
use kubernetes_rs_storage::corrupt_obj::{Corruption, ListErrorAggregator};
use kubernetes_rs_storage::etcd::{build_list_page_with, RawKv};
use serde_json::Value;

const PREFIX: &str = "/registry/pods/ns/";

fn status(e: Error) -> kubernetes_rs_common::types::Status {
    match e {
        Error::Status(s) => *s,
        other => panic!("not a Status: {other:?}"),
    }
}

fn corrupt(i: usize) -> (String, Error) {
    (
        format!("{PREFIX}p{i}"),
        Error::Storage("bits flipped".into()),
    )
}

#[test]
fn default_aggregator_aborts_on_the_first_error() {
    let mut a = ListErrorAggregator::abort_on_first_error();
    let (key, err) = corrupt(0);
    let got = a.aggregate(PREFIX, &key, Corruption::Untransformable, err);
    assert!(matches!(got, Err(Error::Storage(m)) if m == "bits flipped"));
}

#[test]
fn corrupt_objects_are_reported_as_a_store_read_error() {
    let mut a = ListErrorAggregator::corrupt_objects(100);
    let (key, err) = corrupt(0);
    a.aggregate(PREFIX, &key, Corruption::Untransformable, err)
        .unwrap();
    let (key, err) = corrupt(1);
    a.aggregate(PREFIX, &key, Corruption::Undecodable(7), err)
        .unwrap();
    let s = status(a.finish(PREFIX).unwrap_err());
    assert_eq!(s.code, Some(500));
    assert_eq!(s.reason.as_deref(), Some("StorageReadError"));
    assert_eq!(
        s.message.as_deref(),
        Some("failed to read one or more pods from the storage")
    );
    let details = s.details.unwrap();
    assert_eq!(details.name.as_deref(), Some("list"));
    assert_eq!(details.kind.as_deref(), Some("pods"));
    let causes = details.causes.unwrap();
    assert_eq!(causes.len(), 2);
    assert_eq!(
        causes[0].reason.as_deref(),
        Some("UnexpectedServerResponse")
    );
    assert_eq!(causes[0].field.as_deref(), Some("/registry/pods/ns/p0"));
    assert!(causes[1]
        .message
        .as_deref()
        .unwrap()
        .contains("object not decodable revision=7"));
}

#[test]
fn the_list_is_truncated_after_max_count_errors() {
    let mut a = ListErrorAggregator::corrupt_objects(2);
    for i in 0..2 {
        let (key, err) = corrupt(i);
        a.aggregate(PREFIX, &key, Corruption::Untransformable, err)
            .unwrap();
    }
    let (key, err) = corrupt(2);
    let s = status(
        a.aggregate(PREFIX, &key, Corruption::Untransformable, err)
            .unwrap_err(),
    );
    let causes = s.details.unwrap().causes.unwrap();
    assert_eq!(causes.len(), 3);
    assert_eq!(causes[2].reason.as_deref(), Some("FieldValueTooMany"));
}

/// The page builder goes on past a corrupt value and leaves the report to the
/// caller.
#[test]
fn a_page_collects_every_corrupt_value() {
    let kv = |name: &str, value: &str| RawKv {
        key: format!("{PREFIX}{name}"),
        value: value.as_bytes().to_vec(),
        mod_revision: 7,
    };
    let raw = vec![
        kv("a", "{bad"),
        kv("b", r#"{"metadata":{"name":"b"}}"#),
        kv("c", "{bad"),
    ];
    let mut a = ListErrorAggregator::corrupt_objects(100);
    let plain = |_: &str, raw: &[u8]| {
        String::from_utf8(raw.to_vec()).map_err(|e| Error::Storage(e.to_string()))
    };
    let (items, _) =
        build_list_page_with::<Value>(PREFIX, PREFIX, raw, false, 9, 10, &plain, &mut a).unwrap();
    assert_eq!(items.len(), 1);
    let s = status(a.finish(PREFIX).unwrap_err());
    assert_eq!(s.details.unwrap().causes.unwrap().len(), 2);
}

#[test]
fn a_full_page_evaluates_no_further_value() {
    let kv = |name: &str, value: &str| RawKv {
        key: format!("{PREFIX}{name}"),
        value: value.as_bytes().to_vec(),
        mod_revision: 7,
    };
    let raw = vec![kv("a", "{}"), kv("b", "{bad")];
    let mut a = ListErrorAggregator::corrupt_objects(100);
    let plain = |_: &str, raw: &[u8]| Ok(String::from_utf8_lossy(raw).into_owned());
    let (items, next) =
        build_list_page_with::<Value>(PREFIX, PREFIX, raw, false, 9, 1, &plain, &mut a).unwrap();
    assert_eq!(items.len(), 1);
    // `hasMore = true` with `lastKey` the last value evaluated.
    let token = kubernetes_rs_storage::decode_default_token(&next.unwrap()).unwrap();
    assert_eq!(token.start_key, "a\0");
    a.finish(PREFIX).unwrap();
}
