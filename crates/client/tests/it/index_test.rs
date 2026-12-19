//! Ported from client-go `index_test.go` / `thread_safe_store_test.go`
//! (TestGetIndexFuncValues, TestMultiIndexKeys, TestThreadSafeStoreDeleteRemovesEmptySetsFromIndex).

use kubernetes_rs_client::index::{
    meta_namespace_index_func, IndexFunc, IndexedStore, NAMESPACE_INDEX,
};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq)]
struct Pod {
    ns: &'static str,
    name: &'static str,
    labels: Vec<&'static str>,
}

fn p(ns: &'static str, name: &'static str, labels: &[&'static str]) -> Pod {
    Pod {
        ns,
        name,
        labels: labels.to_vec(),
    }
}

fn store() -> IndexedStore<Pod> {
    let mut ix: HashMap<String, IndexFunc<Pod>> = HashMap::new();
    ix.insert(
        NAMESPACE_INDEX.into(),
        meta_namespace_index_func(|p: &Pod| Ok(p.ns.to_string())),
    );
    ix.insert(
        "label".into(),
        Arc::new(|p: &Pod| Ok(p.labels.iter().map(|l| l.to_string()).collect())),
    );
    IndexedStore::new(ix)
}

#[test]
fn by_index_and_multi_valued_indexes() {
    let s = store();
    s.insert("a/one", p("a", "one", &["x", "y"]));
    s.insert("a/two", p("a", "two", &["y"]));
    s.insert("b/three", p("b", "three", &["x"]));
    assert_eq!(s.list_by_namespace("a").unwrap().len(), 2);
    assert_eq!(
        s.index_keys("label", "x").unwrap(),
        vec!["a/one", "b/three"]
    );
    assert_eq!(s.index_keys("label", "y").unwrap(), vec!["a/one", "a/two"]);
    assert!(s.by_index("missing", "x").is_err());
    assert!(s.by_index("label", "nope").unwrap().is_empty());
}

#[test]
fn update_moves_key_between_index_values_and_delete_prunes_empty_sets() {
    let s = store();
    s.insert("a/one", p("a", "one", &["x"]));
    s.insert("a/one", p("a", "one", &["z"]));
    assert!(s.index_keys("label", "x").unwrap().is_empty());
    assert_eq!(s.index_keys("label", "z").unwrap(), vec!["a/one"]);
    // TestThreadSafeStoreDeleteRemovesEmptySetsFromIndex
    s.remove("a/one");
    assert!(s.list_index_func_values("label").is_empty());
    assert!(s.list_index_func_values(NAMESPACE_INDEX).is_empty());
}

#[test]
fn replace_rebuilds_indices_and_add_indexers_indexes_existing_items() {
    let s = store();
    s.insert("a/one", p("a", "one", &["x"]));
    let mut fresh = HashMap::new();
    fresh.insert("b/two".to_string(), p("b", "two", &["y"]));
    s.replace(fresh);
    assert!(s.list_by_namespace("a").unwrap().is_empty());
    assert_eq!(s.list_by_namespace("b").unwrap().len(), 1);

    let mut more: HashMap<String, IndexFunc<Pod>> = HashMap::new();
    more.insert(
        "name".into(),
        Arc::new(|p: &Pod| Ok(vec![p.name.to_string()])),
    );
    s.add_indexers(more).unwrap();
    assert_eq!(s.index_keys("name", "two").unwrap(), vec!["b/two"]);
    let mut clash: HashMap<String, IndexFunc<Pod>> = HashMap::new();
    clash.insert("name".into(), Arc::new(|_: &Pod| Ok(vec![])));
    assert!(s
        .add_indexers(clash)
        .unwrap_err()
        .contains("indexer conflict"));
}

#[test]
fn meta_namespace_func_errors_without_meta_and_indexes_cluster_scoped_under_empty() {
    // MetaNamespaceIndexFunc: "object has no meta" is an error, distinct from "".
    let f = meta_namespace_index_func(|p: &Pod| {
        if p.name == "nometa" {
            Err("no accessor".to_string())
        } else {
            Ok(p.ns.to_string())
        }
    });
    let err = f(&p("a", "nometa", &[])).unwrap_err();
    assert!(err.contains("object has no meta"), "{err}");
    assert_eq!(f(&p("", "node", &[])).unwrap(), vec![String::new()]);

    let s = store();
    s.insert("node1", p("", "node1", &[]));
    assert_eq!(s.index_keys(NAMESPACE_INDEX, "").unwrap(), vec!["node1"]);
}

#[test]
#[should_panic(
    expected = "unable to calculate an index entry for key \"k\" on index \"namespace\""
)]
fn indexer_error_on_insert_panics_like_update_single_index() {
    let mut ix: HashMap<String, IndexFunc<Pod>> = HashMap::new();
    ix.insert(
        NAMESPACE_INDEX.into(),
        meta_namespace_index_func(|_: &Pod| Err("boom".to_string())),
    );
    IndexedStore::new(ix).insert("k", p("a", "x", &[]));
}

#[test]
fn index_returns_error_for_unknown_index_and_indexer_failure() {
    let s = store();
    assert!(s.index("missing", &p("a", "x", &[])).is_err());
    let mut more: HashMap<String, IndexFunc<Pod>> = HashMap::new();
    more.insert("bad".into(), Arc::new(|_: &Pod| Err("nope".to_string())));
    // no items yet, so adding the failing indexer does not panic
    s.add_indexers(more).unwrap();
    assert_eq!(s.index("bad", &p("a", "x", &[])).unwrap_err(), "nope");
}

#[test]
fn index_dedups_objects_matching_several_values() {
    let s = store();
    s.insert("a/one", p("a", "one", &["x", "y"]));
    s.insert("a/two", p("a", "two", &["y"]));
    s.insert("b/three", p("b", "three", &["z"]));
    // a/one matches via both x and y; must appear once. a/two via y.
    let got = s.index("label", &p("q", "q", &["x", "y", "y"])).unwrap();
    assert_eq!(got.len(), 2);
    let mut names: Vec<_> = got.iter().map(|p| p.name).collect();
    names.sort();
    assert_eq!(names, vec!["one", "two"]);
}

#[test]
fn duplicate_values_from_one_object_index_key_once() {
    let s = store();
    s.insert("a/one", p("a", "one", &["x", "x"]));
    assert_eq!(s.index_keys("label", "x").unwrap(), vec!["a/one"]);
    s.remove("a/one");
    assert!(s.list_index_func_values("label").is_empty());
}

#[test]
fn add_indexers_conflict_leaves_existing_unchanged() {
    let s = store();
    s.insert("a/one", p("a", "one", &["x"]));
    let mut mixed: HashMap<String, IndexFunc<Pod>> = HashMap::new();
    mixed.insert("label".into(), Arc::new(|_: &Pod| Ok(vec!["other".into()])));
    mixed.insert("fresh".into(), Arc::new(|_: &Pod| Ok(vec!["f".into()])));
    assert!(s.add_indexers(mixed).is_err());
    // existing indexer untouched, and the non-conflicting one was not added
    assert_eq!(s.index_keys("label", "x").unwrap(), vec!["a/one"]);
    assert!(s.index_keys("label", "other").unwrap().is_empty());
    assert!(s.index_keys("fresh", "f").is_err());
    let mut names: Vec<_> = s.get_indexers().keys().cloned().collect();
    names.sort();
    assert_eq!(names, vec!["label", "namespace"]);
}

/// thread_safe_store.go `Replace`: the swap and the index rebuild are one
/// critical section; the diff reports old objects, repeats and removals.
#[test]
fn replace_with_diff_swaps_atomically_and_rebuilds_indexes() {
    let s = store();
    s.insert("a/one", p("a", "one", &["x"]));
    s.insert("a/gone", p("a", "gone", &["x"]));
    let (changes, gone) = s.replace_with_diff(vec![
        ("a/one".into(), p("a", "one", &["z"])),
        ("b/new".into(), p("b", "new", &["x"])),
        ("b/new".into(), p("b", "new", &["y"])),
    ]);
    assert_eq!(changes.len(), 3);
    assert_eq!(changes[0].1, Some(p("a", "one", &["x"])));
    assert_eq!(changes[1].1, None);
    assert_eq!(changes[2].1, Some(p("b", "new", &["x"])));
    assert_eq!(gone, vec![("a/gone".to_string(), p("a", "gone", &["x"]))]);
    assert_eq!(s.len(), 2);
    assert!(s.index_keys("label", "x").unwrap().is_empty());
    assert_eq!(s.index_keys("label", "z").unwrap(), vec!["a/one"]);
    assert_eq!(s.index_keys("label", "y").unwrap(), vec!["b/new"]);
}

/// The store hands out shared pointers: two reads are the same allocation,
/// and replacing an object leaves earlier readers' `Arc` untouched
/// (client-go stores pointers; objects are immutable once stored).
#[test]
fn store_values_are_shared_arcs() {
    use kubernetes_rs_client::index::IndexedStore;
    use std::collections::HashMap;
    use std::sync::Arc;
    let s: IndexedStore<String> = IndexedStore::new(HashMap::new());
    s.insert("a", "one".to_string());
    let x = s.get_arc("a").unwrap();
    let y = s.get_arc("a").unwrap();
    assert!(Arc::ptr_eq(&x, &y));
    assert!(Arc::ptr_eq(&x, &s.items_arc()[0]));
    s.insert("a", "two".to_string());
    assert_eq!(*x, "one");
    assert_eq!(*s.get_arc("a").unwrap(), "two");
}

/// Neither `T: Clone` nor a value-returning method is needed to share
/// objects; `index_arc` hands out the stored pointers (thread_safe_store.go
/// `Index` returns `c.items[storeKey]`).
#[test]
fn arc_accessors_need_no_clone_and_index_arc_shares() {
    use kubernetes_rs_client::index::IndexedStore;
    use std::collections::HashMap;
    use std::sync::Arc;
    struct NoClone(&'static str);
    let mut ix: HashMap<String, kubernetes_rs_client::index::IndexFunc<NoClone>> = HashMap::new();
    ix.insert(
        "v".into(),
        Arc::new(|o: &NoClone| Ok(vec![o.0.to_string()])),
    );
    let s = IndexedStore::new(ix);
    s.insert_arc("a", Arc::new(NoClone("x")));
    let got = s.index_arc("v", &NoClone("x")).unwrap();
    assert!(Arc::ptr_eq(&got[0], &s.get_arc("a").unwrap()));
    assert!(s.remove_arc("a").is_some());
    let kept = Arc::new(NoClone("y"));
    let mut m = HashMap::new();
    m.insert("b".to_string(), kept.clone());
    s.replace_arc(m);
    assert!(Arc::ptr_eq(&kept, &s.get_arc("b").unwrap()));
    assert!(s.get_arc("a").is_none());
    assert!(Arc::ptr_eq(&kept, &s.by_index_arc("v", "y").unwrap()[0]));
}

/// `threadSafeMap.Transaction` (thread_safe_store.go:247): the writes apply in
/// order under one lock, the indexes follow, and each write reports what it
/// replaced or deleted.
#[test]
fn transaction_applies_writes_in_order_and_keeps_indexes() {
    use kubernetes_rs_client::index::{Transaction, TransactionStore};
    let s = store();
    s.insert("a/one", p("a", "one", &["x"]));
    s.insert("a/two", p("a", "two", &["x"]));
    let olds = s
        .transaction(vec![
            Transaction::Add("b/three".into(), Arc::new(p("b", "three", &["x"]))),
            Transaction::Update("a/one".into(), Arc::new(p("a", "one", &["z"]))),
            Transaction::Delete("a/two".into()),
            Transaction::Delete("a/missing".into()),
            // The same key again: sees the earlier write of this transaction.
            Transaction::Update("a/one".into(), Arc::new(p("a", "one", &["w"]))),
        ])
        .ok()
        .unwrap();
    assert_eq!(olds.len(), 5);
    assert!(olds[0].is_none());
    assert_eq!(olds[1].as_deref(), Some(&p("a", "one", &["x"])));
    assert_eq!(olds[2].as_deref(), Some(&p("a", "two", &["x"])));
    assert!(olds[3].is_none());
    assert_eq!(olds[4].as_deref(), Some(&p("a", "one", &["z"])));
    assert_eq!(s.len(), 2);
    assert_eq!(s.index_keys("label", "x").unwrap(), vec!["b/three"]);
    assert!(s.index_keys("label", "z").unwrap().is_empty());
    assert_eq!(s.index_keys("label", "w").unwrap(), vec!["a/one"]);
    assert_eq!(s.list_by_namespace("a").unwrap().len(), 1);
}
