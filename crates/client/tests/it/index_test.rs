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
        meta_namespace_index_func(|p: &Pod| Some(p.ns.to_string())),
    );
    ix.insert(
        "label".into(),
        Arc::new(|p: &Pod| p.labels.iter().map(|l| l.to_string()).collect()),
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
    more.insert("name".into(), Arc::new(|p: &Pod| vec![p.name.to_string()]));
    s.add_indexers(more).unwrap();
    assert_eq!(s.index_keys("name", "two").unwrap(), vec!["b/two"]);
    let mut clash: HashMap<String, IndexFunc<Pod>> = HashMap::new();
    clash.insert("name".into(), Arc::new(|_: &Pod| vec![]));
    assert!(s
        .add_indexers(clash)
        .unwrap_err()
        .contains("indexer conflict"));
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
