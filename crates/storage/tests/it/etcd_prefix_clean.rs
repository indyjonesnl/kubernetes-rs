//! `clean_prefix` is Go's `path.Join("/", prefix)` (`path.Clean("/" + prefix)`),
//! etcd3/store.go `New`: `pathPrefix`. Pure, no etcd needed.

use kubernetes_rs_storage::etcd::{clean_prefix, to_etcd_key};

#[test]
fn clean_prefix_matches_go_path_join() {
    for (input, want) in [
        ("tenant", "/tenant"),
        ("/tenant/", "/tenant"),
        ("//a//b/", "/a/b"),
        ("/tenant/../other", "/other"),
        (".", "/"),
        ("tenant/./other", "/tenant/other"),
        ("/../x", "/x"),
        ("..", "/"),
        ("", "/"),
        ("/", "/"),
        ("a/b/../../..", "/"),
        ("/registry", "/registry"),
    ] {
        assert_eq!(clean_prefix(input), want, "clean_prefix({input:?})");
    }
}

#[test]
fn dotdot_prefix_maps_registry_keys() {
    assert_eq!(
        to_etcd_key(&clean_prefix("/a/../tenant"), "/registry/pods/a"),
        "/tenant/pods/a"
    );
    assert_eq!(
        to_etcd_key(&clean_prefix(".."), "/registry/pods/a"),
        "/pods/a"
    );
}
