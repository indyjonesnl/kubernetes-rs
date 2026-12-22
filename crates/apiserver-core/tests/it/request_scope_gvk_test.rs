//! `RequestScope.Kind` handed to the protobuf request decode as
//! `Serializer.Decode`'s default `gvk` (`handlers/create.go:127`).

use axum::http::Method;
use kubernetes_rs_apiserver_core::audit::request_info;
use kubernetes_rs_apiserver_core::request_scope::request_scope_gvk;

fn scope(method: Method, path: &str) -> Option<(String, String, String)> {
    request_scope_gvk(&method, &request_info(&method, path, None))
        .map(|g| (g.group, g.version, g.kind))
}

fn gvk(g: &str, v: &str, k: &str) -> Option<(String, String, String)> {
    Some((g.into(), v.into(), k.into()))
}

#[test]
fn scope_kind_follows_the_resource_and_subresource() {
    assert_eq!(
        scope(Method::POST, "/api/v1/namespaces/x/pods"),
        gvk("", "v1", "Pod")
    );
    assert_eq!(
        scope(Method::PUT, "/apis/apps/v1/namespaces/x/deployments/d"),
        gvk("apps", "v1", "Deployment")
    );
    // A subresource is served with its own kind (`fqKindToRegister`).
    assert_eq!(
        scope(Method::POST, "/api/v1/namespaces/x/pods/p/binding"),
        gvk("", "v1", "Binding")
    );
}

#[test]
fn non_resource_and_unknown_requests_have_no_scope_kind() {
    assert_eq!(scope(Method::POST, "/healthz"), None);
    assert_eq!(
        scope(Method::POST, "/apis/example.com/v1/namespaces/x/widgets"),
        None
    );
}

#[test]
fn delete_defaults_to_meta_delete_options() {
    // handlers/delete.go:103 (single) and :280 (collection).
    assert_eq!(
        scope(Method::DELETE, "/api/v1/namespaces/x/pods/p"),
        gvk("meta.k8s.io", "v1", "DeleteOptions")
    );
    assert_eq!(
        scope(Method::DELETE, "/apis/apps/v1/namespaces/x/deployments"),
        gvk("meta.k8s.io", "v1", "DeleteOptions")
    );
    // Not a resource request: no handler decodes it.
    assert_eq!(scope(Method::DELETE, "/healthz"), None);
}

#[test]
fn patch_and_reads_take_no_default() {
    assert_eq!(scope(Method::PATCH, "/api/v1/namespaces/x/pods/p"), None);
    assert_eq!(scope(Method::GET, "/api/v1/namespaces/x/pods/p"), None);
}
