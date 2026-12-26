//! Client-side `kubectl apply` to an object that exists
//! (staging/src/k8s.io/kubectl/pkg/cmd/apply/{apply,patcher}.go).

use crate::apply_prune::{apply_manifest, default_openapi, serve, serve_with, Sent};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::apply_patcher::OpenApiPatch;
use kubernetes_rs_kubectl::discovery::ResourceMapping;
use serde_json::{json, Value};

const ANNOTATION: &str = "kubectl.kubernetes.io/last-applied-configuration";
const ITEM: &str = "/api/v1/namespaces/default/configmaps/a";
const STRATEGIC: &str = "application/strategic-merge-patch+json";

fn manifest(data: &str) -> String {
    format!("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndata:\n{data}")
}

/// The object on the server: `data`, last applied as `original`.
fn live(data: Value, original: Option<Value>) -> Value {
    let mut object = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
        "name": "a", "namespace": "default", "uid": "a"}, "data": data});
    if let Some(original) = original {
        object["metadata"]["annotations"] = json!({ANNOTATION: original.to_string()});
    }
    object
}

fn original(data: Value) -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"}, "data": data})
}

/// Applies `data` over `live`; returns (stdout, stderr, the requests).
fn run(live: Value, data: &str) -> (String, String, Vec<Sent>) {
    let (url, seen) = serve(move |_, _| ("200 OK", live.clone()));
    let out = apply_manifest(&url, &manifest(data), &[]);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{stderr}");
    let sent = seen.lock().unwrap().clone();
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr,
        sent,
    )
}

fn writes(sent: &[Sent]) -> Vec<&Sent> {
    sent.iter().filter(|s| s.method != "GET").collect()
}

/// `patchSimple`: deletions come from the last-applied configuration, so what
/// another writer added stays.
#[test]
fn an_existing_object_is_sent_a_three_way_patch() {
    let (stdout, stderr, sent) = run(
        live(
            json!({"mine": "1", "dropped": "2", "theirs": "3"}),
            Some(original(json!({"mine": "1", "dropped": "2"}))),
        ),
        "  mine: \"9\"\n",
    );
    assert_eq!(stdout, "configmap/a configured\n");
    assert_eq!(stderr, "");
    let writes = writes(&sent);
    assert_eq!(writes.len(), 1, "{sent:?}");
    assert_eq!(writes[0].method, "PATCH", "{sent:?}");
    assert_eq!(writes[0].content_type, STRATEGIC);
    let (path, query) = writes[0].target.split_once('?').unwrap();
    assert_eq!(path, ITEM);
    assert!(
        query.contains("fieldManager=kubectl-client-side-apply"),
        "{query}"
    );
    assert_eq!(
        writes[0].body["data"],
        json!({"mine": "9", "dropped": null})
    );
    let metadata = writes[0].body["metadata"].as_object().unwrap();
    assert_eq!(metadata.keys().collect::<Vec<_>>(), ["annotations"]);
}

/// The object a create sends, applied again, changes nothing.
#[test]
fn an_unchanged_object_is_not_patched() {
    let (url, seen) = serve(|_, sent: &Sent| {
        if sent.method == "GET" {
            let status = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                "reason": "NotFound", "code": 404, "message": "not found"});
            return ("404 Not Found", status);
        }
        ("201 Created", sent.body.clone())
    });
    let out = apply_manifest(&url, &manifest("  k: v\n"), &[]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut created = seen.lock().unwrap().last().unwrap().body.clone();
    created["metadata"]["namespace"] = json!("default");

    let (stdout, _, sent) = run(created, "  k: v\n");
    assert_eq!(stdout, "configmap/a unchanged\n");
    assert!(writes(&sent).is_empty(), "{sent:?}");
}

/// kubectl records the namespace in the annotation; a manifest without one
/// must not delete it.
#[test]
fn a_namespace_in_the_last_applied_configuration_is_not_deleted() {
    let mut last = original(json!({"k": "v"}));
    last["metadata"]["namespace"] = json!("default");
    let (_, _, sent) = run(live(json!({"k": "v"}), Some(last)), "  k: w\n");
    let writes = writes(&sent);
    assert_eq!(writes[0].method, "PATCH", "{sent:?}");
    assert_eq!(writes[0].body["metadata"].get("namespace"), None);
}

#[test]
fn a_missing_last_applied_annotation_warns() {
    let (stdout, stderr, sent) = run(live(json!({"k": "v"}), None), "  k: v\n");
    assert_eq!(stdout, "configmap/a configured\n");
    assert_eq!(
        stderr,
        "Warning: resource configmaps/a is missing the kubectl.kubernetes.io/last-applied-configuration annotation which is required by kubectl apply. kubectl apply should only be used on resources created declaratively by either kubectl create --save-config or kubectl apply. The missing annotation will be patched automatically.\n"
    );
    assert_eq!(writes(&sent)[0].method, "PATCH", "{sent:?}");
}

/// `Patcher.Patch`: a conflict reads the object again and patches again.
#[test]
fn a_conflict_is_retried() {
    let object = live(json!({"k": "v"}), Some(original(json!({"k": "v"}))));
    let (url, seen) = serve(move |n, sent: &Sent| {
        // GET, PATCH (conflict), GET, PATCH.
        if sent.method == "PATCH" && n == 1 {
            let status = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                "reason": "Conflict", "code": 409, "message": "the object has been modified"});
            return ("409 Conflict", status);
        }
        ("200 OK", object.clone())
    });
    let out = apply_manifest(&url, &manifest("  k: w\n"), &[]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let methods: Vec<String> = seen
        .lock()
        .unwrap()
        .iter()
        .map(|s| s.method.clone())
        .collect();
    assert_eq!(methods, ["GET", "PATCH", "GET", "PATCH"]);
}

const GVK: &str = "x-kubernetes-group-version-kind";

/// The definitions of `kind`, whose `items` merge by `name`.
fn definitions(group: &str, kind: &str, ref_prefix: &str) -> Value {
    let gvk = json!([{"group": group, "version": "v1", "kind": kind}]);
    json!({
        "Root": {GVK: gvk, "type": "object", "properties": {
            "apiVersion": {"type": "string"},
            "kind": {"type": "string"},
            "metadata": {"type": "object", "properties": {
                "name": {"type": "string"}, "namespace": {"type": "string"},
                "annotations": {"type": "object",
                    "additionalProperties": {"type": "string"}}}},
            "items": {"type": "array", "items": {"$ref": format!("{ref_prefix}Item")},
                "x-kubernetes-patch-strategy": "merge",
                "x-kubernetes-patch-merge-key": "name"},
        }},
        "Item": {"type": "object", "properties": {
            "name": {"type": "string"}, "value": {"type": "string"}}},
    })
}

/// An `/openapi/v3` advertising a strategic merge patch for `kind`.
fn openapi_v3(path: &str, group: &str, kind: &str) -> Option<Value> {
    let group_version = match group {
        "" => "api/v1".to_string(),
        group => format!("apis/{group}/v1"),
    };
    if path == "/openapi/v3" {
        let url = format!("/openapi/v3/{group_version}");
        return Some(json!({"paths": {group_version: {"serverRelativeURL": url}}}));
    }
    (path == format!("/openapi/v3/{group_version}")).then(|| {
        json!({
            "paths": {"/item/{name}": {"patch": {
                GVK: {"group": group, "version": "v1", "kind": kind},
                "requestBody": {"content": {STRATEGIC: {}, "application/merge-patch+json": {}}},
            }}},
            "components": {"schemas": definitions(group, kind, "#/components/schemas/")},
        })
    })
}

/// An `/openapi/v2` whose PATCH of `kind` consumes a strategic merge patch.
fn openapi_v2(path: &str, group: &str, kind: &str) -> Option<Value> {
    (path == "/openapi/v2").then(|| {
        json!({
            "swagger": "2.0",
            "paths": {"/item/{name}": {"patch": {
                GVK: {"group": group, "version": "v1", "kind": kind},
                "consumes": [STRATEGIC, "application/merge-patch+json"],
            }}},
            "definitions": definitions(group, kind, "#/definitions/"),
        })
    })
}

/// An object with one list element of ours and one of another writer.
fn listed(api_version: &str, kind: &str) -> (Value, Value) {
    let object = |items: Value| {
        json!({"apiVersion": api_version, "kind": kind,
            "metadata": {"name": "a"}, "items": items})
    };
    let mut current = object(json!([
        {"name": "mine", "value": "1"}, {"name": "theirs", "value": "2"}]));
    let last = object(json!([{"name": "mine", "value": "1"}]));
    current["metadata"]["annotations"] = json!({ANNOTATION: last.to_string()});
    (current, object(json!([{"name": "mine", "value": "9"}])))
}

fn widget() -> ResourceMapping {
    ResourceMapping {
        group: "example.com".into(),
        version: "v1".into(),
        kind: "Widget".into(),
        plural: "widgets".into(),
        singular: "widget".into(),
        namespaced: true,
        verbs: Vec::new(),
        short_names: Vec::new(),
    }
}

/// The patch of a `Widget` against a server with these documents.
async fn widget_patch(
    openapi: impl Fn(&str) -> Option<Value> + Send + 'static,
) -> (&'static str, Value) {
    let (url, _) = serve_with(openapi, |_, _| ("404 Not Found", json!({})));
    let client = ApiClient::new(&url, false, None).unwrap();
    let (current, modified) = listed("example.com/v1", "Widget");
    OpenApiPatch::new(&client)
        .create_patch(&widget(), &modified, &current)
        .await
        .unwrap()
}

/// `patchSimple`: a resource outside the scheme (an aggregated API) that
/// advertises a strategic merge patch is sent one, merged by its schema.
#[tokio::test(flavor = "multi_thread")]
async fn openapi_v3_selects_a_strategic_merge_patch() {
    let (content_type, patch) =
        widget_patch(|path| openapi_v3(path, "example.com", "Widget")).await;
    assert_eq!(content_type, STRATEGIC);
    assert_eq!(patch["items"], json!([{"name": "mine", "value": "9"}]));
}

#[tokio::test(flavor = "multi_thread")]
async fn openapi_v2_selects_a_strategic_merge_patch() {
    let (content_type, patch) = widget_patch(|path| {
        openapi_v2(path, "example.com", "Widget").or_else(|| default_openapi(path))
    })
    .await;
    assert_eq!(content_type, STRATEGIC);
    assert_eq!(patch["items"], json!([{"name": "mine", "value": "9"}]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kind_outside_the_scheme_is_sent_a_json_merge_patch() {
    let (content_type, patch) = widget_patch(default_openapi).await;
    assert_eq!(content_type, "application/merge-patch+json");
    assert_eq!(patch["items"], json!([{"name": "mine", "value": "9"}]));
}

/// The command patches by the served schema, not the built-in one.
#[test]
fn apply_merges_by_the_served_schema() {
    let (current, modified) = listed("v1", "ConfigMap");
    let (url, seen) = serve_with(
        |path| openapi_v3(path, "", "ConfigMap"),
        move |_, _| ("200 OK", current.clone()),
    );
    let out = apply_manifest(&url, &modified.to_string(), &["--validate=false"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(stderr, "");
    let sent = seen.lock().unwrap().clone();
    let writes = writes(&sent);
    assert_eq!(writes[0].content_type, STRATEGIC, "{sent:?}");
    assert_eq!(
        writes[0].body["items"],
        json!([{"name": "mine", "value": "9"}])
    );
}

/// `patchSimple`: an OpenAPI v3 schema the patch cannot be built from only
/// warns, and the next source decides.
#[test]
fn an_unusable_v3_schema_warns_and_falls_back() {
    let (url, seen) = serve_with(
        |path| {
            let mut document = openapi_v3(path, "", "ConfigMap")?;
            if let Some(schemas) = document.pointer_mut("/components/schemas") {
                schemas["Root"]["properties"] = json!({});
            }
            Some(document)
        },
        |_, _| {
            let data = json!({"k": "v"});
            ("200 OK", live(data.clone(), Some(original(data))))
        },
    );
    let out = apply_manifest(&url, &manifest("  k: w\n"), &["--validate=false"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.starts_with("warning: error calculating patch from openapi v3 spec: "),
        "{stderr}"
    );
    let sent = seen.lock().unwrap().clone();
    assert_eq!(writes(&sent)[0].body["data"], json!({"k": "w"}), "{sent:?}");
}

/// `resource.Helper` sends the field manager as an encoded query parameter,
/// on both kinds of apply.
#[test]
fn the_field_manager_is_query_encoded() {
    for extra in [&[][..], &["--server-side"][..]] {
        let object = live(json!({"k": "v"}), Some(original(json!({"k": "v"}))));
        let (url, seen) = serve(move |_, _| ("200 OK", object.clone()));
        let mut args = vec!["--field-manager", "a b&force=true+c"];
        args.extend(extra);
        let out = apply_manifest(&url, &manifest("  k: w\n"), &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{stderr}");
        let sent = seen.lock().unwrap().clone();
        let target = &writes(&sent)[0].target;
        let query = target.split_once('?').unwrap().1;
        assert!(
            query
                .split('&')
                .any(|p| p == "fieldManager=a+b%26force%3Dtrue%2Bc"),
            "{query}"
        );
        assert!(!query.split('&').any(|p| p == "force=true"), "{query}");
    }
}

/// `Helper.CreateWithOptions`: a create sends no resourceVersion.
#[test]
fn a_create_drops_the_resource_version() {
    let (url, seen) = serve(|_, sent: &Sent| {
        if sent.method == "GET" {
            let status = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                "reason": "NotFound", "code": 404, "message": "not found"});
            return ("404 Not Found", status);
        }
        ("201 Created", sent.body.clone())
    });
    let manifest =
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  resourceVersion: \"7\"\n";
    let out = apply_manifest(&url, manifest, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    let sent = seen.lock().unwrap().clone();
    let body = &writes(&sent)[0].body;
    assert_eq!(body["metadata"].get("resourceVersion"), None, "{body}");
}

/// `createPatchErrFormat`, around the error of a failed precondition.
#[tokio::test(flavor = "multi_thread")]
async fn a_changed_name_is_refused() {
    let (url, _) = serve_with(default_openapi, |_, _| ("404 Not Found", json!({})));
    let client = ApiClient::new(&url, false, None).unwrap();
    let (current, mut modified) = listed("example.com/v1", "Widget");
    modified["metadata"]["name"] = json!("b");
    let error = OpenApiPatch::new(&client)
        .create_patch(&widget(), &modified, &current)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.starts_with("creating patch with:\noriginal:\n"),
        "{error}"
    );
    assert!(
        error.contains("\nfor: precondition failed for: map["),
        "{error}"
    );
}

fn failure(status: &'static str, reason: &str, code: u16) -> (&'static str, Value) {
    let body = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
        "reason": reason, "code": code, "message": format!("{reason} object")});
    (status, body)
}

/// Applies `k: new` with `args` to a server that refuses the patch as invalid
/// and whose delete removes the object; `create` answers the POSTs in order.
fn force(args: &[&str], create: &'static [u16]) -> (std::process::Output, Vec<Sent>) {
    let mut object = live(json!({"k": "old"}), Some(original(json!({"k": "old"}))));
    object["metadata"]["resourceVersion"] = json!("7");
    // Whether the object is gone, and the creates seen.
    let state = std::sync::Mutex::new((false, 0));
    let (url, seen) = serve(move |_, sent: &Sent| {
        let mut state = state.lock().unwrap();
        let (deleted, creates) = &mut *state;
        match sent.method.as_str() {
            "PATCH" => failure("422 Unprocessable Entity", "Invalid", 422),
            "DELETE" => {
                *deleted = true;
                ("200 OK", object.clone())
            }
            "POST" => {
                *creates += 1;
                match create[*creates - 1] {
                    201 => ("201 Created", sent.body.clone()),
                    _ => failure("403 Forbidden", "Forbidden", 403),
                }
            }
            _ if *deleted => failure("404 Not Found", "NotFound", 404),
            _ => ("200 OK", object.clone()),
        }
    });
    let out = apply_manifest(&url, &manifest("  k: new\n"), args);
    let sent = seen.lock().unwrap().clone();
    (out, sent)
}

fn methods(sent: &[Sent]) -> Vec<&str> {
    sent.iter().map(|s| s.method.as_str()).collect()
}

/// `Patcher.deleteAndCreate`.
#[test]
fn force_recreates_an_object_that_cannot_be_patched() {
    let (out, sent) = force(&["--force", "--grace-period=0", "--cascade=orphan"], &[201]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "configmap/a configured\n"
    );
    assert_eq!(
        methods(&sent),
        ["GET", "PATCH", "DELETE", "GET", "POST"],
        "{sent:?}"
    );
    assert_eq!(sent[2].body["propagationPolicy"], "Orphan");
    assert_eq!(sent[2].body["gracePeriodSeconds"], 0);
    let created = &sent[4].body;
    assert_eq!(created["data"], json!({"k": "new"}));
    assert!(created["metadata"]["annotations"][ANNOTATION].is_string());
    assert!(sent[4]
        .target
        .contains("fieldManager=kubectl-client-side-apply"));
}

/// The object read is put back when the new one is refused.
#[test]
fn force_restores_the_object_when_the_create_fails() {
    let (out, sent) = force(&["--force"], &[403, 201]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(stderr.contains("Forbidden object"), "{stderr}");
    assert_eq!(
        methods(&sent),
        ["GET", "PATCH", "DELETE", "GET", "POST", "POST"],
        "{sent:?}"
    );
    assert_eq!(sent[2].body["propagationPolicy"], "Background");
    assert_eq!(sent[2].body.get("gracePeriodSeconds"), None);
    assert_eq!(sent[5].body["data"], json!({"k": "old"}));
    assert_eq!(sent[5].body["metadata"].get("resourceVersion"), None);
}

#[test]
fn without_force_an_invalid_patch_fails() {
    let (out, sent) = force(&[], &[]);
    assert!(!out.status.success());
    assert_eq!(methods(&sent), ["GET", "PATCH"], "{sent:?}");
}

/// The delete of `--force` is never sent on a server dry run: `Validate`
/// (apply.go:403) refuses the two together before any request.
#[test]
fn force_with_server_dry_run_sends_nothing() {
    let (out, sent) = force(&["--force", "--dry-run=server"], &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(
        stderr.contains("--dry-run=server cannot be used with --force"),
        "{stderr}"
    );
    assert!(sent.is_empty(), "{sent:?}");
}

/// The wait for the deleted object ends at `--timeout`; 0, the default, looks
/// once.
#[test]
fn force_gives_up_on_an_object_that_stays() {
    let object = live(json!({"k": "old"}), Some(original(json!({"k": "old"}))));
    let (url, seen) = serve(move |_, sent: &Sent| match sent.method.as_str() {
        "PATCH" => failure("422 Unprocessable Entity", "Invalid", 422),
        _ => ("200 OK", object.clone()),
    });
    let out = apply_manifest(&url, &manifest("  k: new\n"), &["--force"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(stderr.contains("context deadline exceeded"), "{stderr}");
    let sent = seen.lock().unwrap().clone();
    assert_eq!(
        methods(&sent),
        ["GET", "PATCH", "DELETE", "GET"],
        "{sent:?}"
    );
}

/// `--overwrite=false`: a key changed both in the manifest and on the server
/// is a conflict.
#[test]
fn without_overwrite_a_conflicting_change_fails() {
    let object = live(json!({"k": "theirs"}), Some(original(json!({"k": "old"}))));
    let (url, seen) = serve(move |_, _| ("200 OK", object.clone()));
    let out = apply_manifest(&url, &manifest("  k: mine\n"), &["--overwrite=false"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("conflict"), "{stderr}");
    let sent = seen.lock().unwrap().clone();
    assert!(writes(&sent).is_empty(), "{sent:?}");
}

/// `--openapi-patch=false`: the built-in types alone decide the patch.
#[test]
fn openapi_patch_off_reads_no_openapi_document() {
    let object = live(json!({"k": "old"}), Some(original(json!({"k": "old"}))));
    let (url, seen) = serve_with(
        |path| {
            assert!(!path.starts_with("/openapi"), "read {path}");
            None
        },
        move |_, _| ("200 OK", object.clone()),
    );
    let out = apply_manifest(
        &url,
        &manifest("  k: new\n"),
        &["--openapi-patch=false", "--validate=false"],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    let sent = seen.lock().unwrap().clone();
    assert_eq!(writes(&sent)[0].content_type, STRATEGIC);
}
