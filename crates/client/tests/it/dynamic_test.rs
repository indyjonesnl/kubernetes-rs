//! dynamic client (client-go dynamic/simple.go, client_test.go).
//!
//! Ports TestList, TestGet, TestDelete, TestDeleteCollection, TestCreate,
//! TestUpdate, TestWatch, TestPatch and TestInvalidSegments, plus the apply path
//! (simple.go:Apply/ApplyStatus) and the query encoding of
//! SpecificallyVersionedParams.

use futures::StreamExt;
use kubernetes_rs_client::api_status;
use kubernetes_rs_client::dynamic::{
    is_valid_path_segment_name, ApplyOptions, DynamicClient, GroupVersionResource, ResourceClient,
};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::watch::WatchEvent;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct Req {
    method: String,
    target: String,
    headers: HashMap<String, String>,
    body: String,
}

impl Req {
    fn path(&self) -> &str {
        self.target.split('?').next().unwrap()
    }
    fn query(&self) -> &str {
        self.target.split_once('?').map_or("", |(_, q)| q)
    }
}

/// A server answering every request with (code, content-type, body); records
/// what it was sent.
async fn serve(code: u16, ctype: &'static str, body: String) -> (String, Arc<Mutex<Vec<Req>>>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let seen: Arc<Mutex<Vec<Req>>> = Arc::default();
    let s2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let seen = s2.clone();
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    let n = s.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break p + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                let mut lines = head.lines();
                let mut first = lines.next().unwrap().split(' ');
                let method = first.next().unwrap().to_string();
                let target = first.next().unwrap().to_string();
                let headers: HashMap<String, String> = lines
                    .filter_map(|l| l.split_once(':'))
                    .map(|(k, v)| (k.trim().to_lowercase(), v.trim().to_string()))
                    .collect();
                let want: usize = headers
                    .get("content-length")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                while buf.len() < head_end + want {
                    let n = s.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let req_body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                seen.lock().unwrap().push(Req {
                    method,
                    target,
                    headers,
                    body: req_body,
                });
                let r = format!(
                    "HTTP/1.1 {code} X\r\ncontent-type: {ctype}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(r.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), seen)
}

fn gvr() -> GroupVersionResource {
    GroupVersionResource::new("gtest", "vtest", "rtest")
}

fn obj(name: &str) -> Value {
    json!({"apiVersion": "vTest", "kind": "rTest", "metadata": {"name": name}})
}

fn status_ok() -> String {
    json!({"kind": "Status", "status": "Success"}).to_string()
}

/// A client to a server answering 200 with `body`, and the resource client
/// for gtest/vtest/rtest in `ns`.
async fn rc(body: String, ns: &str) -> (ResourceClient, Arc<Mutex<Vec<Req>>>) {
    let (url, seen) = serve(200, "application/json", body).await;
    let d = DynamicClient::new(ApiClient::new(&url, false, None).unwrap());
    (d.resource(gvr()).namespace(ns), seen)
}

fn one(seen: &Arc<Mutex<Vec<Req>>>) -> Req {
    let v = seen.lock().unwrap();
    assert_eq!(v.len(), 1, "{v:?}");
    v[0].clone()
}

#[test]
fn url_paths_follow_make_url_segments() {
    let d = DynamicClient::new(ApiClient::new("http://127.0.0.1:1", false, None).unwrap());
    let core = d.resource(GroupVersionResource::new("", "v1", "pods"));
    assert_eq!(core.url_path("", &[]), "/api/v1/pods");
    assert_eq!(
        core.namespace("ns").url_path("p", &["log"]),
        "/api/v1/namespaces/ns/pods/p/log"
    );
    let grp = d.resource(GroupVersionResource::new("apps", "v1", "deployments"));
    assert_eq!(
        grp.namespace("a").url_path("d", &["status"]),
        "/apis/apps/v1/namespaces/a/deployments/d/status"
    );
}

#[test]
fn path_segment_validation() {
    assert_eq!(is_valid_path_segment_name(".."), vec!["may not be '..'"]);
    assert_eq!(
        is_valid_path_segment_name("a/b%"),
        vec!["may not contain '/'", "may not contain '%'"]
    );
    assert!(is_valid_path_segment_name("ok").is_empty());
}

/// TestList.
#[tokio::test]
async fn list() {
    for (ns, path) in [
        ("", "/apis/gtest/vtest/rtest"),
        ("nstest", "/apis/gtest/vtest/namespaces/nstest/rtest"),
    ] {
        let want = json!({"apiVersion": "vTest", "kind": "rTestList",
            "items": [obj("item1"), obj("item2")]});
        let (c, seen) = rc(want.to_string(), ns).await;
        let got = c.list(&[]).await.unwrap();
        assert_eq!(got, want);
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("GET", path));
    }
}

/// TestGet: plain, namespaced, subresource, namespaced subresource.
#[tokio::test]
async fn get() {
    for (ns, name, sub, path) in [
        (
            "",
            "normal_get",
            vec![],
            "/apis/gtest/vtest/rtest/normal_get",
        ),
        (
            "nstest",
            "namespaced_get",
            vec![],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_get",
        ),
        (
            "",
            "normal_subresource_get",
            vec!["srtest"],
            "/apis/gtest/vtest/rtest/normal_subresource_get/srtest",
        ),
        (
            "nstest",
            "namespaced_subresource_get",
            vec!["srtest"],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_subresource_get/srtest",
        ),
    ] {
        let want = obj(name);
        let (c, seen) = rc(want.to_string(), ns).await;
        assert_eq!(c.get(name, &[], &sub).await.unwrap(), want);
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("GET", path), "{name}");
    }
}

/// TestDelete: DeleteOptions is the JSON body, Content-Type is application/json.
#[tokio::test]
async fn delete() {
    let opts = json!({"preconditions": {"uid": "uid"}, "propagationPolicy": "Background"});
    for (ns, name, sub, path, options) in [
        (
            "",
            "normal_delete",
            vec![],
            "/apis/gtest/vtest/rtest/normal_delete",
            json!({}),
        ),
        (
            "nstest",
            "namespaced_delete",
            vec![],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_delete",
            json!({}),
        ),
        (
            "",
            "normal_delete",
            vec!["srtest"],
            "/apis/gtest/vtest/rtest/normal_delete/srtest",
            json!({}),
        ),
        (
            "nstest",
            "namespaced_delete",
            vec!["srtest"],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_delete/srtest",
            json!({}),
        ),
        (
            "nstest",
            "namespaced_delete_with_options",
            vec![],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_delete_with_options",
            opts.clone(),
        ),
    ] {
        let (c, seen) = rc(status_ok(), ns).await;
        c.delete(name, &options, &sub).await.unwrap();
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("DELETE", path), "{name}");
        assert_eq!(r.headers["content-type"], "application/json", "{name}");
        assert_eq!(serde_json::from_str::<Value>(&r.body).unwrap(), options);
    }
}

/// `result.Error()`: a 404 is an error, typed.
#[tokio::test]
async fn delete_not_found_is_a_typed_error() {
    let body = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
        "message": "rtest \"x\" not found", "reason": "NotFound", "code": 404,
        "details": {"name": "x", "group": "gtest", "kind": "rtest"}})
    .to_string();
    let (url, _) = serve(404, "application/json", body).await;
    let d = DynamicClient::new(ApiClient::new(&url, false, None).unwrap());
    let err = d
        .resource(gvr())
        .delete("x", &json!({}), &[])
        .await
        .unwrap_err();
    assert!(api_status::is_not_found(&err), "{err:#}");
}

/// TestDeleteCollection, and ListOptions as an encoded query.
#[tokio::test]
async fn delete_collection() {
    for (ns, path) in [
        ("", "/apis/gtest/vtest/rtest"),
        ("nstest", "/apis/gtest/vtest/namespaces/nstest/rtest"),
    ] {
        let (c, seen) = rc(status_ok(), ns).await;
        c.delete_collection(&json!({}), &[]).await.unwrap();
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("DELETE", path));
        assert_eq!(r.headers["content-type"], "application/json");
    }
    let (c, seen) = rc(status_ok(), "").await;
    c.delete_collection(
        &json!({"gracePeriodSeconds": 0}),
        &[("labelSelector", "a=b,c in (d)"), ("fieldSelector", "x!=y")],
    )
    .await
    .unwrap();
    let r = one(&seen);
    assert_eq!(
        r.query(),
        "fieldSelector=x%21%3Dy&labelSelector=a%3Db%2Cc+in+%28d%29"
    );
    assert_eq!(r.body, r#"{"gracePeriodSeconds":0}"#);
}

/// TestCreate, and the name needed only for a subresource.
#[tokio::test]
async fn create() {
    for (ns, name, sub, path) in [
        ("", "normal_create", vec![], "/apis/gtest/vtest/rtest"),
        (
            "nstest",
            "namespaced_create",
            vec![],
            "/apis/gtest/vtest/namespaces/nstest/rtest",
        ),
        (
            "",
            "normal_subresource_create",
            vec!["srtest"],
            "/apis/gtest/vtest/rtest/normal_subresource_create/srtest",
        ),
        (
            "nstest",
            "namespaced_subresource_create",
            vec!["srtest"],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_subresource_create/srtest",
        ),
    ] {
        let want = obj(name);
        let (c, seen) = rc(want.to_string(), ns).await;
        assert_eq!(c.create(&want, &[], &sub).await.unwrap(), want);
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("POST", path), "{name}");
        assert_eq!(serde_json::from_str::<Value>(&r.body).unwrap(), want);
    }
    let (c, _) = rc("{}".into(), "").await;
    let e = c
        .create(&json!({"metadata": {}}), &[], &["srtest"])
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "name is required");
}

/// TestUpdate, and UpdateStatus.
#[tokio::test]
async fn update() {
    for (ns, name, sub, path) in [
        (
            "",
            "normal_update",
            vec![],
            "/apis/gtest/vtest/rtest/normal_update",
        ),
        (
            "nstest",
            "namespaced_update",
            vec![],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_update",
        ),
        (
            "",
            "normal_subresource_update",
            vec!["srtest"],
            "/apis/gtest/vtest/rtest/normal_subresource_update/srtest",
        ),
        (
            "nstest",
            "namespaced_subresource_update",
            vec!["srtest"],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_subresource_update/srtest",
        ),
    ] {
        let want = obj(name);
        let (c, seen) = rc(want.to_string(), ns).await;
        assert_eq!(c.update(&want, &[], &sub).await.unwrap(), want);
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("PUT", path), "{name}");
    }
    let want = obj("st");
    let (c, seen) = rc(want.to_string(), "nstest").await;
    c.update_status(&want, &[]).await.unwrap();
    assert_eq!(
        one(&seen).path(),
        "/apis/gtest/vtest/namespaces/nstest/rtest/st/status"
    );
}

/// TestPatch: the patch type is the Content-Type, the body is sent as is.
#[tokio::test]
async fn patch() {
    for (ns, name, sub, path) in [
        (
            "",
            "normal_patch",
            vec![],
            "/apis/gtest/vtest/rtest/normal_patch",
        ),
        (
            "nstest",
            "namespaced_patch",
            vec![],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_patch",
        ),
        (
            "nstest",
            "namespaced_subresource_patch",
            vec!["srtest"],
            "/apis/gtest/vtest/namespaces/nstest/rtest/namespaced_subresource_patch/srtest",
        ),
    ] {
        let want = obj(name);
        let (c, seen) = rc(want.to_string(), ns).await;
        let got = c
            .patch(
                name,
                "application/strategic-merge-patch+json",
                want.to_string().as_bytes(),
                &[],
                &sub,
            )
            .await
            .unwrap();
        assert_eq!(got, want);
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("PATCH", path), "{name}");
        assert_eq!(
            r.headers["content-type"],
            "application/strategic-merge-patch+json"
        );
        assert_eq!(serde_json::from_str::<Value>(&r.body).unwrap(), want);
    }
}

/// `Patch(pt, data []byte)`: the bytes go out as they are with the patch type as
/// the Content-Type; a YAML document is not re-encoded as JSON.
#[tokio::test]
async fn patch_sends_raw_bytes() {
    let (c, seen) = rc(obj("p").to_string(), "nstest").await;
    let yaml = b"metadata:\n  labels:\n    a: \"b\"\n";
    c.patch("p", "application/merge-patch+yaml", yaml, &[], &[])
        .await
        .unwrap();
    let r = one(&seen);
    assert_eq!(r.method, "PATCH");
    assert_eq!(r.headers["content-type"], "application/merge-patch+yaml");
    assert_eq!(r.body.as_bytes(), yaml);
    // arbitrary bytes, not valid UTF-8 JSON, are not altered either
    let (c, seen) = rc(obj("p").to_string(), "").await;
    c.patch("p", "application/json-patch+json", b"[]\n", &[], &[])
        .await
        .unwrap();
    assert_eq!(one(&seen).body, "[]\n");
}

/// TestWatch: a GET on the collection with watch=true, events decoded.
#[tokio::test]
async fn watch() {
    for (ns, path) in [
        ("", "/apis/gtest/vtest/rtest"),
        ("nstest", "/apis/gtest/vtest/namespaces/nstest/rtest"),
    ] {
        let body = format!(
            "{}
{}
",
            json!({"type": "ADDED", "object": obj("w1")}),
            json!({"type": "DELETED", "object": obj("w1")})
        );
        let (c, seen) = rc(body, ns).await;
        let events: Vec<_> = c
            .watch(&[("resourceVersion", "5"), ("watch", "false")])
            .await
            .unwrap()
            .collect()
            .await;
        assert_eq!(events.len(), 2);
        assert!(matches!(events[0].as_ref().unwrap(), WatchEvent::Added(_)));
        assert!(matches!(
            events[1].as_ref().unwrap(),
            WatchEvent::Deleted(_)
        ));
        let r = one(&seen);
        assert_eq!((r.method.as_str(), r.path()), ("GET", path));
        assert!(r.query().contains("watch=true"), "{}", r.query());
        assert!(r.query().contains("resourceVersion=5"), "{}", r.query());
        assert!(!r.query().contains("watch=false"), "{}", r.query());
    }
}

/// A watch the server refuses keeps its typed status (Request.Watch returns the
/// StatusError).
#[tokio::test]
async fn watch_forbidden_is_a_typed_error() {
    let (url, _) = serve(403, "application/json", "nope".to_string()).await;
    let d = DynamicClient::new(ApiClient::new(&url, false, None).unwrap());
    let err = match d.resource(gvr()).watch(&[]).await {
        Ok(_) => panic!("expected an error"),
        Err(e) => e,
    };
    assert!(api_status::is_forbidden(&err), "{err:#}");
}

/// Apply: PATCH with application/apply-patch+yaml; ToPatchOptions always sends
/// force; fieldManager and dryRun only when set; query keys sorted.
#[tokio::test]
async fn apply() {
    let o = obj("a1");
    let (c, seen) = rc(o.to_string(), "nstest").await;
    let opts = ApplyOptions {
        dry_run: vec!["All".into()],
        force: true,
        field_manager: "mgr".into(),
    };
    assert_eq!(c.apply("a1", &o, &opts, &[]).await.unwrap(), o);
    let r = one(&seen);
    assert_eq!(
        (r.method.as_str(), r.path()),
        ("PATCH", "/apis/gtest/vtest/namespaces/nstest/rtest/a1")
    );
    assert_eq!(r.headers["content-type"], "application/apply-patch+yaml");
    assert_eq!(r.query(), "dryRun=All&fieldManager=mgr&force=true");
    assert_eq!(serde_json::from_str::<Value>(&r.body).unwrap(), o);

    let (c, seen) = rc(o.to_string(), "").await;
    c.apply_status("a1", &o, &ApplyOptions::default())
        .await
        .unwrap();
    let r = one(&seen);
    assert_eq!(r.path(), "/apis/gtest/vtest/rtest/a1/status");
    assert_eq!(r.query(), "force=false");
}

/// Apply refuses an object with managed fields set, and needs a name.
#[tokio::test]
async fn apply_rejects_managed_fields_and_empty_name() {
    let (c, seen) = rc("{}".into(), "").await;
    let mut o = obj("a1");
    o["metadata"]["managedFields"] = json!([{"manager": "m"}]);
    let e = c
        .apply("a1", &o, &ApplyOptions::default(), &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.starts_with(
            "cannot apply an object with managed fields already set.
"
        ),
        "{e}"
    );
    assert!(e.contains("UnstructructuredExtractor"), "{e}");
    let e = c
        .apply("", &obj("a1"), &ApplyOptions::default(), &[])
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "name is required");
    assert!(seen.lock().unwrap().is_empty());
}

/// SpecificallyVersionedParams encodes (url.Values.Encode): values are escaped
/// and keys sorted.
#[tokio::test]
async fn query_is_encoded_and_sorted() {
    let (c, seen) = rc(obj("x").to_string(), "").await;
    c.get("x", &[("resourceVersion", "0"), ("a b", "c&d=e")], &[])
        .await
        .unwrap();
    assert_eq!(one(&seen).query(), "a+b=c%26d%3De&resourceVersion=0");
}

/// `url.QueryEscape`, not `form_urlencoded`: `~` stays, `*` is escaped; and
/// `Values.Encode` sorts the keys only: the values of a repeated key keep the
/// order they were added in (url.go:1003-1021).
#[tokio::test]
async fn query_escape_and_repeated_keys_follow_url_values_encode() {
    let (c, seen) = rc(obj("x").to_string(), "").await;
    c.get(
        "x",
        &[
            ("dryRun", "b"),
            ("a~", "x*y z"),
            ("dryRun", "a"),
            ("k", "é"),
        ],
        &[],
    )
    .await
    .unwrap();
    assert_eq!(one(&seen).query(), "a~=x%2Ay+z&dryRun=b&dryRun=a&k=%C3%A9");
}

/// `AbsPath` + `URL.EscapedPath` (rest/request.go:380, url.go:719): a name with
/// `?`, `#`, a space or non-ASCII is path data, not a query or fragment; the
/// reserved `$&+,:;=@` stay as they are.
#[tokio::test]
async fn path_segments_are_escaped_like_url_escaped_path() {
    let (c, seen) = rc(obj("x").to_string(), "ns?1").await;
    c.get("a?b#c d é+@", &[("k", "v")], &["sub?"])
        .await
        .unwrap();
    let r = one(&seen);
    assert_eq!(
        r.path(),
        "/apis/gtest/vtest/namespaces/ns%3F1/rtest/a%3Fb%23c%20d%20%C3%A9+@/sub%3F"
    );
    assert_eq!(r.query(), "k=v");
}

/// `AbsPath` joins with `path.Join`, which cleans (path/path.go:72-173): an empty
/// subresource and repeated or `.` and `..` elements do not survive into the
/// request path. Names and namespaces cannot be `.`/`..`; subresources are not
/// validated upstream either.
#[test]
fn url_path_is_cleaned_like_path_join() {
    let d = DynamicClient::new(ApiClient::new("http://127.0.0.1:1", false, None).unwrap());
    let r = d.resource(gvr()).namespace("ns");
    let base = "/apis/gtest/vtest/namespaces/ns/rtest";
    for (name, sub, want) in [
        ("n", vec!["", "status"], format!("{base}/n/status")),
        ("n", vec!["status", ""], format!("{base}/n/status")),
        ("n", vec!["a//b"], format!("{base}/n/a/b")),
        ("n", vec!["./x"], format!("{base}/n/x")),
        ("n", vec!["a", "..", "b"], format!("{base}/n/b")),
        ("n", vec![".."], base.to_string()),
        (
            "",
            vec![".."],
            "/apis/gtest/vtest/namespaces/ns".to_string(),
        ),
        ("n", vec!["../../../../../../../../x"], "/x".to_string()),
        ("n", vec![".", ".."], base.to_string()),
        ("n", vec!["sub/"], format!("{base}/n/sub")),
    ] {
        assert_eq!(r.url_path(name, &sub), want, "{name} {sub:?}");
    }
}

/// TestInvalidSegments: every call, with a bad name and/or namespace, fails
/// before any request; the namespace is checked first.
#[tokio::test]
async fn invalid_segments() {
    let name = "bad/name";
    let namespace = "bad/namespace";
    let o = json!({"apiVersion": "vtest", "kind": "vkind", "metadata": {"name": name}});
    let (url, seen) = serve(200, "application/json", "{}".into()).await;
    let d = DynamicClient::new(ApiClient::new(&url, false, None).unwrap());
    let plain = d.resource(gvr());
    let nsd = plain.namespace(namespace);
    let sm = "application/strategic-merge-patch+json";
    let ap = ApplyOptions::default();

    macro_rules! bad {
        ($call:expr, $want:expr) => {{
            let e = $call.await.unwrap_err().to_string();
            assert!(e.contains($want), "want {:?}, got {e}", $want);
        }};
    }
    macro_rules! bad_watch {
        ($call:expr, $want:expr) => {{
            let e = match $call.await {
                Ok(_) => panic!("expected an error"),
                Err(e) => e.to_string(),
            };
            assert!(e.contains($want), "want {:?}, got {e}", $want);
        }};
    }

    bad!(nsd.create(&o, &[], &[]), "invalid namespace");
    bad!(plain.update(&o, &[], &[]), "invalid resource name");
    bad!(nsd.update(&o, &[], &[]), "invalid namespace");
    bad!(plain.update_status(&o, &[]), "invalid resource name");
    bad!(nsd.update_status(&o, &[]), "invalid namespace");
    bad!(plain.delete(name, &json!({}), &[]), "invalid resource name");
    bad!(nsd.delete(name, &json!({}), &[]), "invalid namespace");
    bad!(nsd.delete_collection(&json!({}), &[]), "invalid namespace");
    bad!(plain.get(name, &[], &[]), "invalid resource name");
    bad!(nsd.get(name, &[], &[]), "invalid namespace");
    bad!(nsd.list(&[]), "invalid namespace");
    bad_watch!(nsd.watch(&[]), "invalid namespace");
    bad!(
        plain.patch(name, sm, b"{}", &[], &[]),
        "invalid resource name"
    );
    bad!(nsd.patch(name, sm, b"{}", &[], &[]), "invalid namespace");
    bad!(plain.apply(name, &o, &ap, &[]), "invalid resource name");
    bad!(nsd.apply(name, &o, &ap, &[]), "invalid namespace");
    bad!(plain.apply_status(name, &o, &ap), "invalid resource name");
    bad!(nsd.apply_status(name, &o, &ap), "invalid namespace");
    assert!(seen.lock().unwrap().is_empty(), "a request was sent");
}

/// `name is required` for an empty name.
#[tokio::test]
async fn name_is_required() {
    let (c, seen) = rc("{}".into(), "").await;
    bad_name(c.get("", &[], &[]).await);
    bad_name(c.delete("", &json!({}), &[]).await.map(|_| Value::Null));
    bad_name(c.patch("", "x", b"{}", &[], &[]).await);
    bad_name(c.update(&json!({"metadata": {}}), &[], &[]).await);
    assert!(seen.lock().unwrap().is_empty());
}

fn bad_name(r: anyhow::Result<Value>) {
    assert_eq!(r.unwrap_err().to_string(), "name is required");
}
