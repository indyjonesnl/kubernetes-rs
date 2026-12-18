//! Content negotiation (`rest.Config.AcceptContentTypes` / `ContentType`):
//! `rest/request.go` `setAcceptHeader` (:204-211), `Body` (:501-540),
//! `transformResponse` (:1173-1226) and `newStreamWatcher` (:830-850).

use futures::StreamExt;
use kubernetes_rs_client::content::{CONTENT_TYPE_JSON, PROTOBUF};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::watch::{watch_stream, WatchEvent};
use kubernetes_rs_protobuf::envelope::{encode_unknown, Unknown};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ACCEPT_PROTOBUF: &str = "application/vnd.kubernetes.protobuf,application/json";

/// One request as it arrived: lower-cased head, raw body.
struct Seen {
    head: String,
    body: Vec<u8>,
}

impl Seen {
    fn header(&self, name: &str) -> Option<String> {
        self.head
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{name}:")))
            .map(|v| v.trim().to_string())
    }
}

/// Serves `respond(request_index)` = (status, content type, body) and records
/// every request.
async fn server(
    respond: impl Fn(usize) -> (u16, &'static str, Vec<u8>) + Send + Sync + 'static,
) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (rec, respond) = (seen.clone(), Arc::new(respond));
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let (rec, respond) = (rec.clone(), respond.clone());
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                loop {
                    let head_end = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
                    let len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    while buf.len() < head_end + len {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let body = buf[head_end..head_end + len].to_vec();
                    buf.drain(..head_end + len);
                    let idx = {
                        let mut g = rec.lock().unwrap();
                        g.push(Seen { head, body });
                        g.len() - 1
                    };
                    let (status, ct, payload) = respond(idx);
                    let head = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: {ct}\r\ncontent-length: {}\r\n\r\n",
                        payload.len()
                    );
                    if sock.write_all(head.as_bytes()).await.is_err()
                        || sock.write_all(&payload).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    (url, seen)
}

/// `Serializer.Encode` of an object: `k8s\0` + Unknown{TypeMeta, native raw}.
fn envelope(value: &Value) -> Vec<u8> {
    let api_version = value["apiVersion"].as_str().unwrap();
    let kind = value["kind"].as_str().unwrap();
    let raw = kubernetes_rs_protobuf::PROTO_REGISTRY
        .encode_message(kind, value)
        .expect("registered kind");
    encode_unknown(&Unknown {
        api_version: api_version.as_bytes().to_vec(),
        kind: kind.as_bytes().to_vec(),
        raw: Some(raw),
        ..Default::default()
    })
}

fn decode(bytes: &[u8]) -> Value {
    serde_json::from_slice(
        &kubernetes_rs_protobuf::PROTO_REGISTRY
            .try_decode_k8s_resource(bytes)
            .unwrap(),
    )
    .unwrap()
}

fn pod(name: &str) -> Value {
    json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":name,"namespace":"ns"},
        "spec":{"containers":[{"name":"c","image":"i"}]}})
}

/// Nothing configured: `ContentType` is JSON and `Accept` is
/// `application/json, */*` (setAcceptHeader's second case).
#[tokio::test]
async fn default_is_json_with_json_accept() {
    let (url, seen) = server(|_| (200, "application/json", b"{}".to_vec())).await;
    let c = ApiClient::new(&url, true, None).unwrap();
    let _: Value = c.get("/api/v1/pods").await.unwrap();
    let _: Value = c
        .post("/api/v1/namespaces/ns/pods", &pod("a"))
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].header("accept").unwrap(), "application/json, */*");
    assert_eq!(seen[1].header("accept").unwrap(), "application/json, */*");
    assert_eq!(seen[1].header("content-type").unwrap(), CONTENT_TYPE_JSON);
    assert_eq!(
        serde_json::from_slice::<Value>(&seen[1].body).unwrap(),
        pod("a")
    );
}

/// `AcceptContentTypes` wins over the content type for `Accept`; a
/// `ContentType` alone gives `<type>, */*`.
#[tokio::test]
async fn accept_header_follows_setacceptheader() {
    let (url, seen) = server(|_| (200, "application/json", b"{}".to_vec())).await;
    let a = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    let b = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config("", PROTOBUF);
    let _: Value = a.get("/x").await.unwrap();
    let _: Value = b.get("/x").await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].header("accept").unwrap(), ACCEPT_PROTOBUF);
    assert_eq!(
        seen[1].header("accept").unwrap(),
        format!("{PROTOBUF}, */*")
    );
}

/// `Request.Body(obj)` with a protobuf `ContentType`: the body is the
/// `k8s\0` envelope with native protobuf, `Content-Type` says so, and the
/// api-server's own decoder reads back what was sent. POST, PUT and DELETE.
#[tokio::test]
async fn protobuf_request_bodies_round_trip() {
    let (url, seen) = server(|_| (200, "application/json", b"{}".to_vec())).await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    let binding = json!({"apiVersion":"v1","kind":"Binding",
        "metadata":{"name":"p","namespace":"ns"},
        "target":{"apiVersion":"v1","kind":"Node","name":"n1"}});
    let _: Value = c
        .post("/api/v1/namespaces/ns/pods/p/binding", &binding)
        .await
        .unwrap();
    let _: Value = c
        .put("/api/v1/namespaces/ns/pods/p", &pod("p"))
        .await
        .unwrap();
    let opts = json!({"apiVersion":"v1","kind":"DeleteOptions","gracePeriodSeconds":7});
    c.delete_checked("/api/v1/namespaces/ns/pods/p", &opts)
        .await
        .unwrap();

    let seen = seen.lock().unwrap();
    for (s, want) in seen.iter().zip([&binding, &pod("p"), &opts]) {
        assert_eq!(s.header("content-type").unwrap(), PROTOBUF);
        assert_eq!(s.header("accept").unwrap(), ACCEPT_PROTOBUF);
        assert!(s.body.starts_with(b"k8s\0"), "native protobuf envelope");
        let got = decode(&s.body);
        assert_eq!(got["kind"], want["kind"]);
        assert_eq!(got["metadata"]["name"], want["metadata"]["name"]);
    }
    assert_eq!(decode(&seen[2].body)["gracePeriodSeconds"], 7);
    assert_eq!(decode(&seen[0].body)["target"]["name"], "n1");
}

/// A kind the registry cannot encode (a custom resource, which client-go only
/// sends through its JSON-only dynamic client) goes out as JSON.
#[tokio::test]
async fn unregistered_kinds_fall_back_to_json() {
    let (url, seen) = server(|_| (200, "application/json", b"{}".to_vec())).await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    // A CRD kind named like a built-in one must not use the built-in schema.
    let crd_event = json!({"apiVersion":"example.com/v1","kind":"Event","metadata":{"name":"e"},
        "spec":{"anything":1}});
    let no_gvk = json!({"metadata":{"name":"x"}});
    // Not even a `.k8s.io` group is built-in by shape: apiextensions validation
    // allows a CRD in `example.k8s.io`, with any kind, `Pod` included.
    let crd_pod = json!({"apiVersion":"example.k8s.io/v1","kind":"Pod","metadata":{"name":"p"},
        "spec":{"custom":"field"}});
    let _: Value = c
        .post("/apis/example.com/v1/namespaces/ns/events", &crd_event)
        .await
        .unwrap();
    let _: Value = c.post("/api/v1/x", &no_gvk).await.unwrap();
    let _: Value = c
        .post("/apis/example.k8s.io/v1/namespaces/ns/pods", &crd_pod)
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    for (s, want) in seen.iter().zip([&crd_event, &no_gvk, &crd_pod]) {
        assert_eq!(s.header("content-type").unwrap(), CONTENT_TYPE_JSON);
        assert_eq!(&serde_json::from_slice::<Value>(&s.body).unwrap(), want);
    }
}

/// `transformResponse` picks the decoder from the RESPONSE `Content-Type`:
/// a protobuf answer is decoded, and a JSON answer to a protobuf `Accept` too.
#[tokio::test]
async fn response_is_decoded_by_its_own_content_type() {
    let (url, _) = server(|i| match i {
        0 => (200, PROTOBUF, envelope(&pod("a"))),
        1 => (
            200,
            "application/json",
            serde_json::to_vec(&pod("b")).unwrap(),
        ),
        _ => (
            200,
            "application/vnd.kubernetes.protobuf; foo=bar",
            envelope(&pod("c")),
        ),
    })
    .await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    let a: Value = c.get("/p").await.unwrap();
    let b: Value = c.get("/p").await.unwrap();
    let cc: Value = c.get("/p").await.unwrap();
    assert_eq!(
        (a["metadata"]["name"].as_str(), a["kind"].as_str()),
        (Some("a"), Some("Pod"))
    );
    assert_eq!(b["metadata"]["name"], "b");
    assert_eq!(cc["metadata"]["name"], "c");
    // The default client decodes the same protobuf answer: the response, not
    // the request configuration, decides.
    let plain = ApiClient::new(&url, true, None).unwrap();
    let url2 = server(|_| (200, PROTOBUF, envelope(&pod("z")))).await.0;
    let plain2 = ApiClient::new(&url2, true, None).unwrap();
    let _ = plain;
    let z: Value = plain2.get("/p").await.unwrap();
    assert_eq!(z["metadata"]["name"], "z");
}

/// A protobuf `Status` error body is decoded into the typed status error
/// (`transformResponse` -> `Result.Error`).
#[tokio::test]
async fn protobuf_status_errors_are_typed() {
    let status = json!({"apiVersion":"v1","kind":"Status","status":"Failure",
        "reason":"NotFound","code":404,"message":"pods \"p\" not found",
        "details":{"name":"p","kind":"pods"}});
    let body = envelope(&status);
    let (url, _) = server(move |_| (404, PROTOBUF, body.clone())).await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    let err = c
        .get::<Value>("/api/v1/namespaces/ns/pods/p")
        .await
        .unwrap_err();
    let kubernetes_rs_client::http::GetError::NotFound(st) = err else {
        panic!("want NotFound, got {err}");
    };
    assert_eq!(st.code, 404);
    assert_eq!(st.reason, "NotFound");
    assert!(
        st.message.contains("pods \"p\" not found"),
        "{}",
        st.message
    );
}

fn watch_frame(kind: &str, obj: &Value) -> Vec<u8> {
    // metav1.WatchEvent{type=1, object=2 RawExtension{raw=1}}.
    fn field(out: &mut Vec<u8>, tag: u8, data: &[u8]) {
        out.push(tag);
        let mut n = data.len();
        while n >= 0x80 {
            out.push((n & 0x7f) as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
        out.extend_from_slice(data);
    }
    let mut ext = Vec::new();
    field(&mut ext, 0x0a, &envelope(obj));
    let mut ev = Vec::new();
    field(&mut ev, 0x0a, kind.as_bytes());
    field(&mut ev, 0x12, &ext);
    let mut out = (ev.len() as u32).to_be_bytes().to_vec();
    out.extend(ev);
    out
}

/// `newStreamWatcher`: a protobuf watch is length-delimited `WatchEvent`
/// frames (including one split across reads), the watch request carries the
/// configured `Accept`, and an ERROR event is a typed status.
#[tokio::test]
async fn protobuf_watch_frames_are_decoded() {
    let status = json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Expired",
        "code":410,"message":"too old resource version: 5 (10)"});
    let mut body = watch_frame("ADDED", &pod("a"));
    body.extend(watch_frame("MODIFIED", &pod("a")));
    body.extend(watch_frame("BOOKMARK", &pod("a")));
    body.extend(watch_frame("ERROR", &status));
    let (url, seen) = server(move |_| {
        (
            200,
            "application/vnd.kubernetes.protobuf;stream=watch",
            body.clone(),
        )
    })
    .await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    let events: Vec<_> = watch_stream::<Value>(&c, "/api/v1/pods", Some("5"))
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(
        seen.lock().unwrap()[0].header("accept").unwrap(),
        ACCEPT_PROTOBUF
    );
    assert!(matches!(&events[0], Ok(WatchEvent::Added(p)) if p["metadata"]["name"] == "a"));
    assert!(matches!(&events[1], Ok(WatchEvent::Modified(_))));
    assert!(matches!(&events[2], Ok(WatchEvent::Bookmark(_))));
    let e = events[3].as_ref().unwrap_err();
    assert!(
        kubernetes_rs_client::api_status::is_resource_expired(e),
        "{e}"
    );
    assert_eq!(events.len(), 4);
}

/// A JSON-lines answer to a protobuf watch `Accept` (what this repo's
/// api-server sends) is still read: the response `Content-Type` decides.
#[tokio::test]
async fn json_watch_answer_to_protobuf_accept_is_decoded() {
    let line = format!("{}\n", json!({"type":"ADDED","object":pod("a")}));
    let (url, _) = server(move |_| (200, "application/json", line.clone().into_bytes())).await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    let events: Vec<_> = watch_stream::<Value>(&c, "/api/v1/pods", None)
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(&events[0], Ok(WatchEvent::Added(_))));
}

/// `Negotiator.Encoder(ContentType)` knows YAML: the body is YAML and
/// `Content-Type` says so; a YAML response is decoded by its own type.
#[tokio::test]
async fn yaml_is_negotiated_for_requests_and_responses() {
    let reply = serde_yaml::to_string(&pod("r")).unwrap().into_bytes();
    let (url, seen) = server(move |_| (200, "application/yaml", reply.clone())).await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config("", "application/yaml");
    let got: Value = c
        .post("/api/v1/namespaces/ns/pods", &pod("a"))
        .await
        .unwrap();
    assert_eq!(got, pod("r"));
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].header("accept").unwrap(), "application/yaml, */*");
    assert_eq!(seen[0].header("content-type").unwrap(), "application/yaml");
    assert_eq!(
        serde_yaml::from_slice::<Value>(&seen[0].body).unwrap(),
        pod("a")
    );
}

/// A configured content type with no serializer is an error
/// (`runtime.NegotiateError`), never silently JSON; so is a response whose
/// media type has no decoder (`Result.Into`).
#[tokio::test]
async fn unsupported_media_types_are_errors_not_json() {
    let (url, seen) = server(|_| (200, "text/plain", b"{}".to_vec())).await;
    let cbor = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config("", "application/cbor");
    let e = cbor
        .post::<_, Value>("/api/v1/namespaces/ns/pods", &pod("a"))
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("no serializers registered for application/cbor"),
        "{e}"
    );
    assert!(seen.lock().unwrap().is_empty(), "nothing was sent");

    let plain = ApiClient::new(&url, true, None).unwrap();
    let e = plain.get::<Value>("/x").await.unwrap_err();
    assert!(
        e.to_string()
            .contains("serializer for text/plain doesn't exist"),
        "{e}"
    );
}

/// `transformResponse` returns an internal error for a `Content-Type` that
/// `mime.ParseMediaType` rejects (request.go:1216-1219), before looking at the
/// body; `Result.Error` of a delete carries it too.
#[tokio::test]
async fn malformed_response_content_type_is_an_internal_error() {
    for content_type in [
        "application/json; charset=\"unterminated",
        "application/json; a=1; a=2",
        "application/json; charset",
    ] {
        let (url, _) = server(move |_| (200, content_type, b"{}".to_vec())).await;
        let c = ApiClient::new(&url, true, None).unwrap();
        let get = c.get::<Value>("/x").await.unwrap_err().to_string();
        let post = c.post::<_, Value>("/x", &pod("a")).await.unwrap_err();
        let delete = c
            .delete_checked("/x", &json!({}))
            .await
            .unwrap_err()
            .to_string();
        for e in [get, post.to_string(), delete] {
            assert!(
                e.contains("Internal error occurred: mime: "),
                "{content_type}: {e}"
            );
        }
    }
}

/// `Body` hands the configured string to `Negotiator.Encoder` unparsed, which
/// matches it exactly: parameters or another case find no serializer.
#[tokio::test]
async fn configured_content_type_is_matched_exactly() {
    let (url, seen) = server(|_| (200, "application/json", b"{}".to_vec())).await;
    for content_type in ["application/json; charset=utf-8", "Application/JSON"] {
        let c = ApiClient::new(&url, true, None)
            .unwrap()
            .with_content_config("", content_type);
        let e = c.post::<_, Value>("/x", &pod("a")).await.unwrap_err();
        assert!(
            e.to_string()
                .contains(&format!("no serializers registered for {content_type}")),
            "{e}"
        );
    }
    assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
}

/// `newStreamWatcher` only logs a `ParseMediaType` error: a bad parameter keeps
/// the media type, any other failure negotiates JSON, and a media type without
/// a stream serializer is a `NegotiateError`.
#[tokio::test]
async fn watch_content_type_negotiation() {
    let json_line = format!("{}\n", json!({"type":"ADDED","object":pod("a")})).into_bytes();
    for (content_type, body) in [
        ("application/json; charset=\"unterminated", &json_line),
        ("application/json; a=1; a=2", &json_line),
        (
            "application/vnd.kubernetes.protobuf; stream",
            &watch_frame("ADDED", &pod("a")),
        ),
    ] {
        let body = body.clone();
        let (url, _) = server(move |_| (200, content_type, body.clone())).await;
        let c = ApiClient::new(&url, true, None).unwrap();
        let events: Vec<_> = watch_stream::<Value>(&c, "/api/v1/pods", None)
            .await
            .unwrap()
            .collect()
            .await;
        assert!(
            matches!(&events[..], [Ok(WatchEvent::Added(_))]),
            "{content_type}: {events:?}"
        );
    }
    for content_type in ["text/plain", "application/yaml"] {
        let body = json_line.clone();
        let (url, _) = server(move |_| (200, content_type, body.clone())).await;
        let c = ApiClient::new(&url, true, None).unwrap();
        let e = watch_stream::<Value>(&c, "/api/v1/pods", None)
            .await
            .err()
            .expect("no stream decoder");
        assert_eq!(
            e.to_string(),
            format!("no stream serializers registered for {content_type}")
        );
    }
}

/// `setAcceptHeader` runs for every request, whatever the caller does with the
/// response; a caller's own `Accept` replaces it.
#[tokio::test]
async fn every_request_carries_the_configured_accept() {
    let (url, seen) = server(|_| (200, "application/json", b"{}".to_vec())).await;
    let c = ApiClient::new(&url, true, None)
        .unwrap()
        .with_content_config(ACCEPT_PROTOBUF, PROTOBUF);
    assert!(c.resource_exists("/x").await.unwrap());
    c.get_text("/x").await.unwrap();
    c.get_raw_with_headers("/x", &[]).await.unwrap();
    c.get_raw_with_headers("/x", &[("Accept".into(), "text/x-own".into())])
        .await
        .unwrap();

    let seen = seen.lock().unwrap();
    for s in &seen[..3] {
        assert_eq!(s.header("accept").unwrap(), ACCEPT_PROTOBUF);
    }
    let accepts: Vec<&str> = seen[3]
        .head
        .lines()
        .filter(|l| l.starts_with("accept:"))
        .collect();
    assert_eq!(accepts, ["accept: text/x-own"]);
}

/// `transformResponse` (request.go:1210-1213): a response without a
/// `Content-Type` is decoded as the configured `ContentType`, errors included.
#[tokio::test]
async fn untyped_status_errors_follow_the_configured_content_type() {
    let status = json!({"apiVersion":"v1","kind":"Status","status":"Failure",
        "reason":"NotFound","code":404,"message":"pods \"p\" not found"});
    for (content_type, body) in [
        (PROTOBUF, envelope(&status)),
        (
            "application/yaml",
            serde_yaml::to_string(&status).unwrap().into_bytes(),
        ),
    ] {
        let (url, _) = server(move |_| (404, "", body.clone())).await;
        let c = ApiClient::new(&url, true, None)
            .unwrap()
            .with_content_config("", content_type);
        let err = c.get::<Value>("/x").await.unwrap_err();
        let kubernetes_rs_client::http::GetError::NotFound(st) = err else {
            panic!("{content_type}: want NotFound, got {err}");
        };
        assert_eq!(st.reason, "NotFound", "{content_type}");
        assert!(
            st.message.contains("pods \"p\" not found"),
            "{content_type}: {}",
            st.message
        );
    }
}
