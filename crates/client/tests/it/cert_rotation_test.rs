//! `dynamicClientCert` (transport/cert_rotation.go, cert_rotation_test.go).
//! Certificates are real (rcgen) so `tls.X509KeyPair` validation is exercised.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubernetes_rs_client::cert_rotation::{
    caching_certificate_loader, file_reloader, CertKeyPair, ClientCertRotator,
};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::kubeconfig::KubeConfig;
use kubernetes_rs_client::watch::watch_stream;

/// A fresh self-signed (cert PEM, key PEM).
fn material(cn: &str) -> (String, String) {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec![cn.to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    (cert.pem(), key.serialize_pem())
}

fn pair(m: &(String, String)) -> CertKeyPair {
    CertKeyPair::new(m.0.clone().into_bytes(), m.1.clone().into_bytes()).unwrap()
}

#[test]
fn first_load_is_not_a_rotation_but_a_change_is() {
    let (a, b) = (material("a"), material("b"));
    let cur = Arc::new(Mutex::new(a.clone()));
    let c2 = cur.clone();
    let r = ClientCertRotator::new(move || Ok(pair(&c2.lock().unwrap())));
    assert_eq!(r.load_client_cert().unwrap(), (pair(&a), false));
    assert_eq!(r.load_client_cert().unwrap(), (pair(&a), false));
    *cur.lock().unwrap() = b.clone();
    assert_eq!(r.load_client_cert().unwrap(), (pair(&b), true));
    assert_eq!(r.current(), Some(pair(&b)));
}

#[test]
fn a_failed_reload_keeps_the_current_certificate() {
    let a = material("a");
    let fail = Arc::new(Mutex::new(false));
    let f2 = fail.clone();
    let a2 = a.clone();
    let r = ClientCertRotator::new(move || {
        if *f2.lock().unwrap() {
            anyhow::bail!("boom")
        }
        Ok(pair(&a2))
    });
    r.load_client_cert().unwrap();
    *fail.lock().unwrap() = true;
    assert!(r.load_client_cert().is_err());
    assert_eq!(r.current(), Some(pair(&a)));
}

/// `certsEqual` compares parsed contents, not PEM text: the same certificate
/// with extra PEM whitespace/comments is not a rotation.
#[test]
fn reencoded_pem_is_not_a_rotation() {
    let a = material("a");
    let a2 = (format!("# comment\n{}\n\n", a.0), a.1.clone());
    assert_eq!(pair(&a), pair(&a2));
    assert_ne!(pair(&a).cert_pem(), pair(&a2).cert_pem());
    let m = Arc::new(Mutex::new(a.clone()));
    let m2 = m.clone();
    let r = ClientCertRotator::new(move || Ok(pair(&m2.lock().unwrap())));
    r.load_client_cert().unwrap();
    *m.lock().unwrap() = a2;
    assert!(!r.load_client_cert().unwrap().1);
}

/// `certsEqual` compares the decoded private key (reflect.DeepEqual), so one key
/// in a different encoding is not a rotation, and a different key is. The
/// alternate encodings are built in-process from the PKCS#8 DER.
fn check_reencoding(a: (String, String), other_key_pem: String) {
    assert_ne!(other_key_pem, a.1);
    let a2 = (a.0.clone(), other_key_pem);
    assert_eq!(pair(&a), pair(&a2));
    let m = Arc::new(Mutex::new(a.clone()));
    let m2 = m.clone();
    let r = ClientCertRotator::new(move || Ok(pair(&m2.lock().unwrap())));
    r.load_client_cert().unwrap();
    *m.lock().unwrap() = a2;
    assert!(!r.load_client_cert().unwrap().1);
}

fn pem_of(label: &str, der: Vec<u8>) -> String {
    pem::encode(&pem::Pem::new(label, der))
}

#[test]
fn same_ec_key_in_sec1_and_pkcs8_is_not_a_rotation() {
    use pkcs8::PrivateKeyInfo;
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["a".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let a = (cert.pem(), key.serialize_pem());
    let der = key.serialize_der();
    let info = PrivateKeyInfo::try_from(der.as_slice()).unwrap();
    let inner = sec1::EcPrivateKey::try_from(info.private_key).unwrap();
    // SEC1 with the named-curve parameters spelled out, as `openssl ec` writes it.
    let mut enc = vec![0x30];
    let oid = info.algorithm.parameters_oid().unwrap();
    let oid_der = der::Encode::to_der(&oid).unwrap();
    let scalar = inner.private_key;
    let mut body = vec![0x02, 0x01, 0x01, 0x04, scalar.len() as u8];
    body.extend_from_slice(scalar);
    body.push(0xa0);
    body.push(oid_der.len() as u8);
    body.extend_from_slice(&oid_der);
    enc.push(body.len() as u8);
    enc.extend(body);
    check_reencoding(a, pem_of("EC PRIVATE KEY", enc));
    assert_ne!(pair(&material("a")), pair(&material("b")));
}

const RSA_TEST_KEY_PKCS8: &str = "-----BEGIN PRIVATE KEY-----\n\
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDT3UUg68EpbHNX\n\
jTsf8LXyKpPN7HvToA/H9XWfNtZtIe1cp1V2u5DnDOu6nq+QqXLktT8q3Y5UnOvA\n\
SKL2YzzxitrE2WDuBdmxs2KMgG0fe14li0u11TiMU/RZTfTcFauHI4WaUo6cB6ee\n\
jYNn+o0EaRziq5DYPLy8GCf3Heq/9Q8yHvreUZFLV2d8b1RLf9/ckjjij59lAO7H\n\
sAS8LFfIvvQG5Pm0fGut0xQtF0jEeZxpLAJMYsKWMMCCyq2DFer0+OCDhCnTXULr\n\
+5t9Ltjc5Bl/gV+5yqHAg8bkqxLjTtg81VOrD9MytZYn5gOWHNYPIgi4LU/IH+q+\n\
r0oVD6iBAgMBAAECggEAAM7lRpzfncLWJc1aHmMSrpvO+IggaMxBgyfCjRrucngg\n\
qavRvaQ1h0wbUhjs3oZm88xlM0qpElWO6KreREZYoys+bmXN4tqO3AitJZAP2oDj\n\
+Qyw+z6W+qIPWo/bkUNb5iYSimYqORomX4p2p9zi0NN90reI0+pXZfhJnr20eYr5\n\
/b6h7VtUkv0PPYTw/yjKOEC6xoCy7ybiMnavKQo+iyBxakhKXhjQ/x/5Wl1Ui4kS\n\
OHgFoLy+w90+syQht3N+QaWECdgZTrIrWd/9HgHQ5+AwWeemDhosG+RPUR0afgzL\n\
oERt6B8CBiA59AppbqkHA/8dZkq/vwZuisyCK+zYCQKBgQD63BRZy6TkojulRCFn\n\
uIxnjO351Gg49frU6AkMrmdA6uZbKprUgI4Z+OsUa9RIV/GO8eRHsRPuLTUmSakM\n\
TafDY1jJLmxlCd+hSVq84BHkAXAtCJi9ewDGNJNghndOZ8Kt68k6E7WI8ZsaAbZc\n\
AnLByZkCZuIryqVm36Fjq2ofowKBgQDYNKKEaXNms7k4aUU0JqAjRno7vtH18khN\n\
vftScrtGnVkQ8x54xiyv+YtZhSuKzS4wwMKCiH5xe2eRosajrxJLRAjcmIlHC5AD\n\
5NcmTEkT5JJpS+agc828ws5k6Qkps5KkG74ZBw5dksRjTLlpCfpIeJoG7MoT1mJh\n\
19WcPZlJiwKBgE2ZoM36OeLj8JF6Ft9P7lbl+IOs2iSsqtALiykaFiS1xVZ0Qnrz\n\
3YFZR9cEWCGc2sN+PkCTHXgzEdrrNFjy+K9vXvq02qESwdPRrjj5E2+1pi64Fw+e\n\
Kiol/2T/k450eHt2kcPebuyS2Ijd+LxToY4iv6tHijVDtZCyIumDEAwDAoGAe+nG\n\
zy8E1fLhkCQ9ZoNQuob1HXLjMRu4Nt5QwVNCZFlgJ6e/aibii8TxCdCaQQYRmB2S\n\
HXAPUAkTNdPeFwgK6xpGHfBKlW5aDvFEIg4MwBr7kt/OgV19p9bapdktyDnELMw9\n\
qmhx4k1wwxzBEyOFz61XUeq6cp4nar5iDhb72LsCgYATnNZbuxp7BxkgeVNwhNAJ\n\
L4I1bi8OtX1gAnTK5ZL/kucbfHQ0+gD5o1T4cvwZv3dz7uudt4JVoH1m9ksCokJC\n\
ZrvULkvoIs7Th2buOtcq9i8Yk4nYFRATXYebj/zrK2pyXRZJ2wXYzv+ny0Yj716c\n\
sOfblm4FrzXHb6yWuOahtg==\n\
-----END PRIVATE KEY-----";

#[test]
fn same_rsa_key_in_pkcs1_and_pkcs8_is_not_a_rotation() {
    // rcgen cannot generate RSA keys; this is a throwaway test-only key.
    let key = rcgen::KeyPair::from_pem(RSA_TEST_KEY_PKCS8).unwrap();
    let cert = rcgen::CertificateParams::new(vec!["a".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let a = (cert.pem(), key.serialize_pem());
    let der = key.serialize_der();
    let info = pkcs8::PrivateKeyInfo::try_from(der.as_slice()).unwrap();
    check_reencoding(a, pem_of("RSA PRIVATE KEY", info.private_key.to_vec()));
}

/// `tls.X509KeyPair`: garbage, empty and mismatched input is rejected.
#[test]
fn invalid_and_mismatched_pairs_are_rejected() {
    let (a, b) = (material("a"), material("b"));
    assert!(CertKeyPair::new(b"C".to_vec(), b"K".to_vec()).is_err());
    assert!(CertKeyPair::new(a.0.clone().into_bytes(), b"K".to_vec()).is_err());
    assert!(CertKeyPair::new(b"C".to_vec(), a.1.clone().into_bytes()).is_err());
    let err = CertKeyPair::new(a.0.into_bytes(), b.1.into_bytes()).unwrap_err();
    assert!(err.contains("does not match"), "{err}");
}

#[test]
fn debug_redacts_the_private_key() {
    let a = material("a");
    let dbg = format!("{:?}", pair(&a));
    assert!(dbg.contains("redacted"));
    assert!(!dbg.contains("PRIVATE KEY"));
    let body: String = a.1.lines().filter(|l| !l.starts_with("---")).collect();
    assert!(!dbg.contains(&body));
}

#[test]
fn file_reloader_validates_and_errors_on_missing() {
    let a = material("a");
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    std::fs::write(&c, &a.0).unwrap();
    assert!(file_reloader(&c, &k)().is_err());
    std::fs::write(&k, "not a key").unwrap();
    assert!(file_reloader(&c, &k)().is_err());
    std::fs::write(&k, &a.1).unwrap();
    let p = file_reloader(&c, &k)().unwrap();
    assert_eq!(p.cert_pem(), a.0.as_bytes());
    // A key from another pair is rejected rather than loaded.
    std::fs::write(&k, material("b").1).unwrap();
    assert!(file_reloader(&c, &k)().is_err());
}

/// `cachingCertificateLoader` (transport/transport.go:376-403): a load, failed
/// or not, is reused for a second.
#[test]
fn a_certificate_load_is_cached_for_a_second() {
    let (a, b) = (material("a"), material("b"));
    let cur = Arc::new(Mutex::new(Some(a.clone())));
    let c2 = cur.clone();
    let load = caching_certificate_loader(move || match &*c2.lock().unwrap() {
        Some(m) => Ok(pair(m)),
        None => Err(anyhow::anyhow!("unreadable")),
    });
    let stale = || std::thread::sleep(Duration::from_millis(1100));

    *cur.lock().unwrap() = None;
    assert_eq!(load().unwrap(), pair(&a));
    stale();
    assert!(load().is_err());
    *cur.lock().unwrap() = Some(b.clone());
    assert!(load().is_err());
    stale();
    assert_eq!(load().unwrap(), pair(&b));
}

/// `loadTLSFiles` reloads when the data fields are empty, not only absent.
#[test]
fn empty_inline_certificate_data_leaves_the_files_rotating() {
    let config = KubeConfig::parse(
        r#"
apiVersion: v1
kind: Config
current-context: x
clusters: [{name: c, cluster: {server: "https://127.0.0.1:6443"}}]
contexts: [{name: x, context: {cluster: c, user: u}}]
users:
- name: u
  user:
    client-certificate: /c.pem
    client-key: /k.pem
    client-certificate-data: ""
    client-key-data: ""
"#,
    )
    .unwrap();
    assert_eq!(
        config.client_cert_files(),
        Some(("/c.pem".to_string(), "/k.pem".to_string()))
    );
    // Files are not parsed when the client is constructed.
    assert_eq!(config.static_client_cert_pem().unwrap(), (None, None));
}

#[tokio::test]
async fn run_calls_on_rotation_after_the_file_changes() {
    let (a, b) = (material("a"), material("b"));
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    std::fs::write(&c, &a.0).unwrap();
    std::fs::write(&k, &a.1).unwrap();
    let r = ClientCertRotator::new(file_reloader(&c, &k));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let (c2, k2, b2) = (c.clone(), k.clone(), b.clone());
    let writer = async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Cert first: the mismatched interim state fails to load and keeps the
        // old certificate (retried with backoff) until the key lands.
        std::fs::write(&c2, &b2.0).unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        std::fs::write(&k2, &b2.1).unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    tokio::select! {
        _ = r.run(Duration::from_millis(10), move |p| s2.lock().unwrap().push(p.cert_pem().to_vec())) => {}
        _ = writer => {}
    }
    assert_eq!(*seen.lock().unwrap(), vec![b.0.into_bytes()]);
}

/// `delayingType.insert` (workqueue/delaying_queue.go:355-369) keeps the
/// EARLIER deadline when a key already waits. 10ms poll, 5ms base backoff:
/// fail at 0 -> retry at 5; fail at 5 -> retry at 15; the poll tick at 10 runs
/// a (failing) attempt whose own retry (10+20=30) must not displace the one
/// pending at 15, so an attempt still happens at 15.
#[tokio::test(start_paused = true)]
async fn a_pending_retry_survives_a_later_failure() {
    let start = tokio::time::Instant::now();
    let attempts = Arc::new(Mutex::new(Vec::<u128>::new()));
    let a2 = attempts.clone();
    let r = ClientCertRotator::new(move || {
        a2.lock().unwrap().push(start.elapsed().as_millis());
        Err(anyhow::anyhow!("boom"))
    });
    tokio::select! {
        _ = r.run(Duration::from_millis(10), |_| {}) => {}
        _ = tokio::time::sleep(Duration::from_millis(16)) => {}
    }
    assert_eq!(*attempts.lock().unwrap(), vec![0, 5, 10, 15]);
}

/// `connDialer.CloseAll`: a rotation ends the watches opened with the old
/// certificate.
#[tokio::test]
async fn a_rotation_ends_open_watches() {
    use futures::StreamExt;

    let watch = axum::routing::get(|| async {
        axum::body::Body::from_stream(futures::stream::pending::<Result<Vec<u8>, std::io::Error>>())
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().route("/x", watch))
            .await
            .unwrap();
    });
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    let write = |m: (String, String)| {
        std::fs::write(&c, m.0).unwrap();
        std::fs::write(&k, m.1).unwrap();
    };
    write(material("a"));
    let client = ApiClient::with_tls(&url, false, None, None, None, None)
        .unwrap()
        .with_client_cert_files_every(&c, &k, Duration::from_millis(10))
        .unwrap();
    let mut stream = Box::pin(
        watch_stream::<serde_json::Value>(&client, "/x", None)
            .await
            .unwrap(),
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), stream.next())
            .await
            .is_err(),
        "the watch stays open without a rotation"
    );
    write(material("b"));
    let end = tokio::time::timeout(Duration::from_secs(10), stream.next()).await;
    assert!(end.expect("the watch must end").is_none());
}

/// `connDialer.CloseAll` closes idle connections too: after a rotation the next
/// request does not reuse the pooled one.
#[tokio::test]
async fn a_rotation_drops_idle_pooled_connections() {
    use axum::extract::ConnectInfo;
    use std::net::SocketAddr;

    let peer = axum::routing::get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
        axum::Json(peer.port())
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let app = axum::Router::new().route("/x", peer);
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    let write = |m: (String, String)| {
        std::fs::write(&c, m.0).unwrap();
        std::fs::write(&k, m.1).unwrap();
    };
    write(material("a"));
    let client = ApiClient::with_tls(&url, false, None, None, None, None)
        .unwrap()
        .with_client_cert_files_every(&c, &k, Duration::from_millis(10))
        .unwrap();

    let first: u16 = client.get("/x").await.unwrap();
    let reused: u16 = client.get("/x").await.unwrap();
    assert_eq!(first, reused, "the connection is pooled");

    write(material("b"));
    // Past the one-second certificate cache and a poll of the rotator.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let after: u16 = client.get("/x").await.unwrap();
    assert_ne!(first, after);
}

/// The rotator polls on its own (transport/cache.go `go
/// dynamicCertDialer.run`), for a client built outside any runtime too.
#[test]
fn a_client_built_outside_a_runtime_still_rotates() {
    use futures::StreamExt;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    let write = |m: (String, String)| {
        std::fs::write(&c, m.0).unwrap();
        std::fs::write(&k, m.1).unwrap();
    };
    write(material("a"));
    let client = ApiClient::with_tls(&url, false, None, None, None, None)
        .unwrap()
        .with_client_cert_files_every(&c, &k, Duration::from_millis(10))
        .unwrap();

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let watch = axum::routing::get(|| async {
            axum::body::Body::from_stream(
                futures::stream::pending::<Result<Vec<u8>, std::io::Error>>(),
            )
        });
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        tokio::spawn(async move {
            axum::serve(listener, axum::Router::new().route("/x", watch))
                .await
                .unwrap();
        });
        let mut stream = Box::pin(
            watch_stream::<serde_json::Value>(&client, "/x", None)
                .await
                .unwrap(),
        );
        write(material("b"));
        let end = tokio::time::timeout(Duration::from_secs(10), stream.next()).await;
        assert!(end.expect("the watch must end").is_none());
    });
}

/// `CloseAll` covers what the transport dialed. A websocket is dialed by its
/// own round tripper (transport/websocket/roundtripper.go), so it stays open.
#[tokio::test]
async fn a_rotation_leaves_upgraded_connections_open() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut conn, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = conn.read(&mut buf).await;
        conn.write_all(
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
        )
        .await
        .unwrap();
        // Echo.
        while let Ok(n @ 1..) = conn.read(&mut buf).await {
            conn.write_all(&buf[..n]).await.unwrap();
        }
    });
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    let write = |m: (String, String)| {
        std::fs::write(&c, m.0).unwrap();
        std::fs::write(&k, m.1).unwrap();
    };
    write(material("a"));
    let client = ApiClient::with_tls(&url, false, None, None, None, None)
        .unwrap()
        .with_client_cert_files_every(&c, &k, Duration::from_millis(10))
        .unwrap();
    let mut upgraded = client
        .websocket_upgrade_request("/x", "dGhlIHNhbXBsZSBub25jZQ==", &[])
        .await
        .unwrap()
        .upgrade()
        .await
        .unwrap();
    write(material("b"));
    // Past the one-second certificate cache and a poll of the rotator.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    upgraded.write_all(b"x").await.unwrap();
    let mut buf = [0u8; 1];
    upgraded.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"x");
}

/// A rotation fails the attempt in flight with "use of closed network
/// connection", which `Request.request` retries for a GET alone
/// (rest/request.go `isErrRetryableFunc`).
#[tokio::test]
async fn a_rotation_fails_requests_in_flight_and_a_get_is_retried() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let calls = Arc::new(AtomicUsize::new(0));
    let (gets, posts) = (calls.clone(), calls.clone());
    // The first GET and the POST are never answered.
    let route = axum::routing::get(move || async move {
        if gets.fetch_add(1, Ordering::SeqCst) < 2 {
            std::future::pending::<()>().await;
        }
        axum::Json(1)
    })
    .post(move || async move {
        posts.fetch_add(1, Ordering::SeqCst);
        std::future::pending::<()>().await;
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().route("/x", route))
            .await
            .unwrap();
    });
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    let write = |m: (String, String)| {
        std::fs::write(&c, m.0).unwrap();
        std::fs::write(&k, m.1).unwrap();
    };
    write(material("a"));
    let client = ApiClient::with_tls(&url, false, None, None, None, None)
        .unwrap()
        .with_client_cert_files_every(&c, &k, Duration::from_millis(10))
        .unwrap();

    let body = 1;
    let rotate = async {
        while calls.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        write(material("b"));
    };
    let (got, posted, ()) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(
            client.get::<u32>("/x"),
            client.post::<_, u32>("/x", &body),
            rotate
        )
    })
    .await
    .expect("the rotation must end both attempts");
    assert_eq!(got.unwrap(), 1);
    let error = format!("{:#}", posted.unwrap_err());
    assert!(
        error.contains("use of closed network connection"),
        "{error}"
    );
}
