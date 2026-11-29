//! `/openapi/v3` root entries carry `?hash=<etag>`
//! (`vendor/k8s.io/kube-openapi/pkg/handler3/handler.go`:
//! `constructServerRelativeURL`, `computeETag`, `HandleGroupVersion`), so
//! client-go's `openapi3` client can use the immutable cache.

use axum::http::{header, StatusCode};
use kubernetes_rs_test_support::harness::TestApiServer;
use sha2::{Digest, Sha512};

async fn url_of(api: &TestApiServer, key: &str) -> String {
    let (st, root) = api.get("/openapi/v3").await;
    assert_eq!(st, StatusCode::OK);
    root["paths"][key]["serverRelativeURL"]
        .as_str()
        .unwrap_or_else(|| panic!("no serverRelativeURL for {key}: {root}"))
        .to_string()
}

fn hash_of(url: &str) -> &str {
    url.split_once("?hash=").expect("url has ?hash=").1
}

#[tokio::test]
async fn openapi_v3_root_hash_is_sha512_of_the_document() {
    let api = TestApiServer::new();
    for key in ["api/v1", "apis/apps/v1", "apis"] {
        let url = url_of(&api, key).await;
        assert!(
            url.starts_with(&format!("/openapi/v3/{key}?hash=")),
            "{url}"
        );
        let hash = hash_of(&url);
        // `fmt.Sprintf("%X", sha512.Sum512(data))`: 128 upper-case hex digits.
        assert_eq!(hash.len(), 128, "{hash}");
        assert!(hash
            .chars()
            .all(|c| c.is_ascii_digit() || ('A'..='F').contains(&c)));
        let (st, _, body, _) = api.send_full("GET", &url, None, None, None).await;
        assert_eq!(st, StatusCode::OK);
        let want: String = Sha512::digest(&body)
            .iter()
            .map(|b| format!("{b:02X}"))
            .collect();
        assert_eq!(hash, want, "{key}");
    }
}

#[tokio::test]
async fn openapi_v3_root_hash_matching_hash_is_immutable_and_etagged() {
    let api = TestApiServer::new();
    let url = url_of(&api, "apis/apps/v1").await;
    let hash = hash_of(&url).to_string();
    let (st, headers, _, _) = api.send_full("GET", &url, None, None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(headers[header::ETAG], format!("\"{hash}\"").as_str());
    assert_eq!(headers[header::VARY], "Accept");
    assert_eq!(headers[header::CACHE_CONTROL], "public, immutable");
    assert!(headers.contains_key(header::EXPIRES));
}

#[tokio::test]
async fn openapi_v3_root_hash_mismatch_redirects_to_the_current_url() {
    let api = TestApiServer::new();
    let url = url_of(&api, "apis/apps/v1").await;
    let (st, headers, _, _) = api
        .send_full(
            "GET",
            "/openapi/v3/apis/apps/v1?hash=STALE",
            None,
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::MOVED_PERMANENTLY);
    assert_eq!(headers[header::LOCATION], url.as_str());
}

#[tokio::test]
async fn openapi_v3_root_hash_if_none_match_gets_304() {
    let api = TestApiServer::new();
    let url = url_of(&api, "apis/apps/v1").await;
    let etag = format!("\"{}\"", hash_of(&url));
    let (st, _, _, _) = api
        .send_with_headers("GET", &url, &[("if-none-match", etag.as_str())], None)
        .await;
    assert_eq!(st, StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn openapi_v3_root_hash_unhashed_request_is_served_without_immutable_caching() {
    let api = TestApiServer::new();
    let (st, headers, _, _) = api
        .send_full("GET", "/openapi/v3/apis/apps/v1", None, None, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(headers.contains_key(header::ETAG));
    // The router's default `Cache-Control: no-cache, private` applies; the
    // immutable policy is only for hash-addressed requests.
    let cc = headers
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(!cc.contains("immutable"), "got {cc}");
}
