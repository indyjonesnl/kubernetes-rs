//! Unit tests moved from `src/discovery.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use kubernetes_rs_client::http::ApiClient;
    pub use serde_json::Value;
    pub use std::collections::HashMap;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::discovery::*;

    fn fixture() -> Value {
        let raw = include_str!("../../fixtures/aggregated-discovery.json");
        serde_json::from_str(raw).expect("fixture parses")
    }

    #[test]
    fn resolves_group_qualified_references() {
        let mk = |g: &str, v: &str, k: &str, p: &str| ResourceMapping {
            group: g.into(),
            version: v.into(),
            kind: k.into(),
            plural: p.into(),
            singular: k.to_lowercase(),
            namespaced: true,
            verbs: vec![],
            short_names: vec![],
        };
        let mapper = RestMapper::new(vec![mk("example.com", "v1", "Widget", "widgets")]);
        // schema.ParseResourceArg: resource.group and resource.version.group.
        assert_eq!(mapper.resolve("widgets").unwrap().kind, "Widget");
        assert_eq!(
            mapper.resolve("widgets.example.com").unwrap().kind,
            "Widget"
        );
        assert_eq!(
            mapper.resolve("widgets.v1.example.com").unwrap().kind,
            "Widget"
        );
        assert!(mapper.resolve("widgets.v2.example.com").is_none());
        assert!(mapper.resolve("widgets.other.io").is_none());
    }

    #[test]
    fn parses_core_and_grouped_kinds() {
        let mappings = parse_aggregated_discovery(&fixture()).unwrap();
        let dep = mappings
            .iter()
            .find(|m| m.kind == "Deployment")
            .expect("Deployment present");
        assert_eq!(dep.group, "apps");
        assert_eq!(dep.version, "v1");
        assert_eq!(dep.plural, "deployments");
        assert!(dep.namespaced);

        let ns = mappings
            .iter()
            .find(|m| m.kind == "Namespace")
            .expect("Namespace present");
        assert_eq!(ns.group, ""); // core
        assert!(!ns.namespaced);
        assert_eq!(ns.short_names, vec!["ns"]); // short names round-trip
    }

    #[test]
    fn skips_subresources() {
        let mappings = parse_aggregated_discovery(&fixture()).unwrap();
        assert!(mappings.iter().all(|m| !m.plural.contains('/')));
    }

    #[test]
    fn skips_slash_resource_entries() {
        let doc = serde_json::json!({
            "items": [{
                "metadata": {"name": ""},
                "versions": [{"version": "v1", "resources": [
                    {"resource": "pods", "responseKind": {"kind": "Pod"}, "scope": "Namespaced", "singularResource": "pod"},
                    {"resource": "pods/status", "responseKind": {"kind": "Pod"}, "scope": "Namespaced", "singularResource": "pod"}
                ]}]
            }]
        });
        let mappings = parse_aggregated_discovery(&doc).unwrap();
        assert_eq!(mappings.len(), 1);
        assert_eq!(mappings[0].plural, "pods");
    }

    fn mapper() -> RestMapper {
        RestMapper::new(parse_aggregated_discovery(&fixture()).unwrap())
    }

    #[test]
    fn resolves_by_every_key_form() {
        let m = mapper();
        assert_eq!(m.resolve("deployments").unwrap().kind, "Deployment");
        assert_eq!(m.resolve("deployment").unwrap().kind, "Deployment");
        assert_eq!(m.resolve("Deployment").unwrap().kind, "Deployment");
        assert_eq!(m.resolve("DEPLOYMENT").unwrap().kind, "Deployment"); // case-insensitive
    }

    #[test]
    fn resolves_by_short_name() {
        // Use a short name that ACTUALLY EXISTS in the fixture. `namespaces`
        // has shortName "ns".
        let m = mapper();
        assert_eq!(m.resolve("ns").unwrap().kind, "Namespace");
    }

    #[test]
    fn unknown_resolves_to_none() {
        assert!(mapper().resolve("nonexistentthing").is_none());
        assert!(mapper().resolve("").is_none());
    }

    #[test]
    fn event_prefers_core_group() {
        // "Event" exists in both core and events.k8s.io; core wins.
        let m = mapper();
        assert_eq!(m.resolve("Event").unwrap().group, "");
    }

    fn is_writable(m: &ResourceMapping) -> bool {
        m.verbs.iter().any(|v| v == "create" || v == "update")
    }

    /// Anti-drift parity guard: every WRITABLE kind the server serves (per the
    /// discovery fixture) must be resolvable by its plural. This structurally
    /// catches any parse/index regression that silently drops a served kind —
    /// the exact class of bug that motivated the discovery-driven RestMapper
    /// (the client used to lag the server by 31 writable kinds).
    #[test]
    fn mapper_resolves_every_served_writable_kind() {
        let mappings = parse_aggregated_discovery(&fixture()).unwrap();
        let mapper = RestMapper::new(mappings.clone());

        let writable: Vec<&ResourceMapping> = mappings.iter().filter(|m| is_writable(m)).collect();

        let mut unresolved: Vec<String> = Vec::new();
        for m in &writable {
            // Stronger than "resolves to SOMETHING": the plural must resolve to
            // ITS OWN kind. This catches a future shadowing regression where a
            // writable kind is hidden behind a same-plural sibling.
            match mapper.resolve(&m.plural) {
                Some(r) if r.kind == m.kind => { /* ok */ }
                Some(r) => unresolved.push(format!(
                    "{} (plural {} shadowed by kind {})",
                    m.kind, m.plural, r.kind
                )),
                None => unresolved.push(format!("{} (plural {} unresolved)", m.kind, m.plural)),
            }
        }

        eprintln!(
            "parity: verified {} writable kinds resolve to their own kind by plural",
            writable.len()
        );

        assert!(
            unresolved.is_empty(),
            "RestMapper failed to resolve {} served writable kind(s) by plural: {:?}",
            unresolved.len(),
            unresolved
        );
        // A healthy server surface has dozens of writable kinds. If this drops
        // to a handful the fixture is truncated / parsing broke wholesale.
        assert!(
            writable.len() >= 30,
            "expected >=30 writable kinds in fixture, found {} (stale/truncated fixture?)",
            writable.len()
        );
    }

    /// Explicit regression guard for the specific kinds that the legacy
    /// hardcoded table could not touch. Each present one must resolve by BOTH
    /// its plural and its Kind. At least 6 of the 8 must exist in the fixture
    /// (fewer => stale fixture).
    #[test]
    fn previously_unsupported_kinds_resolve() {
        let m = mapper();
        // plural -> Kind for the kinds that motivated the migration.
        let explicit: &[(&str, &str)] = &[
            ("networkpolicies", "NetworkPolicy"),
            ("poddisruptionbudgets", "PodDisruptionBudget"),
            ("endpointslices", "EndpointSlice"),
            ("horizontalpodautoscalers", "HorizontalPodAutoscaler"),
            ("replicasets", "ReplicaSet"),
            ("ingresses", "Ingress"),
            ("runtimeclasses", "RuntimeClass"),
            (
                "validatingwebhookconfigurations",
                "ValidatingWebhookConfiguration",
            ),
        ];

        let mut asserted = 0usize;
        for (plural, kind) in explicit {
            // Only kinds actually present in the fixture are asserted; missing
            // ones are skipped (the >=6 floor below catches a stale fixture).
            if m.resolve(plural).is_none() && m.resolve(kind).is_none() {
                continue;
            }
            assert!(
                m.resolve(plural).is_some(),
                "expected to resolve previously-unsupported plural {plural:?}",
            );
            assert!(
                m.resolve(kind).is_some(),
                "expected to resolve previously-unsupported Kind {kind:?}",
            );
            asserted += 1;
        }

        eprintln!("parity: asserted {asserted} previously-unsupported kinds");
        assert!(
            asserted >= 6,
            "only {asserted} of the previously-unsupported kinds present in the \
             fixture — expected >=6 (stale fixture?)",
        );
    }

    /// Optional live-surface parity: if an api-server is reachable, run the same
    /// writable-kind parity assertion against the real discovery surface. Skips
    /// cleanly (green) when no server is up, so CI without a cluster passes.
    #[tokio::test]
    async fn live_server_writable_parity() {
        let client = match ApiClient::new("https://localhost:6443", true, None) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("parity(live): skipping — could not build client ({e:#})");
                return;
            }
        };
        let mapper = match RestMapper::from_server(&client).await {
            Ok(m) => m,
            Err(e) => {
                eprintln!("parity(live): skipping — no reachable server ({e:#})");
                return;
            }
        };

        let writable: Vec<&ResourceMapping> =
            mapper.all().iter().filter(|m| is_writable(m)).collect();
        let mut unresolved: Vec<String> = Vec::new();
        for m in &writable {
            if mapper.resolve(&m.plural).is_none() {
                unresolved.push(format!("{} ({}/{})", m.kind, m.group, m.plural));
            }
        }
        eprintln!(
            "parity(live): verified {} writable kinds resolve by plural",
            writable.len()
        );
        assert!(
            unresolved.is_empty(),
            "live RestMapper failed to resolve writable kind(s): {unresolved:?}",
        );
    }

    #[test]
    fn compute_discovery_cache_dir_sanitises_host() {
        let d = compute_discovery_cache_dir(
            std::path::Path::new("/c/discovery"),
            "https://10.0.0.1:6443",
        );
        assert_eq!(d, std::path::PathBuf::from("/c/discovery/10.0.0.1_6443"));
    }

    #[test]
    fn disk_cache_honours_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let v = serde_json::json!({"a": 1});
        write_cached(dir.path(), "f.json", &v);
        assert_eq!(
            read_cached(dir.path(), "f.json", std::time::Duration::from_secs(60)),
            Some(v)
        );
        assert_eq!(
            read_cached(dir.path(), "f.json", std::time::Duration::ZERO),
            None
        );
        assert_eq!(
            read_cached(dir.path(), "missing", DISCOVERY_CACHE_TTL),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn write_cached_is_atomic_and_leaves_no_temp_files() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("h");
        write_cached(&sub, "f.json", &serde_json::json!({"a": 1}));
        write_cached(&sub, "f.json", &serde_json::json!({"a": 2}));
        let names: Vec<_> = std::fs::read_dir(&sub)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, vec!["f.json".to_string()]);
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&sub.join("f.json")), 0o660);
        assert_eq!(
            read_cached(&sub, "f.json", DISCOVERY_CACHE_TTL),
            Some(serde_json::json!({"a": 2}))
        );
    }

    #[test]
    fn default_cache_dir_prefers_kubecachedir_then_home() {
        // Not parallel-safe with other env tests: use unique save/restore.
        let saved = std::env::var_os("KUBECACHEDIR");
        std::env::set_var("KUBECACHEDIR", "/x/cache");
        assert_eq!(
            default_cache_dir(),
            Some(std::path::PathBuf::from("/x/cache"))
        );
        std::env::set_var("KUBECACHEDIR", "");
        let d = default_cache_dir().unwrap();
        assert!(d.ends_with(".kube/cache"), "{d:?}");
        match saved {
            Some(v) => std::env::set_var("KUBECACHEDIR", v),
            None => std::env::remove_var("KUBECACHEDIR"),
        }
    }

    #[test]
    fn fresh_mapper_is_fresh_by_default() {
        assert!(RestMapper::new(vec![]).fresh());
    }

    use kubernetes_rs_kubectl::discovery_cache::{
        cache_dirs, http_cache_round_trip, DiskDiscoveryCache, SumDiskCache,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    fn group_doc(plural: &str, kind: &str) -> Value {
        serde_json::json!({"items": [{
            "metadata": {"name": "a"},
            "versions": [{"version": "v1", "resources": [{
                "resource": plural, "scope": "Namespaced",
                "responseKind": {"kind": kind}, "verbs": ["get"]
            }]}]
        }]})
    }

    /// A minimal HTTP/1.1 server: `/api` and `/apis` serve `docs`, with an ETag
    /// and `If-None-Match` support; counts requests and the 304s it answered.
    struct FakeApi {
        url: String,
        requests: Arc<AtomicUsize>,
        not_modified: Arc<AtomicUsize>,
        docs: Arc<Mutex<(Value, Value)>>,
    }

    async fn fake_api(core: Value, apis: Value) -> FakeApi {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicUsize::new(0));
        let not_modified = Arc::new(AtomicUsize::new(0));
        let docs = Arc::new(Mutex::new((core, apis)));
        let (r, n, d) = (requests.clone(), not_modified.clone(), docs.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (r, n, d) = (r.clone(), n.clone(), d.clone());
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let mut len = 0;
                    loop {
                        let k = sock.read(&mut buf[len..]).await.unwrap_or(0);
                        if k == 0 {
                            return;
                        }
                        len += k;
                        if buf[..len].windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let req = String::from_utf8_lossy(&buf[..len]).to_string();
                    r.fetch_add(1, Ordering::SeqCst);
                    let path = req.split_whitespace().nth(1).unwrap_or("").to_string();
                    let inm = req.lines().find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("if-none-match")
                            .then(|| v.trim().to_string())
                    });
                    let body = {
                        let g = d.lock().unwrap();
                        if path == "/api" {
                            g.0.clone()
                        } else {
                            g.1.clone()
                        }
                    }
                    .to_string();
                    let etag = format!(
                        "\"{:x}\"",
                        body.len() * 31 + body.bytes().map(u64::from).sum::<u64>() as usize
                    );
                    let resp = if inm.as_deref() == Some(etag.as_str()) {
                        n.fetch_add(1, Ordering::SeqCst);
                        format!("HTTP/1.1 304 Not Modified\r\nETag: {etag}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    } else {
                        format!("HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
                    };
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        FakeApi {
            url,
            requests,
            not_modified,
            docs,
        }
    }

    fn cache_at(dir: &std::path::Path, ttl: Duration) -> Arc<DiskDiscoveryCache> {
        Arc::new(DiskDiscoveryCache::new(
            dir.join("d"),
            Some(dir.join("http")),
            ttl,
        ))
    }

    /// TestCachedDiscoveryClient_Fresh (cached_discovery_test.go:47).
    #[test]
    fn cache_fresh_lifecycle() {
        let dir = tempfile::tempdir().unwrap();
        let v = serde_json::json!({"a": 1});
        let c = cache_at(dir.path(), DISCOVERY_CACHE_TTL);
        assert!(c.fresh(), "fresh after creation");
        assert!(c.get_cached_file("f.json").is_none());
        c.write_cached_file("f.json", &v);
        assert_eq!(c.get_cached_file("f.json"), Some(v.clone()));
        assert!(c.fresh(), "fresh when only our own files are used");

        let c2 = cache_at(dir.path(), DISCOVERY_CACHE_TTL);
        assert_eq!(c2.get_cached_file("f.json"), Some(v.clone()));
        assert!(!c2.fresh(), "NOT fresh after reading a foreign file");

        c2.invalidate();
        assert!(c2.fresh(), "fresh after invalidation");
        assert_eq!(c2.invalidations(), 1);
        // The foreign file is still on disk (e.g. deletion failed) but must be
        // ignored: only files written by this process count after Invalidate.
        assert!(dir.path().join("d/f.json").exists());
        assert!(c2.get_cached_file("f.json").is_none());
        assert!(c2.fresh());
        c2.write_cached_file("f.json", &serde_json::json!({"a": 2}));
        assert_eq!(
            c2.get_cached_file("f.json"),
            Some(serde_json::json!({"a": 2}))
        );
        assert!(c2.fresh(), "our rewritten file is fresh");
    }

    /// TestNewCachedDiscoveryClient_TTL (cached_discovery_test.go:91).
    #[test]
    fn cache_ttl_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let c = cache_at(dir.path(), Duration::from_nanos(1));
        c.write_cached_file("f.json", &serde_json::json!(1));
        std::thread::sleep(Duration::from_millis(20));
        assert!(c.get_cached_file("f.json").is_none());
    }

    /// TestNewCachedDiscoveryClient_PathPerm + TestCacheRoundTripperPathPerm.
    #[cfg(unix)]
    #[tokio::test]
    async fn cache_dirs_and_files_have_0750_0660() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let api = fake_api(group_doc("foos", "Foo"), group_doc("foos", "Foo")).await;
        let client = ApiClient::new(&api.url, false, None).unwrap();
        let (d, h) = cache_dirs(&dir.path().join("root"), &api.url);
        let c = Arc::new(DiskDiscoveryCache::new(d, Some(h), DISCOVERY_CACHE_TTL));
        RestMapper::from_server_cached(&client, Some(c))
            .await
            .unwrap();
        for e in walkdir::WalkDir::new(dir.path().join("root")).min_depth(1) {
            let e = e.unwrap();
            let mode = e.metadata().unwrap().permissions().mode() & 0o777;
            assert_eq!(
                mode,
                if e.file_type().is_dir() { 0o750 } else { 0o660 },
                "{:?}",
                e.path()
            );
        }
    }

    /// TestSumDiskCache (round_tripper_test.go:180).
    #[test]
    fn sum_disk_cache_checks_integrity() {
        let dir = tempfile::tempdir().unwrap();
        let c = SumDiskCache::new(dir.path().to_path_buf());
        assert!(c.get("k").is_none());
        c.set("k", b"hello");
        assert_eq!(c.get("k").as_deref(), Some(&b"hello"[..]));
        // corrupt every entry: the checksum no longer matches => a miss
        for e in std::fs::read_dir(dir.path()).unwrap() {
            let p = e.unwrap().path();
            let mut b = std::fs::read(&p).unwrap();
            *b.last_mut().unwrap() ^= 0xff;
            std::fs::write(p, b).unwrap();
        }
        assert!(c.get("k").is_none());
        c.set("k", b"x");
        c.delete("k");
        assert!(c.get("k").is_none());
    }

    /// TestCacheRoundTripper (round_tripper_test.go:74): the second request
    /// carries `If-None-Match`, a 304 is answered from the cache.
    #[tokio::test]
    async fn etag_round_trip_serves_304_from_cache() {
        let dir = tempfile::tempdir().unwrap();
        let api = fake_api(group_doc("foos", "Foo"), group_doc("foos", "Foo")).await;
        let client = ApiClient::new(&api.url, false, None).unwrap();
        let cache = SumDiskCache::new(dir.path().to_path_buf());
        let first = http_cache_round_trip(
            &cache,
            &client,
            "/api",
            &[("accept".to_string(), "application/json".to_string())],
        )
        .await
        .unwrap()
        .body;
        assert_eq!(api.not_modified.load(Ordering::SeqCst), 0);
        let second = http_cache_round_trip(
            &cache,
            &client,
            "/api",
            &[("accept".to_string(), "application/json".to_string())],
        )
        .await
        .unwrap()
        .body;
        assert_eq!(first, second);
        assert_eq!(api.requests.load(Ordering::SeqCst), 2);
        assert_eq!(
            api.not_modified.load(Ordering::SeqCst),
            1,
            "conditional GET"
        );
    }

    /// TestDeferredDiscoveryRESTMapper_CacheMiss (restmapper/discovery_test.go:245).
    #[tokio::test]
    async fn deferred_mapper_cache_miss_invalidates_once() {
        let dir = tempfile::tempdir().unwrap();
        let api = fake_api(group_doc("bars", "Bar"), group_doc("foos", "Foo")).await;
        let client = ApiClient::new(&api.url, false, None).unwrap();

        // A previous process cached a discovery document without "foos".
        let writer = cache_at(dir.path(), DISCOVERY_CACHE_TTL);
        writer.write_cached_file("aggregated-api.json", &group_doc("bars", "Bar"));
        writer.write_cached_file("aggregated-apis.json", &group_doc("bazs", "Baz"));

        let cache = cache_at(dir.path(), DISCOVERY_CACHE_TTL);
        let mut m = RestMapper::from_server_cached(&client, Some(cache.clone()))
            .await
            .unwrap();
        assert_eq!(api.requests.load(Ordering::SeqCst), 0, "served from disk");
        assert!(
            !m.fresh(),
            "NOT fresh after instantiation from a stale cache"
        );
        assert_eq!(cache.invalidations(), 0);

        // a miss on the stale mapper: one invalidation, a real re-discovery
        let found = m
            .resolve_or_refresh(&client, "foos")
            .await
            .map(|r| r.kind.clone());
        assert_eq!(found.as_deref(), Some("Foo"));
        assert!(cache.fresh(), "fresh after the cache miss");
        assert_eq!(cache.invalidations(), 1);
        assert!(
            api.requests.load(Ordering::SeqCst) >= 2,
            "/api and /apis refetched"
        );

        // resolves again without another invalidation
        let before = api.requests.load(Ordering::SeqCst);
        assert!(m.resolve_or_refresh(&client, "foos").await.is_some());
        assert_eq!(cache.invalidations(), 1);
        assert_eq!(api.requests.load(Ordering::SeqCst), before);

        // a miss on a fresh mapper does not invalidate or refetch
        assert!(m.resolve_or_refresh(&client, "nope").await.is_none());
        assert_eq!(cache.invalidations(), 1, "fresh => no second invalidation");
        assert_eq!(api.requests.load(Ordering::SeqCst), before);

        // a later stale state (another process's file) allows another invalidation
        let cache2 = cache_at(dir.path(), DISCOVERY_CACHE_TTL);
        let mut m2 = RestMapper::from_server_cached(&client, Some(cache2.clone()))
            .await
            .unwrap();
        assert!(!m2.fresh());
        api.docs.lock().unwrap().1 = group_doc("quxs", "Qux");
        assert!(m2.resolve_or_refresh(&client, "quxs").await.is_some());
        assert_eq!(cache2.invalidations(), 1);
        assert!(api.requests.load(Ordering::SeqCst) > before);
    }

    use kubernetes_rs_kubectl::discovery_cache::OpenApiV3Client;

    /// One route of [`route_server`].
    #[derive(Clone, Default)]
    struct Route {
        /// `Accept` -> body; the `""` entry is the default.
        bodies: HashMap<String, String>,
        headers: Vec<(String, String)>,
        etag: bool,
    }

    type Seen = (String, Option<String>);

    struct RouteServer {
        url: String,
        /// request target -> count
        counts: Arc<Mutex<HashMap<String, usize>>>,
        /// request target -> `If-None-Match` values seen
        validators: Arc<Mutex<Vec<Seen>>>,
    }

    impl RouteServer {
        fn count(&self, target: &str) -> usize {
            *self.counts.lock().unwrap().get(target).unwrap_or(&0)
        }
    }

    async fn route_server(routes: Vec<(&'static str, Route)>) -> RouteServer {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let counts = Arc::new(Mutex::new(HashMap::new()));
        let validators = Arc::new(Mutex::new(Vec::new()));
        let routes: Arc<HashMap<String, Route>> = Arc::new(
            routes
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
        );
        let (c, v) = (counts.clone(), validators.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (routes, c, v) = (routes.clone(), c.clone(), v.clone());
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let mut len = 0;
                    loop {
                        let k = sock.read(&mut buf[len..]).await.unwrap_or(0);
                        if k == 0 {
                            return;
                        }
                        len += k;
                        if buf[..len].windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let req = String::from_utf8_lossy(&buf[..len]).to_string();
                    let target = req.split_whitespace().nth(1).unwrap_or("").to_string();
                    let hdr = |n: &str| {
                        req.lines().find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case(n).then(|| v.trim().to_string())
                        })
                    };
                    *c.lock().unwrap().entry(target.clone()).or_insert(0) += 1;
                    v.lock()
                        .unwrap()
                        .push((target.clone(), hdr("if-none-match")));
                    let resp = match routes.get(&target) {
                        None => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                        Some(r) => {
                            let accept = hdr("accept").unwrap_or_default();
                            let body = r
                                .bodies
                                .get(&accept)
                                .or_else(|| r.bodies.get(""))
                                .cloned()
                                .unwrap_or_default();
                            let etag = format!("\"{:x}\"", body.bytes().map(u64::from).sum::<u64>());
                            let mut head = format!("Date: {}\r\n", chrono::Utc::now().to_rfc2822());
                            for (k, val) in &r.headers {
                                head.push_str(&format!("{k}: {val}\r\n"));
                            }
                            if r.etag {
                                head.push_str(&format!("ETag: {etag}\r\n"));
                            }
                            if r.etag && hdr("if-none-match").as_deref() == Some(etag.as_str()) {
                                format!("HTTP/1.1 304 Not Modified\r\n{head}Connection: close\r\n\r\n")
                            } else {
                                format!(
                                    "HTTP/1.1 200 OK\r\n{head}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                    body.len()
                                )
                            }
                        }
                    };
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        RouteServer {
            url,
            counts,
            validators,
        }
    }

    fn route(body: &str, headers: &[(&str, &str)], etag: bool) -> Route {
        Route {
            bodies: HashMap::from([(String::new(), body.to_string())]),
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            etag,
        }
    }

    fn accept(a: &str) -> Vec<(String, String)> {
        vec![("accept".to_string(), a.to_string())]
    }

    fn http_files(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir).map(|d| d.count()).unwrap_or(0)
    }

    /// httpcache `canStore`: `Cache-Control: no-store` is never written to disk
    /// and never revalidated.
    #[tokio::test]
    async fn http_cache_honours_no_store() {
        let dir = tempfile::tempdir().unwrap();
        let srv = route_server(vec![(
            "/x",
            route("{}", &[("Cache-Control", "no-store")], true),
        )])
        .await;
        let client = ApiClient::new(&srv.url, false, None).unwrap();
        let cache = SumDiskCache::new(dir.path().join("http"));
        for _ in 0..2 {
            let r = http_cache_round_trip(&cache, &client, "/x", &accept("application/json"))
                .await
                .unwrap();
            assert_eq!(r.status, 200);
        }
        assert_eq!(srv.count("/x"), 2);
        assert_eq!(
            http_files(&dir.path().join("http")),
            0,
            "no-store must not be cached"
        );
        assert!(srv
            .validators
            .lock()
            .unwrap()
            .iter()
            .all(|(_, v)| v.is_none()));
    }

    /// httpcache `varyMatches`: a response cached for one `Accept` is not used
    /// (nor revalidated) for another.
    #[tokio::test]
    async fn http_cache_honours_vary_accept() {
        let dir = tempfile::tempdir().unwrap();
        let mut r = route("", &[("Vary", "Accept")], true);
        r.bodies
            .insert("application/json".into(), "{\"j\":1}".into());
        r.bodies.insert("application/pb".into(), "{\"p\":1}".into());
        let srv = route_server(vec![("/x", r)]).await;
        let client = ApiClient::new(&srv.url, false, None).unwrap();
        let cache = SumDiskCache::new(dir.path().join("http"));
        let get = |a: &'static str| {
            let (cache, client) = (&cache, &client);
            async move {
                String::from_utf8(
                    http_cache_round_trip(cache, client, "/x", &accept(a))
                        .await
                        .unwrap()
                        .body,
                )
                .unwrap()
            }
        };
        assert_eq!(get("application/json").await, "{\"j\":1}");
        // Different Accept: the cached JSON must not be served for it.
        assert_eq!(get("application/pb").await, "{\"p\":1}");
        let seen = srv.validators.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        assert!(seen[1].1.is_none(), "no validators across a Vary mismatch");
        // Same Accept again: validated against its own entry, 304 -> cached body.
        assert_eq!(get("application/pb").await, "{\"p\":1}");
        assert!(srv.validators.lock().unwrap()[2].1.is_some());
    }

    /// httpcache `getFreshness`: a response with `max-age` is served from disk
    /// without a request until it expires.
    #[tokio::test]
    async fn http_cache_serves_fresh_entries_without_a_request() {
        let dir = tempfile::tempdir().unwrap();
        let srv = route_server(vec![(
            "/x",
            route("{}", &[("Cache-Control", "public, max-age=3600")], true),
        )])
        .await;
        let client = ApiClient::new(&srv.url, false, None).unwrap();
        let cache = SumDiskCache::new(dir.path().join("http"));
        for _ in 0..3 {
            http_cache_round_trip(&cache, &client, "/x", &accept("application/json"))
                .await
                .unwrap();
        }
        assert_eq!(srv.count("/x"), 1);
    }

    /// TestOpenAPIDiskCache (cached_discovery_test.go:137): `Paths()` and
    /// `Schema()` are memoized, the schema survives `Invalidate()` from disk,
    /// and invalidation drops the memoized client.
    #[tokio::test]
    async fn openapi_v3_is_cached_and_invalidated() {
        let dir = tempfile::tempdir().unwrap();
        let gv = "/openapi/v3/apis/a/v1?hash=H";
        let index = format!("{{\"paths\":{{\"apis/a/v1\":{{\"serverRelativeURL\":\"{gv}\"}}}}}}");
        let srv = route_server(vec![
            ("/openapi/v3", route(&index, &[], true)),
            (
                gv,
                route(
                    "{\"openapi\":\"3.0.0\"}",
                    &[
                        ("Cache-Control", "public, immutable, max-age=31536000"),
                        ("Vary", "Accept"),
                    ],
                    true,
                ),
            ),
        ])
        .await;
        let client = ApiClient::new(&srv.url, false, None).unwrap();
        let cache = cache_at(dir.path(), Duration::from_nanos(1));

        let oa = cache.openapi_v3();
        oa.paths(&client).await.unwrap();
        assert_eq!(srv.count("/openapi/v3"), 1);
        let paths = oa.paths(&client).await.unwrap();
        assert_eq!(srv.count("/openapi/v3"), 1, "Paths() memoized in memory");
        let g = paths.get("apis/a/v1").unwrap();
        for ct in [
            "application/json",
            "application/com.github.proto-openapi.spec.v3@v1.0+protobuf",
        ] {
            g.schema(&client, ct).await.unwrap();
            g.schema(&client, ct).await.unwrap();
        }
        // one request per content type (the server answers both), memoized after
        assert_eq!(srv.count(gv), 2);

        cache.invalidate();
        let oa2 = cache.openapi_v3();
        assert!(
            !Arc::ptr_eq(&oa, &oa2),
            "Invalidate drops the openapi client"
        );
        let paths2 = oa2.paths(&client).await.unwrap();
        assert_eq!(
            srv.count("/openapi/v3"),
            2,
            "index revalidated by the new client"
        );
        paths2
            .get("apis/a/v1")
            .unwrap()
            .schema(
                &client,
                "application/com.github.proto-openapi.spec.v3@v1.0+protobuf",
            )
            .await
            .unwrap();
        // (one cache entry per URL: the last Accept written is the one on disk)
        assert_eq!(srv.count(gv), 2, "schema still served from disk");
        let _ = OpenApiV3Client::new(None);
    }

    /// `toDiscoveryClient` (config_flags.go:299-300) + `WithDiscoveryQPS(50)` /
    /// `WithDiscoveryBurst(300)` (kubectl/pkg/cmd/cmd.go:92).
    #[test]
    fn discovery_client_has_its_own_qps_and_burst() {
        let client = ApiClient::new("http://127.0.0.1:1", false, None)
            .unwrap()
            .with_rate_limit(5.0, 10.0);
        let d = discovery_client(&client);
        assert_eq!(d.qps(), 50.0);
        assert_eq!(d.burst(), 300.0);
        assert!(!d.shares_limiter_with(&client));
        assert_eq!(client.qps(), 5.0, "the command's client is untouched");
        // One discovery client per configuration: a second mapper build has
        // no fresh bucket, another configuration has its own.
        assert!(d.shares_limiter_with(&discovery_client(&client)));
        let other = ApiClient::new("http://127.0.0.1:2", false, None).unwrap();
        assert!(!d.shares_limiter_with(&discovery_client(&other)));
        let copy = client.with_independent_rate_limit(5.0, 10.0);
        assert!(!d.shares_limiter_with(&discovery_client(&copy)));
    }

    /// The real `kubectl explain` path (`explain::explain_with`, called by
    /// `run_explain` from `Commands::Explain`): the resource request goes
    /// through the mapper, the schema through the cached OpenAPI v3 client
    /// (explain.go:180-228, factory_client_access.go:211-218).
    #[tokio::test]
    async fn explain_command_uses_the_cached_openapi_client() {
        use kubernetes_rs_kubectl::commands::explain::explain_with;
        let dir = tempfile::tempdir().unwrap();
        let gv = "/openapi/v3/apis/batch/v1?hash=H";
        let index =
            format!("{{\"paths\":{{\"apis/batch/v1\":{{\"serverRelativeURL\":\"{gv}\"}}}}}}");
        let disco = serde_json::json!({"items": [{
            "metadata": {"name": "batch"},
            "versions": [{"version": "v1", "resources": [{
                "resource": "jobs", "scope": "Namespaced",
                "responseKind": {"kind": "Job"}, "verbs": ["get", "list"]
            }]}]
        }]})
        .to_string();
        let srv = route_server(vec![
            ("/api", route("{\"items\":[]}", &[], false)),
            ("/apis", route(&disco, &[], false)),
            ("/openapi/v3", route(&index, &[], true)),
            (
                gv,
                route(
                    include_str!("../testdata/batch.k8s.io_v1.json"),
                    &[
                        ("Cache-Control", "public, immutable, max-age=31536000"),
                        ("Vary", "Accept"),
                    ],
                    true,
                ),
            ),
        ])
        .await;
        let client = ApiClient::new(&srv.url, false, None).unwrap();
        let cache = cache_at(dir.path(), DISCOVERY_CACHE_TTL);

        let oa = cache.openapi_v3();
        let out = explain_with(&client, &oa, "jobs", None, false)
            .await
            .unwrap()
            .expect("server has OpenAPI v3");
        assert!(out.contains("KIND:       Job"), "{out}");
        // `jobs.spec` splits into the resource and a field path
        let spec = explain_with(&client, &oa, "jobs.spec", None, false)
            .await
            .unwrap()
            .unwrap();
        assert!(
            spec.contains("FIELD: spec") || spec.contains("spec"),
            "{spec}"
        );
        // group-qualified, with a field path
        let q = explain_with(&client, &oa, "jobs.batch.spec", None, false)
            .await
            .unwrap()
            .unwrap();
        assert!(q.contains("FIELD: spec <"), "{q}");
        // `--api-version batch/v1` (SplitAndParseResourceRequest)
        explain_with(&client, &oa, "jobs", Some("batch/v1"), false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            srv.count("/openapi/v3"),
            1,
            "Paths() memoized across commands"
        );
        assert_eq!(srv.count(gv), 1, "Schema() memoized");

        // Invalidate() drops the client; the schema still comes from disk.
        cache.invalidate();
        let oa2 = cache.openapi_v3();
        explain_with(&client, &oa2, "jobs", None, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(srv.count("/openapi/v3"), 2);
        assert_eq!(srv.count(gv), 1);

        // an unknown resource is the mapper's error
        let err = explain_with(&client, &oa2, "nope", None, false)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("the server doesn't have a resource type"),
            "{err}"
        );
    }
}
