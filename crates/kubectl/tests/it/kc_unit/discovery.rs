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
}
