//! Unit tests moved from `src/commands/explain.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use std::collections::HashMap;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::explain::*;

    #[test]
    fn test_get_resource_docs_has_pod() {
        let docs = get_resource_docs();
        assert!(docs.contains_key("pod"));
        let pod_doc = &docs["pod"];
        assert_eq!(pod_doc.kind, "Pod");
        assert_eq!(pod_doc.version, "v1");
    }

    #[test]
    fn test_get_resource_docs_has_service() {
        let docs = get_resource_docs();
        assert!(docs.contains_key("service"));
        assert_eq!(docs["service"].kind, "Service");
    }

    #[test]
    fn test_get_resource_docs_has_deployment() {
        let docs = get_resource_docs();
        assert!(docs.contains_key("deployment"));
        assert_eq!(docs["deployment"].version, "apps/v1");
    }

    #[test]
    fn test_pod_fields_contain_spec() {
        let docs = get_resource_docs();
        let pod_doc = &docs["pod"];
        assert!(pod_doc.fields.contains_key("spec"));
        assert_eq!(pod_doc.fields["spec"].type_info, "PodSpec");
    }

    #[tokio::test]
    async fn test_execute_unknown_resource_fails() {
        let result = execute("nonexistent", None, false).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[test]
    fn test_get_resource_docs_has_standard_fields() {
        let docs = get_resource_docs();
        for doc in docs.values() {
            assert!(doc.fields.contains_key("apiVersion"));
            assert!(doc.fields.contains_key("kind"));
            assert!(doc.fields.contains_key("metadata"));
        }
    }

    #[tokio::test]
    async fn test_execute_pod_succeeds() {
        let result = execute("pod", None, false).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_execute_pod_field_path() {
        let result = execute("pod.spec", None, false).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_execute_unknown_field_path_fails() {
        let result = execute("pod.nonexistentfield", None, false).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[test]
    fn test_resource_doc_fields_have_descriptions() {
        let docs = get_resource_docs();
        for doc in docs.values() {
            assert!(!doc.description.is_empty());
            for field_doc in doc.fields.values() {
                assert!(!field_doc.description.is_empty());
                assert!(!field_doc.type_info.is_empty());
            }
        }
    }

    use kubernetes_rs_kubectl::discovery::{ResourceMapping, RestMapper};

    fn rm(group: &str, plural: &str, kind: &str, shorts: &[&str]) -> ResourceMapping {
        ResourceMapping {
            group: group.into(),
            version: "v1".into(),
            kind: kind.into(),
            plural: plural.into(),
            singular: kind.to_lowercase(),
            namespaced: true,
            verbs: vec!["get".into()],
            short_names: shorts.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn mapper() -> RestMapper {
        RestMapper::new(vec![
            rm("", "pods", "Pod", &["po"]),
            rm("", "services", "Service", &["svc"]),
            rm("", "nodes", "Node", &["no"]),
            rm("batch", "jobs", "Job", &[]),
            rm("apps", "deployments", "Deployment", &["deploy"]),
            // a plural shared by two groups
            rm("a.io", "foos", "Foo", &[]),
            rm("b.io", "foos", "Foo", &[]),
        ])
    }

    fn mp(input: &str) -> (String, String, Vec<String>) {
        let (g, f) = split_and_parse_resource_request_with_matching_prefix(input, &mapper())
            .unwrap_or_else(|e| panic!("{input}: {e}"));
        (g.group, g.resource, f)
    }

    fn f(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// TestSplitAndParseResourceRequestWithMatchingPrefix (explain_test.go:94-158).
    #[test]
    fn matching_prefix_upstream_cases() {
        assert_eq!(
            mp("pods.field2.field3"),
            ("".into(), "pods".into(), f(&["field2", "field3"]))
        );
        assert_eq!(
            mp("service.field2.field3."),
            ("".into(), "services".into(), f(&["field2", "field3"]))
        );
        assert_eq!(
            mp(r"service.field2['field\.with\.dots']"),
            (
                "".into(),
                "services".into(),
                f(&["field2", "field.with.dots"])
            )
        );
        assert_eq!(
            mp(r"service.field2.field\.with\.dots"),
            (
                "".into(),
                "services".into(),
                f(&["field2", "field.with.dots"])
            )
        );
        // `node.field2.field3.`: no `nodes` prefix, so the fallback path parses it
        assert_eq!(
            mp("node.field2.field3."),
            ("".into(), "nodes".into(), f(&["field2", "field3"]))
        );
    }

    /// Group-qualified requests: the suffix after `<plural>.<group>` carries a
    /// leading dot that jsonpath's `{..spec}` recursive form absorbs.
    #[test]
    fn matching_prefix_group_qualified_names_and_fields() {
        assert_eq!(mp("jobs.batch"), ("batch".into(), "jobs".into(), f(&[])));
        assert_eq!(mp("jobs.batch."), ("batch".into(), "jobs".into(), f(&[])));
        assert_eq!(
            mp("jobs.batch.spec"),
            ("batch".into(), "jobs".into(), f(&["spec"]))
        );
        assert_eq!(
            mp("deployments.apps.spec.template"),
            (
                "apps".into(),
                "deployments".into(),
                f(&["spec", "template"])
            )
        );
        // no group prefix: the first nodes after the resource are the fields
        assert_eq!(
            mp("jobs.spec"),
            ("batch".into(), "jobs".into(), f(&["spec"]))
        );
        // a short name and a singular name resolve like their plural
        assert_eq!(
            mp("deploy.spec"),
            ("apps".into(), "deployments".into(), f(&["spec"]))
        );
        // `deployment.apps` is not prefixed by `deployments.apps`: upstream falls
        // back to "every node after the first is a field".
        assert_eq!(
            mp("deployment.apps.spec"),
            ("apps".into(), "deployments".into(), f(&["apps", "spec"]))
        );
    }

    /// A plural shared by several groups: every mapping is examined, so the
    /// group in the request picks the right one.
    #[test]
    fn matching_prefix_selects_group_among_shared_plurals() {
        assert_eq!(
            mp("foos.b.io.spec"),
            ("b.io".into(), "foos".into(), f(&["spec"]))
        );
        assert_eq!(
            mp("foos.a.io.spec.x"),
            ("a.io".into(), "foos".into(), f(&["spec", "x"]))
        );
        assert_eq!(mp("foos.b.io"), ("b.io".into(), "foos".into(), f(&[])));
        // no group prefix: the highest-priority mapping
        assert_eq!(
            mp("foos.spec"),
            ("a.io".into(), "foos".into(), f(&["spec"]))
        );
    }

    /// TestSplitAndParseResourceRequest (explain_test.go:28): `--api-version`
    /// form, ResourceFor then every later node is a field.
    #[test]
    fn plain_request_splits_resource_and_fields() {
        let m = mapper();
        let (g, fields) = split_and_parse_resource_request("jobs.spec.template", &m).unwrap();
        assert_eq!((g.group.as_str(), g.resource.as_str()), ("batch", "jobs"));
        assert_eq!(fields, f(&["spec", "template"]));
        let (_, fields) = split_and_parse_resource_request(r"pods.a['b\.c']", &m).unwrap();
        assert_eq!(fields, f(&["a", "b.c"]));
        let (g, _) = split_and_parse_resource_request("foos.spec", &m).unwrap();
        assert_eq!(g.group, "a.io");
    }

    #[test]
    fn invalid_requests_are_errors() {
        let m = mapper();
        assert!(
            split_and_parse_resource_request_with_matching_prefix("nope", &m)
                .unwrap_err()
                .to_string()
                .contains("the server doesn't have a resource type")
        );
        assert!(split_and_parse_resource_request("pods..spec", &m)
            .unwrap_err()
            .to_string()
            .contains("all nodes must be field nodes"));
        assert!(split_and_parse_resource_request("pods[0]", &m).is_err());
    }

    fn rmv(group: &str, version: &str, plural: &str, kind: &str) -> ResourceMapping {
        ResourceMapping {
            version: version.into(),
            ..rm(group, plural, kind, &[])
        }
    }

    /// NewDiscoveryRESTMapper (restmapper/discovery.go:43-110): groups stay in
    /// the order discovery returned them, not alphabetical.
    #[test]
    fn priority_follows_discovery_group_order() {
        let m = RestMapper::new(vec![
            rm("", "pods", "Pod", &[]),
            rmv("zed.io", "v1", "foos", "Foo"),
            rmv("alpha.io", "v1", "foos", "Foo"),
        ]);
        // ResourcesFor = the MultiRESTMapper's order
        let groups: Vec<&str> = m
            .resources_for("foos")
            .iter()
            .map(|r| r.group.as_str())
            .collect();
        assert_eq!(groups, ["zed.io", "alpha.io"]);
        // ResourceFor narrows by ResourcePriority: zed.io comes first
        assert_eq!(m.resource_for("foos").unwrap().group, "zed.io");
        // explain's unqualified name takes the first ResourcesFor entry
        let (g, f) =
            split_and_parse_resource_request_with_matching_prefix("foos.spec", &m).unwrap();
        assert_eq!((g.group.as_str(), f), ("zed.io", vec!["spec".to_string()]));
        // a qualified name still selects its group
        let (g, _) =
            split_and_parse_resource_request_with_matching_prefix("foos.alpha.io.spec", &m)
                .unwrap();
        assert_eq!(g.group, "alpha.io");
        assert_eq!(m.resolve("foos").unwrap().group, "zed.io");
    }

    /// `/v1` is always first, whatever order discovery used.
    #[test]
    fn core_v1_has_priority_over_discovery_order() {
        let m = RestMapper::new(vec![
            rmv("zed.io", "v1", "events", "Event"),
            rmv("", "v1", "events", "Event"),
        ]);
        // MultiRESTMapper order is discovery order ...
        assert_eq!(m.resources_for("events")[0].group, "zed.io");
        // ... ResourceFor is priority order.
        assert_eq!(m.resource_for("events").unwrap().group, "");
        assert_eq!(m.resolve("events").unwrap().group, "");
    }

    /// A group's preferred (first listed) version, then its other versions,
    /// then later groups.
    #[test]
    fn priority_orders_versions_within_and_across_groups() {
        let m = RestMapper::new(vec![
            rmv("h.io", "v1", "bars", "Bar"),
            rmv("g.io", "v2", "bars", "Bar"),
            rmv("g.io", "v1", "bars", "Bar"),
        ]);
        assert_eq!(m.resource_for("bars").unwrap().group, "h.io");
        let v: Vec<(&str, &str)> = m
            .resources_for("bars")
            .iter()
            .map(|r| (r.group.as_str(), r.version.as_str()))
            .collect();
        assert_eq!(v, [("h.io", "v1"), ("g.io", "v2"), ("g.io", "v1")]);
        // within one group the preferred (first listed) version wins
        let (g, _) =
            split_and_parse_resource_request_with_matching_prefix("bars.g.io.spec", &m).unwrap();
        assert_eq!((g.group.as_str(), g.version.as_str()), ("g.io", "v2"));
        let only_g = RestMapper::new(vec![
            rmv("g.io", "v2", "bars", "Bar"),
            rmv("g.io", "v1", "bars", "Bar"),
        ]);
        assert_eq!(only_g.resource_for("bars").unwrap().version, "v2");
    }
}
