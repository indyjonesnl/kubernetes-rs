//! Unit tests moved from `src/handlers/filtering.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::field_selector::FieldSelector;
    pub use kubernetes_rs_common::label_selector::LabelSelector;
    pub use serde::Serialize;
    pub use std::collections::HashMap;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_api_server::handlers::filtering::*;

    #[derive(Serialize)]
    struct TestResource {
        metadata: Metadata,
        status: Status,
    }

    #[derive(Serialize)]
    struct Metadata {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        labels: Option<HashMap<String, String>>,
    }

    #[derive(Serialize)]
    struct Status {
        phase: String,
    }

    #[test]
    fn test_apply_field_selector_empty() {
        let mut resources = vec![
            TestResource {
                metadata: Metadata {
                    name: "test1".to_string(),
                    labels: None,
                },
                status: Status {
                    phase: "Running".to_string(),
                },
            },
            TestResource {
                metadata: Metadata {
                    name: "test2".to_string(),
                    labels: None,
                },
                status: Status {
                    phase: "Pending".to_string(),
                },
            },
        ];

        let params = HashMap::new();
        apply_field_selector(
            &mut resources,
            &params,
            kubernetes_rs_common::field_label::ResourceType::new("", "v1", "Pod"),
        )
        .unwrap();

        assert_eq!(resources.len(), 2);
    }

    #[test]
    fn test_apply_field_selector_filters() {
        let mut resources = vec![
            TestResource {
                metadata: Metadata {
                    name: "test1".to_string(),
                    labels: None,
                },
                status: Status {
                    phase: "Running".to_string(),
                },
            },
            TestResource {
                metadata: Metadata {
                    name: "test2".to_string(),
                    labels: None,
                },
                status: Status {
                    phase: "Pending".to_string(),
                },
            },
        ];

        let mut params = HashMap::new();
        params.insert(
            "fieldSelector".to_string(),
            "status.phase=Running".to_string(),
        );

        apply_field_selector(
            &mut resources,
            &params,
            kubernetes_rs_common::field_label::ResourceType::new("", "v1", "Pod"),
        )
        .unwrap();

        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].status.phase, "Running");
    }

    #[test]
    fn test_apply_label_selector_filters() {
        let mut labels1 = HashMap::new();
        labels1.insert("app".to_string(), "nginx".to_string());

        let mut labels2 = HashMap::new();
        labels2.insert("app".to_string(), "redis".to_string());

        let mut resources = vec![
            TestResource {
                metadata: Metadata {
                    name: "test1".to_string(),
                    labels: Some(labels1),
                },
                status: Status {
                    phase: "Running".to_string(),
                },
            },
            TestResource {
                metadata: Metadata {
                    name: "test2".to_string(),
                    labels: Some(labels2),
                },
                status: Status {
                    phase: "Running".to_string(),
                },
            },
        ];

        let mut params = HashMap::new();
        params.insert("labelSelector".to_string(), "app=nginx".to_string());

        apply_label_selector(&mut resources, &params).unwrap();

        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].metadata.name, "test1");
    }

    #[test]
    fn test_apply_both_selectors() {
        let mut labels1 = HashMap::new();
        labels1.insert("app".to_string(), "nginx".to_string());

        let mut labels2 = HashMap::new();
        labels2.insert("app".to_string(), "nginx".to_string());

        let mut resources = vec![
            TestResource {
                metadata: Metadata {
                    name: "test1".to_string(),
                    labels: Some(labels1),
                },
                status: Status {
                    phase: "Running".to_string(),
                },
            },
            TestResource {
                metadata: Metadata {
                    name: "test2".to_string(),
                    labels: Some(labels2),
                },
                status: Status {
                    phase: "Pending".to_string(),
                },
            },
        ];

        let mut params = HashMap::new();
        params.insert(
            "fieldSelector".to_string(),
            "status.phase=Running".to_string(),
        );
        params.insert("labelSelector".to_string(), "app=nginx".to_string());

        apply_selectors(
            &mut resources,
            &params,
            kubernetes_rs_common::field_label::ResourceType::new("", "v1", "Pod"),
        )
        .unwrap();

        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].metadata.name, "test1");
        assert_eq!(resources[0].status.phase, "Running");
    }

    /// #2181: a malformed labelSelector is a 400 BadRequest carrying
    /// upstream's labels.Parse message (selector.go `parse`), not a 422.
    #[test]
    fn malformed_label_selector_is_bad_request() {
        for bad in ["!!!", "app in ("] {
            let mut params = HashMap::new();
            params.insert("labelSelector".to_string(), bad.to_string());
            let mut resources: Vec<serde_json::Value> = Vec::new();
            let err = apply_label_selector(&mut resources, &params).unwrap_err();
            assert!(
                matches!(&err, kubernetes_rs_common::Error::BadRequest(m) if m.starts_with("unable to parse requirement: ")),
                "{bad:?}: {err:?}"
            );
            let err = apply_selectors(
                &mut resources,
                &params,
                kubernetes_rs_common::field_label::ResourceType::new("", "v1", "Pod"),
            )
            .unwrap_err();
            assert!(
                matches!(err, kubernetes_rs_common::Error::BadRequest(_)),
                "{bad:?}"
            );
        }
    }

    /// `handlers/get.go:212-224`: an unsupported field label is a 400 with
    /// `Scheme.ConvertFieldLabel`'s message, before anything is listed.
    #[test]
    fn unsupported_field_label_is_bad_request_with_upstream_message() {
        use kubernetes_rs_common::field_label::ResourceType;
        let mut resources: Vec<serde_json::Value> = Vec::new();
        let cases = [
            (
                ResourceType::new("apps", "v1", "ReplicaSet"),
                "status.replicas=1",
                // no conversion registered for apps/v1: the default message, even
                // though the storage set has status.replicas
                "\"status.replicas\" is not a known field selector: only \"metadata.name\", \"metadata.namespace\"",
            ),
            (
                ResourceType::new("apps", "v1", "Deployment"),
                "spec.paused=true",
                "\"spec.paused\" is not a known field selector: only \"metadata.name\", \"metadata.namespace\"",
            ),
            (
                ResourceType::new("", "v1", "Node"),
                "metadata.namespace=x",
                "field label not supported: metadata.namespace",
            ),
            (
                ResourceType::new("batch", "v1", "Job"),
                "status.active=1",
                "field label \"status.active\" not supported for Job",
            ),
        ];
        for (rt, selector, want) in cases {
            let mut params = HashMap::new();
            params.insert("fieldSelector".to_string(), selector.to_string());
            let err = apply_selectors(&mut resources, &params, rt).unwrap_err();
            assert!(
                matches!(&err, kubernetes_rs_common::Error::BadRequest(m) if m == want),
                "{selector}: {err:?}"
            );
        }
    }

    /// `spec.host` resolves to `spec.nodeName` on pods; `status.podIP` is
    /// `status.podIPs[0]` (or `status.podIP` when set); both from the kind's
    /// `ToSelectableFields` set.
    #[test]
    fn pod_selectable_fields_and_alias() {
        use kubernetes_rs_common::field_label::ResourceType;
        let pods = || {
            vec![
                serde_json::json!({"metadata": {"name": "a", "namespace": "d"},
                    "spec": {"nodeName": "n1"},
                    "status": {"podIPs": [{"ip": "10.0.0.1"}]}}),
                serde_json::json!({"metadata": {"name": "b", "namespace": "d"},
                    "spec": {"nodeName": "n2"}}),
            ]
        };
        let rt = ResourceType::new("", "v1", "Pod");
        for (selector, want) in [
            ("spec.host=n1", vec!["a"]),
            ("status.podIP=10.0.0.1", vec!["a"]),
            ("status.podIP=", vec!["b"]),
            ("spec.hostNetwork=false", vec!["a", "b"]),
            ("spec.nodeName!=n1", vec!["b"]),
        ] {
            let mut items = pods();
            let mut params = HashMap::new();
            params.insert("fieldSelector".to_string(), selector.to_string());
            apply_selectors(&mut items, &params, rt).unwrap();
            let names: Vec<&str> = items
                .iter()
                .map(|i| i["metadata"]["name"].as_str().unwrap())
                .collect();
            assert_eq!(names, want, "{selector}");
        }
    }
}
