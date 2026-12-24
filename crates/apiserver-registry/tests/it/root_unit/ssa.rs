//! Unit tests moved from `src/ssa/mod.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use chrono::Utc;
    pub use kubernetes_rs_common::fieldmanager::ResetFields;
    pub use kubernetes_rs_common::resources::{ConfigMap, Secret};
    pub use serde::de::DeserializeOwned;
    pub use serde::Serialize;
    pub use serde_json::{json, Map, Value};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_registry::ssa::*;

    #[test]
    fn decode_yaml_body() {
        let body = b"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: foo\n";
        let v = decode_apply_body("application/apply-patch+yaml", body).unwrap();
        assert_eq!(v["metadata"]["name"], "foo");
    }

    #[test]
    fn decode_json_body() {
        let body = br#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"foo"}}"#;
        let v = decode_apply_body("application/apply-patch+json", body).unwrap();
        assert_eq!(v["metadata"]["name"], "foo");
    }

    /// Conflict paths are `Path.String()`: every level joined with `.`, and a
    /// `/` inside a label or annotation key is part of the key.
    #[test]
    fn conflict_paths_of_labels_and_annotations() {
        let cm = |value: &str| {
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c",
                "labels": {"app.kubernetes.io/name": value},
                "annotations": {"example.com/note": value}}})
        };
        let first =
            match apply_legacy::<ConfigMap>(None, &cm("a"), &ApplyOptions::new("m1")).unwrap() {
                ApplyOutcome::Applied { object } => *object,
                ApplyOutcome::Conflicts(c) => panic!("unexpected conflicts: {c:?}"),
            };
        let out =
            apply_legacy::<ConfigMap>(Some(&first), &cm("b"), &ApplyOptions::new("m2")).unwrap();
        let ApplyOutcome::Conflicts(conflicts) = out else {
            panic!("expected conflicts");
        };
        let paths: Vec<&str> = conflicts.iter().map(|c| c.path.as_str()).collect();
        assert_eq!(
            paths,
            [
                ".metadata.annotations.example.com/note",
                ".metadata.labels.app.kubernetes.io/name",
            ]
        );
    }

    /// Conflicts follow `Set.Iterate`: leaf members, then children, each by
    /// name. Expected order from the oracle cases
    /// `cm_conflict_order_across_groups` and
    /// `secret_conflict_order_leaf_before_children`.
    #[test]
    fn conflicts_are_in_field_path_order() {
        fn paths<T: std::fmt::Debug>(out: ApplyOutcome<T>) -> Vec<String> {
            match out {
                ApplyOutcome::Conflicts(c) => c.into_iter().map(|c| c.path).collect(),
                ApplyOutcome::Applied { object } => panic!("expected conflicts: {object:?}"),
            }
        }
        let cm = |value: &str, binary: &str| {
            json!({"apiVersion": "v1", "kind": "ConfigMap",
                "metadata": {"name": "c", "labels": {"k": value}, "annotations": {"k": value}},
                "data": {"b": value, "a": value}, "binaryData": {"c": binary}})
        };
        let ApplyOutcome::Applied { object } =
            apply_legacy::<ConfigMap>(None, &cm("1", "YQ=="), &ApplyOptions::new("m1")).unwrap()
        else {
            panic!("first apply conflicted");
        };
        let out =
            apply_legacy::<ConfigMap>(Some(&object), &cm("2", "Yg=="), &ApplyOptions::new("m2"));
        assert_eq!(
            paths(out.unwrap()),
            [
                ".binaryData.c",
                ".data.a",
                ".data.b",
                ".metadata.annotations.k",
                ".metadata.labels.k",
            ]
        );

        let secret = |value: &str, type_: &str| {
            json!({"apiVersion": "v1", "kind": "Secret",
                "metadata": {"name": "s", "labels": {"k": value}},
                "type": type_, "stringData": {"a": value}})
        };
        let ApplyOutcome::Applied { object } =
            apply_legacy::<Secret>(None, &secret("1", "a"), &ApplyOptions::new("m1")).unwrap()
        else {
            panic!("first apply conflicted");
        };
        let out =
            apply_legacy::<Secret>(Some(&object), &secret("2", "b"), &ApplyOptions::new("m2"));
        assert_eq!(
            paths(out.unwrap()),
            [".type", ".metadata.labels.k", ".stringData.a"]
        );
    }

    /// `lastAppliedUpdater.Apply` (lastappliedupdater.go) on a ConfigMap: a
    /// `kubectl` server-side apply refreshes an existing annotation, encoded
    /// with Go's HTML escaping (`buildLastApplied`).
    #[test]
    fn kubectl_apply_refreshes_the_last_applied_annotation() {
        const KEY: &str = "kubectl.kubernetes.io/last-applied-configuration";
        let live: ConfigMap = serde_json::from_value(json!({"apiVersion": "v1",
            "kind": "ConfigMap", "metadata": {"name": "c", "annotations": {KEY: "{}"}}}))
        .unwrap();
        let value = format!(
            "<a>&{}{}",
            char::from_u32(0x2028).unwrap(),
            char::from_u32(0x2029).unwrap()
        );
        let desired = json!({"apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "c"}, "data": {"k": value}});
        let out = apply_legacy::<ConfigMap>(Some(&live), &desired, &ApplyOptions::new("kubectl"));
        let ApplyOutcome::Applied { object } = out.unwrap() else {
            panic!("conflicted");
        };
        let annotation = &object.metadata.annotations.as_ref().unwrap()[KEY];
        for escaped in ["u003c", "u003e", "u0026", "u2028", "u2029"] {
            assert!(
                annotation.contains(&format!("{}{escaped}", char::from(92u8))),
                "{annotation}"
            );
        }
        assert!(annotation.ends_with(char::from(10u8)), "{annotation}");
    }

    /// #2736: `apply_legacy` writes real `FieldsV1` entries (the same
    /// `Set`/`Managed` types the Update path decodes), tracks ownership per
    /// field path rather than per top-level key (`merge.Updater.Apply`,
    /// structured-merge-diff `merge/update.go`), and a later Update keeps the
    /// applier's entry.
    mod legacy_apply_managed_fields {
        use super::*;
        use kubernetes_rs_apiserver_registry::fieldmanager::FieldManager;
        use kubernetes_rs_common::resources::Lease;

        fn lease(spec: Value) -> Value {
            json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
                   "metadata": {"name": "l", "namespace": "ns", "uid": "u"}, "spec": spec})
        }

        fn applied(out: ApplyOutcome<Lease>) -> Lease {
            match out {
                ApplyOutcome::Applied { object } => *object,
                ApplyOutcome::Conflicts(c) => panic!("unexpected conflicts: {c:?}"),
            }
        }

        #[test]
        fn entries_are_real_fields_v1_with_per_path_ownership() {
            let a = applied(
                apply_legacy::<Lease>(
                    None,
                    &lease(json!({"holderIdentity": "a"})),
                    &ApplyOptions::new("a"),
                )
                .unwrap(),
            );
            let v = serde_json::to_value(&a).unwrap();
            let entry = &v["metadata"]["managedFields"][0];
            assert_eq!(entry["operation"], "Apply");
            assert_eq!(entry["fieldsType"], "FieldsV1");
            assert_eq!(entry["fieldsV1"]["f:spec"]["f:holderIdentity"], json!({}));

            // A different field of the same top-level struct: no conflict,
            // and the earlier field survives the merge.
            let b = applied(
                apply_legacy::<Lease>(
                    Some(&a),
                    &lease(json!({"leaseDurationSeconds": 5})),
                    &ApplyOptions::new("b"),
                )
                .unwrap(),
            );
            let v = serde_json::to_value(&b).unwrap();
            assert_eq!(v["spec"]["holderIdentity"], "a");
            assert_eq!(v["spec"]["leaseDurationSeconds"], 5);

            // The same field: a conflict naming the path and its owner.
            let out = apply_legacy::<Lease>(
                Some(&b),
                &lease(json!({"holderIdentity": "b"})),
                &ApplyOptions::new("b"),
            )
            .unwrap();
            match out {
                ApplyOutcome::Conflicts(c) => {
                    assert_eq!(c.len(), 1, "{c:?}");
                    assert_eq!(c[0].path, ".spec.holderIdentity");
                    assert_eq!(c[0].manager, "a");
                }
                _ => panic!("expected a conflict"),
            }

            // A later Update decodes the entries instead of dropping them.
            let mut changed = b.clone();
            changed.spec.as_mut().unwrap().lease_duration_seconds = Some(9);
            let fm = FieldManager::new("coordination.k8s.io/v1", None, ResetFields::new());
            let updated = fm.update(Some(&b), changed, "u").unwrap();
            let v = serde_json::to_value(&updated).unwrap();
            let managers: Vec<&str> = v["metadata"]["managedFields"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["manager"].as_str().unwrap())
                .collect();
            assert!(managers.contains(&"a"), "{managers:?}");
        }

        /// #3039 item 1: a `/status` or `/scale` apply records the
        /// subresource in the entry (buildmanagerinfo.go:55-61), so it is a
        /// different manager identity from the main-resource apply.
        #[test]
        fn subresource_apply_entry_carries_the_subresource() {
            let a = applied(
                apply_legacy::<Lease>(
                    None,
                    &lease(json!({"holderIdentity": "a"})),
                    &ApplyOptions::new("a").with_subresource(Some("status")),
                )
                .unwrap(),
            );
            let v = serde_json::to_value(&a).unwrap();
            let entry = &v["metadata"]["managedFields"][0];
            assert_eq!(entry["subresource"], "status", "{entry}");
        }
    }
}
