//! Unit tests moved from `src/resource_encoding/storage_version_hash.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use base64::Engine;
    pub use kubernetes_rs_common::resource_encoding::storage_codec_versions;
    pub use kubernetes_rs_common::resource_encoding::{
        storage_group_resource, Example, GroupResource, ResourceEncodingConfig,
    };
    pub use sha2::{Digest, Sha256};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_common::compatibility::EffectiveVersion;
    use kubernetes_rs_common::resource_encoding::storage_version_hash::*;
    use kubernetes_rs_common::resource_encoding::{
        DefaultResourceEncodingConfig, Scheme, StorageFactoryConfig,
    };

    #[test]
    fn hash_known_vectors() {
        // Values served by a real kube-apiserver in /api/v1 and /apis/apps/v1.
        assert_eq!(storage_version_hash("", "v1", "Pod"), "xPOwRZ+Yhw8=");
        assert_eq!(
            storage_version_hash("apps", "v1", "Deployment"),
            "8aSe+NMegvE="
        );
    }

    fn config(emulation: &str) -> DefaultResourceEncodingConfig {
        let mut e = EffectiveVersion::from_string("1.35.0", "", "").unwrap();
        e.set_emulation_version(
            kubernetes_rs_common::compatibility::parse_version(emulation)
                .unwrap()
                .major_minor(),
        );
        StorageFactoryConfig::new_effective_version(e).resource_encoding_config()
    }

    // Groups outside kube-apiserver's storage factory are stamped from the
    // storage version their etcd options encode to: CRDs as v1beta1
    // (apiextensions.go:56), APIServices as v1 (aggregator.go:94), snapshot
    // CRDs as v1.
    #[test]
    fn discovery_hash_external_groups_use_their_encode_version() {
        let c = config("1.35");
        for (g, r, k, v) in [
            (
                "apiextensions.k8s.io",
                "customresourcedefinitions",
                "CustomResourceDefinition",
                "v1beta1",
            ),
            ("apiregistration.k8s.io", "apiservices", "APIService", "v1"),
            (
                "snapshot.storage.k8s.io",
                "volumesnapshots",
                "VolumeSnapshot",
                "v1",
            ),
        ] {
            assert_eq!(
                discovery_storage_version_hash(&c, &GroupResource::new(g, r), k, &|_| true),
                Some(storage_version_hash(g, v, k)),
                "{g}/{r}"
            );
        }
    }

    // `AddCohabitatingResources(api events, events.k8s.io events)`
    // (default_storage_factory_builder.go:145): both are stored as core v1
    // `Event`, so `events.k8s.io` hashes as `/v1/Event`, the value a real
    // kube-apiserver serves.
    #[test]
    fn cohabitating_events_hash_as_core_events() {
        let c = config("1.35");
        let want = Some(storage_version_hash("", "v1", "Event"));
        assert_eq!(want.as_deref(), Some("r2yiGXH7wu8="));
        for g in ["", "events.k8s.io"] {
            assert_eq!(
                discovery_storage_version_hash(
                    &c,
                    &GroupResource::new(g, "events"),
                    "Event",
                    &|_| true
                ),
                want,
                "group {g:?}"
            );
        }
    }

    // `getStorageGroupResource` (storage_factory.go:222-231): the first
    // cohabitating resource whose group is enabled; with the first group off,
    // the next one, and with none, the resource's own.
    #[test]
    fn storage_group_resource_follows_enabled_groups() {
        let events = GroupResource::new("events.k8s.io", "events");
        assert_eq!(
            storage_group_resource(&events, &|_| true),
            GroupResource::new("", "events")
        );
        assert_eq!(
            storage_group_resource(&events, &|g| g == "events.k8s.io"),
            events
        );
        assert_eq!(storage_group_resource(&events, &|_| false), events);
        // Not cohabitating: unchanged.
        let pods = GroupResource::new("", "pods");
        assert_eq!(storage_group_resource(&pods, &|_| true), pods);
    }

    #[test]
    fn discovery_hash_uses_storage_version() {
        let c = config("1.35");
        let h = discovery_storage_version_hash(
            &c,
            &GroupResource::new("autoscaling", "horizontalpodautoscalers"),
            "HorizontalPodAutoscaler",
            &|_| true,
        );
        // HPA is stored in autoscaling/v2, not v1.
        assert_eq!(
            h,
            Some(storage_version_hash(
                "autoscaling",
                "v2",
                "HorizontalPodAutoscaler"
            ))
        );
    }

    #[test]
    fn virtual_resources_have_no_hash() {
        let c = config("1.35");
        for (g, r, k) in [
            ("authentication.k8s.io", "tokenreviews", "TokenReview"),
            (
                "authorization.k8s.io",
                "subjectaccessreviews",
                "SubjectAccessReview",
            ),
            (
                "authorization.k8s.io",
                "selfsubjectrulesreviews",
                "SelfSubjectRulesReview",
            ),
            ("", "componentstatuses", "ComponentStatus"),
            ("", "bindings", "Binding"),
        ] {
            assert_eq!(
                discovery_storage_version_hash(&c, &GroupResource::new(g, r), k, &|_| true),
                None,
                "{g}/{r}"
            );
        }
    }

    #[test]
    fn unknown_group_has_no_hash() {
        let c = DefaultResourceEncodingConfig::new_for_effective_version(Scheme::new(), None);
        assert_eq!(
            discovery_storage_version_hash(&c, &GroupResource::new("nope.io", "x"), "X", &|_| true),
            None
        );
    }
}
