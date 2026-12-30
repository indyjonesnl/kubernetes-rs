//! Unit tests moved from `src/podcertificate/wiring.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::feature_gates::{self, Feature};
    pub use kubernetes_rs_common::resources::Pod;
    pub use kubernetes_rs_kubelet_core::podcertificate::{
        IssuingManager, Manager, NoOpManager, PodManager, RealClock,
    };
    pub use kubernetes_rs_storage::{EventRecorder, Storage};
    pub use prometheus::core::{Collector, Desc};
    pub use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType};
    pub use std::collections::{HashMap, HashSet};
    pub use std::sync::{Arc, RwLock};
    pub use tracing::info;
}

mod tests {
    //! Tests for the kubelet wiring of the pod certificate manager. Upstream has
    //! no unit test for `HandlePodAdditions`' `TrackPod` call or for
    //! `PodCertificateCollectorFor`; these pin the call order and exposition the
    //! Go code defines (`kubelet.go:2729` track AFTER `AddPod`; `:2948` forget
    //! BEFORE `RemovePod`).

    use super::__parent::*;
    use async_trait::async_trait;
    use kubernetes_rs_common::feature_gates::{with_feature, Feature};
    use kubernetes_rs_common::resources::podcertificaterequest::PodCertificateRequest;
    use kubernetes_rs_common::resources::{Node, PodSpec, ServiceAccount, Volume};
    use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
    use kubernetes_rs_kubelet_core::events::SharedEventRecorder;
    use kubernetes_rs_kubelet_core::podcertificate::tokio_util_cancel::Token;
    use kubernetes_rs_kubelet_core::podcertificate::wiring::*;
    use kubernetes_rs_kubelet_core::podcertificate::{MetricReport, SignerAndState};
    use kubernetes_rs_storage::{build_key, build_prefix, EventRecorder, Storage, StorageBackend};
    use prometheus::core::Collector;
    use std::sync::Mutex;

    fn pod(uid: &str, name: &str) -> Pod {
        Pod {
            type_meta: TypeMeta::default(),
            metadata: ObjectMeta {
                name: name.into(),
                namespace: Some("ns1".into()),
                uid: uid.into(),
                ..Default::default()
            },
            spec: Some(PodSpec {
                service_account_name: Some("workload".into()),
                node_name: Some("node1".into()),
                volumes: Some(vec![serde_json::from_value::<Volume>(serde_json::json!({
                    "name": "certificate",
                    "projected": {"sources": [{"podCertificate": {
                        "signerName": "foo.com/signer",
                        "keyType": "ED25519",
                        "credentialBundlePath": "creds.pem",
                        "maxExpirationSeconds": 86400,
                    }}]},
                }))
                .unwrap()]),
                ..Default::default()
            }),
            status: None,
        }
    }

    /// Records each call together with whether the pod was visible in the cache
    /// at that moment, to pin upstream's ordering.
    struct Recording {
        cache: Arc<PodCache>,
        calls: Mutex<Vec<(String, String, bool)>>,
    }

    impl Recording {
        fn new(cache: Arc<PodCache>) -> Self {
            Self {
                cache,
                calls: Mutex::new(vec![]),
            }
        }
    }

    #[async_trait]
    impl Manager for Recording {
        fn track_pod(&self, pod: &Pod) {
            let seen = self.cache.get_pod_by_uid(&pod.metadata.uid).is_some();
            self.calls
                .lock()
                .unwrap()
                .push(("track".into(), pod.metadata.uid.clone(), seen));
        }
        fn forget_pod(&self, pod: &Pod) {
            let seen = self.cache.get_pod_by_uid(&pod.metadata.uid).is_some();
            self.calls
                .lock()
                .unwrap()
                .push(("forget".into(), pod.metadata.uid.clone(), seen));
        }
        async fn get_pod_certificate_credential_bundle(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
            _: usize,
        ) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
            unreachable!()
        }
        fn metric_report(&self) -> MetricReport {
            let mut r = MetricReport::default();
            r.pod_certificate_states.insert(
                SignerAndState {
                    signer_name: "foo.com/signer".into(),
                    state: "fresh".into(),
                },
                3,
            );
            r
        }
    }

    /// `HandlePodAdditions`: `podManager.AddPod` then `TrackPod`
    /// (`kubelet.go:2724-2729`); `HandlePodRemoves`: `ForgetPod` then
    /// `RemovePod` (`:2948-2949`).
    #[test]
    fn reconcile_tracks_after_add_and_forgets_before_remove() {
        let cache = PodCache::new();
        let rec = Recording::new(cache.clone());
        let (a, b) = (pod("uid-a", "a"), pod("uid-b", "b"));

        cache.reconcile(&[a.clone(), b.clone()], &rec);
        assert_eq!(cache.get_pods().len(), 2);
        // Unchanged set: no repeat TrackPod.
        cache.reconcile(&[a.clone(), b.clone()], &rec);
        cache.reconcile(std::slice::from_ref(&a), &rec);

        let calls = rec.calls.lock().unwrap().clone();
        let mut tracked: Vec<_> = calls.iter().filter(|c| c.0 == "track").cloned().collect();
        tracked.sort();
        assert_eq!(
            tracked,
            vec![
                ("track".to_string(), "uid-a".to_string(), true),
                ("track".to_string(), "uid-b".to_string(), true)
            ]
        );
        assert_eq!(
            calls.iter().filter(|c| c.0 == "forget").collect::<Vec<_>>(),
            vec![&("forget".to_string(), "uid-b".to_string(), true)]
        );
        assert!(cache.get_pod_by_uid("uid-b").is_none());
        assert!(cache.get_pod_by_uid("uid-a").is_some());
    }

    fn versioned(uid: &str, name: &str, rv: &str) -> Pod {
        let mut p = pod(uid, name);
        p.metadata.resource_version = Some(rv.into());
        p
    }

    /// `basicManager.GetPods` / `GetPodByUID` hand out pointers
    /// (`pod_manager.go`): two reads share the stored pod, and a sync pass over
    /// an unchanged pod (same resourceVersion) keeps that pointer instead of
    /// re-allocating the pod.
    #[test]
    fn pods_are_shared_pointers_and_unchanged_pods_are_not_replaced() {
        let cache = PodCache::new();
        let rec = Recording::new(cache.clone());
        cache.reconcile(&[versioned("uid-a", "a", "5")], &rec);
        let first = cache.get_pod_by_uid("uid-a").unwrap();
        assert!(Arc::ptr_eq(&first, &cache.get_pods()[0]));

        cache.reconcile(&[versioned("uid-a", "a", "5")], &rec);
        assert!(Arc::ptr_eq(&first, &cache.get_pod_by_uid("uid-a").unwrap()));

        // A newer version replaces it, without a second TrackPod.
        cache.reconcile(&[versioned("uid-a", "a", "6")], &rec);
        let now = cache.get_pod_by_uid("uid-a").unwrap();
        assert!(!Arc::ptr_eq(&first, &now));
        assert_eq!(now.metadata.resource_version.as_deref(), Some("6"));
        assert_eq!(
            rec.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|c| c.0 == "track")
                .count(),
            1
        );
    }

    /// The pod watch and the sync loop's list both feed the cache: a list taken
    /// just before a watch event must not roll the pod back.
    #[test]
    fn an_older_list_does_not_overwrite_a_newer_watch_event() {
        let cache = PodCache::new();
        let rec = Recording::new(cache.clone());
        cache.handle_pod_update(versioned("uid-a", "a", "10"), &rec);
        cache.reconcile(&[versioned("uid-a", "a", "9")], &rec);
        assert_eq!(
            cache
                .get_pod_by_uid("uid-a")
                .unwrap()
                .metadata
                .resource_version
                .as_deref(),
            Some("10")
        );
    }

    /// `updatePodsInternal` (pod_manager.go:174-196): a mirror pod goes to
    /// `mirrorPodByUID`, so `GetPods` and `GetPodByUID` never answer it.
    #[test]
    fn mirror_pods_are_not_among_the_managers_pods() {
        let cache = PodCache::new();
        let rec = Recording::new(cache.clone());
        let mut mirror = pod("uid-mirror", "a");
        mirror.metadata.annotations = Some(
            [(
                "kubernetes.io/config.mirror".to_string(),
                "hash".to_string(),
            )]
            .into(),
        );
        cache.handle_pod_update(mirror, &rec);
        assert!(cache.get_pods().is_empty());
        assert!(cache.get_pod_by_uid("uid-mirror").is_none());
        assert!(rec.calls.lock().unwrap().is_empty(), "never tracked");
        assert!(cache.take_delta().added.is_empty());
    }

    /// The pod workers (keyed by namespace-qualified full name) read the pod
    /// manager, not the API.
    #[test]
    fn find_node_pod_by_name_matches_namespace_name_and_node() {
        let cache = PodCache::new();
        let rec = Recording::new(cache.clone());
        cache.handle_pod_update(pod("uid-a", "a"), &rec);
        assert!(cache.find_node_pod_by_name("ns1", "a", "node1").is_some());
        assert!(cache.find_node_pod_by_name("ns1", "a", "node2").is_none());
        assert!(cache.find_node_pod_by_name("ns1", "b", "node1").is_none());
        assert!(
            cache.find_node_pod_by_name("ns2", "a", "node1").is_none(),
            "same name, other namespace"
        );
    }

    /// `GetPodByName` reads `podByFullName` (`pod_manager.go:254-264`): the pod
    /// last stored under the name, while the one it replaces is still held.
    #[test]
    fn find_node_pod_by_name_answers_the_replacement_pod() {
        let found = |cache: &PodCache| {
            cache
                .find_node_pod_by_name("ns1", "a", "node1")
                .map(|p| p.metadata.uid.clone())
        };
        // Each cache hashes differently, so a scan of the pods would not pass.
        for _ in 0..32 {
            let cache = PodCache::new();
            let rec = Recording::new(cache.clone());
            cache.handle_pod_update(pod("uid-old", "a"), &rec);
            cache.handle_pod_update(pod("uid-new", "a"), &rec);
            assert_eq!(found(&cache).as_deref(), Some("uid-new"));
            cache.handle_pod_remove("uid-old", &rec);
            assert_eq!(found(&cache).as_deref(), Some("uid-new"));
            cache.reconcile(&[], &rec);
            assert_eq!(found(&cache), None);
        }
    }

    /// `HandlePodRemoves` from the watch: `ForgetPod` BEFORE `RemovePod`.
    #[test]
    fn handle_pod_remove_forgets_before_removing() {
        let cache = PodCache::new();
        let rec = Recording::new(cache.clone());
        cache.handle_pod_update(pod("uid-a", "a"), &rec);
        cache.handle_pod_remove("uid-a", &rec);
        cache.handle_pod_remove("uid-a", &rec); // unknown now: no second forget
        let calls = rec.calls.lock().unwrap().clone();
        assert_eq!(
            calls,
            vec![
                ("track".to_string(), "uid-a".to_string(), true),
                ("forget".to_string(), "uid-a".to_string(), true)
            ]
        );
        assert!(cache.get_pod_by_uid("uid-a").is_none());
    }

    /// `updateMetrics` (`pod_manager.go:157-169`): the ephemeral containers of
    /// the pods held, following each add, update and removal.
    #[test]
    fn the_cache_counts_managed_ephemeral_containers() {
        use kubernetes_rs_kubelet_core::server_metrics::MANAGED_EPHEMERAL_CONTAINERS;
        let with = |uid: &str, version: &str, ephemeral: usize| {
            let mut p = pod(uid, uid);
            p.metadata.resource_version = Some(version.into());
            let containers: Vec<_> = (0..ephemeral)
                .map(|i| serde_json::json!({"name": format!("debug-{i}"), "image": "busybox"}))
                .collect();
            p.spec.as_mut().unwrap().ephemeral_containers =
                serde_json::from_value(serde_json::json!(containers)).unwrap();
            p
        };
        let cache = PodCache::new();
        let rec = Recording::new(cache.clone());
        let base = MANAGED_EPHEMERAL_CONTAINERS.get();
        let managed = || MANAGED_EPHEMERAL_CONTAINERS.get() - base;

        cache.reconcile(&[with("uid-a", "1", 1), with("uid-b", "1", 0)], &rec);
        assert_eq!(managed(), 1);
        cache.handle_pod_update(with("uid-a", "2", 3), &rec);
        cache.handle_pod_update(with("uid-b", "2", 2), &rec);
        assert_eq!(managed(), 5);
        cache.handle_pod_remove("uid-a", &rec);
        assert_eq!(managed(), 2);
        cache.reconcile(&[], &rec);
        assert_eq!(managed(), 0);
    }

    /// `podCertificateCollector.CollectWithStability`:
    /// `kubelet_podcertificate_states{signer_name,state}`.
    #[test]
    fn collector_exposes_states_gauge() {
        let rec = Arc::new(Recording::new(PodCache::new()));
        let c = PodCertificateCollector::new(rec.clone());
        let fams = c.collect();
        assert_eq!(fams.len(), 1);
        assert_eq!(fams[0].name(), "kubelet_podcertificate_states");
        let m = &fams[0].metric[0];
        assert_eq!(m.gauge.value(), 3.0);
        let labels: Vec<_> = m
            .label
            .iter()
            .map(|l| (l.name().to_string(), l.value().to_string()))
            .collect();
        assert_eq!(
            labels,
            vec![
                ("signer_name".to_string(), "foo.com/signer".to_string()),
                ("state".to_string(), "fresh".to_string())
            ]
        );
        // Registers in a real registry (desc is well formed).
        prometheus::Registry::new()
            .register(Box::new(PodCertificateCollector::new(rec)))
            .unwrap();
    }

    /// `kubelet.go:970-972`: gate off -> `NoOpManager`, no `Run`.
    #[tokio::test]
    #[serial_test::serial]
    async fn gate_off_builds_noop_manager() {
        let _g = with_feature(Feature::PodCertificateRequest, false);
        let storage = Arc::new(StorageBackend::new_memory());
        let recorder = SharedEventRecorder::new(EventRecorder::new(storage.clone()));
        let (m, issuing) = new_pod_certificate_manager(storage, PodCache::new(), recorder, "node1");
        assert!(issuing.is_none());
        let err = m
            .get_pod_certificate_credential_bundle("ns1", "a", "uid-a", "certificate", 0)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "unimplemented");
    }

    /// End to end: gate on, a pod arriving through `reconcile` makes the running
    /// manager create a PodCertificateRequest for it, and `ForgetPod` via
    /// `reconcile` drops its metrics.
    #[tokio::test]
    #[serial_test::serial]
    async fn gate_on_tracked_pod_gets_a_pcr_and_forget_clears_it() {
        let _g = with_feature(Feature::PodCertificateRequest, true);
        let storage = Arc::new(StorageBackend::new_memory());
        storage
            .create(
                &build_key("nodes", None, "node1"),
                &Node {
                    type_meta: TypeMeta::default(),
                    metadata: ObjectMeta {
                        name: "node1".into(),
                        uid: "node1-uid".into(),
                        ..Default::default()
                    },
                    spec: None,
                    status: None,
                },
            )
            .await
            .unwrap();
        storage
            .create(
                &build_key("serviceaccounts", Some("ns1"), "workload"),
                &ServiceAccount {
                    type_meta: TypeMeta::default(),
                    metadata: ObjectMeta {
                        name: "workload".into(),
                        namespace: Some("ns1".into()),
                        uid: "sa-uid".into(),
                        ..Default::default()
                    },
                    secrets: None,
                    image_pull_secrets: None,
                    automount_service_account_token: None,
                },
            )
            .await
            .unwrap();

        let cache = PodCache::new();
        let recorder = SharedEventRecorder::new(EventRecorder::new(storage.clone()));
        let (manager, issuing) =
            new_pod_certificate_manager(storage.clone(), cache.clone(), recorder, "node1");
        let issuing = issuing.expect("gate on builds an IssuingManager");
        let token = Token::new();
        let run = tokio::spawn(issuing.run(token.clone()));

        let p = pod("uid-a", "a");
        cache.reconcile(std::slice::from_ref(&p), &*manager);

        let mut found = false;
        for _ in 0..100 {
            let pcrs: Vec<PodCertificateRequest> = storage
                .list(&build_prefix("podcertificaterequests", None))
                .await
                .unwrap();
            if pcrs.iter().any(|r| r.spec.pod_uid == "uid-a") {
                found = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            found,
            "no PodCertificateRequest created for the tracked pod"
        );
        assert!(!manager.metric_report().pod_certificate_states.is_empty());

        cache.reconcile(&[], &*manager);
        assert!(manager.metric_report().pod_certificate_states.is_empty());

        token.cancel();
        run.await.unwrap();
    }
}
