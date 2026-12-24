//! Unit tests moved from `src/flow_control_stats_poller.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_apiserver_plumbing::flow_control_object_count::ObjectCountTracker;
    pub use kubernetes_rs_apiserver_plumbing::flow_control_work_estimator::Stats;
    pub use kubernetes_rs_storage::Storage;
    pub use std::sync::Arc;
    pub use std::time::Duration;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_plumbing::flow_control_stats_poller::*;
    use kubernetes_rs_apiserver_plumbing::flow_control_work_estimator::StatsError;
    use kubernetes_rs_storage::memory::MemoryStorage;

    async fn seed(s: &MemoryStorage, key: &str) {
        let v = serde_json::json!({"metadata": {"name": "x"}});
        s.create(key, &v).await.unwrap();
    }

    #[tokio::test]
    async fn poll_sets_count_and_size_under_the_group_resource_name() {
        let s = MemoryStorage::new();
        seed(&s, "/registry/pods/ns/a").await;
        seed(&s, "/registry/pods/ns/b").await;
        seed(&s, "/registry/deployments/ns/d").await;
        let t = ObjectCountTracker::new();
        poll_once(&s, Some(&t)).await;
        let (st, err) = t.get("pods");
        assert_eq!(err, None);
        assert_eq!(st.object_count, 2);
        assert!(st.estimated_average_object_size_bytes > 0);
        // Group-qualified like `schema.GroupResource.String()`.
        let (st, err) = t.get("deployments.apps");
        assert_eq!(err, None);
        assert_eq!(st.object_count, 1);
    }

    #[tokio::test]
    async fn an_empty_resource_is_recorded_as_zero_objects() {
        let s = MemoryStorage::new();
        let t = ObjectCountTracker::new();
        poll_once(&s, Some(&t)).await;
        let (st, err) = t.get("pods");
        assert_eq!(err, None, "polled and empty is not NotFound");
        assert_eq!(st.object_count, 0);
        assert_eq!(
            t.get("nonexistent.example.com").1,
            Some(StatsError::NotFound)
        );
    }

    /// Upstream starts an observer per registered store, CRD stores included
    /// (`customresource_handler.go` builds a `genericregistry.Store` per CRD
    /// version), so a custom resource's list is costed by its object count.
    #[tokio::test]
    async fn a_registered_crd_is_observed_under_plural_dot_group() {
        let s = MemoryStorage::new();
        let crd = serde_json::json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {"name": "widgets.example.com"},
            "spec": {
                "group": "example.com",
                "names": {"plural": "widgets", "singular": "widget", "kind": "Widget"},
                "scope": "Namespaced",
                "versions": [{"name": "v1", "served": true, "storage": true}]
            }
        });
        s.create(
            "/registry/customresourcedefinitions/widgets.example.com",
            &crd,
        )
        .await
        .unwrap();
        let cr = serde_json::json!({"metadata": {"name": "w1", "namespace": "ns"}});
        s.create("/registry/example_com_widgets/ns/w1", &cr)
            .await
            .unwrap();
        let t = ObjectCountTracker::new();
        poll_once(&s, Some(&t)).await;
        let (st, err) = t.get("widgets.example.com");
        assert_eq!(err, None, "CRD resources are polled, not NotFound");
        assert_eq!(st.object_count, 1);
    }

    #[tokio::test]
    async fn run_polls_immediately_then_stops_on_signal() {
        let s = Arc::new(MemoryStorage::new());
        seed(&s, "/registry/pods/ns/a").await;
        let t = Arc::new(ObjectCountTracker::new());
        let (tx, rx) = tokio::sync::watch::channel(false);
        let h = tokio::spawn(run(s, Some(t.clone()), Duration::from_secs(3600), rx));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(t.get("pods").0.object_count, 1);
        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .expect("poller exits on stop")
            .unwrap();
    }

    /// Every installed store has its own observer upstream, not only the
    /// common resources.
    #[tokio::test]
    async fn every_built_in_store_is_observed() {
        let s = MemoryStorage::new();
        seed(&s, "/registry/certificatesigningrequests/c").await;
        let t = ObjectCountTracker::new();
        poll_once(&s, Some(&t)).await;
        for resource in [
            "certificatesigningrequests.certificates.k8s.io",
            "priorityclasses.scheduling.k8s.io",
            "ingressclasses.networking.k8s.io",
            "events.events.k8s.io",
            "podtemplates",
        ] {
            assert_eq!(t.get(resource).1, None, "{resource}");
        }
        assert_eq!(
            t.get("certificatesigningrequests.certificates.k8s.io")
                .0
                .object_count,
            1
        );
        // Virtual resources have no store.
        assert_eq!(t.get("componentstatuses").1, Some(StatsError::NotFound));
    }

    /// `apiserver_resource_objects{group,resource}` from the default registry.
    fn resource_objects(group: &str, resource: &str) -> Option<f64> {
        prometheus::gather()
            .iter()
            .find(|f| f.name() == "apiserver_resource_objects")?
            .get_metric()
            .iter()
            .find(|m| {
                let has = |n: &str, v: &str| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == n && l.value() == v)
                };
                has("group", group) && has("resource", resource)
            })
            .map(|m| m.get_gauge().value())
    }

    /// `startObservingCount` calls `metrics.UpdateStoreStats` on every poll
    /// (store.go:1671), with or without an APF tracker, and `destroy` deletes
    /// the series (`DeleteStoreStats`, :1682).
    #[tokio::test]
    async fn run_records_the_store_metrics_and_deletes_them_with_the_crd() {
        let s = Arc::new(MemoryStorage::new());
        let crd_key = "/registry/customresourcedefinitions/gadgets.metrics.example.com";
        let crd = serde_json::json!({
            "metadata": {"name": "gadgets.metrics.example.com"},
            "spec": {"group": "metrics.example.com", "names": {"plural": "gadgets"}}
        });
        s.create(crd_key, &crd).await.unwrap();
        seed(&s, "/registry/metrics_example_com_gadgets/ns/g").await;
        let (tx, rx) = tokio::sync::watch::channel(false);
        let h = tokio::spawn(run(s.clone(), None, Duration::from_millis(20), rx));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            resource_objects("metrics.example.com", "gadgets"),
            Some(1.0)
        );
        s.delete(crd_key).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(resource_objects("metrics.example.com", "gadgets"), None);
        tx.send(true).unwrap();
        h.await.unwrap();
    }

    /// A failing CRD listing must not freeze the known custom resources: their
    /// stats errors are recorded as -1 (`UpdateStoreStats`, store.go:1671).
    #[tokio::test]
    async fn known_custom_resources_are_polled_while_the_crd_listing_fails() {
        let s = Arc::new(MemoryStorage::new());
        let crd = serde_json::json!({
            "metadata": {"name": "gizmos.outage.example.com"},
            "spec": {"group": "outage.example.com", "names": {"plural": "gizmos"}}
        });
        s.create(
            "/registry/customresourcedefinitions/gizmos.outage.example.com",
            &crd,
        )
        .await
        .unwrap();
        seed(&s, "/registry/outage_example_com_gizmos/ns/g").await;
        let (tx, rx) = tokio::sync::watch::channel(false);
        let h = tokio::spawn(run(s.clone(), None, Duration::from_millis(20), rx));
        let objects = || resource_objects("outage.example.com", "gizmos");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(objects(), Some(1.0));
        s.inject_list_errors(usize::MAX);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(objects(), Some(-1.0));
        s.inject_list_errors(0);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(objects(), Some(1.0));
        tx.send(true).unwrap();
        h.await.unwrap();
    }

    /// `if opts.CountMetricPollPeriod > 0` (store.go:1637).
    #[tokio::test]
    async fn a_zero_poll_period_disables_the_observer() {
        let s = Arc::new(MemoryStorage::new());
        let t = Arc::new(ObjectCountTracker::new());
        let (_tx, rx) = tokio::sync::watch::channel(false);
        tokio::time::timeout(
            Duration::from_secs(2),
            run(s, Some(t.clone()), Duration::ZERO, rx),
        )
        .await
        .expect("returns at once");
        assert_eq!(t.get("pods").1, Some(StatsError::NotFound));
    }
}
