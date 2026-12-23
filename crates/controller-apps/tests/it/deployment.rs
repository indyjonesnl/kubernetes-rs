//! Unit tests moved from `src/controllers/deployment.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use chrono::Utc;
    pub use futures::StreamExt;
    pub use kubernetes_rs_common::{
        resources::{
            Deployment, DeploymentCondition, DeploymentStatus, Pod, ReplicaSet, ReplicaSetSpec,
        },
        types::{ObjectMeta, TypeMeta},
    };
    pub use kubernetes_rs_controller_core::worker_pool::spawn_workers;
    pub use kubernetes_rs_storage::{build_key, build_prefix, extract_key, Storage, WorkQueue};
    pub use std::{sync::Arc, time::Duration};
    pub use tracing::{debug, error, info, warn};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_controller_apps::deployment::*;

    #[test]
    fn test_parse_int_or_percent_percentage() {
        assert_eq!(parse_int_or_percent("25%", 10), 3); // ceil(2.5) = 3
        assert_eq!(parse_int_or_percent("50%", 10), 5);
        assert_eq!(parse_int_or_percent("100%", 10), 10);
        assert_eq!(parse_int_or_percent("25%", 4), 1); // ceil(1.0) = 1
        assert_eq!(parse_int_or_percent("25%", 1), 1); // ceil(0.25) = 1
    }

    #[test]
    fn test_parse_int_or_percent_absolute() {
        assert_eq!(parse_int_or_percent("1", 10), 1);
        assert_eq!(parse_int_or_percent("3", 10), 3);
        assert_eq!(parse_int_or_percent("0", 10), 0);
    }

    #[test]
    fn test_parse_int_or_percent_invalid() {
        // Invalid strings default to 1
        assert_eq!(parse_int_or_percent("abc", 10), 1);
        assert_eq!(parse_int_or_percent("", 10), 1);
    }

    #[test]
    fn test_parse_int_or_percent_invalid_percentage() {
        // Invalid percentage defaults to 25%
        assert_eq!(parse_int_or_percent("abc%", 10), 3); // ceil(25% of 10) = 3
    }

    #[test]
    fn test_compute_rolling_update_counts_defaults() {
        let (surge, unavailable) = compute_rolling_update_counts(10, "25%", "25%");
        assert_eq!(surge, 3); // ceil(2.5) = 3
        assert_eq!(unavailable, 3);
    }

    #[test]
    fn test_compute_rolling_update_counts_absolute() {
        let (surge, unavailable) = compute_rolling_update_counts(10, "2", "1");
        assert_eq!(surge, 2);
        assert_eq!(unavailable, 1);
    }

    #[test]
    fn test_compute_rolling_update_counts_mixed() {
        let (surge, unavailable) = compute_rolling_update_counts(10, "30%", "1");
        assert_eq!(surge, 3); // ceil(3.0) = 3
        assert_eq!(unavailable, 1);
    }

    #[test]
    fn test_compute_rolling_update_counts_small_deployment() {
        // For a deployment with 1 replica, 25% rounds up to 1
        let (surge, unavailable) = compute_rolling_update_counts(1, "25%", "25%");
        assert_eq!(surge, 1);
        assert_eq!(unavailable, 1);
    }

    /// Helper to create a minimal Container for tests
    fn test_container(name: &str, image: &str) -> kubernetes_rs_common::resources::Container {
        kubernetes_rs_common::resources::Container {
            name: name.to_string(),
            image: image.to_string(),
            command: None,
            args: None,
            working_dir: None,
            ports: None,
            env: None,
            env_from: None,
            resources: None,
            volume_mounts: None,
            volume_devices: None,
            image_pull_policy: None,
            liveness_probe: None,
            readiness_probe: None,
            startup_probe: None,
            security_context: None,
            restart_policy: None,
            resize_policy: None,
            lifecycle: None,
            termination_message_path: None,
            termination_message_policy: None,
            stdin: None,
            stdin_once: None,
            tty: None,
            ..Default::default()
        }
    }

    /// Upstream `scale()` short-circuits before proportional scaling whenever
    /// exactly one ReplicaSet is active, and scales it to the deployment's
    /// replica count verbatim:
    ///
    /// ```text
    /// // pkg/controller/deployment/sync.go:308-316
    /// // If there is only one active replica set then we should scale that up to the full count of the
    /// // deployment. If there is no active replica set, then we should scale up the newest replica set.
    /// if activeOrLatest := deploymentutil.FindActiveOrLatest(newRS, oldRSs); activeOrLatest != nil {
    ///     if *(activeOrLatest.Spec.Replicas) == *(deployment.Spec.Replicas) {
    ///         return nil
    ///     }
    ///     _, _, err := dc.scaleReplicaSetAndRecordEvent(ctx, activeOrLatest, *(deployment.Spec.Replicas), deployment)
    ///     return err
    /// }
    /// ```
    ///
    /// Falling through to proportional scaling instead computes
    /// `allowedSize = desired + maxSurge = 3` and hands the whole delta to the
    /// single RS, overshooting the desired count. Exercised by conformance
    /// "[sig-apps] Deployment should run the lifecycle of a Deployment", whose
    /// final step changes the image and `spec.replicas` 1 -> 2 in one PUT.
    #[tokio::test]
    async fn a_scaling_event_with_one_active_replicaset_scales_it_to_desired_not_allowed_size() {
        use kubernetes_rs_common::resources::{PodTemplateSpec, ReplicaSetStatus};
        use kubernetes_rs_common::types::LabelSelector;
        use kubernetes_rs_storage::memory::MemoryStorage;
        use std::collections::HashMap;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let mut labels = HashMap::new();
        labels.insert("app".to_string(), "test".to_string());

        // Deployment now wants 2 replicas of the NEW image.
        let deployment = Deployment {
            type_meta: TypeMeta {
                kind: "Deployment".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta::new("test-deploy").with_namespace("default"),
            spec: kubernetes_rs_common::resources::DeploymentSpec {
                replicas: Some(2),
                selector: Some(LabelSelector {
                    match_labels: Some(labels.clone()),
                    match_expressions: None,
                }),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta::new("").with_labels(labels.clone())),
                    spec: kubernetes_rs_common::resources::PodSpec {
                        containers: vec![test_container("test", "agnhost:2.59")],
                        ..Default::default()
                    },
                },
                strategy: None,
                min_ready_seconds: None,
                revision_history_limit: None,
                paused: None,
                progress_deadline_seconds: None,
            },
            status: None,
        };
        let dep_key = build_key("deployments", Some("default"), "test-deploy");
        storage.create(&dep_key, &deployment).await.unwrap();

        // The only active ReplicaSet still runs the OLD image at 1 replica,
        // and its annotations record the previous desired count of 1.
        let mut rs_labels = labels.clone();
        rs_labels.insert("pod-template-hash".to_string(), "old".to_string());
        let mut annotations = HashMap::new();
        annotations.insert(
            "deployment.kubernetes.io/desired-replicas".to_string(),
            "1".to_string(),
        );
        annotations.insert(
            "deployment.kubernetes.io/max-replicas".to_string(),
            "2".to_string(),
        );

        let mut old_template = deployment.spec.template.clone();
        old_template.spec.containers = vec![test_container("test", "pause:3.10")];

        let rs = ReplicaSet {
            type_meta: TypeMeta {
                kind: "ReplicaSet".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta {
                name: "test-deploy-old".to_string(),
                namespace: Some("default".to_string()),
                labels: Some(rs_labels.clone()),
                annotations: Some(annotations),
                owner_references: Some(vec![kubernetes_rs_common::types::OwnerReference {
                    api_version: "apps/v1".to_string(),
                    kind: "Deployment".to_string(),
                    name: "test-deploy".to_string(),
                    uid: deployment.metadata.uid.clone(),
                    controller: Some(true),
                    block_owner_deletion: Some(true),
                }]),
                ..Default::default()
            },
            spec: ReplicaSetSpec {
                replicas: 1,
                selector: Some(LabelSelector {
                    match_labels: Some(rs_labels.clone()),
                    match_expressions: None,
                }),
                template: old_template,
                min_ready_seconds: None,
            },
            status: Some(ReplicaSetStatus {
                replicas: 1,
                ready_replicas: 1,
                available_replicas: 1,
                fully_labeled_replicas: Some(1),
                observed_generation: None,
                conditions: None,
                terminating_replicas: None,
            }),
        };
        let rs_key = build_key("replicasets", Some("default"), "test-deploy-old");
        storage.create(&rs_key, &rs).await.unwrap();

        controller.reconcile_deployment(&deployment).await.unwrap();

        let scaled: ReplicaSet = storage.get(&rs_key).await.unwrap();
        assert_eq!(
            scaled.spec.replicas, 2,
            "the single active ReplicaSet must be scaled to spec.replicas (2), \
             not to desired + maxSurge (3)"
        );
    }

    #[tokio::test]
    async fn test_deployment_status_aggregates_from_replicaset_status() {
        use kubernetes_rs_common::resources::{PodTemplateSpec, ReplicaSetStatus};
        use kubernetes_rs_common::types::LabelSelector;
        use kubernetes_rs_storage::memory::MemoryStorage;
        use std::collections::HashMap;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let mut labels = HashMap::new();
        labels.insert("app".to_string(), "test".to_string());

        // Create a deployment
        let deployment = Deployment {
            type_meta: TypeMeta {
                kind: "Deployment".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta::new("test-deploy").with_namespace("default"),
            spec: kubernetes_rs_common::resources::DeploymentSpec {
                replicas: Some(3),
                selector: Some(LabelSelector {
                    match_labels: Some(labels.clone()),
                    match_expressions: None,
                }),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta::new("").with_labels(labels.clone())),
                    spec: kubernetes_rs_common::resources::PodSpec {
                        containers: vec![test_container("test", "nginx:latest")],
                        ..Default::default()
                    },
                },
                strategy: None,
                min_ready_seconds: None,
                revision_history_limit: None,
                paused: None,
                progress_deadline_seconds: None,
            },
            status: None,
        };

        let dep_key = build_key("deployments", Some("default"), "test-deploy");
        storage.create(&dep_key, &deployment).await.unwrap();

        // Create an owned ReplicaSet with populated status
        let mut rs_labels = labels.clone();
        rs_labels.insert("pod-template-hash".to_string(), "abc123".to_string());

        let rs = ReplicaSet {
            type_meta: TypeMeta {
                kind: "ReplicaSet".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta {
                name: "test-deploy-abc123".to_string(),
                namespace: Some("default".to_string()),
                labels: Some(rs_labels.clone()),
                owner_references: Some(vec![kubernetes_rs_common::types::OwnerReference {
                    api_version: "apps/v1".to_string(),
                    kind: "Deployment".to_string(),
                    name: "test-deploy".to_string(),
                    uid: deployment.metadata.uid.clone(),
                    controller: Some(true),
                    block_owner_deletion: Some(true),
                }]),
                ..Default::default()
            },
            spec: ReplicaSetSpec {
                replicas: 3,
                selector: Some(LabelSelector {
                    match_labels: Some(rs_labels.clone()),
                    match_expressions: None,
                }),
                template: deployment.spec.template.clone(),
                min_ready_seconds: None,
            },
            status: Some(ReplicaSetStatus {
                replicas: 3,
                ready_replicas: 3,
                available_replicas: 3,
                fully_labeled_replicas: Some(3),
                observed_generation: None,
                conditions: None,
                terminating_replicas: None,
            }),
        };

        let rs_key = build_key("replicasets", Some("default"), "test-deploy-abc123");
        storage.create(&rs_key, &rs).await.unwrap();

        // Run status update
        controller
            .update_deployment_status(&deployment)
            .await
            .unwrap();

        // Read back the deployment and verify status
        let updated: Deployment = storage.get(&dep_key).await.unwrap();
        let status = updated.status.unwrap();
        assert_eq!(status.replicas, Some(3));
        assert_eq!(status.ready_replicas, Some(3));
        assert_eq!(status.available_replicas, Some(3));
        assert_eq!(status.updated_replicas, Some(3));

        // Verify Available condition is True
        let conditions = status.conditions.unwrap();
        let available_cond = conditions
            .iter()
            .find(|c| c.condition_type == "Available")
            .unwrap();
        assert_eq!(available_cond.status, "True");
    }

    /// A Deployment of 4 with maxUnavailable 1, and its new ReplicaSet with
    /// `available` of them available.
    async fn rolled_out(
        available: i32,
        paused: bool,
        conditions: serde_json::Value,
    ) -> (
        Arc<kubernetes_rs_storage::memory::MemoryStorage>,
        DeploymentController<kubernetes_rs_storage::memory::MemoryStorage>,
        String,
    ) {
        let storage = Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);
        let deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "d", "namespace": "default", "uid": "u1",
                         "creationTimestamp": "2020-01-01T00:00:00Z",
                         "annotations": {"deployment.kubernetes.io/revision": "1"}},
            "spec": {"replicas": 4, "paused": paused, "progressDeadlineSeconds": 600,
                     "selector": {"matchLabels": {"app": "d"}},
                     "strategy": {"type": "RollingUpdate",
                                  "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 1}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}},
            "status": {"replicas": 4, "updatedReplicas": 4, "readyReplicas": available,
                       "availableReplicas": available, "unavailableReplicas": 4 - available,
                       "conditions": conditions}
        }))
        .unwrap();
        let dep_key = build_key("deployments", Some("default"), "d");
        storage.create(&dep_key, &deployment).await.unwrap();
        let rs: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": "d-new", "namespace": "default", "uid": "r1",
                         "labels": {"app": "d"},
                         "annotations": {"deployment.kubernetes.io/revision": "1"},
                         "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                             "name": "d", "uid": "u1", "controller": true}]},
            "spec": {"replicas": 4, "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}},
            "status": {"replicas": 4, "readyReplicas": available,
                       "availableReplicas": available}
        }))
        .unwrap();
        storage
            .create(&build_key("replicasets", Some("default"), "d-new"), &rs)
            .await
            .unwrap();
        (storage, controller, dep_key)
    }

    async fn sync_and_get(
        storage: &kubernetes_rs_storage::memory::MemoryStorage,
        controller: &DeploymentController<kubernetes_rs_storage::memory::MemoryStorage>,
        key: &str,
    ) -> Deployment {
        let deployment: Deployment = storage.get(key).await.unwrap();
        controller.reconcile_deployment(&deployment).await.unwrap();
        storage.get(key).await.unwrap()
    }

    fn condition<'a>(d: &'a Deployment, kind: &str) -> &'a DeploymentCondition {
        d.status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .and_then(|c| c.iter().find(|c| c.condition_type == kind))
            .unwrap_or_else(|| panic!("no {kind} condition"))
    }

    fn progressing(status: &str, reason: &str, at: &str) -> serde_json::Value {
        serde_json::json!({"type": "Progressing", "status": status, "reason": reason,
            "message": "m", "lastUpdateTime": at, "lastTransitionTime": at})
    }

    /// `calculateStatus` (sync.go): available if at most maxUnavailable are
    /// missing.
    #[tokio::test]
    async fn available_allows_for_max_unavailable() {
        let (storage, controller, key) = rolled_out(3, false, serde_json::json!([])).await;
        let d = sync_and_get(&storage, &controller, &key).await;
        assert_eq!(condition(&d, "Available").status, "True");
    }

    /// `unavailableReplicas` counts from the ReplicaSets' `spec.replicas`,
    /// `replicas` from their status.
    #[tokio::test]
    async fn unavailable_replicas_count_what_was_asked_for() {
        let (storage, controller, key) = rolled_out(2, false, serde_json::json!([])).await;
        let rs_key = build_key("replicasets", Some("default"), "d-new");
        let mut rs: ReplicaSet = storage.get(&rs_key).await.unwrap();
        rs.status.as_mut().unwrap().replicas = 2;
        storage.update(&rs_key, &rs).await.unwrap();
        let status = sync_and_get(&storage, &controller, &key)
            .await
            .status
            .unwrap();
        assert_eq!(status.replicas, Some(2));
        assert_eq!(status.unavailable_replicas, Some(2));
    }

    /// `SetDeploymentCondition` keeps a condition whose status and reason are
    /// unchanged, so a resync writes nothing.
    #[tokio::test]
    async fn a_resync_does_not_rewrite_conditions() {
        let (storage, controller, key) = rolled_out(4, false, serde_json::json!([])).await;
        let first = sync_and_get(&storage, &controller, &key).await;
        assert_eq!(
            condition(&first, "Progressing").reason.as_deref(),
            Some("NewReplicaSetAvailable")
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let second = sync_and_get(&storage, &controller, &key).await;
        assert_eq!(
            second.metadata.resource_version,
            first.metadata.resource_version
        );
    }

    /// `DeploymentTimedOut` counts from the last progress, not from the
    /// Deployment's creation.
    #[tokio::test]
    async fn the_progress_deadline_counts_from_the_last_progress() {
        let now = Utc::now().to_rfc3339();
        let (storage, controller, key) = rolled_out(
            2,
            false,
            serde_json::json!([progressing("True", "ReplicaSetUpdated", &now)]),
        )
        .await;
        let d = sync_and_get(&storage, &controller, &key).await;
        assert_eq!(
            condition(&d, "Progressing").reason.as_deref(),
            Some("ReplicaSetUpdated")
        );

        let (storage, controller, key) = rolled_out(
            2,
            false,
            serde_json::json!([progressing(
                "True",
                "ReplicaSetUpdated",
                "2020-01-01T00:00:00Z"
            )]),
        )
        .await;
        let d = sync_and_get(&storage, &controller, &key).await;
        let c = condition(&d, "Progressing");
        assert_eq!(c.status, "False");
        assert_eq!(c.reason.as_deref(), Some("ProgressDeadlineExceeded"));
        assert_eq!(
            c.message.as_deref(),
            Some("ReplicaSet \"d-new\" has timed out progressing.")
        );
    }

    /// `checkPausedConditions` (sync.go).
    #[tokio::test]
    async fn pausing_and_resuming_are_recorded_in_progressing() {
        let found = progressing("True", "ReplicaSetUpdated", "2020-01-01T00:00:00Z");
        let (storage, controller, key) = rolled_out(2, true, serde_json::json!([found])).await;
        let d = sync_and_get(&storage, &controller, &key).await;
        let c = condition(&d, "Progressing");
        assert_eq!(c.status, "Unknown");
        assert_eq!(c.reason.as_deref(), Some("DeploymentPaused"));

        let mut resumed = d;
        resumed.spec.paused = Some(false);
        storage.update(&key, &resumed).await.unwrap();
        let d = sync_and_get(&storage, &controller, &key).await;
        let c = condition(&d, "Progressing");
        // Resumed just now, so not timed out.
        assert_eq!(c.status, "Unknown");
        assert_eq!(c.reason.as_deref(), Some("DeploymentResumed"));
    }

    /// `getNewReplicaSet` (sync.go) records the creation, which starts the
    /// progress deadline even if nothing ever progresses.
    #[tokio::test]
    async fn creating_the_new_replica_set_starts_the_progress_deadline() {
        let (storage, controller, key) = rolled_out(4, false, serde_json::json!([])).await;
        storage
            .delete(&build_key("replicasets", Some("default"), "d-new"))
            .await
            .unwrap();
        let d = sync_and_get(&storage, &controller, &key).await;
        let c = condition(&d, "Progressing");
        assert_eq!(c.status, "True");
        assert!(matches!(
            c.reason.as_deref(),
            Some("NewReplicaSetCreated" | "ReplicaSetUpdated")
        ));
    }

    /// `getReplicaFailures` (progress.go) copies the ReplicaSet's condition and
    /// its timestamps.
    #[tokio::test]
    async fn replica_failure_is_copied_from_the_replica_set() {
        let (storage, controller, key) = rolled_out(2, false, serde_json::json!([])).await;
        let rs_key = build_key("replicasets", Some("default"), "d-new");
        let mut rs: ReplicaSet = storage.get(&rs_key).await.unwrap();
        rs.status.as_mut().unwrap().conditions = serde_json::from_value(serde_json::json!([{
            "type": "ReplicaFailure", "status": "True", "reason": "FailedCreate",
            "message": "quota", "lastTransitionTime": "2021-01-01T00:00:00Z"
        }]))
        .unwrap();
        storage.update(&rs_key, &rs).await.unwrap();
        let d = sync_and_get(&storage, &controller, &key).await;
        let c = condition(&d, "ReplicaFailure");
        assert_eq!(c.reason.as_deref(), Some("FailedCreate"));
        assert_eq!(c.last_update_time, c.last_transition_time);
        assert_eq!(
            c.last_transition_time.unwrap().to_rfc3339(),
            "2021-01-01T00:00:00+00:00"
        );
    }

    /// `getNewReplicaSet` (sync.go) syncs the existing new ReplicaSet's
    /// annotations and `minReadySeconds` with the Deployment's.
    #[tokio::test]
    async fn an_existing_new_replica_set_follows_annotations_and_min_ready_seconds() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);
        let deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "d", "namespace": "default", "uid": "u1",
                         "annotations": {"kubernetes.io/change-cause": "new"}},
            "spec": {"replicas": 1, "minReadySeconds": 30,
                     "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}}
        }))
        .unwrap();
        storage
            .create(&build_key("deployments", Some("default"), "d"), &deployment)
            .await
            .unwrap();
        let rs: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": "d-new", "namespace": "default", "uid": "r1",
                         "labels": {"app": "d"},
                         "annotations": {"deployment.kubernetes.io/revision": "1"},
                         "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                             "name": "d", "uid": "u1", "controller": true}]},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}}
        }))
        .unwrap();
        let rs_key = build_key("replicasets", Some("default"), "d-new");
        storage.create(&rs_key, &rs).await.unwrap();

        controller.reconcile_deployment(&deployment).await.unwrap();

        // The sync that writes the ReplicaSet leaves the Deployment's revision.
        let written: Deployment = storage
            .get(&build_key("deployments", Some("default"), "d"))
            .await
            .unwrap();
        assert!(!written
            .metadata
            .annotations
            .unwrap_or_default()
            .contains_key("deployment.kubernetes.io/revision"));
        let rs: ReplicaSet = storage.get(&rs_key).await.unwrap();
        assert_eq!(rs.spec.min_ready_seconds, Some(30));
        assert_eq!(
            rs.metadata.annotations.unwrap()["kubernetes.io/change-cause"],
            "new"
        );
    }

    /// `SetDeploymentRevision` (deployment_util.go) copies the new
    /// ReplicaSet's revision annotation unparsed.
    #[tokio::test]
    async fn the_deployment_takes_an_unreadable_revision_as_it_is() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);
        let deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "d", "namespace": "default", "uid": "u1",
                         "annotations": {}},
            "spec": {"replicas": 1,
                     "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}}
        }))
        .unwrap();
        storage
            .create(&build_key("deployments", Some("default"), "d"), &deployment)
            .await
            .unwrap();
        let rs: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": "d-new", "namespace": "default", "uid": "r1",
                         "labels": {"app": "d"},
                         "annotations": {"deployment.kubernetes.io/revision": "x"},
                         "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                             "name": "d", "uid": "u1", "controller": true}]},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}}
        }))
        .unwrap();
        let rs_key = build_key("replicasets", Some("default"), "d-new");
        storage.create(&rs_key, &rs).await.unwrap();

        controller.reconcile_deployment(&deployment).await.unwrap();

        let written: Deployment = storage
            .get(&build_key("deployments", Some("default"), "d"))
            .await
            .unwrap();
        assert_eq!(
            written.metadata.annotations.unwrap()["deployment.kubernetes.io/revision"],
            "x"
        );
    }

    /// `getNewReplicaSet` (sync.go) sets the Deployment's revision only once
    /// the new ReplicaSet exists.
    #[tokio::test]
    async fn a_failed_create_leaves_the_revision_alone() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);
        let deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "d", "namespace": "default", "uid": "u1"},
            "spec": {"replicas": 1,
                     "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}}
        }))
        .unwrap();
        let dep_key = build_key("deployments", Some("default"), "d");
        storage.create(&dep_key, &deployment).await.unwrap();
        controller.reconcile_deployment(&deployment).await.unwrap();

        // Take the new ReplicaSet's name for one that is not this Deployment's.
        let prefix = build_prefix("replicasets", Some("default"));
        let mut taken: ReplicaSet = storage.list::<ReplicaSet>(&prefix).await.unwrap().remove(0);
        taken.metadata.owner_references = None;
        taken.metadata.labels = None;
        let rs_key = build_key("replicasets", Some("default"), &taken.metadata.name);
        storage.update(&rs_key, &taken).await.unwrap();
        storage.delete(&dep_key).await.unwrap();
        storage.create(&dep_key, &deployment).await.unwrap();

        let deployment: Deployment = storage.get(&dep_key).await.unwrap();
        assert!(controller.reconcile_deployment(&deployment).await.is_err());
        let written: Deployment = storage.get(&dep_key).await.unwrap();
        assert!(!written
            .metadata
            .annotations
            .unwrap_or_default()
            .contains_key("deployment.kubernetes.io/revision"));
    }

    /// `syncDeployment` (deployment_controller.go): a Deployment being deleted
    /// gets `syncStatusOnly`, so its status follows its ReplicaSets during
    /// foreground or orphan deletion and nothing is created or scaled.
    #[tokio::test]
    async fn a_deployment_being_deleted_only_gets_its_status_updated() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);
        let mut deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "d", "namespace": "default", "uid": "u1",
                         "generation": 2, "finalizers": ["foregroundDeletion"]},
            "spec": {"replicas": 3, "selector": {"matchLabels": {"app": "d"}},
                     "strategy": {"type": "RollingUpdate",
                                  "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 1}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "new"}]}}},
            "status": {"conditions": [{"type": "Progressing", "status": "True",
                                       "reason": "ReplicaSetUpdated", "message": "kept"}]}
        }))
        .unwrap();
        deployment.metadata.deletion_timestamp = Some(Utc::now());
        let dep_key = build_key("deployments", Some("default"), "d");
        storage.create(&dep_key, &deployment).await.unwrap();

        // An old ReplicaSet: its template differs, so a live Deployment would
        // create a new one and scale this one down.
        let rs: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": "d-old", "namespace": "default", "uid": "r1",
                         "labels": {"app": "d"},
                         "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                             "name": "d", "uid": "u1", "controller": true}]},
            "spec": {"replicas": 2, "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "old"}]}}},
            "status": {"replicas": 2, "readyReplicas": 2, "availableReplicas": 2}
        }))
        .unwrap();
        storage
            .create(&build_key("replicasets", Some("default"), "d-old"), &rs)
            .await
            .unwrap();

        controller.reconcile_deployment(&deployment).await.unwrap();

        let updated: Deployment = storage.get(&dep_key).await.unwrap();
        let status = updated.status.expect("status is written while deleting");
        assert_eq!(status.replicas, Some(2));
        assert_eq!(status.updated_replicas, Some(0));
        assert_eq!(status.observed_generation, Some(2));
        // `calculateStatus`: conditions are kept, and `Available` allows for
        // maxUnavailable (2 available of 3, one may be missing).
        let conditions = status.conditions.unwrap();
        let condition = |kind: &str| {
            conditions
                .iter()
                .find(|c| c.condition_type == kind)
                .unwrap()
        };
        assert_eq!(condition("Available").status, "True");
        assert_eq!(condition("Progressing").message.as_deref(), Some("kept"));
        let sets: Vec<ReplicaSet> = storage
            .list(&build_prefix("replicasets", Some("default")))
            .await
            .unwrap();
        assert_eq!(sets.len(), 1, "no new ReplicaSet");
        assert_eq!(sets[0].spec.replicas, 2, "no scaling");
    }

    /// `getNewReplicaSet` (sync.go) returns a failed revision write, which
    /// aborts the sync.
    #[tokio::test]
    async fn a_failed_revision_write_fails_the_sync() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);
        let mut deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "d", "namespace": "default", "uid": "u1",
                         "finalizers": ["foregroundDeletion"]},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}}
        }))
        .unwrap();
        deployment.metadata.deletion_timestamp = Some(Utc::now());
        let dep_key = build_key("deployments", Some("default"), "d");
        storage.create(&dep_key, &deployment).await.unwrap();
        let rs: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": "d-new", "namespace": "default", "uid": "r1",
                         "labels": {"app": "d"},
                         "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                             "name": "d", "uid": "u1", "controller": true}]},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "d"}},
                     "template": {"metadata": {"labels": {"app": "d"}},
                                  "spec": {"containers": [{"name": "c", "image": "i"}]}}}
        }))
        .unwrap();
        storage
            .create(&build_key("replicasets", Some("default"), "d-new"), &rs)
            .await
            .unwrap();
        controller.reconcile_deployment(&deployment).await.unwrap();

        // The status is already current; drop the revision, then make the
        // copy this sync holds stale so writing it back conflicts.
        let mut stored: Deployment = storage.get(&dep_key).await.unwrap();
        stored.metadata.annotations = None;
        let stale: Deployment = storage.update(&dep_key, &stored).await.unwrap();
        storage.update(&dep_key, &stale).await.unwrap();

        assert!(controller.reconcile_deployment(&stale).await.is_err());
    }

    #[tokio::test]
    async fn test_deployment_status_fallback_to_pod_count_when_rs_has_no_status() {
        use kubernetes_rs_common::resources::{PodCondition, PodStatus, PodTemplateSpec};
        use kubernetes_rs_common::types::{LabelSelector, Phase};
        use kubernetes_rs_storage::memory::MemoryStorage;
        use std::collections::HashMap;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let mut labels = HashMap::new();
        labels.insert("app".to_string(), "test".to_string());

        let deployment = Deployment {
            type_meta: TypeMeta {
                kind: "Deployment".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta::new("test-deploy").with_namespace("default"),
            spec: kubernetes_rs_common::resources::DeploymentSpec {
                replicas: Some(2),
                selector: Some(LabelSelector {
                    match_labels: Some(labels.clone()),
                    match_expressions: None,
                }),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta::new("").with_labels(labels.clone())),
                    spec: kubernetes_rs_common::resources::PodSpec {
                        containers: vec![test_container("test", "nginx:latest")],
                        ..Default::default()
                    },
                },
                strategy: None,
                min_ready_seconds: None,
                revision_history_limit: None,
                paused: None,
                progress_deadline_seconds: None,
            },
            status: None,
        };

        let dep_key = build_key("deployments", Some("default"), "test-deploy");
        storage.create(&dep_key, &deployment).await.unwrap();

        // Create an RS without status (simulates RS controller not having run yet)
        let mut rs_labels = labels.clone();
        rs_labels.insert("pod-template-hash".to_string(), "abc123".to_string());

        let rs = ReplicaSet {
            type_meta: TypeMeta {
                kind: "ReplicaSet".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta {
                name: "test-deploy-abc123".to_string(),
                namespace: Some("default".to_string()),
                labels: Some(rs_labels.clone()),
                owner_references: Some(vec![kubernetes_rs_common::types::OwnerReference {
                    api_version: "apps/v1".to_string(),
                    kind: "Deployment".to_string(),
                    name: "test-deploy".to_string(),
                    uid: deployment.metadata.uid.clone(),
                    controller: Some(true),
                    block_owner_deletion: Some(true),
                }]),
                ..Default::default()
            },
            spec: ReplicaSetSpec {
                replicas: 2,
                selector: Some(LabelSelector {
                    match_labels: Some(rs_labels.clone()),
                    match_expressions: None,
                }),
                template: deployment.spec.template.clone(),
                min_ready_seconds: None,
            },
            status: None, // No status yet!
        };

        let rs_key = build_key("replicasets", Some("default"), "test-deploy-abc123");
        storage.create(&rs_key, &rs).await.unwrap();

        // Create 2 ready pods owned by the RS
        for i in 0..2 {
            let pod_name = format!("test-deploy-abc123-pod-{}", i);
            let pod = Pod {
                type_meta: TypeMeta {
                    kind: "Pod".to_string(),
                    api_version: "v1".to_string(),
                },
                metadata: ObjectMeta {
                    name: pod_name.clone(),
                    namespace: Some("default".to_string()),
                    labels: Some(rs_labels.clone()),
                    owner_references: Some(vec![kubernetes_rs_common::types::OwnerReference {
                        api_version: "apps/v1".to_string(),
                        kind: "ReplicaSet".to_string(),
                        name: "test-deploy-abc123".to_string(),
                        uid: rs.metadata.uid.clone(),
                        controller: Some(true),
                        block_owner_deletion: Some(true),
                    }]),
                    creation_timestamp: Some(chrono::Utc::now() - chrono::Duration::minutes(5)),
                    ..Default::default()
                },
                spec: None,
                status: Some(PodStatus {
                    phase: Some(Phase::Running),
                    conditions: Some(vec![PodCondition {
                        condition_type: "Ready".to_string(),
                        status: "True".to_string(),
                        last_probe_time: None,
                        last_transition_time: None,
                        reason: None,
                        message: None,
                        observed_generation: None,
                    }]),
                    ..Default::default()
                }),
            };
            let pod_key = build_key("pods", Some("default"), &pod_name);
            storage.create(&pod_key, &pod).await.unwrap();
        }

        controller
            .update_deployment_status(&deployment)
            .await
            .unwrap();

        let updated: Deployment = storage.get(&dep_key).await.unwrap();
        let status = updated.status.unwrap();

        // `calculateStatus` reads ReplicaSet status only; pods are the
        // ReplicaSet controller's to count.
        assert_eq!(status.replicas, Some(0));
        assert_eq!(status.ready_replicas, Some(0));
        assert_eq!(status.available_replicas, Some(0));
    }

    #[tokio::test]
    async fn test_recreate_deployment_waits_for_old_pods() {
        use kubernetes_rs_common::resources::PodTemplateSpec;
        use kubernetes_rs_common::types::LabelSelector;
        use kubernetes_rs_storage::memory::MemoryStorage;
        use std::collections::HashMap;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let mut labels = HashMap::new();
        labels.insert("app".to_string(), "recreate-test".to_string());

        // Create a Recreate deployment with 1 replica
        let deployment = Deployment {
            type_meta: TypeMeta {
                kind: "Deployment".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta::new("recreate-deploy").with_namespace("default"),
            spec: kubernetes_rs_common::resources::DeploymentSpec {
                replicas: Some(1),
                selector: Some(LabelSelector {
                    match_labels: Some(labels.clone()),
                    match_expressions: None,
                }),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta::new("").with_labels(labels.clone())),
                    spec: kubernetes_rs_common::resources::PodSpec {
                        containers: vec![test_container("main", "nginx:1.0")],
                        ..Default::default()
                    },
                },
                strategy: Some(
                    kubernetes_rs_common::resources::deployment::DeploymentStrategy {
                        strategy_type: "Recreate".to_string(),
                        rolling_update: None,
                    },
                ),
                min_ready_seconds: None,
                revision_history_limit: None,
                paused: None,
                progress_deadline_seconds: None,
            },
            status: None,
        };

        let dep_key = build_key("deployments", Some("default"), "recreate-deploy");
        storage.create(&dep_key, &deployment).await.unwrap();

        // First reconcile — creates initial RS and pods
        controller.reconcile_all().await.unwrap();

        // Should have created a ReplicaSet
        let rs_prefix = build_prefix("replicasets", Some("default"));
        let replicasets: Vec<ReplicaSet> = storage.list(&rs_prefix).await.unwrap();
        assert!(
            !replicasets.is_empty(),
            "Should have created at least one ReplicaSet"
        );

        // Now simulate an image update (template change) by updating the deployment
        let mut dep: Deployment = storage.get(&dep_key).await.unwrap();
        dep.spec.template.spec.containers[0].image = "nginx:2.0".to_string();
        dep.metadata.generation = Some(dep.metadata.generation.unwrap_or(1) + 1);
        storage.update(&dep_key, &dep).await.unwrap();

        // Create a pod owned by the old RS that is still "running" (not terminated)
        let old_rs = &replicasets[0];
        let old_pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta {
                name: "old-pod-0".to_string(),
                namespace: Some("default".to_string()),
                labels: Some(labels.clone()),
                owner_references: Some(vec![kubernetes_rs_common::types::OwnerReference {
                    api_version: "apps/v1".to_string(),
                    kind: "ReplicaSet".to_string(),
                    name: old_rs.metadata.name.clone(),
                    uid: old_rs.metadata.uid.clone(),
                    controller: Some(true),
                    block_owner_deletion: Some(true),
                }]),
                ..Default::default()
            },
            spec: Some(kubernetes_rs_common::resources::PodSpec {
                containers: vec![test_container("main", "nginx:1.0")],
                ..Default::default()
            }),
            status: Some(kubernetes_rs_common::resources::PodStatus {
                phase: Some(kubernetes_rs_common::types::Phase::Running),
                ..Default::default()
            }),
        };
        storage
            .create(&build_key("pods", Some("default"), "old-pod-0"), &old_pod)
            .await
            .unwrap();

        // Reconcile — should scale down old RS but NOT create new RS yet
        // because old pod is still running
        controller.reconcile_all().await.unwrap();

        // Count ReplicaSets — should still be 1 (old one), no new RS created
        let replicasets_after: Vec<ReplicaSet> = storage.list(&rs_prefix).await.unwrap();
        let new_rs_count = replicasets_after
            .iter()
            .filter(|rs| {
                rs.spec
                    .template
                    .spec
                    .containers
                    .first()
                    .map(|c| c.image == "nginx:2.0")
                    .unwrap_or(false)
            })
            .count();

        // Old pod is still running, so new RS should NOT be created
        assert_eq!(
            new_rs_count, 0,
            "Recreate should not create new RS while old pods are still running"
        );
    }

    /// Deployment revision annotation should be computed from existing ReplicaSets,
    /// not hardcoded to "1". When a deployment owns pre-existing ReplicaSets,
    /// its revision should be the max revision from those ReplicaSets.
    #[tokio::test]
    async fn test_deployment_revision_from_existing_replicasets() {
        use kubernetes_rs_storage::MemoryStorage;
        use std::collections::HashMap;
        use std::sync::Arc;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 2);
        let ns = "default";

        let mut rs_labels = HashMap::new();
        rs_labels.insert("app".to_string(), "web".to_string());
        let mut rs_annotations = HashMap::new();
        rs_annotations.insert(
            "deployment.kubernetes.io/revision".to_string(),
            "5".to_string(),
        );

        // Create a pre-existing ReplicaSet with revision 5 as raw JSON
        let rs_json = serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "ReplicaSet",
            "metadata": {
                "name": "web-rs-1",
                "namespace": ns,
                "uid": "rs-uid-1",
                "annotations": { "deployment.kubernetes.io/revision": "5" },
                "labels": { "app": "web" },
                "ownerReferences": [{
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "name": "web",
                    "uid": "deploy-uid-1",
                    "controller": true
                }]
            },
            "spec": {
                "replicas": 1,
                "selector": { "matchLabels": { "app": "web" } },
                "template": {
                    "metadata": { "labels": { "app": "web" } },
                    "spec": { "containers": [{ "name": "nginx", "image": "nginx:1.19" }] }
                }
            }
        });
        let rs: ReplicaSet = serde_json::from_value(rs_json).unwrap();
        let rs_key = format!("/registry/replicasets/{}/web-rs-1", ns);
        storage.create(&rs_key, &rs).await.unwrap();

        // Create a Deployment (no revision annotation yet) as raw JSON
        let deploy_json = serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "web",
                "namespace": ns,
                "uid": "deploy-uid-1"
            },
            "spec": {
                "replicas": 1,
                "selector": { "matchLabels": { "app": "web" } },
                "template": {
                    "metadata": { "labels": { "app": "web" } },
                    "spec": { "containers": [{ "name": "nginx", "image": "nginx:1.19" }] }
                }
            }
        });
        let deployment: Deployment = serde_json::from_value(deploy_json).unwrap();
        let deploy_key = format!("/registry/deployments/{}/web", ns);
        storage.create(&deploy_key, &deployment).await.unwrap();

        // Reconcile
        let d: Deployment = storage.get(&deploy_key).await.unwrap();
        controller.reconcile_deployment(&d).await.unwrap();

        // The deployment's revision should be based on the pre-existing ReplicaSet (5),
        // NOT hardcoded to "1"
        let d: Deployment = storage.get(&deploy_key).await.unwrap();
        let revision = d
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get("deployment.kubernetes.io/revision"))
            .expect("deployment should have revision annotation");
        assert!(
            revision.parse::<i64>().unwrap() >= 5,
            "deployment revision ({}) should be >= 5 (max from owned ReplicaSets)",
            revision
        );
    }
    /// Build a Deployment plus one owned, template-matching ReplicaSet in storage.
    ///
    /// This is the state a Deployment sits in for its whole steady life: exactly
    /// one active ReplicaSet and no old ones, so `old_rs_total` is 0 — which is
    /// what made every scale branch unreachable (#1605).
    async fn seed_single_rs_deployment(
        storage: &Arc<kubernetes_rs_storage::memory::MemoryStorage>,
        desired: i32,
        rs_replicas: i32,
        annotated_desired: Option<&str>,
    ) -> (Deployment, String) {
        use kubernetes_rs_common::resources::{PodTemplateSpec, ReplicaSetStatus};
        use kubernetes_rs_common::types::LabelSelector;
        use std::collections::HashMap;

        let mut labels = HashMap::new();
        labels.insert("app".to_string(), "test".to_string());

        let deployment = Deployment {
            type_meta: TypeMeta {
                kind: "Deployment".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta::new("test-deploy").with_namespace("default"),
            spec: kubernetes_rs_common::resources::DeploymentSpec {
                replicas: Some(desired),
                selector: Some(LabelSelector {
                    match_labels: Some(labels.clone()),
                    match_expressions: None,
                }),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta::new("").with_labels(labels.clone())),
                    spec: kubernetes_rs_common::resources::PodSpec {
                        containers: vec![test_container("test", "agnhost:2.59")],
                        ..Default::default()
                    },
                },
                strategy: None,
                min_ready_seconds: None,
                revision_history_limit: None,
                paused: None,
                progress_deadline_seconds: None,
            },
            status: None,
        };
        let dep_key = build_key("deployments", Some("default"), "test-deploy");
        storage.create(&dep_key, &deployment).await.unwrap();

        // Same template as the Deployment with only the pod-template-hash label
        // added, so EqualIgnoreHash treats this as the ACTIVE ReplicaSet. The
        // template metadata is cloned rather than rebuilt: ObjectMeta::new()
        // stamps a fresh uid and creationTimestamp, which the whole-template
        // JSON comparison would see as a mismatch.
        let mut rs_labels = labels.clone();
        rs_labels.insert("pod-template-hash".to_string(), "abc123".to_string());
        let mut rs_template = deployment.spec.template.clone();
        if let Some(meta) = rs_template.metadata.as_mut() {
            meta.labels = Some(rs_labels.clone());
        }

        let annotations = annotated_desired.map(|d| {
            let mut a = HashMap::new();
            a.insert(
                "deployment.kubernetes.io/desired-replicas".to_string(),
                d.to_string(),
            );
            a.insert(
                "deployment.kubernetes.io/max-replicas".to_string(),
                d.to_string(),
            );
            a
        });

        let rs = ReplicaSet {
            type_meta: TypeMeta {
                kind: "ReplicaSet".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta {
                name: "test-deploy-abc123".to_string(),
                namespace: Some("default".to_string()),
                labels: Some(rs_labels.clone()),
                annotations,
                owner_references: Some(vec![kubernetes_rs_common::types::OwnerReference {
                    api_version: "apps/v1".to_string(),
                    kind: "Deployment".to_string(),
                    name: "test-deploy".to_string(),
                    uid: deployment.metadata.uid.clone(),
                    controller: Some(true),
                    block_owner_deletion: Some(true),
                }]),
                ..Default::default()
            },
            spec: ReplicaSetSpec {
                replicas: rs_replicas,
                selector: Some(LabelSelector {
                    match_labels: Some(rs_labels.clone()),
                    match_expressions: None,
                }),
                template: rs_template,
                min_ready_seconds: None,
            },
            status: Some(ReplicaSetStatus {
                replicas: rs_replicas,
                ready_replicas: rs_replicas,
                available_replicas: rs_replicas,
                fully_labeled_replicas: Some(rs_replicas),
                observed_generation: None,
                conditions: None,
                terminating_replicas: None,
            }),
        };
        let rs_key = build_key("replicasets", Some("default"), "test-deploy-abc123");
        storage.create(&rs_key, &rs).await.unwrap();

        (deployment, rs_key)
    }

    /// #1605: a plain scale-up of a Deployment whose only ReplicaSet is the
    /// active one must reach the requested count.
    ///
    /// Before the fix every scale branch was gated on `old_rs_total > 0`
    /// (`is_scaling_event`, the rolling scale-up, the recreate and rollover
    /// paths), so this state entered none of them: the ReplicaSet stayed at 1
    /// and "[sig-apps] Deployment should run the lifecycle of a Deployment"
    /// waited out its 5-minute timeout observing `ReadyReplicas 1`.
    ///
    /// Upstream runs the FindActiveOrLatest short-circuit unconditionally, at
    /// the top of scale():
    ///   pkg/controller/deployment/sync.go — scale()
    ///   pkg/controller/deployment/util/deployment_util.go:357-377 — FindActiveOrLatest
    #[tokio::test]
    async fn a_single_active_replicaset_scales_up_to_spec_replicas() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let (deployment, rs_key) = seed_single_rs_deployment(&storage, 2, 1, Some("1")).await;

        controller.reconcile_deployment(&deployment).await.unwrap();

        let scaled: ReplicaSet = storage.get(&rs_key).await.unwrap();
        assert_eq!(
            scaled.spec.replicas, 2,
            "the sole active ReplicaSet must be scaled to spec.replicas (2); it is at {}",
            scaled.spec.replicas
        );
    }

    /// #1605 in the other direction: a scale-DOWN of a single-ReplicaSet
    /// Deployment must also converge, and must not overshoot to 0.
    #[tokio::test]
    async fn a_single_active_replicaset_scales_down_to_spec_replicas() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let (deployment, rs_key) = seed_single_rs_deployment(&storage, 1, 3, Some("3")).await;

        controller.reconcile_deployment(&deployment).await.unwrap();

        let scaled: ReplicaSet = storage.get(&rs_key).await.unwrap();
        assert_eq!(
            scaled.spec.replicas, 1,
            "the sole active ReplicaSet must be scaled down to spec.replicas (1), not to 0"
        );
    }

    /// #1605: scaling must work when the ReplicaSet carries no
    /// desired-replicas annotation — that annotation is rolling-update
    /// bookkeeping, not a precondition for plain scaling.
    #[tokio::test]
    async fn a_single_active_replicaset_scales_without_a_desired_replicas_annotation() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let (deployment, rs_key) = seed_single_rs_deployment(&storage, 3, 1, None).await;

        controller.reconcile_deployment(&deployment).await.unwrap();

        let scaled: ReplicaSet = storage.get(&rs_key).await.unwrap();
        assert_eq!(
            scaled.spec.replicas, 3,
            "scaling must not depend on the deployment.kubernetes.io/desired-replicas annotation"
        );
    }

    /// Guard for the #1605 fix: a PAUSED Deployment is still never scaled.
    #[tokio::test]
    async fn a_paused_deployment_is_not_scaled_even_with_one_active_replicaset() {
        use kubernetes_rs_storage::memory::MemoryStorage;

        let storage = Arc::new(MemoryStorage::new());
        let controller = DeploymentController::new(storage.clone(), 5);

        let (mut deployment, rs_key) = seed_single_rs_deployment(&storage, 4, 1, Some("1")).await;
        deployment.spec.paused = Some(true);
        let dep_key = build_key("deployments", Some("default"), "test-deploy");
        storage.update(&dep_key, &deployment).await.unwrap();

        controller.reconcile_deployment(&deployment).await.unwrap();

        let untouched: ReplicaSet = storage.get(&rs_key).await.unwrap();
        assert_eq!(
            untouched.spec.replicas, 1,
            "a paused Deployment must not be scaled"
        );
    }
}

/// `ComputeHash` + `getNewReplicaSet` (pkg/controller/controller_utils.go:1395,
/// pkg/controller/deployment/sync.go:197-268).
mod template_hash {
    use super::__parent::*;
    use kubernetes_rs_common::resources::ReplicaSet;
    use kubernetes_rs_controller_apps::deployment::*;
    use kubernetes_rs_storage::memory::MemoryStorage;

    const DEPLOYMENT_KEY: &str = "/registry/deployments/default/web";

    fn deployment() -> Deployment {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "web", "namespace": "default", "uid": "dep-uid"},
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": "web"}},
                "template": {
                    "metadata": {"labels": {"app": "web"}},
                    "spec": {"containers": [{"name": "c", "image": "nginx"}]}
                }
            }
        }))
        .unwrap()
    }

    async fn sync(storage: &Arc<MemoryStorage>) -> kubernetes_rs_common::Result<()> {
        let live: Deployment = storage.get(DEPLOYMENT_KEY).await.unwrap();
        DeploymentController::new(storage.clone(), 10)
            .reconcile_deployment(&live)
            .await
    }

    async fn replica_sets(storage: &MemoryStorage) -> Vec<ReplicaSet> {
        storage
            .list("/registry/replicasets/default/")
            .await
            .unwrap()
    }

    async fn seeded() -> Arc<MemoryStorage> {
        let storage = Arc::new(MemoryStorage::new());
        storage.create(DEPLOYMENT_KEY, &deployment()).await.unwrap();
        storage
    }

    #[tokio::test]
    async fn pod_template_hash_is_safe_encoded() {
        let storage = seeded().await;
        sync(&storage).await.unwrap();
        let rs = replica_sets(&storage).await.remove(0);
        let hash = rs.metadata.labels.unwrap()["pod-template-hash"].clone();
        assert!(
            hash.chars()
                .all(|c| "bcdfghjklmnpqrstvwxz2456789".contains(c)),
            "{hash} is not rand.SafeEncodeString output"
        );
        assert_eq!(rs.metadata.name, format!("web-{hash}"));
    }

    /// Storage in which someone else's ReplicaSet already holds the name the
    /// Deployment would pick, and that name.
    async fn name_taken() -> (Arc<MemoryStorage>, String) {
        let probe = seeded().await;
        sync(&probe).await.unwrap();
        let taken = replica_sets(&probe).await.remove(0).metadata.name;

        // Someone else's ReplicaSet already holds the name.
        let storage = seeded().await;
        let other: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": taken, "namespace": "default", "uid": "other-uid"},
            "spec": {
                "replicas": 0,
                "selector": {"matchLabels": {"app": "other"}},
                "template": {
                    "metadata": {"labels": {"app": "other"}},
                    "spec": {"containers": [{"name": "c", "image": "busybox"}]}
                }
            }
        }))
        .unwrap();
        storage
            .create(&format!("/registry/replicasets/default/{taken}"), &other)
            .await
            .unwrap();
        (storage, taken)
    }

    /// A sync working from an older object conflicts instead of writing, as
    /// upstream's `UpdateStatus` on that object does.
    #[tokio::test]
    async fn a_stale_sync_does_not_write_the_collision_count() {
        let (storage, _) = name_taken().await;
        let stale: Deployment = storage.get(DEPLOYMENT_KEY).await.unwrap();
        let mut newer = stale.clone();
        newer.spec.min_ready_seconds = Some(5);
        storage.update(DEPLOYMENT_KEY, &newer).await.unwrap();

        let result = DeploymentController::new(storage.clone(), 10)
            .reconcile_deployment(&stale)
            .await;

        assert!(result.is_err());
        let live: Deployment = storage.get(DEPLOYMENT_KEY).await.unwrap();
        assert_eq!(live.status.and_then(|s| s.collision_count), None);
    }

    #[tokio::test]
    async fn hash_collision_bumps_collision_count_and_renames() {
        let (storage, taken) = name_taken().await;

        assert!(sync(&storage).await.is_err(), "the sync is retried");
        let live: Deployment = storage.get(DEPLOYMENT_KEY).await.unwrap();
        assert_eq!(live.status.and_then(|s| s.collision_count), Some(1));

        sync(&storage).await.unwrap();
        let sets = replica_sets(&storage).await;
        assert_eq!(sets.len(), 2);
        assert!(sets
            .iter()
            .any(|rs| rs.metadata.name != taken && rs.metadata.owner_references.is_some()));
        let live: Deployment = storage.get(DEPLOYMENT_KEY).await.unwrap();
        assert_eq!(
            live.status.and_then(|s| s.collision_count),
            Some(1),
            "later status writes keep the count"
        );
    }

    /// `FindNewReplicaSet` (deployment_util.go:629-642): of several matching
    /// ReplicaSets the oldest is the new one; the rest are old.
    #[tokio::test]
    async fn the_oldest_matching_replica_set_is_the_new_one() {
        let storage = seeded().await;
        for (name, created, revision) in [
            ("web-a", "2026-01-02T00:00:00Z", "2"),
            ("web-b", "2026-01-01T00:00:00Z", "1"),
        ] {
            let rs: ReplicaSet = serde_json::from_value(serde_json::json!({
                "apiVersion": "apps/v1", "kind": "ReplicaSet",
                "metadata": {
                    "name": name, "namespace": "default", "uid": name,
                    "labels": {"app": "web"},
                    "creationTimestamp": created,
                    "annotations": {"deployment.kubernetes.io/revision": revision},
                    "ownerReferences": [{
                        "apiVersion": "apps/v1", "kind": "Deployment",
                        "name": "web", "uid": "dep-uid", "controller": true
                    }]
                },
                "spec": {
                    "replicas": 0,
                    "selector": {"matchLabels": {"app": "web"}},
                    "template": deployment().spec.template
                }
            }))
            .unwrap();
            storage
                .create(&format!("/registry/replicasets/default/{name}"), &rs)
                .await
                .unwrap();
        }

        sync(&storage).await.unwrap();

        let revision = |sets: &[ReplicaSet], name: &str| {
            let rs = sets.iter().find(|rs| rs.metadata.name == name).unwrap();
            rs.metadata.annotations.as_ref().unwrap()["deployment.kubernetes.io/revision"].clone()
        };
        let sets = replica_sets(&storage).await;
        assert_eq!(revision(&sets, "web-b"), "3", "newer than every old one");
        assert_eq!(revision(&sets, "web-a"), "2", "left alone");
    }

    /// `EqualIgnoreHash` ignores only the hash label: an explicit pull policy
    /// that differs makes another template.
    #[tokio::test]
    async fn a_different_pull_policy_is_a_different_template() {
        let storage = seeded().await;
        let mut template = serde_json::to_value(deployment().spec.template).unwrap();
        template["spec"]["containers"][0]["imagePullPolicy"] = "Never".into();
        let rs: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {
                "name": "web-old", "namespace": "default", "uid": "web-old",
                "ownerReferences": [{
                    "apiVersion": "apps/v1", "kind": "Deployment",
                    "name": "web", "uid": "dep-uid", "controller": true
                }]
            },
            "spec": {
                "replicas": 0,
                "selector": {"matchLabels": {"app": "web"}},
                "template": template
            }
        }))
        .unwrap();
        storage
            .create("/registry/replicasets/default/web-old", &rs)
            .await
            .unwrap();

        sync(&storage).await.unwrap();

        assert_eq!(replica_sets(&storage).await.len(), 2);
    }
}
