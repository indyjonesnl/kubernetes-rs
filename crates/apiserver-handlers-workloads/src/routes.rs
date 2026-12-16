//! Route table for the workloads handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{routing::get, Router};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The workloads group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // Apps v1 API - Deployments
        .route(
            "/apis/apps/v1/namespaces/:namespace/deployments",
            get(crate::deployment::list)
                .post(crate::deployment::create)
                .delete(crate::deployment::deletecollection_deployments),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/deployments/:name",
            get(crate::deployment::get)
                .put(crate::deployment::update)
                .patch(crate::deployment::patch)
                .delete(crate::deployment::delete_deployment),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/deployments/:name/status",
            get(crate::deployment::get_status)
                .put(crate::deployment::update_status)
                .patch(crate::deployment::patch_status),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/deployments/:name/scale",
            get(crate::deployment::get_scale)
                .put(crate::deployment::update_scale)
                .patch(crate::deployment::patch_scale),
        )
        // Deployments (all namespaces)
        .route(
            "/apis/apps/v1/deployments",
            get(crate::deployment::list_all_deployments),
        )
        // Watch deployments in a namespace
        .route(
            "/apis/apps/v1/watch/namespaces/:namespace/deployments",
            get(crate::watches::watch_deployments),
        )
        // Apps v1 API - ReplicaSets
        .route(
            "/apis/apps/v1/namespaces/:namespace/replicasets",
            get(crate::replicaset::list)
                .post(crate::replicaset::create)
                .delete(crate::replicaset::deletecollection_replicasets),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/replicasets/:name",
            get(crate::replicaset::get)
                .put(crate::replicaset::update)
                .patch(crate::replicaset::patch)
                .delete(crate::replicaset::delete_replicaset),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/replicasets/:name/status",
            get(crate::replicaset::get_status)
                .put(crate::replicaset::update_status)
                .patch(crate::replicaset::patch_status),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/replicasets/:name/scale",
            get(crate::replicaset::get_scale)
                .put(crate::replicaset::update_scale)
                .patch(crate::replicaset::patch_scale),
        )
        // ReplicaSets (all namespaces)
        .route(
            "/apis/apps/v1/replicasets",
            get(crate::replicaset::list_all_replicasets),
        )
        // Watch replicasets in a namespace
        .route(
            "/apis/apps/v1/watch/namespaces/:namespace/replicasets",
            get(crate::watches::watch_replicasets),
        )
        // Apps v1 API - StatefulSets
        .route(
            "/apis/apps/v1/namespaces/:namespace/statefulsets",
            get(crate::statefulset::list)
                .post(crate::statefulset::create)
                .delete(crate::statefulset::deletecollection_statefulsets),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/statefulsets/:name",
            get(crate::statefulset::get)
                .put(crate::statefulset::update)
                .patch(crate::statefulset::patch)
                .delete(crate::statefulset::delete_statefulset),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/statefulsets/:name/status",
            get(crate::statefulset::get_status)
                .put(crate::statefulset::update_status)
                .patch(crate::statefulset::patch_status),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/statefulsets/:name/scale",
            get(crate::statefulset::get_scale)
                .put(crate::statefulset::update_scale)
                .patch(crate::statefulset::patch_scale),
        )
        // StatefulSets (all namespaces)
        .route(
            "/apis/apps/v1/statefulsets",
            get(crate::statefulset::list_all_statefulsets),
        )
        // Watch statefulsets in a namespace
        .route(
            "/apis/apps/v1/watch/namespaces/:namespace/statefulsets",
            get(crate::watches::watch_statefulsets),
        )
        // Apps v1 API - DaemonSets
        .route(
            "/apis/apps/v1/namespaces/:namespace/daemonsets",
            get(crate::daemonset::list)
                .post(crate::daemonset::create)
                .delete(crate::daemonset::deletecollection_daemonsets),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/daemonsets/:name",
            get(crate::daemonset::get)
                .put(crate::daemonset::update)
                .patch(crate::daemonset::patch)
                .delete(crate::daemonset::delete_daemonset),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/daemonsets/:name/status",
            get(crate::daemonset::get_status)
                .put(crate::daemonset::update_status)
                .patch(crate::daemonset::patch_status),
        )
        // DaemonSets (all namespaces)
        .route(
            "/apis/apps/v1/daemonsets",
            get(crate::daemonset::list_all_daemonsets),
        )
        // Watch daemonsets in a namespace
        .route(
            "/apis/apps/v1/watch/namespaces/:namespace/daemonsets",
            get(crate::watches::watch_daemonsets),
        )
        // Batch v1 API - Jobs
        .route(
            "/apis/batch/v1/namespaces/:namespace/jobs",
            get(crate::job::list)
                .post(crate::job::create)
                .delete(crate::job::deletecollection_jobs),
        )
        .route(
            "/apis/batch/v1/namespaces/:namespace/jobs/:name",
            get(crate::job::get)
                .put(crate::job::update)
                .patch(crate::job::patch)
                .delete(crate::job::delete_job),
        )
        .route(
            "/apis/batch/v1/namespaces/:namespace/jobs/:name/status",
            get(crate::job::get_status)
                .put(crate::job::update_status)
                .patch(crate::job::patch_status),
        )
        // Jobs (all namespaces)
        .route("/apis/batch/v1/jobs", get(crate::job::list_all_jobs))
        // Watch jobs in a namespace
        .route(
            "/apis/batch/v1/watch/namespaces/:namespace/jobs",
            get(crate::watches::watch_jobs),
        )
        // Batch v1 API - CronJobs
        .route(
            "/apis/batch/v1/namespaces/:namespace/cronjobs",
            get(crate::cronjob::list)
                .post(crate::cronjob::create)
                .delete(crate::cronjob::deletecollection_cronjobs),
        )
        .route(
            "/apis/batch/v1/namespaces/:namespace/cronjobs/:name",
            get(crate::cronjob::get)
                .put(crate::cronjob::update)
                .patch(crate::cronjob::patch)
                .delete(crate::cronjob::delete_cronjob),
        )
        .route(
            "/apis/batch/v1/namespaces/:namespace/cronjobs/:name/status",
            get(crate::cronjob::get_status)
                .put(crate::cronjob::update_status)
                .patch(crate::cronjob::patch_status),
        )
        // CronJobs (all namespaces)
        .route(
            "/apis/batch/v1/cronjobs",
            get(crate::cronjob::list_all_cronjobs),
        )
        // Watch cronjobs in a namespace
        .route(
            "/apis/batch/v1/watch/namespaces/:namespace/cronjobs",
            get(crate::watches::watch_cronjobs),
        )
        // Autoscaling v1 API - HorizontalPodAutoscalers (namespace-scoped)
        .route(
            "/apis/autoscaling/v1/namespaces/:namespace/horizontalpodautoscalers",
            get(crate::horizontalpodautoscaler::list)
                .post(crate::horizontalpodautoscaler::create)
                .delete(crate::horizontalpodautoscaler::deletecollection_horizontalpodautoscalers),
        )
        .route(
            "/apis/autoscaling/v1/namespaces/:namespace/horizontalpodautoscalers/:name",
            get(crate::horizontalpodautoscaler::get)
                .put(crate::horizontalpodautoscaler::update)
                .patch(crate::horizontalpodautoscaler::patch)
                .delete(crate::horizontalpodautoscaler::delete),
        )
        .route(
            "/apis/autoscaling/v1/namespaces/:namespace/horizontalpodautoscalers/:name/status",
            get(crate::horizontalpodautoscaler::get_status)
                .put(crate::horizontalpodautoscaler::update_status)
                .patch(crate::horizontalpodautoscaler::patch_status),
        )
        .route(
            "/apis/autoscaling/v1/horizontalpodautoscalers",
            get(crate::horizontalpodautoscaler::list_all),
        )
        // Autoscaling v2 API - HorizontalPodAutoscalers (namespace-scoped)
        .route(
            "/apis/autoscaling/v2/namespaces/:namespace/horizontalpodautoscalers",
            get(crate::horizontalpodautoscaler::list)
                .post(crate::horizontalpodautoscaler::create)
                .delete(crate::horizontalpodautoscaler::deletecollection_horizontalpodautoscalers),
        )
        .route(
            "/apis/autoscaling/v2/namespaces/:namespace/horizontalpodautoscalers/:name",
            get(crate::horizontalpodautoscaler::get)
                .put(crate::horizontalpodautoscaler::update)
                .patch(crate::horizontalpodautoscaler::patch)
                .delete(crate::horizontalpodautoscaler::delete),
        )
        .route(
            "/apis/autoscaling/v2/namespaces/:namespace/horizontalpodautoscalers/:name/status",
            get(crate::horizontalpodautoscaler::get_status)
                .put(crate::horizontalpodautoscaler::update_status)
                .patch(crate::horizontalpodautoscaler::patch_status),
        )
        // HorizontalPodAutoscalers (all namespaces)
        .route(
            "/apis/autoscaling/v2/horizontalpodautoscalers",
            get(crate::horizontalpodautoscaler::list_all),
        )
        // Policy v1 API - PodDisruptionBudgets (namespace-scoped)
        .route(
            "/apis/policy/v1/namespaces/:namespace/poddisruptionbudgets",
            get(crate::poddisruptionbudget::list)
                .post(crate::poddisruptionbudget::create)
                .delete(crate::poddisruptionbudget::deletecollection_poddisruptionbudgets),
        )
        .route(
            "/apis/policy/v1/namespaces/:namespace/poddisruptionbudgets/:name",
            get(crate::poddisruptionbudget::get)
                .put(crate::poddisruptionbudget::update)
                .patch(crate::poddisruptionbudget::patch)
                .delete(crate::poddisruptionbudget::delete),
        )
        .route(
            "/apis/policy/v1/namespaces/:namespace/poddisruptionbudgets/:name/status",
            get(crate::poddisruptionbudget::get_status)
                .put(crate::poddisruptionbudget::update_status)
                .patch(crate::poddisruptionbudget::patch_status),
        )
        // PodDisruptionBudgets (all namespaces)
        .route(
            "/apis/policy/v1/poddisruptionbudgets",
            get(crate::poddisruptionbudget::list_all),
        )
        // Apps v1 API - ControllerRevisions (namespace-scoped)
        .route(
            "/apis/apps/v1/namespaces/:namespace/controllerrevisions",
            get(crate::controllerrevision::list_controllerrevisions)
                .post(crate::controllerrevision::create_controllerrevision)
                .delete(crate::controllerrevision::deletecollection_controllerrevisions),
        )
        .route(
            "/apis/apps/v1/namespaces/:namespace/controllerrevisions/:name",
            get(crate::controllerrevision::get_controllerrevision)
                .put(crate::controllerrevision::update_controllerrevision)
                .patch(crate::controllerrevision::patch_controllerrevision)
                .delete(crate::controllerrevision::delete_controllerrevision),
        )
        // ControllerRevisions (all namespaces)
        .route(
            "/apis/apps/v1/controllerrevisions",
            get(crate::controllerrevision::list_all_controllerrevisions),
        )
        .route(
            "/apis/policy/v1/watch/namespaces/:namespace/poddisruptionbudgets",
            get(crate::watches::watch_poddisruptionbudgets),
        )
        .route(
            "/apis/policy/v1/watch/poddisruptionbudgets",
            get(crate::watches::watch_poddisruptionbudgets_all),
        )
        .route(
            "/apis/autoscaling/v1/watch/namespaces/:namespace/horizontalpodautoscalers",
            get(crate::horizontalpodautoscaler::watch_namespace),
        )
        .route(
            "/apis/autoscaling/v2/watch/namespaces/:namespace/horizontalpodautoscalers",
            get(crate::horizontalpodautoscaler::watch_namespace),
        )
        .route(
            "/apis/apps/v1/watch/namespaces/:namespace/controllerrevisions",
            get(crate::watches::watch_controllerrevisions),
        )
}
