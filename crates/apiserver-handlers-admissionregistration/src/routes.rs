//! Route table for the admissionregistration handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{routing::get, Router};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The admissionregistration group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // ValidatingWebhookConfiguration (cluster-scoped)
        .route(
            "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations",
            get(crate::admission_webhook::list_validating_webhooks)
                .post(crate::admission_webhook::create_validating_webhook)
                .delete(crate::admission_webhook::deletecollection_validatingwebhookconfigurations),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/:name",
            get(crate::admission_webhook::get_validating_webhook)
                .put(crate::admission_webhook::update_validating_webhook)
                .patch(crate::admission_webhook::patch_validating_webhook)
                .delete(crate::admission_webhook::delete_validating_webhook),
        )
        // MutatingWebhookConfiguration (cluster-scoped)
        .route(
            "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations",
            get(crate::admission_webhook::list_mutating_webhooks)
                .post(crate::admission_webhook::create_mutating_webhook)
                .delete(crate::admission_webhook::deletecollection_mutatingwebhookconfigurations),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/:name",
            get(crate::admission_webhook::get_mutating_webhook)
                .put(crate::admission_webhook::update_mutating_webhook)
                .patch(crate::admission_webhook::patch_mutating_webhook)
                .delete(crate::admission_webhook::delete_mutating_webhook),
        )
        // Admission v1 API - ValidatingAdmissionPolicies (cluster-scoped)
        .route(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies",
            get(crate::validating_admission_policy::list_validating_admission_policies)
                .post(crate::validating_admission_policy::create_validating_admission_policy)
                .delete(crate::validating_admission_policy::deletecollection_validatingadmissionpolicies),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/:name",
            get(crate::validating_admission_policy::get_validating_admission_policy)
                .put(crate::validating_admission_policy::update_validating_admission_policy)
                .patch(crate::validating_admission_policy::patch_validating_admission_policy)
                .delete(crate::validating_admission_policy::delete_validating_admission_policy),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/:name/status",
            get(crate::validating_admission_policy::get_validating_admission_policy_status)
                .put(crate::validating_admission_policy::update_validating_admission_policy_status)
                .patch(crate::validating_admission_policy::patch_validating_admission_policy_status),
        )
        // Admission v1beta1 API - MutatingAdmissionPolicies (cluster-scoped;
        // 404 unless the MutatingAdmissionPolicy feature gate is on)
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/mutatingadmissionpolicies",
            get(crate::mutating_admission_policy::list_mutating_admission_policies)
                .post(crate::mutating_admission_policy::create_mutating_admission_policy)
                .delete(crate::mutating_admission_policy::deletecollection_mutatingadmissionpolicies),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/mutatingadmissionpolicies/:name",
            get(crate::mutating_admission_policy::get_mutating_admission_policy)
                .put(crate::mutating_admission_policy::update_mutating_admission_policy)
                .patch(crate::mutating_admission_policy::patch_mutating_admission_policy)
                .delete(crate::mutating_admission_policy::delete_mutating_admission_policy),
        )
        // Admission v1beta1 API - MutatingAdmissionPolicyBindings (cluster-scoped)
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/mutatingadmissionpolicybindings",
            get(crate::mutating_admission_policy::list_mutating_admission_policy_bindings)
                .post(crate::mutating_admission_policy::create_mutating_admission_policy_binding)
                .delete(crate::mutating_admission_policy::deletecollection_mutatingadmissionpolicybindings),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/mutatingadmissionpolicybindings/:name",
            get(crate::mutating_admission_policy::get_mutating_admission_policy_binding)
                .put(crate::mutating_admission_policy::update_mutating_admission_policy_binding)
                .patch(crate::mutating_admission_policy::patch_mutating_admission_policy_binding)
                .delete(crate::mutating_admission_policy::delete_mutating_admission_policy_binding),
        )
        // Admission v1beta1 API - ValidatingAdmissionPolicies and bindings
        // (v1beta1Storage, storage_apiserver.go:155-185; same 404 gate)
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/validatingadmissionpolicies",
            get(crate::validating_admission_policy_v1beta1::list_validating_admission_policies)
                .post(crate::validating_admission_policy_v1beta1::create_validating_admission_policy)
                .delete(crate::validating_admission_policy_v1beta1::deletecollection_validatingadmissionpolicies),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/validatingadmissionpolicies/:name",
            get(crate::validating_admission_policy_v1beta1::get_validating_admission_policy)
                .put(crate::validating_admission_policy_v1beta1::update_validating_admission_policy)
                .patch(crate::validating_admission_policy_v1beta1::patch_validating_admission_policy)
                .delete(crate::validating_admission_policy_v1beta1::delete_validating_admission_policy),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/validatingadmissionpolicies/:name/status",
            get(crate::validating_admission_policy_v1beta1::get_validating_admission_policy_status)
                .put(crate::validating_admission_policy_v1beta1::update_validating_admission_policy_status)
                .patch(crate::validating_admission_policy_v1beta1::patch_validating_admission_policy_status),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/validatingadmissionpolicybindings",
            get(crate::validating_admission_policy_v1beta1::list_validating_admission_policy_bindings)
                .post(crate::validating_admission_policy_v1beta1::create_validating_admission_policy_binding)
                .delete(crate::validating_admission_policy_v1beta1::deletecollection_validatingadmissionpolicybindings),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/validatingadmissionpolicybindings/:name",
            get(crate::validating_admission_policy_v1beta1::get_validating_admission_policy_binding)
                .put(crate::validating_admission_policy_v1beta1::update_validating_admission_policy_binding)
                .patch(crate::validating_admission_policy_v1beta1::patch_validating_admission_policy_binding)
                .delete(crate::validating_admission_policy_v1beta1::delete_validating_admission_policy_binding),
        )
        // Admission v1 API - ValidatingAdmissionPolicyBindings (cluster-scoped)
        .route(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings",
            get(crate::validating_admission_policy::list_validating_admission_policy_bindings)
                .post(crate::validating_admission_policy::create_validating_admission_policy_binding)
                .delete(crate::validating_admission_policy::deletecollection_validatingadmissionpolicybindings),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/:name",
            get(crate::validating_admission_policy::get_validating_admission_policy_binding)
                .put(crate::validating_admission_policy::update_validating_admission_policy_binding)
                .patch(crate::validating_admission_policy::patch_validating_admission_policy_binding)
                .delete(crate::validating_admission_policy::delete_validating_admission_policy_binding),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/watch/validatingadmissionpolicies",
            get(crate::validating_admission_policy_v1beta1::watch_validatingadmissionpolicies),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/watch/validatingadmissionpolicybindings",
            get(crate::validating_admission_policy_v1beta1::watch_validatingadmissionpolicybindings),
        )
}
