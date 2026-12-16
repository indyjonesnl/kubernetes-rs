//! Route table for the auth handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{
    routing::{get, post},
    Router,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The auth group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // RBAC - Roles
        .route(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/:namespace/roles",
            get(crate::rbac::list_roles).post(crate::rbac::create_role).delete(crate::rbac::deletecollection_roles),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/:namespace/roles/:name",
            get(crate::rbac::get_role)
                .put(crate::rbac::update_role)
                .patch(crate::rbac::patch_role)
                .delete(crate::rbac::delete_role),
        )
        // Roles (all namespaces)
        .route(
            "/apis/rbac.authorization.k8s.io/v1/roles",
            get(crate::rbac::list_all_roles),
        )
        // RBAC - RoleBindings
        .route(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/:namespace/rolebindings",
            get(crate::rbac::list_rolebindings).post(crate::rbac::create_rolebinding).delete(crate::rbac::deletecollection_rolebindings),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/:namespace/rolebindings/:name",
            get(crate::rbac::get_rolebinding)
                .put(crate::rbac::update_rolebinding)
                .patch(crate::rbac::patch_rolebinding)
                .delete(crate::rbac::delete_rolebinding),
        )
        // RoleBindings (all namespaces)
        .route(
            "/apis/rbac.authorization.k8s.io/v1/rolebindings",
            get(crate::rbac::list_all_rolebindings),
        )
        // RBAC - ClusterRoles
        .route(
            "/apis/rbac.authorization.k8s.io/v1/clusterroles",
            get(crate::rbac::list_clusterroles).post(crate::rbac::create_clusterrole).delete(crate::rbac::deletecollection_clusterroles),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/:name",
            get(crate::rbac::get_clusterrole)
                .put(crate::rbac::update_clusterrole)
                .patch(crate::rbac::patch_clusterrole)
                .delete(crate::rbac::delete_clusterrole),
        )
        // RBAC - ClusterRoleBindings
        .route(
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings",
            get(crate::rbac::list_clusterrolebindings).post(crate::rbac::create_clusterrolebinding).delete(crate::rbac::deletecollection_clusterrolebindings),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/:name",
            get(crate::rbac::get_clusterrolebinding)
                .put(crate::rbac::update_clusterrolebinding)
                .patch(crate::rbac::patch_clusterrolebinding)
                .delete(crate::rbac::delete_clusterrolebinding),
        )
        // Certificates v1beta1 API - PodCertificateRequests (namespace-scoped;
        // 404 unless the PodCertificateRequest feature gate is on)
        .route(
            "/apis/certificates.k8s.io/v1beta1/namespaces/:namespace/podcertificaterequests",
            get(crate::podcertificaterequest::list)
                .post(crate::podcertificaterequest::create)
                .delete(crate::podcertificaterequest::deletecollection),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1/namespaces/:namespace/podcertificaterequests/:name",
            get(crate::podcertificaterequest::get)
                .put(crate::podcertificaterequest::update)
                .patch(crate::podcertificaterequest::patch)
                .delete(crate::podcertificaterequest::delete),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1/namespaces/:namespace/podcertificaterequests/:name/status",
            get(crate::podcertificaterequest::get_status)
                .put(crate::podcertificaterequest::update_status)
                .patch(crate::podcertificaterequest::patch_status),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1/podcertificaterequests",
            get(crate::podcertificaterequest::list_all),
        )
        // Certificates API - CertificateSigningRequests (cluster-scoped)
        .route(
            "/apis/certificates.k8s.io/v1/certificatesigningrequests",
            get(crate::certificates::list_certificate_signing_requests)
                .post(crate::certificates::create_certificate_signing_request)
                .delete(crate::certificates::deletecollection_certificatesigningrequests),
        )
        .route(
            "/apis/certificates.k8s.io/v1/certificatesigningrequests/:name",
            get(crate::certificates::get_certificate_signing_request)
                .put(crate::certificates::update_certificate_signing_request)
                .patch(crate::certificates::patch_certificate_signing_request)
                .delete(crate::certificates::delete_certificate_signing_request),
        )
        .route(
            "/apis/certificates.k8s.io/v1/certificatesigningrequests/:name/status",
            get(crate::certificates::get_certificate_signing_request_status)
                .put(crate::certificates::update_certificate_signing_request_status)
                .patch(crate::certificates::patch_certificate_signing_request_status),
        )
        .route(
            "/apis/certificates.k8s.io/v1/certificatesigningrequests/:name/approval",
            get(crate::certificates::get_certificate_signing_request_approval)
                .put(crate::certificates::approve_certificate_signing_request)
                .patch(crate::certificates::patch_certificate_signing_request_approval),
        )
        // Certificates v1beta1 API - ClusterTrustBundles (cluster-scoped;
        // 404 unless the ClusterTrustBundle feature gate is on)
        .route(
            "/apis/certificates.k8s.io/v1beta1/clustertrustbundles",
            get(crate::clustertrustbundle::list_clustertrustbundles)
                .post(crate::clustertrustbundle::create_clustertrustbundle)
                .delete(crate::clustertrustbundle::deletecollection_clustertrustbundles),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1/clustertrustbundles/:name",
            get(crate::clustertrustbundle::get_clustertrustbundle)
                .put(crate::clustertrustbundle::update_clustertrustbundle)
                .patch(crate::clustertrustbundle::patch_clustertrustbundle)
                .delete(crate::clustertrustbundle::delete_clustertrustbundle),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1/watch/clustertrustbundles",
            get(crate::watches::watch_clustertrustbundles),
        )
        // Certificates v1alpha1 API - ClusterTrustBundles, the same storage
        // as v1beta1 (storage_certificates.go:122-138; same gate)
        .route(
            "/apis/certificates.k8s.io/v1alpha1/clustertrustbundles",
            get(crate::clustertrustbundle_v1alpha1::list_clustertrustbundles)
                .post(crate::clustertrustbundle_v1alpha1::create_clustertrustbundle)
                .delete(crate::clustertrustbundle_v1alpha1::deletecollection_clustertrustbundles),
        )
        .route(
            "/apis/certificates.k8s.io/v1alpha1/clustertrustbundles/:name",
            get(crate::clustertrustbundle_v1alpha1::get_clustertrustbundle)
                .put(crate::clustertrustbundle_v1alpha1::update_clustertrustbundle)
                .patch(crate::clustertrustbundle_v1alpha1::patch_clustertrustbundle)
                .delete(crate::clustertrustbundle_v1alpha1::delete_clustertrustbundle),
        )
        .route(
            "/apis/certificates.k8s.io/v1alpha1/watch/clustertrustbundles",
            get(crate::clustertrustbundle_v1alpha1::watch_clustertrustbundles),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1/watch/podcertificaterequests",
            get(crate::watches::watch_all_podcertificaterequests),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1/watch/namespaces/:namespace/podcertificaterequests",
            get(crate::watches::watch_podcertificaterequests),
        )
        // Authentication API - authentication.k8s.io/v1
        .route(
            "/apis/authentication.k8s.io/v1/tokenreviews",
            post(crate::authentication::create_token_review),
        )
        .route(
            "/apis/authentication.k8s.io/v1/selfsubjectreviews",
            post(crate::authentication::create_self_subject_review),
        )
        .route(
            "/api/v1/namespaces/:namespace/serviceaccounts/:service_account_name/token",
            post(crate::authentication::create_token_request),
        )
        // Authorization API - authorization.k8s.io/v1
        .route(
            "/apis/authorization.k8s.io/v1/subjectaccessreviews",
            post(crate::authorization::create_subject_access_review),
        )
        .route(
            "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
            post(crate::authorization::create_self_subject_access_review),
        )
        .route(
            "/apis/authorization.k8s.io/v1/namespaces/:namespace/localsubjectaccessreviews",
            post(crate::authorization::create_local_subject_access_review),
        )
        .route(
            "/apis/authorization.k8s.io/v1/selfsubjectrulesreviews",
            post(crate::authorization::create_self_subject_rules_review),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/watch/clusterroles",
            get(crate::watches::watch_clusterroles),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/watch/clusterrolebindings",
            get(crate::watches::watch_clusterrolebindings),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/watch/namespaces/:namespace/roles",
            get(crate::watches::watch_roles),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1/watch/namespaces/:namespace/rolebindings",
            get(crate::watches::watch_rolebindings),
        )
        .route(
            "/apis/certificates.k8s.io/v1/watch/certificatesigningrequests",
            get(crate::watches::watch_certificatesigningrequests),
        )
}
