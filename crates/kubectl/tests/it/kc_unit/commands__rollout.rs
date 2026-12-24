//! Unit tests moved from `src/commands/rollout.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use kubernetes_rs_client::http::ApiClient;
    pub use kubernetes_rs_kubectl::types::RolloutCommands;
    pub use serde_json::{json, Value};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::rollout::*;

    #[test]
    fn test_rollout_api_path_deployment() {
        let (path, version) = get_resource_api_path("deployment", "default", "nginx").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/default/deployments/nginx");
        assert_eq!(version, "apps/v1");
    }

    #[test]
    fn test_rollout_api_path_deploy_alias() {
        let (path, _) = get_resource_api_path("deploy", "prod", "web").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/prod/deployments/web");
    }

    #[test]
    fn test_rollout_api_path_statefulset() {
        let (path, _) = get_resource_api_path("sts", "default", "db").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/default/statefulsets/db");
    }

    #[test]
    fn test_rollout_api_path_daemonset() {
        let (path, _) = get_resource_api_path("ds", "kube-system", "proxy").unwrap();
        assert_eq!(
            path,
            "/apis/apps/v1/namespaces/kube-system/daemonsets/proxy"
        );
    }

    #[test]
    fn test_rollout_api_path_unsupported() {
        let result = get_resource_api_path("pod", "default", "x");
        assert!(result.is_err());
    }

    #[test]
    fn test_rollout_api_path_deployments_plural() {
        let (path, version) = get_resource_api_path("deployments", "staging", "api").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/staging/deployments/api");
        assert_eq!(version, "apps/v1");
    }

    #[test]
    fn test_rollout_api_path_statefulset_full_name() {
        let (path, version) = get_resource_api_path("statefulset", "db-ns", "postgres").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/db-ns/statefulsets/postgres");
        assert_eq!(version, "apps/v1");
    }

    #[test]
    fn test_rollout_api_path_statefulsets_plural() {
        let (path, _) = get_resource_api_path("statefulsets", "default", "redis").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/default/statefulsets/redis");
    }

    #[test]
    fn test_rollout_api_path_daemonset_full_name() {
        let (path, version) = get_resource_api_path("daemonset", "monitoring", "fluentd").unwrap();
        assert_eq!(
            path,
            "/apis/apps/v1/namespaces/monitoring/daemonsets/fluentd"
        );
        assert_eq!(version, "apps/v1");
    }

    #[test]
    fn test_rollout_api_path_daemonsets_plural() {
        let (path, _) = get_resource_api_path("daemonsets", "kube-system", "kube-proxy").unwrap();
        assert_eq!(
            path,
            "/apis/apps/v1/namespaces/kube-system/daemonsets/kube-proxy"
        );
    }

    #[test]
    fn test_rollout_api_path_unsupported_service() {
        let result = get_resource_api_path("service", "default", "x");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Unsupported resource type for rollout"));
    }

    #[test]
    fn test_rollout_api_path_unsupported_replicaset() {
        let result = get_resource_api_path("replicaset", "default", "x");
        assert!(result.is_err());
    }

    // ===== async functions =====

    fn make_test_client() -> ApiClient {
        ApiClient::new("http://127.0.0.1:1", true, None).unwrap()
    }

    #[tokio::test]
    async fn test_rollout_status_returns_err_on_unreachable() {
        let client = make_test_client();
        let result = rollout_status(&client, "deployment", "nginx", "default").await;
        assert!(result.is_err());
    }
}
