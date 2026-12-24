//! Unit tests moved from `src/commands/config.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use kubernetes_rs_client::kubeconfig::{
        Cluster, ClusterEntry, Context, ContextEntry, KubeConfig, User, UserEntry,
    };
    pub use kubernetes_rs_kubectl::commands::config_credentials::SetCredentialsArgs;
    pub use kubernetes_rs_kubectl::types::ConfigCommands;
    pub use std::path::PathBuf;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::config::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn create_test_kubeconfig() -> (NamedTempFile, PathBuf) {
        let yaml = r#"apiVersion: v1
kind: Config
current-context: test-ctx
contexts:
- name: test-ctx
  context:
    cluster: test-cluster
    user: test-user
    namespace: default
- name: other-ctx
  context:
    cluster: other-cluster
    user: other-user
    namespace: kube-system
clusters:
- name: test-cluster
  cluster:
    server: https://localhost:6443
- name: other-cluster
  cluster:
    server: https://other:6443
users:
- name: test-user
  user:
    token: test-token
- name: other-user
  user:
    token: other-token
"#;
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(yaml.as_bytes()).unwrap();
        let path = f.path().to_path_buf();
        (f, path)
    }

    #[tokio::test]
    async fn test_config_current_context() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::CurrentContext {},
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_config_use_context_valid() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::UseContext {
                name: "other-ctx".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_ok());
        let updated = KubeConfig::load_from_file(&path).unwrap();
        assert_eq!(updated.current_context, "other-ctx");
    }

    #[tokio::test]
    async fn test_config_use_context_invalid() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::UseContext {
                name: "nonexistent".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_delete_cluster() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::DeleteCluster {
                name: "other-cluster".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        assert_eq!(config.clusters.len(), 1);
        assert_eq!(config.clusters[0].name, "test-cluster");
    }

    #[tokio::test]
    async fn test_delete_cluster_not_found() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::DeleteCluster {
                name: "nonexistent".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_delete_context() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::DeleteContext {
                name: "other-ctx".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        assert_eq!(config.contexts.len(), 1);
        assert_eq!(config.contexts[0].name, "test-ctx");
    }

    #[tokio::test]
    async fn test_delete_user() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::DeleteUser {
                name: "other-user".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        assert_eq!(config.users.len(), 1);
        assert_eq!(config.users[0].name, "test-user");
    }

    #[tokio::test]
    async fn test_get_users() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(ConfigCommands::GetUsers {}, Some(path.to_str().unwrap())).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_rename_context() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::RenameContext {
                old_name: "other-ctx".to_string(),
                new_name: "renamed-ctx".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        assert!(config.contexts.iter().any(|c| c.name == "renamed-ctx"));
        assert!(!config.contexts.iter().any(|c| c.name == "other-ctx"));
    }

    #[tokio::test]
    async fn test_rename_context_updates_current() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::RenameContext {
                old_name: "test-ctx".to_string(),
                new_name: "renamed-current".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        assert_eq!(config.current_context, "renamed-current");
    }

    #[tokio::test]
    async fn test_set_cluster_new() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetCluster {
                name: "new-cluster".to_string(),
                server: Some("https://new:6443".to_string()),
                certificate_authority: None,
                certificate_authority_data: None,
                insecure_skip_tls_verify: Some(true),
                tls_server_name: None,
                embed_certs: None,
                proxy_url: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let cluster = config
            .clusters
            .iter()
            .find(|c| c.name == "new-cluster")
            .unwrap();
        assert_eq!(cluster.cluster.server, "https://new:6443");
        assert_eq!(cluster.cluster.insecure_skip_tls_verify, Some(true));
    }

    #[tokio::test]
    async fn test_set_context_new() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetContext {
                name: Some("new-ctx".to_string()),
                current: false,
                cluster: Some("test-cluster".to_string()),
                user: Some("test-user".to_string()),
                namespace: Some("custom-ns".to_string()),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "new-ctx")
            .unwrap();
        assert_eq!(ctx.context.cluster, "test-cluster");
        assert_eq!(ctx.context.namespace, "custom-ns");
    }

    #[tokio::test]
    async fn test_set_credentials_new() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetCredentials(Box::new(SetCredentialsArgs {
                name: "new-user".to_string(),
                token: Some("my-token".to_string()),
                ..Default::default()
            })),
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let user = config.users.iter().find(|u| u.name == "new-user").unwrap();
        assert_eq!(user.user.token, Some("my-token".to_string()));
    }

    #[tokio::test]
    async fn test_unset_current_context() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Unset {
                property: "current-context".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        assert_eq!(config.current_context, "");
    }

    #[tokio::test]
    async fn test_config_view() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::View {
                minify: false,
                flatten: false,
                raw: false,
                merge: None,
                output: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_get_contexts() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::GetContexts {
                names: vec![],
                output: None,
                no_headers: false,
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_get_clusters() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(ConfigCommands::GetClusters {}, Some(path.to_str().unwrap())).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_set_current_context_property() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Set {
                property: "current-context".to_string(),
                value: "other-ctx".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        assert_eq!(config.current_context, "other-ctx");
    }

    #[tokio::test]
    async fn test_set_context_namespace() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Set {
                property: "contexts.test-ctx.namespace".to_string(),
                value: "my-ns".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "test-ctx")
            .unwrap();
        assert_eq!(ctx.context.namespace, "my-ns");
    }

    #[tokio::test]
    async fn test_set_context_cluster() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Set {
                property: "contexts.test-ctx.cluster".to_string(),
                value: "new-cluster".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "test-ctx")
            .unwrap();
        assert_eq!(ctx.context.cluster, "new-cluster");
    }

    #[tokio::test]
    async fn test_set_context_user() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Set {
                property: "contexts.test-ctx.user".to_string(),
                value: "new-user".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "test-ctx")
            .unwrap();
        assert_eq!(ctx.context.user, "new-user");
    }

    #[tokio::test]
    async fn test_set_cluster_server() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Set {
                property: "clusters.test-cluster.server".to_string(),
                value: "https://new-server:6443".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let cluster = config
            .clusters
            .iter()
            .find(|c| c.name == "test-cluster")
            .unwrap();
        assert_eq!(cluster.cluster.server, "https://new-server:6443");
    }

    #[tokio::test]
    async fn test_set_unsupported_property() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::Set {
                property: "unsupported.path".to_string(),
                value: "val".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_set_creates_a_missing_context() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Set {
                property: "contexts.nonexistent.namespace".to_string(),
                value: "ns".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "nonexistent")
            .unwrap();
        assert_eq!(ctx.context.namespace, "ns");
    }

    #[tokio::test]
    async fn test_unset_context_namespace() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Unset {
                property: "contexts.test-ctx.namespace".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "test-ctx")
            .unwrap();
        assert_eq!(ctx.context.namespace, "");
    }

    #[tokio::test]
    async fn test_unset_context_cluster() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Unset {
                property: "contexts.test-ctx.cluster".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "test-ctx")
            .unwrap();
        assert_eq!(ctx.context.cluster, "");
    }

    #[tokio::test]
    async fn test_unset_context_user() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Unset {
                property: "contexts.test-ctx.user".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "test-ctx")
            .unwrap();
        assert_eq!(ctx.context.user, "");
    }

    #[tokio::test]
    async fn test_unset_cluster_server() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Unset {
                property: "clusters.test-cluster.server".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let cluster = config
            .clusters
            .iter()
            .find(|c| c.name == "test-cluster")
            .unwrap();
        assert_eq!(cluster.cluster.server, "");
    }

    #[tokio::test]
    async fn test_unset_unsupported_property() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::Unset {
                property: "bad.path".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_unset_context_not_found() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::Unset {
                property: "contexts.nonexistent.namespace".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_unset_cluster_not_found() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::Unset {
                property: "clusters.nonexistent.server".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_delete_context_not_found() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::DeleteContext {
                name: "nonexistent".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_delete_user_not_found() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::DeleteUser {
                name: "nonexistent".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_rename_context_duplicate() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::RenameContext {
                old_name: "test-ctx".to_string(),
                new_name: "other-ctx".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_rename_context_not_found() {
        let (_f, path) = create_test_kubeconfig();
        let result = execute(
            ConfigCommands::RenameContext {
                old_name: "nonexistent".to_string(),
                new_name: "new-name".to_string(),
            },
            Some(path.to_str().unwrap()),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_set_cluster_update_existing() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetCluster {
                name: "test-cluster".to_string(),
                server: Some("https://updated:9443".to_string()),
                certificate_authority: None,
                certificate_authority_data: None,
                insecure_skip_tls_verify: None,
                tls_server_name: None,
                embed_certs: None,
                proxy_url: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let cluster = config
            .clusters
            .iter()
            .find(|c| c.name == "test-cluster")
            .unwrap();
        assert_eq!(cluster.cluster.server, "https://updated:9443");
    }

    #[tokio::test]
    async fn test_set_context_update_existing() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetContext {
                name: Some("test-ctx".to_string()),
                current: false,
                cluster: None,
                user: None,
                namespace: Some("updated-ns".to_string()),
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "test-ctx")
            .unwrap();
        assert_eq!(ctx.context.namespace, "updated-ns");
        // Original cluster should be preserved
        assert_eq!(ctx.context.cluster, "test-cluster");
    }

    #[tokio::test]
    async fn test_set_credentials_update_existing() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetCredentials(Box::new(SetCredentialsArgs {
                name: "test-user".to_string(),
                token: Some("new-token".to_string()),
                ..Default::default()
            })),
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let user = config.users.iter().find(|u| u.name == "test-user").unwrap();
        assert_eq!(user.user.token, Some("new-token".to_string()));
    }

    #[tokio::test]
    async fn test_set_cluster_rejects_ca_with_insecure() {
        let (_f, path) = create_test_kubeconfig();
        let err = execute(
            ConfigCommands::SetCluster {
                name: "new-cluster-full".to_string(),
                server: Some("https://full:6443".to_string()),
                certificate_authority: Some("/path/to/ca.crt".to_string()),
                certificate_authority_data: Some("base64data".to_string()),
                insecure_skip_tls_verify: Some(true),
                tls_server_name: None,
                embed_certs: None,
                proxy_url: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "you cannot specify a certificate authority and insecure mode at the same time"
        );
    }

    #[tokio::test]
    async fn test_set_credentials_with_cert_and_key() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetCredentials(Box::new(SetCredentialsArgs {
                name: "cert-user".to_string(),
                username: Some("admin".to_string()),
                password: Some("secret".to_string()),
                client_certificate: Some("/path/cert.pem".to_string()),
                client_key: Some("/path/key.pem".to_string()),
                ..Default::default()
            })),
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let user = config.users.iter().find(|u| u.name == "cert-user").unwrap();
        assert_eq!(user.user.username, Some("admin".to_string()));
        assert_eq!(user.user.password, Some("secret".to_string()));
        assert_eq!(
            user.user.client_certificate,
            Some("/path/cert.pem".to_string())
        );
        assert_eq!(user.user.client_key, Some("/path/key.pem".to_string()));
    }

    #[tokio::test]
    async fn test_set_creates_a_missing_cluster() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::Set {
                property: "clusters.nonexistent.server".to_string(),
                value: "https://x:6443".to_string(),
                set_raw_bytes: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let c = config
            .clusters
            .iter()
            .find(|c| c.name == "nonexistent")
            .unwrap();
        assert_eq!(c.cluster.server, "https://x:6443");
    }

    #[tokio::test]
    async fn test_set_credentials_with_cert_data() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetCredentials(Box::new(SetCredentialsArgs {
                name: "data-user".to_string(),
                client_certificate_data: Some("Y2VydC1kYXRh".to_string()),
                client_key_data: Some("a2V5LWRhdGE=".to_string()),
                ..Default::default()
            })),
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let user = config.users.iter().find(|u| u.name == "data-user").unwrap();
        assert_eq!(
            user.user.client_certificate_data,
            Some("Y2VydC1kYXRh".to_string())
        );
        assert_eq!(user.user.client_key_data, Some("a2V5LWRhdGE=".to_string()));
    }

    // set_context.go:135 sets the namespace only when the flag is given.
    #[tokio::test]
    async fn test_set_context_without_namespace_writes_none() {
        let (_f, path) = create_test_kubeconfig();
        execute(
            ConfigCommands::SetContext {
                name: Some("minimal-ctx".to_string()),
                current: false,
                cluster: None,
                user: None,
                namespace: None,
            },
            Some(path.to_str().unwrap()),
        )
        .await
        .unwrap();
        let config = KubeConfig::load_from_file(&path).unwrap();
        let ctx = config
            .contexts
            .iter()
            .find(|c| c.name == "minimal-ctx")
            .unwrap();
        assert_eq!(ctx.context.namespace, "");
    }
}
