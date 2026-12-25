//! The `kms` provider of `--encryption-provider-config` against a fake plugin
//! on an abstract unix socket (`encryptionconfig/config.go`,
//! `controller/controller.go`).

use crate::kmsv2_grpc::{serve, socket_name};
use kubernetes_rs_apiserver_plumbing::encryption_config::load_encryption_config;
use kubernetes_rs_apiserver_plumbing::encryption_kms::{check_providers, health_check};
use kubernetes_rs_apiserver_plumbing::encryption_reload::load_transformers;
use kubernetes_rs_common::storage_value::DefaultContext;
use kubernetes_rs_storage::transform::ResourceTransformers;
use std::io::Write;
use std::time::Duration;

fn config_file(endpoint: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    write!(
        file,
        "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets, configmaps]\n  providers:\n  - kms:\n      apiVersion: v2\n      name: fake\n      endpoint: {endpoint}\n      timeout: 2s\n  - identity: {{}}\n"
    )
    .unwrap();
    file
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encrypts_with_the_plugin_and_serves_its_health() {
    let name = socket_name();
    serve(name.clone(), Duration::ZERO);
    let file = config_file(&format!("unix:///@{name}"));
    let path = file.path().to_str().unwrap();

    let loaded = load_encryption_config(path, false, "id").unwrap();
    assert_eq!(loaded.kms_close_grace_period, Duration::from_secs(4));
    let data = DefaultContext::new(b"/registry/secrets/ns/a");
    let stored = loaded
        .transformers
        .transformer_for_resource("", "secrets")
        .transform_to_storage(b"value", &data)
        .unwrap();
    assert!(stored.starts_with(b"k8s:enc:kms:v2:fake:"));
    // The other resource of the entry shares the provider, and its DEK.
    let (plain, stale) = loaded
        .transformers
        .transformer_for_resource("", "configmaps")
        .transform_from_storage(&stored, &data)
        .unwrap();
    assert_eq!((plain.as_slice(), stale), (b"value".as_slice(), false));
    assert_eq!(loaded.kms_probes.len(), 1);
    assert_eq!(check_providers(&loaded.kms_probes), Ok(()));

    assert!(health_check().is_none());
    let _transformers = load_transformers(path, false).unwrap();
    assert_eq!(health_check().map(|c| c.probes.len()), Some(1));
}

/// An unavailable plugin does not stop startup; writes fail until it is up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_plugin_fails_writes_not_startup() {
    let file = config_file(&format!("unix:///@{}", socket_name()));
    let loaded = load_encryption_config(file.path().to_str().unwrap(), false, "id").unwrap();
    let data = DefaultContext::new(b"/registry/secrets/ns/a");
    let error = loaded
        .transformers
        .transformer_for_resource("", "secrets")
        .transform_to_storage(b"value", &data)
        .unwrap_err();
    assert_eq!(error.to_string(), "got unexpected nil transformer");
    let health = check_providers(&loaded.kms_probes).unwrap_err();
    assert!(
        health.starts_with("kms-provider-0: ") && health.contains("DeadlineExceeded"),
        "{health}"
    );
}
