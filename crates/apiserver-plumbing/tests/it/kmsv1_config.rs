//! The `apiVersion: v1` `kms` provider against a fake v1beta1 plugin on an
//! abstract unix socket (`encryptionconfig/config.go`,
//! `envelope/grpc_service_unix_test.go`).

use crate::kmsv2_grpc::socket_name;
use kubernetes_rs_apiserver_plumbing::encryption_config::load_encryption_config;
use kubernetes_rs_apiserver_plumbing::encryption_kms::{check_providers, health_check};
use kubernetes_rs_apiserver_plumbing::encryption_reload::load_transformers;
use kubernetes_rs_apiserver_plumbing::kmsv1::api;
use kubernetes_rs_common::feature_gates::{reset_to_defaults, set_from_str};
use kubernetes_rs_common::storage_value::DefaultContext;
use kubernetes_rs_storage::transform::ResourceTransformers;
use std::io::Write;
use std::os::linux::net::SocketAddrExt;
use std::time::Duration;
use tonic::{Request, Response, Status};

/// `KMSv1` on for one test: gates are process-wide, so put them back.
struct KmsV1;

impl KmsV1 {
    fn enable() -> Self {
        set_from_str("KMSv1=true").unwrap();
        KmsV1
    }
}

impl Drop for KmsV1 {
    fn drop(&mut self) {
        reset_to_defaults();
    }
}

/// Reverses the data, like a plugin that is its own inverse.
struct Plugin {
    version: &'static str,
}

#[tonic::async_trait]
impl api::key_management_service_server::KeyManagementService for Plugin {
    async fn version(
        &self,
        _: Request<api::VersionRequest>,
    ) -> Result<Response<api::VersionResponse>, Status> {
        Ok(Response::new(api::VersionResponse {
            version: self.version.into(),
            runtime_name: "fake".into(),
            runtime_version: "0.1.0".into(),
        }))
    }

    async fn decrypt(
        &self,
        request: Request<api::DecryptRequest>,
    ) -> Result<Response<api::DecryptResponse>, Status> {
        let mut plain = request.into_inner().cipher;
        plain.reverse();
        Ok(Response::new(api::DecryptResponse { plain }))
    }

    async fn encrypt(
        &self,
        request: Request<api::EncryptRequest>,
    ) -> Result<Response<api::EncryptResponse>, Status> {
        let mut cipher = request.into_inner().plain;
        cipher.reverse();
        Ok(Response::new(api::EncryptResponse { cipher }))
    }
}

fn serve(name: String, version: &'static str) {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let address = std::os::unix::net::SocketAddr::from_abstract_name(&name).unwrap();
            let listener = std::os::unix::net::UnixListener::bind_addr(&address).unwrap();
            listener.set_nonblocking(true).unwrap();
            let listener = tokio::net::UnixListener::from_std(listener).unwrap();
            tonic::transport::Server::builder()
                .add_service(
                    api::key_management_service_server::KeyManagementServiceServer::new(Plugin {
                        version,
                    }),
                )
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
                .await
                .unwrap();
        });
    });
}

fn config_file(name: &str, timeout: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    write!(
        file,
        "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n  - kms:\n      name: fake\n      endpoint: unix:///@{name}\n      timeout: {timeout}\n  - identity: {{}}\n"
    )
    .unwrap();
    file
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn encrypts_with_the_plugin_and_checks_its_health_by_name() {
    let _gate = KmsV1::enable();
    let name = socket_name();
    serve(name.clone(), "v1beta1");
    let file = config_file(&name, "2s");
    let path = file.path().to_str().unwrap();

    let loaded = load_encryption_config(path, false, "id").unwrap();
    // Encrypt and Decrypt are serial: the timeout counts twice.
    assert_eq!(loaded.kms_close_grace_period, Duration::from_secs(8));
    let transformer = loaded.transformers.transformer_for_resource("", "secrets");
    let data = DefaultContext::new(b"/registry/secrets/ns/a");
    let stored = transformer.transform_to_storage(b"value", &data).unwrap();
    assert!(stored.starts_with(b"k8s:enc:kms:v1:fake:"));
    // The 32 byte DEK, wrapped, behind its 16 bit length.
    let at = b"k8s:enc:kms:v1:fake:".len();
    assert_eq!(&stored[at..at + 2], [0, 32]);
    assert_eq!(
        transformer.transform_from_storage(&stored, &data).unwrap(),
        (b"value".to_vec(), false)
    );
    assert_eq!(check_providers(&loaded.kms_probes), Ok(()));

    // Without reload a v1 plugin has its own `kms-provider-{i}` check.
    let _transformers = load_transformers(path, false).unwrap();
    let installed = health_check().unwrap();
    assert!(!installed.combined);
    assert_eq!(installed.probes.len(), 1);
    let _transformers = load_transformers(path, true).unwrap();
    assert!(health_check().unwrap().combined);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn refuses_a_plugin_of_another_api_version() {
    let _gate = KmsV1::enable();
    let name = socket_name();
    serve(name.clone(), "invalid");
    let file = config_file(&name, "2s");
    let loaded = load_encryption_config(file.path().to_str().unwrap(), false, "id").unwrap();
    let data = DefaultContext::new(b"/registry/secrets/ns/a");
    let wanted = "KMS provider api version invalid is not supported, only v1beta1 is supported now";
    let error = loaded
        .transformers
        .transformer_for_resource("", "secrets")
        .transform_to_storage(b"value", &data)
        .unwrap_err();
    assert_eq!(error.to_string(), wanted);
    assert_eq!(
        check_providers(&loaded.kms_probes),
        Err(format!(
            "kms-provider-0: failed to perform encrypt section of the healthz check for KMS Provider fake, error: {wanted}"
        ))
    );
}
