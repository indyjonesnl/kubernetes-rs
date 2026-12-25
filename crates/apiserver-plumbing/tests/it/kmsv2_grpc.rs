//! Ports of `envelope/kmsv2/grpc_service_unix_test.go`: the KMS plugin client
//! against a fake plugin on an abstract unix socket.

use kubernetes_rs_apiserver_plumbing::kmsv2::api::key_management_service_server::{
    KeyManagementService, KeyManagementServiceServer,
};
use kubernetes_rs_apiserver_plumbing::kmsv2::api::{
    DecryptRequest as WireDecrypt, DecryptResponse, EncryptRequest, EncryptResponse, StatusRequest,
    StatusResponse,
};
use kubernetes_rs_apiserver_plumbing::kmsv2::{DecryptRequest, GrpcService, Service};
use std::os::linux::net::SocketAddrExt;
use std::sync::Arc;
use std::time::Duration;
use tonic::{Request, Response, Status};

struct Plugin;

#[tonic::async_trait]
impl KeyManagementService for Plugin {
    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        Ok(Response::new(StatusResponse {
            version: "v2".into(),
            healthz: "ok".into(),
            key_id: "1".into(),
        }))
    }

    async fn decrypt(
        &self,
        request: Request<WireDecrypt>,
    ) -> Result<Response<DecryptResponse>, Status> {
        let request = request.into_inner();
        if request.key_id != "1" {
            return Err(Status::failed_precondition("unknown key"));
        }
        let mut plaintext = request.ciphertext;
        plaintext.reverse();
        Ok(Response::new(DecryptResponse { plaintext }))
    }

    async fn encrypt(
        &self,
        request: Request<EncryptRequest>,
    ) -> Result<Response<EncryptResponse>, Status> {
        let mut ciphertext = request.into_inner().plaintext;
        ciphertext.reverse();
        Ok(Response::new(EncryptResponse {
            ciphertext,
            key_id: "1".into(),
            annotations: Default::default(),
        }))
    }
}

pub(crate) fn socket_name() -> String {
    format!("{}.sock", uuid::Uuid::new_v4())
}

/// Serves the fake plugin on its own thread, after `delay`.
pub(crate) fn serve(name: String, delay: Duration) {
    std::thread::spawn(move || {
        std::thread::sleep(delay);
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
                .add_service(KeyManagementServiceServer::new(Plugin))
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
                .await
                .unwrap();
        });
    });
}

fn client(name: &str, provider: &str, timeout: Duration) -> GrpcService {
    GrpcService::new(&format!("unix:///@{name}"), provider, timeout).unwrap()
}

/// `TestGRPCService`, `TestGRPCServiceConcurrentAccess`, `TestKMSOperationsMetric`
#[test]
fn encrypts_decrypts_and_records_latency() {
    let name = socket_name();
    serve(name.clone(), Duration::ZERO);
    let service = Arc::new(client(&name, "latencyProvider", Duration::from_secs(15)));

    let threads: Vec<_> = (0..20)
        .map(|_| {
            let service = service.clone();
            std::thread::spawn(move || {
                let response = service.encrypt("1", b"test data").unwrap();
                let request = DecryptRequest {
                    ciphertext: response.ciphertext,
                    key_id: "1".into(),
                    ..Default::default()
                };
                assert_eq!(service.decrypt("1", &request).unwrap(), b"test data");
            })
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    assert_eq!(service.status().unwrap().healthz, "ok");

    let error = service
        .decrypt("1", &DecryptRequest::default())
        .unwrap_err();
    assert_eq!(
        error.message(),
        "rpc error: code = FailedPrecondition desc = unknown key"
    );
    assert_eq!(error.code_label(), "FailedPrecondition");

    let text = prometheus::TextEncoder::new()
        .encode_to_string(&prometheus::default_registry().gather())
        .unwrap();
    for (method, code, count) in [
        ("Encrypt", "OK", 20),
        ("Decrypt", "OK", 20),
        ("Status", "OK", 1),
        ("Decrypt", "FailedPrecondition", 1),
    ] {
        let line = format!(
            "apiserver_envelope_encryption_kms_operations_latency_seconds_count{{grpc_status_code=\"{code}\",method_name=\"/v2.KeyManagementService/{method}\",provider_name=\"latencyProvider\"}} {count}"
        );
        assert!(text.contains(&line), "missing {line}\n{text}");
    }
}

/// `TestKMSPluginLateStart`: the call waits for a plugin that starts later.
/// The caller is a tokio worker, as a request handler is.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn waits_for_a_late_plugin() {
    let name = socket_name();
    let service = client(&name, "lateProvider", Duration::from_secs(10));
    serve(name, Duration::from_millis(500));
    tokio::spawn(async move {
        service.encrypt("1", b"data").unwrap();
    })
    .await
    .unwrap();
}

/// `TestTimeouts`. Also callable from a current-thread runtime.
#[tokio::test]
async fn times_out_as_deadline_exceeded() {
    let name = socket_name();
    for timeout in [Duration::ZERO, Duration::from_millis(300)] {
        let service = client(&name, "timeoutProvider", timeout);
        let error = service.encrypt("1", b"data").unwrap_err();
        assert_eq!(
            error.message(),
            "rpc error: code = DeadlineExceeded desc = context deadline exceeded"
        );
        assert_eq!(error.code_label(), "DeadlineExceeded");
    }
}

/// `TestInvalidConfiguration`
#[test]
fn rejects_invalid_endpoints() {
    for (endpoint, want) in [
        ("", "remote KMS provider can't use empty string as endpoint"),
        (
            "tcp://localhost:6060",
            "unsupported scheme \"tcp\" for remote KMS provider",
        ),
    ] {
        let error = GrpcService::new(endpoint, "p", Duration::from_secs(1))
            .err()
            .unwrap();
        assert_eq!(error.message(), want);
    }
}
