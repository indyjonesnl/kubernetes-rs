//! `envelope/kmsv2/grpc_service.go`: the client of a KMS plugin on a unix
//! socket.
//!
//! Like grpc-go's `WaitForReady(true)`, a call made while the plugin is not up
//! waits for it until the call timeout; the connector redials with grpc-go's
//! default backoff (1s, x1.6, at most 120s).

use kubernetes_rs_common::storage_value::Error;
use std::future::Future;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::time::{Duration, Instant};
use tokio::net::UnixStream;
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};
use tokio::time::Instant as Deadline;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Code, Request, Response, Status};

use super::api::key_management_service_client::KeyManagementServiceClient;
use super::{api, metrics, DecryptRequest, EncryptResponse, Service, StatusResponse};

const BASE_DELAY: Duration = Duration::from_secs(1);
const MAX_DELAY: Duration = Duration::from_secs(120);

/// `util.ParseEndpoint` (`k8s.io/kms/pkg/util`): the socket address of a
/// `unix://` endpoint; `@name` is a Linux abstract socket.
pub fn parse_endpoint(endpoint: &str) -> Result<String, Error> {
    if endpoint.is_empty() {
        return Err(Error::new(
            "remote KMS provider can't use empty string as endpoint",
        ));
    }
    let url = url::Url::parse(endpoint).map_err(|e| {
        Error::new(format!(
            "invalid endpoint \"{endpoint}\" for remote KMS provider, error: {e}"
        ))
    })?;
    if url.scheme() != "unix" {
        return Err(Error::new(format!(
            "unsupported scheme \"{}\" for remote KMS provider",
            url.scheme()
        )));
    }
    let path = url.path();
    Ok(match path.strip_prefix("/@") {
        Some(name) => format!("@{name}"),
        None => path.to_string(),
    })
}

fn connect(address: &str) -> std::io::Result<UnixStream> {
    let stream = match address.strip_prefix('@') {
        Some(name) => {
            use std::os::linux::net::SocketAddrExt;
            let address = std::os::unix::net::SocketAddr::from_abstract_name(name)?;
            StdUnixStream::connect_addr(&address)?
        }
        None => StdUnixStream::connect(address)?,
    };
    stream.set_nonblocking(true)?;
    UnixStream::from_std(stream)
}

async fn connect_when_ready(address: String) -> std::io::Result<UnixStream> {
    let mut delay = BASE_DELAY;
    loop {
        match connect(&address) {
            Ok(stream) => return Ok(stream),
            Err(err) => {
                tracing::error!(addr = %address, %err, "failed to create connection to unix socket");
            }
        }
        tokio::time::sleep(delay).await;
        delay = delay.mul_f64(1.6).min(MAX_DELAY);
    }
}

/// `codes.Code.String()`.
fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "Canceled",
        Code::Unknown => "Unknown",
        Code::InvalidArgument => "InvalidArgument",
        Code::DeadlineExceeded => "DeadlineExceeded",
        Code::NotFound => "NotFound",
        Code::AlreadyExists => "AlreadyExists",
        Code::PermissionDenied => "PermissionDenied",
        Code::ResourceExhausted => "ResourceExhausted",
        Code::FailedPrecondition => "FailedPrecondition",
        Code::Aborted => "Aborted",
        Code::OutOfRange => "OutOfRange",
        Code::Unimplemented => "Unimplemented",
        Code::Internal => "Internal",
        Code::Unavailable => "Unavailable",
        Code::DataLoss => "DataLoss",
        Code::Unauthenticated => "Unauthenticated",
    }
}

fn expired() -> Status {
    Status::deadline_exceeded("context deadline exceeded")
}

/// One RPC that ends by `deadline` (Go's `context.WithTimeout`).
#[allow(clippy::result_large_err)]
pub(crate) async fn until<T>(
    deadline: Deadline,
    rpc: impl Future<Output = Result<Response<T>, Status>>,
) -> Result<T, Status> {
    if Deadline::now() >= deadline {
        return Err(expired());
    }
    match tokio::time::timeout_at(deadline, rpc).await {
        Ok(Ok(response)) => Ok(response.into_inner()),
        // tonic reports the expiry of its own `grpc-timeout` as Cancelled
        Ok(Err(status)) if status.code() == Code::Cancelled && Deadline::now() >= deadline => {
            Err(expired())
        }
        Ok(Err(status)) => Err(status),
        Err(_) => Err(expired()),
    }
}

/// The error text and code of a failed RPC, as grpc-go words it.
pub(crate) fn rpc_error(status: &Status) -> Error {
    let code = code_name(status.code());
    Error::with_grpc_code(
        format!("rpc error: code = {code} desc = {}", status.message()),
        code,
    )
}

/// The connection to a plugin's socket. It does not dial until the first RPC.
pub(crate) struct Connection {
    channel: Channel,
    /// Drives the connection, so that a caller blocking its own runtime's
    /// thread cannot stall the RPC it waits for. `None` only while dropping.
    runtime: Option<Runtime>,
}

impl Connection {
    pub(crate) fn new(endpoint: &str) -> Result<Self, Error> {
        tracing::debug!(endpoint, "Configure KMS provider");
        let address = parse_endpoint(endpoint)?;
        let failed = |err: &dyn std::fmt::Display| {
            Error::new(format!(
                "failed to create connection to {endpoint}, error: {err}"
            ))
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("kms-grpc")
            .enable_all()
            .build()
            .map_err(|e| failed(&e))?;
        let connector = tower::service_fn(move |_: Uri| {
            let address = address.clone();
            async move {
                connect_when_ready(address)
                    .await
                    .map(hyper_util::rt::TokioIo::new)
            }
        });
        let channel = {
            let _guard = runtime.enter();
            Endpoint::from_static("http://localhost").connect_with_connector_lazy(connector)
        };
        Ok(Self {
            channel,
            runtime: Some(runtime),
        })
    }

    pub(crate) fn channel(&self) -> Channel {
        self.channel.clone()
    }

    /// Runs `call` on the connection's runtime, blocking the caller.
    pub(crate) fn run<T: Send + 'static>(
        &self,
        call: impl Future<Output = Result<T, Error>> + Send + 'static,
    ) -> Result<T, Error> {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        self.runtime
            .as_ref()
            .expect("runtime lives as long as the connection")
            .spawn(async move {
                let _ = sender.send(call.await);
            });
        blocking(|| receiver.recv())
            .unwrap_or_else(|_| Err(rpc_error(&Status::internal("the KMS call was dropped"))))
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // a plain drop of a runtime panics inside async code
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// `gRPCService`.
pub struct GrpcService {
    connection: Connection,
    call_timeout: Duration,
    provider_name: String,
}

impl GrpcService {
    /// `NewGRPCService`. Does not dial: the plugin may start later.
    pub fn new(endpoint: &str, provider_name: &str, call_timeout: Duration) -> Result<Self, Error> {
        let connection = Connection::new(endpoint)?;
        metrics::register_metrics();
        Ok(Self {
            connection,
            call_timeout,
            provider_name: provider_name.to_string(),
        })
    }

    /// One RPC under the call timeout, recorded as `recordMetricsInterceptor`
    /// does.
    fn call<M, T, F, Fut>(&self, method: &str, message: M, rpc: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(KeyManagementServiceClient<Channel>, Request<M>) -> Fut,
        Fut: Future<Output = Result<Response<T>, Status>> + Send + 'static,
    {
        let mut request = Request::new(message);
        request.set_timeout(self.call_timeout);
        let rpc = rpc(
            KeyManagementServiceClient::new(self.connection.channel()),
            request,
        );
        let timeout = self.call_timeout;
        let start = Instant::now();
        let result = self.connection.run(async move {
            until(Deadline::now() + timeout, rpc)
                .await
                .map_err(|status| rpc_error(&status))
        });
        let code = result.as_ref().map_or_else(Error::code_label, |_| "OK");
        metrics::record_kms_operation_latency(&self.provider_name, method, start.elapsed(), code);
        result
    }
}

/// Runs a blocking wait, first handing off the tokio worker it is on.
fn blocking<T>(wait: impl FnOnce() -> T) -> T {
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(wait)
        }
        _ => wait(),
    }
}

impl Service for GrpcService {
    fn decrypt(&self, uid: &str, request: &DecryptRequest) -> Result<Vec<u8>, Error> {
        let message = api::DecryptRequest {
            ciphertext: request.ciphertext.clone(),
            uid: uid.to_string(),
            key_id: request.key_id.clone(),
            annotations: request.annotations.clone(),
        };
        self.call(
            "/v2.KeyManagementService/Decrypt",
            message,
            |mut client, request| async move { client.decrypt(request).await },
        )
        .map(|response: api::DecryptResponse| response.plaintext)
    }

    fn encrypt(&self, uid: &str, plaintext: &[u8]) -> Result<EncryptResponse, Error> {
        let message = api::EncryptRequest {
            plaintext: plaintext.to_vec(),
            uid: uid.to_string(),
        };
        self.call(
            "/v2.KeyManagementService/Encrypt",
            message,
            |mut client, request| async move { client.encrypt(request).await },
        )
    }

    fn status(&self) -> Result<StatusResponse, Error> {
        self.call(
            "/v2.KeyManagementService/Status",
            api::StatusRequest {},
            |mut client, request| async move { client.status(request).await },
        )
    }
}
