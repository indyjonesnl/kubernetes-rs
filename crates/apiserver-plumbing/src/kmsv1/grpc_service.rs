//! `envelope/grpc_service.go`: the client of a KMS v1beta1 plugin on a unix
//! socket. The connection is the KMS v2 one ([`Connection`]).

use kubernetes_rs_common::storage_value::Error;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tonic::transport::Channel;
use tonic::Request;

use super::api::key_management_service_client::KeyManagementServiceClient;
use super::{api, Service};
use crate::kmsv2::grpc_service::{rpc_error, until, Connection};

/// `kmsapiVersion`.
const KMS_API_VERSION: &str = "v1beta1";

/// `gRPCService`.
pub struct GrpcService {
    connection: Connection,
    call_timeout: Duration,
    /// Held across the `Version` call, so that one caller makes it.
    version_checked: Arc<Mutex<bool>>,
}

/// `checkAPIVersion`.
async fn check_api_version(
    client: &mut KeyManagementServiceClient<Channel>,
    checked: &Mutex<bool>,
    deadline: Instant,
) -> Result<(), Error> {
    let mut checked = checked.lock().await;
    if *checked {
        return Ok(());
    }
    let request = Request::new(api::VersionRequest {
        version: KMS_API_VERSION.to_string(),
    });
    let response = until(deadline, client.version(request))
        .await
        .map_err(|status| {
            Error::new(format!(
                "failed get version from remote KMS provider: {}",
                rpc_error(&status)
            ))
        })?;
    if response.version != KMS_API_VERSION {
        return Err(Error::new(format!(
            "KMS provider api version {} is not supported, only {KMS_API_VERSION} is supported now",
            response.version
        )));
    }
    *checked = true;
    tracing::debug!(
        version = %response.version,
        "KMS provider api version verified"
    );
    Ok(())
}

impl GrpcService {
    /// `NewGRPCService`. Does not dial: the plugin may start later.
    pub fn new(endpoint: &str, call_timeout: Duration) -> Result<Self, Error> {
        Ok(Self {
            connection: Connection::new(endpoint)?,
            call_timeout,
            version_checked: Arc::default(),
        })
    }
}

impl Service for GrpcService {
    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error> {
        let mut client = KeyManagementServiceClient::new(self.connection.channel());
        let checked = self.version_checked.clone();
        let timeout = self.call_timeout;
        let request = api::DecryptRequest {
            version: KMS_API_VERSION.to_string(),
            cipher: data.to_vec(),
        };
        self.connection.run(async move {
            let deadline = Instant::now() + timeout;
            check_api_version(&mut client, &checked, deadline).await?;
            until(deadline, client.decrypt(Request::new(request)))
                .await
                .map(|response| response.plain)
                .map_err(|status| rpc_error(&status))
        })
    }

    fn encrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error> {
        let mut client = KeyManagementServiceClient::new(self.connection.channel());
        let checked = self.version_checked.clone();
        let timeout = self.call_timeout;
        let request = api::EncryptRequest {
            version: KMS_API_VERSION.to_string(),
            plain: data.to_vec(),
        };
        self.connection.run(async move {
            let deadline = Instant::now() + timeout;
            check_api_version(&mut client, &checked, deadline).await?;
            until(deadline, client.encrypt(Request::new(request)))
                .await
                .map(|response| response.cipher)
                .map_err(|status| rpc_error(&status))
        })
    }
}
