//! KMS v2 envelope encryption: a port of
//! `apiserver/pkg/storage/value/encrypt/envelope/kmsv2` (release-1.35).
//!
//! - [`envelope`]     -> `envelope.go`
//! - `cache`          -> `cache.go`
//! - [`grpc_service`] -> `grpc_service.go`
//! - [`metrics`]      -> `envelope/metrics/metrics.go` (the KMS v2 half)
//!
//! [`crate::encryption_config`] builds these for a `kms` provider of
//! `--encryption-provider-config`; the `Status` poll that publishes the write
//! state is [`crate::encryption_kms`].
//!
//! The service is synchronous like the value transformers that call it. Where
//! upstream blocks a goroutine for an RPC, [`grpc_service::GrpcService`] blocks
//! the calling thread, handing the tokio worker off first.
//!
//! Not ported: trace spans, and the request attributes of the level-6 logs
//! (there is no ambient request context here).

mod cache;
pub mod envelope;
pub mod grpc_service;
pub mod metrics;

pub use envelope::{
    generate_transformer, new_envelope_transformer, validate_encrypted_object, validate_key_id,
    State, StateFunc,
};
pub use grpc_service::GrpcService;

use kubernetes_rs_common::storage_value::Error;
use std::collections::HashMap;

/// The plugin API, `k8s.io/kms/apis/v2`.
#[allow(clippy::all)]
pub mod api {
    tonic::include_proto!("v2");
}

/// The stored envelope, `envelope/kmsv2/v2`.
#[allow(clippy::all)]
pub mod types {
    include!(concat!(env!("OUT_DIR"), "/kmsv2types.rs"));
}

pub use api::{EncryptResponse, StatusResponse};

/// `kmsservice.DecryptRequest` (`k8s.io/kms/pkg/service`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecryptRequest {
    pub ciphertext: Vec<u8>,
    pub key_id: String,
    pub annotations: HashMap<String, Vec<u8>>,
}

/// `kmsservice.Service`.
pub trait Service: Send + Sync {
    /// Returns the plaintext of `request.ciphertext`.
    fn decrypt(&self, uid: &str, request: &DecryptRequest) -> Result<Vec<u8>, Error>;
    fn encrypt(&self, uid: &str, plaintext: &[u8]) -> Result<EncryptResponse, Error>;
    fn status(&self) -> Result<StatusResponse, Error>;
}
