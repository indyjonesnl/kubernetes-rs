//! KMS v1 envelope encryption: a port of
//! `apiserver/pkg/storage/value/encrypt/envelope` (release-1.35). Deprecated
//! upstream and behind the `KMSv1` feature gate.
//!
//! - [`envelope`]     -> `envelope.go`
//! - [`grpc_service`] -> `grpc_service.go`
//!
//! Its metrics are in [`crate::kmsv2::metrics`], the plugin's health probe in
//! [`crate::encryption_kms`].

pub mod envelope;
pub mod grpc_service;

pub use envelope::new_envelope_transformer;
pub use grpc_service::GrpcService;

use kubernetes_rs_common::storage_value::Error;

/// The plugin API, `k8s.io/kms/apis/v1beta1`.
#[allow(clippy::all)]
pub mod api {
    tonic::include_proto!("v1beta1");
}

/// `envelope.Service`.
pub trait Service: Send + Sync {
    fn encrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error>;
    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error>;
}
