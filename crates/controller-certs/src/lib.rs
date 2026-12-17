//! Certificates, bootstrap tokens and service accounts: the CSR approver, signer and cleaner, the bootstrap-token signer and cleaner, the root-CA publisher and the ServiceAccount token controllers.
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod bootstrap_signer;
pub mod bootstrap_token_cleaner;
pub mod ca_file_loader;
pub mod cert_authority;
pub mod certificate_signing_request;
pub mod csr_approver_recognizers;
pub mod csr_cleaner;
pub mod csr_sar_approver;
pub mod csr_signer_verify;
pub mod flags_csr_signing;
pub mod legacy_serviceaccount_token_cleaner;
pub mod root_ca_cert_publisher;
pub mod sa_token_api;
pub mod sa_token_refresher;
pub mod sa_token_source;
pub mod serviceaccount;
