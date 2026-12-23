//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod bootstrap_signer;
mod bootstrap_token_cleaner;
mod cert_authority;
mod certificate_signing_request;
mod csr_approver_recognizers;
mod csr_cleaner;
mod csr_pem;
mod csr_sar_approver;
mod csr_signer_verify;
mod flags_csr_signing;
mod legacy_serviceaccount_token_cleaner;
mod root_ca_cert_publisher;
mod sa_token_api;
mod sa_token_refresher;
mod sa_token_source;
mod serviceaccount;
