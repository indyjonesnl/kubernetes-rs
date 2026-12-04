//! `k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1`: the device-plugin gRPC API,
//! generated from `proto/deviceplugin/v1beta1/api.proto` (verbatim copy of
//! `staging/src/k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1/api.proto`), plus
//! the constants from `constants.go` in the same package.

#![allow(
    clippy::result_large_err,
    clippy::large_enum_variant,
    clippy::doc_overindented_list_items
)]

tonic::include_proto!("v1beta1");

/// `Healthy`: the device is healthy.
pub const HEALTHY: &str = "Healthy";
/// `Unhealthy`: the device is unhealthy.
pub const UNHEALTHY: &str = "Unhealthy";
/// `Version`: the API version supported by the kubelet.
pub const VERSION: &str = "v1beta1";
/// `SupportedVersions`: the API versions the kubelet accepts from device plugins.
pub const SUPPORTED_VERSIONS: [&str; 1] = [VERSION];
/// `KubeletPreStartContainerRPCTimeoutInSecs`: timeout for the PreStartContainer RPC.
pub const KUBELET_PRE_START_CONTAINER_RPC_TIMEOUT_SECS: u64 = 30;
