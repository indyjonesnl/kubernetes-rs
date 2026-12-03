//! Port of `pkg/kubelet/cm/devicemanager`: the kubelet's device-plugin
//! manager. This first slice holds the in-memory pod -> container ->
//! resource allocation table and its checkpoint representation; the
//! device-plugin gRPC server and endpoint handling are separate slices.

pub mod checkpoint;
pub mod pluginapi;
pub mod pod_devices;
