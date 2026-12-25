//! Port of `pkg/kubelet/cm/devicemanager`: the kubelet's device-plugin
//! manager. This first slice holds the in-memory pod -> container ->
//! resource allocation table and its checkpoint representation; the
//! device-plugin gRPC API, plugin client and endpoint live in `pluginapi`,
//! `plugin` and `endpoint`; `server` is the Registration gRPC server; `manager`
//! holds the device registry.

pub mod checkpoint;
pub mod endpoint;
pub mod manager;
pub mod plugin;
pub mod pluginapi;
pub mod pod_devices;
pub mod server;
