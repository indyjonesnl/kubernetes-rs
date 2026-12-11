//! Port of `pkg/kubelet/cm/devicemanager/endpoint.go`: an `endpoint` maps to a
//! single registered device plugin and manages the gRPC calls to it. The
//! `ListAndWatch` loop that feeds device state into the manager lives in the
//! plugin client (`plugin::PluginClient::run`), as upstream.

use super::plugin::DevicePlugin;
use super::pluginapi::device_plugin_client::DevicePluginClient;
use super::pluginapi::{
    AllocateRequest, AllocateResponse, ContainerAllocateRequest,
    ContainerPreferredAllocationRequest, PreStartContainerRequest, PreStartContainerResponse,
    PreferredAllocationRequest, PreferredAllocationResponse,
    KUBELET_PRE_START_CONTAINER_RPC_TIMEOUT_SECS,
};
use async_trait::async_trait;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tonic::transport::Channel;

/// `endpointStopGracePeriod` (`types.go`): how long a stopped endpoint stays
/// cached after its device plugin fails, covering the time gap for the
/// capacity change to take effect.
pub const ENDPOINT_STOP_GRACE_PERIOD: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, thiserror::Error)]
pub enum EndpointError {
    /// `errEndpointStopped` (`types.go`): "endpoint %v has been stopped".
    #[error("endpoint {0} has been stopped")]
    Stopped(String),
    #[error(transparent)]
    Rpc(#[from] tonic::Status),
}

/// `endpoint` interface.
#[async_trait]
pub trait Endpoint: Send + Sync {
    async fn get_preferred_allocation(
        &self,
        available: &[String],
        must_include: &[String],
        size: i32,
    ) -> Result<PreferredAllocationResponse, EndpointError>;
    async fn allocate(&self, devs: &[String]) -> Result<AllocateResponse, EndpointError>;
    async fn pre_start_container(
        &self,
        devs: &[String],
    ) -> Result<PreStartContainerResponse, EndpointError>;
    /// `setStopTime`; `None` is Go's zero `time.Time` (not stopped).
    fn set_stop_time(&self, t: Option<Instant>);
    fn is_stopped(&self) -> bool;
    fn stop_grace_period_expired(&self) -> bool;
}

/// `endpointImpl`.
pub struct EndpointImpl {
    resource_name: String,
    api: Option<DevicePluginClient<Channel>>,
    /// `stopTime` guarded by `mutex`.
    stop_time: Mutex<Option<Instant>>,
}

impl EndpointImpl {
    /// `newEndpointImpl`: used during normal device plugin registration.
    pub fn new(p: &dyn DevicePlugin) -> Self {
        Self {
            api: p.api(),
            resource_name: p.resource().to_string(),
            stop_time: Mutex::new(None),
        }
    }

    /// `newStoppedEndpointImpl`: used during kubelet restart, before the actual
    /// device plugin re-registers.
    pub fn new_stopped(resource_name: &str) -> Self {
        Self {
            resource_name: resource_name.to_string(),
            api: None,
            stop_time: Mutex::new(Some(Instant::now())),
        }
    }

    pub fn resource_name(&self) -> &str {
        &self.resource_name
    }

    /// The `isStopped` guard every RPC starts with; yields the stub to call.
    #[allow(clippy::result_large_err)] // tonic::Status is tonic's own error type
    fn live_api(&self) -> Result<DevicePluginClient<Channel>, EndpointError> {
        match (&self.api, self.is_stopped()) {
            (Some(api), false) => Ok(api.clone()),
            _ => Err(EndpointError::Stopped(self.resource_name.clone())),
        }
    }
}

#[async_trait]
impl Endpoint for EndpointImpl {
    fn is_stopped(&self) -> bool {
        self.stop_time.lock().unwrap().is_some()
    }

    fn stop_grace_period_expired(&self) -> bool {
        matches!(*self.stop_time.lock().unwrap(), Some(t) if t.elapsed() > ENDPOINT_STOP_GRACE_PERIOD)
    }

    fn set_stop_time(&self, t: Option<Instant>) {
        *self.stop_time.lock().unwrap() = t;
    }

    /// `getPreferredAllocation`: issues the GetPreferredAllocation gRPC call.
    async fn get_preferred_allocation(
        &self,
        available: &[String],
        must_include: &[String],
        size: i32,
    ) -> Result<PreferredAllocationResponse, EndpointError> {
        let mut api = self.live_api()?;
        Ok(api
            .get_preferred_allocation(PreferredAllocationRequest {
                container_requests: vec![ContainerPreferredAllocationRequest {
                    available_device_i_ds: available.to_vec(),
                    must_include_device_i_ds: must_include.to_vec(),
                    allocation_size: size,
                }],
            })
            .await?
            .into_inner())
    }

    /// `allocate`: issues the Allocate gRPC call.
    async fn allocate(&self, devs: &[String]) -> Result<AllocateResponse, EndpointError> {
        let mut api = self.live_api()?;
        Ok(api
            .allocate(AllocateRequest {
                container_requests: vec![ContainerAllocateRequest {
                    devices_ids: devs.to_vec(),
                }],
            })
            .await?
            .into_inner())
    }

    /// `preStartContainer`: issues the PreStartContainer gRPC call under the
    /// `KubeletPreStartContainerRPCTimeoutInSecs` deadline.
    async fn pre_start_container(
        &self,
        devs: &[String],
    ) -> Result<PreStartContainerResponse, EndpointError> {
        let mut api = self.live_api()?;
        let mut req = tonic::Request::new(PreStartContainerRequest {
            devices_ids: devs.to_vec(),
        });
        req.set_timeout(Duration::from_secs(
            KUBELET_PRE_START_CONTAINER_RPC_TIMEOUT_SECS,
        ));
        Ok(api.pre_start_container(req).await?.into_inner())
    }
}
