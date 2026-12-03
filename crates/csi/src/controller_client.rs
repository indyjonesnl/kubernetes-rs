//! The CSI Controller-service client, in the role of the gRPC half of
//! kubernetes-csi/external-provisioner (`pkg/controller/controller.go`) and
//! external-snapshotter: `CreateVolume` (with `VolumeContentSource`),
//! `DeleteVolume`, `CreateSnapshot`, `DeleteSnapshot`, preceded by the
//! driver-capability gates upstream applies.
//!
//! Upstream citations (external-provisioner `master`, read verbatim):
//! - `checkDriverCapabilities` (`controller.go:449-483`): the capability gates.
//! - `checkError` (`controller.go:2036-2073`): gRPC code -> provisioning state.
//! - `GetDriverCapabilities` (`controller.go:331-348`): `GetPluginCapabilities`
//!   + `ControllerGetCapabilities`, each under its own timeout.
//! - `--timeout` default `10s` (`cmd/csi-provisioner/csi-provisioner.go:89`),
//!   applied per operation with `context.WithTimeout` (`controller.go:878`,
//!   `:1445`).
//!
//! Scope: the wire client only. The provisioning loop (PVC -> request,
//! capacity re-check, orphan cleanup) is separate work.

use crate::{normalize_endpoint, proto};
use hyper_util::rt::TokioIo;
use proto::controller_client::ControllerClient;
use proto::controller_service_capability::rpc::Type as ControllerRpc;
use proto::group_controller_client::GroupControllerClient;
use proto::group_controller_service_capability::rpc::Type as GroupControllerRpc;
use proto::identity_client::IdentityClient;
use proto::plugin_capability::service::Type as PluginService;
use proto::{
    ControllerExpandVolumeRequest, ControllerExpandVolumeResponse, ControllerModifyVolumeRequest,
    CreateVolumeGroupSnapshotRequest, DeleteVolumeGroupSnapshotRequest,
    GetVolumeGroupSnapshotRequest, GroupControllerGetCapabilitiesRequest, VolumeGroupSnapshot,
};
use proto::{
    ControllerGetCapabilitiesRequest, ControllerPublishVolumeRequest,
    ControllerUnpublishVolumeRequest, CreateSnapshotRequest, CreateVolumeRequest,
    DeleteSnapshotRequest, DeleteVolumeRequest, GetCapacityRequest, GetPluginCapabilitiesRequest,
    GetPluginInfoRequest, ListSnapshotsRequest, ListSnapshotsResponse, ListVolumesRequest,
    ProbeRequest, Snapshot, ValidateVolumeCapabilitiesRequest, ValidateVolumeCapabilitiesResponse,
    Volume,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::Duration;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

/// Maximum gRPC message size the controller client will decode, 16 MiB.
///
/// tonic's default decode limit is 4 MiB, the same as grpc-go's default
/// receive limit, so a large `ListVolumes` page from a driver with many
/// volumes would fail with `OutOfRange`. 16 MiB mirrors `maxMsgSize` in
/// staging/src/k8s.io/cri-client/pkg/utils.go (applied through
/// `grpc.MaxCallRecvMsgSize` in remote_runtime.go:98) and PR #4843 for the
/// CRI client. Deviation: the csi-lib-utils `connection` package (the
/// external-provisioner's dialer) is not present on this machine, so this
/// limit is not cited from CSI sidecar source.
pub const MAX_MSG_SIZE: usize = 16 * 1024 * 1024;

fn controller_client(ch: Channel) -> ControllerClient<Channel> {
    ControllerClient::new(ch).max_decoding_message_size(MAX_MSG_SIZE)
}

fn group_controller_client(ch: Channel) -> GroupControllerClient<Channel> {
    GroupControllerClient::new(ch).max_decoding_message_size(MAX_MSG_SIZE)
}

fn identity_client(ch: Channel) -> IdentityClient<Channel> {
    IdentityClient::new(ch).max_decoding_message_size(MAX_MSG_SIZE)
}

fn node_client(ch: Channel) -> proto::node_client::NodeClient<Channel> {
    proto::node_client::NodeClient::new(ch).max_decoding_message_size(MAX_MSG_SIZE)
}

/// `--timeout` default of external-provisioner.
pub const DEFAULT_OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

/// `--timeout` default of external-attacher (`cmd/csi-attacher/main.go`:
/// `flag.Duration("timeout", 15*time.Second, ..)`), also the per-probe timeout
/// it passes to `rpc.ProbeForever`.
pub const DEFAULT_ATTACHER_TIMEOUT: Duration = Duration::from_secs(15);

/// external-attacher `csiTimeout = time.Second` ("Default timeout of short CSI
/// calls like GetPluginInfo"): the context `rpc.GetDriverName` runs under.
pub const ATTACHER_DRIVER_NAME_TIMEOUT: Duration = Duration::from_secs(1);

/// `controller.ProvisioningState` (sig-storage-lib-external-provisioner).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProvisioningState {
    /// The operation may still be running or partly done: retry, never clean up.
    InBackground,
    /// Give up on this node; the scheduler may pick another.
    Reschedule,
    /// The operation is known not to be in progress.
    Finished,
    /// Nothing was attempted (a local failure before the RPC).
    NoChange,
}

/// Port of `checkError` (`controller.go:2036-2073`).
///
/// Only a gRPC status reaches here; a non-gRPC error is handled by
/// [`ControllerError::provisioning_state`].
pub fn provisioning_state(status: &tonic::Status, may_reschedule: bool) -> ProvisioningState {
    use tonic::Code::*;
    match status.code() {
        // CSI: operation not pending, "Unable to provision in
        // `accessible_topology`". May succeed on another node.
        ResourceExhausted => {
            if may_reschedule {
                ProvisioningState::Reschedule
            } else {
                ProvisioningState::Finished
            }
        }
        // The previous call may still be in progress.
        Cancelled | DeadlineExceeded | Unavailable | Aborted => ProvisioningState::InBackground,
        // Provisioning either did not start or failed: not in progress.
        _ => ProvisioningState::Finished,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ControllerError {
    /// A `checkDriverCapabilities` failure; no RPC was sent.
    #[error("{0}")]
    UnsupportedCapability(String),
    /// A request rejected locally; no RPC was sent.
    #[error("{0}")]
    InvalidArgument(String),
    /// The driver answered with something the spec forbids.
    #[error("{0}")]
    InvalidResponse(String),
    #[error("{}", .0.message())]
    Grpc(Box<tonic::Status>),
}

impl ControllerError {
    pub fn status(&self) -> Option<&tonic::Status> {
        match self {
            ControllerError::Grpc(s) => Some(s),
            _ => None,
        }
    }

    /// The provisioning state this error implies. Failures before any RPC
    /// leave nothing to clean up (`ProvisioningNoChange`); a malformed driver
    /// answer is treated like `checkError`'s non-gRPC branch
    /// (`controller.go:2041-2046`): be on the safe side, assume in progress.
    pub fn provisioning_state(&self, may_reschedule: bool) -> ProvisioningState {
        match self {
            ControllerError::Grpc(s) => provisioning_state(s, may_reschedule),
            ControllerError::InvalidResponse(_) => ProvisioningState::InBackground,
            ControllerError::UnsupportedCapability(_) | ControllerError::InvalidArgument(_) => {
                ProvisioningState::NoChange
            }
        }
    }
}

/// What the driver reports (`rpc.PluginCapabilitySet` / `ControllerCapabilitySet`).
#[derive(Clone, Debug, Default)]
pub struct DriverCapabilities {
    pub plugin: HashSet<PluginService>,
    pub controller: HashSet<ControllerRpc>,
}

impl DriverCapabilities {
    /// `SupportsTopology`: `VOLUME_ACCESSIBILITY_CONSTRAINTS`.
    pub fn supports_topology(&self) -> bool {
        self.plugin
            .contains(&PluginService::VolumeAccessibilityConstraints)
    }
}

/// `requiredCapabilities` (`controller.go`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RequiredCapabilities {
    pub snapshot: bool,
    pub clone: bool,
    pub modify_volume: bool,
}

impl RequiredCapabilities {
    /// What a `CreateVolumeRequest` needs beyond plain create/delete: a
    /// snapshot source needs `CREATE_DELETE_SNAPSHOT`, a volume source needs
    /// `CLONE_VOLUME` (`getSnapshotSource` / `getPVCSource`), and mutable
    /// parameters (a VolumeAttributesClass) need `MODIFY_VOLUME`.
    pub fn for_request(req: &CreateVolumeRequest) -> Self {
        let mut rc = Self::default();
        match req
            .volume_content_source
            .as_ref()
            .and_then(|s| s.r#type.as_ref())
        {
            Some(proto::volume_content_source::Type::Snapshot(_)) => rc.snapshot = true,
            Some(proto::volume_content_source::Type::Volume(_)) => rc.clone = true,
            None => {}
        }
        rc.modify_volume = !req.mutable_parameters.is_empty();
        rc
    }
}

/// Port of `checkDriverCapabilities` (`controller.go:449-483`), messages verbatim.
pub fn check_driver_capabilities(
    caps: &DriverCapabilities,
    rc: &RequiredCapabilities,
) -> Result<(), ControllerError> {
    let unsupported = |m: &str| Err(ControllerError::UnsupportedCapability(m.to_string()));
    if !caps.plugin.contains(&PluginService::ControllerService) {
        return unsupported(
            "CSI driver does not support dynamic provisioning: plugin CONTROLLER_SERVICE capability is not reported",
        );
    }
    if !caps.controller.contains(&ControllerRpc::CreateDeleteVolume) {
        return unsupported(
            "CSI driver does not support dynamic provisioning: controller CREATE_DELETE_VOLUME capability is not reported",
        );
    }
    if rc.snapshot
        && !caps
            .controller
            .contains(&ControllerRpc::CreateDeleteSnapshot)
    {
        return unsupported(
            "CSI driver does not support snapshot restore: controller CREATE_DELETE_SNAPSHOT capability is not reported",
        );
    }
    if rc.clone && !caps.controller.contains(&ControllerRpc::CloneVolume) {
        return unsupported(
            "CSI driver does not support clone operations: controller CLONE_VOLUME capability is not reported",
        );
    }
    if rc.modify_volume && !caps.controller.contains(&ControllerRpc::ModifyVolume) {
        return unsupported(
            "CSI driver does not support VolumeAttributesClass: controller MODIFY_VOLUME capability is not reported",
        );
    }
    Ok(())
}

pub struct CsiControllerClient {
    endpoint: PathBuf,
    timeout: Duration,
    /// Own timeout for `GetPluginInfo`; unset means `timeout` (external-provisioner
    /// passes `--timeout` to `GetDriverName`, external-attacher uses `csiTimeout`).
    driver_name_timeout: Option<Duration>,
}

impl CsiControllerClient {
    pub fn with_endpoint(endpoint: impl Into<PathBuf>) -> Self {
        Self {
            endpoint: endpoint.into(),
            timeout: DEFAULT_OPERATION_TIMEOUT,
            driver_name_timeout: None,
        }
    }

    /// Separate timeout for `GetDriverName` ([`ATTACHER_DRIVER_NAME_TIMEOUT`]
    /// for the attacher).
    pub fn with_driver_name_timeout(mut self, timeout: Duration) -> Self {
        self.driver_name_timeout = Some(timeout);
        self
    }

    /// Per-operation timeout (`--timeout`, default [`DEFAULT_OPERATION_TIMEOUT`]).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Lazily dial the driver's unix socket (same connector as the Node client).
    fn channel(&self) -> Result<Channel, ControllerError> {
        let path = normalize_endpoint(&self.endpoint);
        let endpoint = Endpoint::try_from("http://[::]:50051")
            .map_err(|e| ControllerError::InvalidArgument(format!("invalid CSI endpoint: {e}")))?;
        Ok(
            endpoint.connect_with_connector_lazy(service_fn(move |_: Uri| {
                let path = path.clone();
                async move {
                    let stream = tokio::net::UnixStream::connect(path).await?;
                    Ok::<_, std::io::Error>(TokioIo::new(stream))
                }
            })),
        )
    }

    /// One operation under its own timeout (`context.WithTimeout(.., p.timeout)`),
    /// a timeout surfacing as the `DeadlineExceeded` status Go's context yields.
    async fn call<T>(
        &self,
        fut: impl std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    ) -> Result<T, ControllerError> {
        self.call_within(self.timeout, fut).await
    }

    async fn call_within<T>(
        &self,
        timeout: Duration,
        fut: impl std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    ) -> Result<T, ControllerError> {
        match tokio::time::timeout(timeout, fut).await {
            Ok(r) => r
                .map(|r| r.into_inner())
                .map_err(|s| ControllerError::Grpc(Box::new(s))),
            Err(_) => Err(ControllerError::Grpc(Box::new(
                tonic::Status::deadline_exceeded("context deadline exceeded"),
            ))),
        }
    }

    /// `rpc.GetDriverName` (csi-lib-utils `rpc/common.go`): the driver's
    /// `GetPluginInfo` name, which sidecars compare to the provisioner /
    /// attacher name before sending controller RPCs. An empty name is an error.
    pub async fn get_driver_name(&self) -> Result<String, ControllerError> {
        let resp = self
            .call_within(
                self.driver_name_timeout.unwrap_or(self.timeout),
                IdentityClient::new(self.channel()?).get_plugin_info(GetPluginInfoRequest {}),
            )
            .await?;
        if resp.name.is_empty() {
            return Err(ControllerError::InvalidResponse(
                "driver name is empty".into(),
            ));
        }
        Ok(resp.name)
    }

    /// One `Probe` (csi-lib-utils `rpc.ProbeForever` loop body): `ready` unset
    /// means ready (CSI spec: "If not set, the CO SHALL treat the plugin as
    /// ready").
    pub async fn probe(&self) -> Result<bool, ControllerError> {
        let resp = self
            .call(IdentityClient::new(self.channel()?).probe(ProbeRequest {}))
            .await?;
        Ok(resp.ready.unwrap_or(true))
    }

    /// `rpc.ProbeForever` (csi-lib-utils `rpc/common.go`): probe every
    /// `interval` (`probeInterval = 1s`), each under the per-call timeout, until
    /// the driver reports ready. Only `ready=false` and a `DeadlineExceeded`
    /// status are retried; any other error (including `Unimplemented`) fails
    /// with "CSI driver probe failed", as upstream.
    pub async fn probe_forever(&self, interval: Duration) -> Result<(), ControllerError> {
        // `time.NewTicker(probeInterval)` is created before the first probe and
        // the first tick arrives one interval later; a tick that came due while
        // a (slow) probe ran is pending and consumed at once (Go's ticker
        // channel holds one tick, further missed ticks are dropped).
        let mut next = tokio::time::Instant::now() + interval;
        loop {
            match self.probe().await {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(ControllerError::Grpc(s)) if s.code() == tonic::Code::DeadlineExceeded => {}
                Err(e) => {
                    return Err(ControllerError::InvalidResponse(format!(
                        "CSI driver probe failed: {e}"
                    )))
                }
            }
            tokio::time::sleep_until(next).await;
            let now = tokio::time::Instant::now();
            while next <= now {
                next += interval;
            }
        }
    }

    /// Readiness + identity gate a sidecar runs once at start-up, before its
    /// first controller RPC (external-provisioner `csi-provisioner.go` /
    /// csi-attacher `main.go`: `rpc.ProbeForever`, then `rpc.GetDriverName`
    /// compared to `--provisioner` / the attacher name; failure is fatal).
    /// A driver without `Probe` / `GetPluginInfo` is an error, as upstream.
    pub async fn verify_driver(&self, expected_name: &str) -> Result<(), ControllerError> {
        self.probe_forever(Duration::from_secs(1)).await?;
        let name = self.get_driver_name().await?;
        if name != expected_name {
            return Err(ControllerError::InvalidArgument(format!(
                "CSI driver name {name:?} does not match {expected_name:?}"
            )));
        }
        Ok(())
    }

    /// Port of `GetNodeInfo` (external-provisioner `controller.go:350-355`):
    /// `NodeGetInfo` on the driver's socket, used by `--node-deployment`.
    pub async fn get_node_info(&self) -> Result<proto::NodeGetInfoResponse, ControllerError> {
        self.call(node_client(self.channel()?).node_get_info(proto::NodeGetInfoRequest {}))
            .await
    }

    /// Port of `GetDriverCapabilities` (`controller.go:331-348`) with
    /// `rpc.GetPluginCapabilities` / `rpc.GetControllerCapabilities`
    /// (csi-lib-utils `rpc/common.go`): only supported capabilities are kept.
    pub async fn get_driver_capabilities(&self) -> Result<DriverCapabilities, ControllerError> {
        let ch = self.channel()?;
        let plugin = self
            .call(
                identity_client(ch.clone())
                    .get_plugin_capabilities(GetPluginCapabilitiesRequest {}),
            )
            .await?;
        let controller = self
            .call(
                controller_client(ch)
                    .controller_get_capabilities(ControllerGetCapabilitiesRequest {}),
            )
            .await?;
        let mut caps = DriverCapabilities::default();
        for c in plugin.capabilities {
            if let Some(proto::plugin_capability::Type::Service(s)) = c.r#type {
                if let Ok(t) = PluginService::try_from(s.r#type) {
                    caps.plugin.insert(t);
                }
            }
        }
        for c in controller.capabilities {
            if let Some(proto::controller_service_capability::Type::Rpc(r)) = c.r#type {
                if let Ok(t) = ControllerRpc::try_from(r.r#type) {
                    caps.controller.insert(t);
                }
            }
        }
        Ok(caps)
    }

    /// `CreateVolume` (`controller.go:878-880`), after `checkDriverCapabilities`.
    /// `VolumeContentSource` selects snapshot restore / clone.
    pub async fn create_volume(&self, req: CreateVolumeRequest) -> Result<Volume, ControllerError> {
        // CSI spec: `name` and `volume_capabilities` are REQUIRED.
        if req.name.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "CreateVolume: name must be set".into(),
            ));
        }
        if req.volume_capabilities.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "CreateVolume: volume_capabilities must be set".into(),
            ));
        }
        let caps = self.get_driver_capabilities().await?;
        check_driver_capabilities(&caps, &RequiredCapabilities::for_request(&req))?;
        let resp = self
            .call(controller_client(self.channel()?).create_volume(req))
            .await?;
        match resp.volume {
            Some(v) if !v.volume_id.is_empty() => Ok(v),
            _ => Err(ControllerError::InvalidResponse(
                "CreateVolume returned no volume or an empty volume_id".into(),
            )),
        }
    }

    /// `DeleteVolume` (`controller.go:1452`). Idempotent per the CSI spec.
    pub async fn delete_volume(&self, req: DeleteVolumeRequest) -> Result<(), ControllerError> {
        if req.volume_id.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "DeleteVolume: volume_id must be set".into(),
            ));
        }
        self.call(controller_client(self.channel()?).delete_volume(req))
            .await
            .map(|_| ())
    }

    /// `cleanupVolume` (`controller.go:2074-2086`): up to `attempts` DeleteVolume
    /// calls, stopping at the first success, returning the last error.
    pub async fn delete_volume_with_retries(
        &self,
        req: DeleteVolumeRequest,
        attempts: usize,
    ) -> Result<(), ControllerError> {
        // One `context.WithTimeout(ctx, p.timeout)` (:2077) spans every
        // attempt; past the deadline the Go calls fail immediately, i.e. the
        // result is the DeadlineExceeded status.
        let run = async {
            let mut last = None;
            for _ in 0..attempts {
                if req.volume_id.is_empty() {
                    return Err(ControllerError::InvalidArgument(
                        "DeleteVolume: volume_id must be set".into(),
                    ));
                }
                let mut client = controller_client(self.channel()?);
                match client.delete_volume(req.clone()).await {
                    Ok(_) => return Ok(()),
                    Err(s) => last = Some(ControllerError::Grpc(Box::new(s))),
                }
            }
            last.map_or(Ok(()), Err)
        };
        match tokio::time::timeout(self.timeout, run).await {
            Ok(r) => r,
            Err(_) => Err(ControllerError::Grpc(Box::new(
                tonic::Status::deadline_exceeded("context deadline exceeded"),
            ))),
        }
    }

    /// `ControllerPublishVolume` as external-attacher's `attacher.Attach`
    /// (`pkg/attacher/attacher.go:57-72`): the request is sent as given and
    /// `rsp.PublishContext` is returned. No capability gate here -- the
    /// attacher picks its handler from `PUBLISH_UNPUBLISH_VOLUME` before any
    /// call is made (`cmd/csi-attacher/main.go:231-261`).
    pub async fn controller_publish_volume(
        &self,
        req: ControllerPublishVolumeRequest,
    ) -> Result<HashMap<String, String>, ControllerError> {
        let resp = self
            .call(controller_client(self.channel()?).controller_publish_volume(req))
            .await?;
        Ok(resp.publish_context)
    }

    /// `ControllerUnpublishVolume` as `attacher.Detach`
    /// (`pkg/attacher/attacher.go:74-83`). Idempotent per the CSI spec.
    pub async fn controller_unpublish_volume(
        &self,
        req: ControllerUnpublishVolumeRequest,
    ) -> Result<(), ControllerError> {
        self.call(controller_client(self.channel()?).controller_unpublish_volume(req))
            .await
            .map(|_| ())
    }

    /// `GetCapacity` (external-provisioner `controller.go:1676-1684`'s
    /// `p.csiClient.GetCapacity`): the driver's `AvailableCapacity` in bytes.
    pub async fn get_capacity(&self, req: GetCapacityRequest) -> Result<i64, ControllerError> {
        self.get_capacity_response(req)
            .await
            .map(|r| r.available_capacity)
    }

    /// `GetCapacity` returning the whole response: the capacity controller
    /// (external-provisioner `pkg/capacity/capacity.go:606-614`) publishes
    /// `AvailableCapacity` as `Capacity` and the optional `MaximumVolumeSize`
    /// (`None` when the driver leaves the `Int64Value` unset).
    pub async fn get_capacity_response(
        &self,
        req: GetCapacityRequest,
    ) -> Result<crate::proto::GetCapacityResponse, ControllerError> {
        self.call(controller_client(self.channel()?).get_capacity(req))
            .await
    }

    /// `CSIVolumeLister.ListVolumes` (external-attacher `pkg/attacher/lister.go:41-69`):
    /// pages through `ListVolumes` (`StartingToken` / `NextToken`, `MaxEntries`
    /// = `--max-entries`) and returns volume ID -> published node IDs. Entries
    /// without a volume or a status are skipped (`:55-57`). Each page is one
    /// operation under the client timeout; an error fails the whole listing
    /// (`:50-52`), never yielding a partial map.
    pub async fn list_volumes(
        &self,
        max_entries: i32,
    ) -> Result<HashMap<String, Vec<String>>, ControllerError> {
        let mut published = HashMap::new();
        let mut token = String::new();
        loop {
            let resp = self
                .call(
                    controller_client(self.channel()?).list_volumes(ListVolumesRequest {
                        starting_token: token,
                        max_entries,
                    }),
                )
                .await
                .map_err(|e| match e {
                    ControllerError::Grpc(s) => {
                        ControllerError::Grpc(Box::new(tonic::Status::new(
                            s.code(),
                            format!("failed to list volumes: {}", s.message()),
                        )))
                    }
                    other => other,
                })?;
            for e in resp.entries {
                let (Some(volume), Some(status)) = (e.volume, e.status) else {
                    continue;
                };
                published.insert(volume.volume_id, status.published_node_ids);
            }
            token = resp.next_token;
            if token.is_empty() {
                break;
            }
        }
        Ok(published)
    }

    /// `CreateSnapshot`, gated on `CREATE_DELETE_SNAPSHOT` (external-snapshotter).
    pub async fn create_snapshot(
        &self,
        req: CreateSnapshotRequest,
    ) -> Result<Snapshot, ControllerError> {
        if req.source_volume_id.is_empty() || req.name.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "CreateSnapshot: source_volume_id and name must be set".into(),
            ));
        }
        self.require_snapshot().await?;
        let resp = self
            .call(controller_client(self.channel()?).create_snapshot(req))
            .await?;
        match resp.snapshot {
            Some(s) if !s.snapshot_id.is_empty() => Ok(s),
            _ => Err(ControllerError::InvalidResponse(
                "CreateSnapshot returned no snapshot or an empty snapshot_id".into(),
            )),
        }
    }

    /// `DeleteSnapshot`, gated on `CREATE_DELETE_SNAPSHOT`. Idempotent.
    pub async fn delete_snapshot(&self, req: DeleteSnapshotRequest) -> Result<(), ControllerError> {
        if req.snapshot_id.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "DeleteSnapshot: snapshot_id must be set".into(),
            ));
        }
        self.require_snapshot().await?;
        self.call(controller_client(self.channel()?).delete_snapshot(req))
            .await
            .map(|_| ())
    }

    /// `ListSnapshots`, gated on `LIST_SNAPSHOTS`. external-snapshotter's
    /// `GetSnapshotStatus` uses it to retrieve snapshot status, including for
    /// pre-provisioned snapshots identified by `snapshot_id`.
    pub async fn list_snapshots(
        &self,
        req: ListSnapshotsRequest,
    ) -> Result<ListSnapshotsResponse, ControllerError> {
        let caps = self.get_driver_capabilities().await?;
        if !caps.plugin.contains(&PluginService::ControllerService)
            || !caps.controller.contains(&ControllerRpc::ListSnapshots)
        {
            return Err(ControllerError::UnsupportedCapability(
                "CSI driver does not support listing snapshots: controller LIST_SNAPSHOTS capability is not reported".into(),
            ));
        }
        self.call(ControllerClient::new(self.channel()?).list_snapshots(req))
            .await
    }

    /// `ValidateVolumeCapabilities` (CSI spec). Not invoked by the 1.35 kubelet
    /// or attach/detach path; provided for completeness. `volume_id` and at
    /// least one capability are REQUIRED. Returns the response so the caller can
    /// tell `confirmed` from a `message` explaining the mismatch.
    pub async fn validate_volume_capabilities(
        &self,
        req: ValidateVolumeCapabilitiesRequest,
    ) -> Result<ValidateVolumeCapabilitiesResponse, ControllerError> {
        if req.volume_id.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "ValidateVolumeCapabilities: volume_id must be set".into(),
            ));
        }
        if req.volume_capabilities.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "ValidateVolumeCapabilities: volume_capabilities must be set".into(),
            ));
        }
        self.call(ControllerClient::new(self.channel()?).validate_volume_capabilities(req))
            .await
    }

    /// `ControllerExpandVolume`, gated on the controller service and
    /// `EXPAND_VOLUME` (external-resizer `csi_resizer.go` `Resize` checks
    /// `supportsControllerResize` before calling `client.Expand`). Returns the
    /// response so the caller can read `node_expansion_required`.
    pub async fn controller_expand_volume(
        &self,
        req: ControllerExpandVolumeRequest,
    ) -> Result<ControllerExpandVolumeResponse, ControllerError> {
        if req.volume_id.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "ControllerExpandVolume: volume_id must be set".into(),
            ));
        }
        if req.capacity_range.is_none() {
            return Err(ControllerError::InvalidArgument(
                "ControllerExpandVolume: capacity_range must be set".into(),
            ));
        }
        let caps = self.get_driver_capabilities().await?;
        if !caps.plugin.contains(&PluginService::ControllerService)
            || !caps.controller.contains(&ControllerRpc::ExpandVolume)
        {
            return Err(ControllerError::UnsupportedCapability(
                "CSI driver does not support volume expansion: controller EXPAND_VOLUME capability is not reported".into(),
            ));
        }
        self.call(controller_client(self.channel()?).controller_expand_volume(req))
            .await
    }

    /// `ControllerModifyVolume` (CSI spec; csi.pb.go:2852), gated on the
    /// controller service and `MODIFY_VOLUME`, as external-resizer's
    /// `csi_resizer.go` `Modify` is (it only issues the call for a driver that
    /// reports the capability, `supportsControllerModify`). `volume_id` and
    /// `mutable_parameters` are REQUIRED by the spec; secrets are optional.
    pub async fn controller_modify_volume(
        &self,
        req: ControllerModifyVolumeRequest,
    ) -> Result<(), ControllerError> {
        if req.volume_id.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "ControllerModifyVolume: volume_id must be set".into(),
            ));
        }
        if req.mutable_parameters.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "ControllerModifyVolume: mutable_parameters must be set".into(),
            ));
        }
        let caps = self.get_driver_capabilities().await?;
        if !caps.plugin.contains(&PluginService::ControllerService)
            || !caps.controller.contains(&ControllerRpc::ModifyVolume)
        {
            return Err(ControllerError::UnsupportedCapability(
                "CSI driver does not support volume modification: controller MODIFY_VOLUME capability is not reported".into(),
            ));
        }
        self.call(controller_client(self.channel()?).controller_modify_volume(req))
            .await
            .map(|_| ())
    }

    /// `CreateVolumeGroupSnapshot` (external-snapshotter group snapshotter).
    pub async fn create_volume_group_snapshot(
        &self,
        req: CreateVolumeGroupSnapshotRequest,
    ) -> Result<VolumeGroupSnapshot, ControllerError> {
        if req.name.is_empty() || req.source_volume_ids.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "CreateVolumeGroupSnapshot: name and source_volume_ids must be set".into(),
            ));
        }
        self.require_group_snapshot().await?;
        let resp = self
            .call(group_controller_client(self.channel()?).create_volume_group_snapshot(req))
            .await?;
        match resp.group_snapshot {
            Some(g) if !g.group_snapshot_id.is_empty() => Ok(g),
            _ => Err(ControllerError::InvalidResponse(
                "CreateVolumeGroupSnapshot returned no group_snapshot or an empty group_snapshot_id".into(),
            )),
        }
    }

    /// `DeleteVolumeGroupSnapshot`. Idempotent.
    pub async fn delete_volume_group_snapshot(
        &self,
        req: DeleteVolumeGroupSnapshotRequest,
    ) -> Result<(), ControllerError> {
        if req.group_snapshot_id.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "DeleteVolumeGroupSnapshot: group_snapshot_id must be set".into(),
            ));
        }
        self.require_group_snapshot().await?;
        self.call(group_controller_client(self.channel()?).delete_volume_group_snapshot(req))
            .await
            .map(|_| ())
    }

    /// `GetVolumeGroupSnapshot`.
    pub async fn get_volume_group_snapshot(
        &self,
        req: GetVolumeGroupSnapshotRequest,
    ) -> Result<VolumeGroupSnapshot, ControllerError> {
        if req.group_snapshot_id.is_empty() {
            return Err(ControllerError::InvalidArgument(
                "GetVolumeGroupSnapshot: group_snapshot_id must be set".into(),
            ));
        }
        self.require_group_snapshot().await?;
        let resp = self
            .call(group_controller_client(self.channel()?).get_volume_group_snapshot(req))
            .await?;
        resp.group_snapshot.ok_or_else(|| {
            ControllerError::InvalidResponse(
                "GetVolumeGroupSnapshot returned no group_snapshot".into(),
            )
        })
    }

    /// The driver must advertise `GROUP_CONTROLLER_SERVICE` (Identity) and the
    /// group controller `CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT` capability.
    async fn require_group_snapshot(&self) -> Result<(), ControllerError> {
        let caps = self.get_driver_capabilities().await?;
        let unsupported = || {
            ControllerError::UnsupportedCapability(
                "CSI driver does not support volume group snapshots: GROUP_CONTROLLER_SERVICE / CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT capability is not reported".into(),
            )
        };
        if !caps.plugin.contains(&PluginService::GroupControllerService) {
            return Err(unsupported());
        }
        let group = self
            .call(
                group_controller_client(self.channel()?)
                    .group_controller_get_capabilities(GroupControllerGetCapabilitiesRequest {}),
            )
            .await?;
        let ok = group.capabilities.iter().any(|c| {
            matches!(
                &c.r#type,
                Some(proto::group_controller_service_capability::Type::Rpc(r))
                    if GroupControllerRpc::try_from(r.r#type)
                        == Ok(GroupControllerRpc::CreateDeleteGetVolumeGroupSnapshot)
            )
        });
        if ok {
            Ok(())
        } else {
            Err(unsupported())
        }
    }

    async fn require_snapshot(&self) -> Result<(), ControllerError> {
        let caps = self.get_driver_capabilities().await?;
        if !caps.plugin.contains(&PluginService::ControllerService)
            || !caps
                .controller
                .contains(&ControllerRpc::CreateDeleteSnapshot)
        {
            return Err(ControllerError::UnsupportedCapability(
                "CSI driver does not support snapshots: controller CREATE_DELETE_SNAPSHOT capability is not reported".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::proto::controller_server::{Controller, ControllerServer};
    use super::proto::group_controller_server::{GroupController, GroupControllerServer};
    use super::proto::identity_server::{Identity, IdentityServer};
    use super::proto::volume_capability::access_mode::Mode;
    use super::proto::volume_capability::{AccessMode, AccessType, MountVolume};
    use super::proto::volume_content_source::{SnapshotSource, Type as SourceType, VolumeSource};
    use super::proto::*;
    use super::*;
    use std::sync::{Arc, Mutex};
    use tonic::{Request, Response, Status};

    #[derive(Default)]
    struct Recorded {
        create_volume: Vec<CreateVolumeRequest>,
        delete_volume: Vec<DeleteVolumeRequest>,
        create_snapshot: Vec<CreateSnapshotRequest>,
        delete_snapshot: Vec<DeleteSnapshotRequest>,
        list_volumes: Vec<ListVolumesRequest>,
        list_snapshots: Vec<ListSnapshotsRequest>,
        validate: Vec<ValidateVolumeCapabilitiesRequest>,
        expand: Vec<ControllerExpandVolumeRequest>,
        modify: Vec<ControllerModifyVolumeRequest>,
        create_group: Vec<CreateVolumeGroupSnapshotRequest>,
        delete_group: Vec<DeleteVolumeGroupSnapshotRequest>,
        get_group: Vec<GetVolumeGroupSnapshotRequest>,
    }

    #[derive(Clone)]
    struct Fake {
        rec: Arc<Mutex<Recorded>>,
        plugin_caps: Vec<PluginService>,
        ctrl_caps: Vec<ControllerRpc>,
        create_code: Option<tonic::Code>,
        delay: Duration,
        delete_delay: Duration,
        delete_code: Option<tonic::Code>,
        /// `starting_token` -> page served for it.
        list_pages: HashMap<String, ListVolumesResponse>,
        capacity: Option<GetCapacityResponse>,
        group_caps: Vec<GroupControllerRpc>,
        /// `GetPluginInfo` name; `None` answers `Unimplemented`.
        plugin_name: Option<String>,
        /// `Probe` answers, popped front-first; empty answers `Unimplemented`.
        probe_answers: Arc<Mutex<Vec<Option<bool>>>>,
        /// Number of leading `Probe` calls that hang past the client timeout.
        probe_hangs: Arc<Mutex<usize>>,
    }

    impl Fake {
        fn full() -> Self {
            Self {
                rec: Default::default(),
                plugin_caps: vec![PluginService::ControllerService],
                ctrl_caps: vec![
                    ControllerRpc::CreateDeleteVolume,
                    ControllerRpc::CreateDeleteSnapshot,
                    ControllerRpc::CloneVolume,
                    ControllerRpc::ModifyVolume,
                    ControllerRpc::ExpandVolume,
                ],
                create_code: None,
                delay: Duration::ZERO,
                delete_delay: Duration::ZERO,
                delete_code: None,
                list_pages: HashMap::new(),
                capacity: None,
                group_caps: vec![GroupControllerRpc::CreateDeleteGetVolumeGroupSnapshot],
                plugin_name: None,
                probe_answers: Default::default(),
                probe_hangs: Default::default(),
            }
        }
    }

    #[tonic::async_trait]
    impl Identity for Fake {
        async fn get_plugin_info(
            &self,
            _r: Request<GetPluginInfoRequest>,
        ) -> Result<Response<GetPluginInfoResponse>, Status> {
            match &self.plugin_name {
                Some(n) => Ok(Response::new(GetPluginInfoResponse {
                    name: n.clone(),
                    ..Default::default()
                })),
                None => Err(Status::unimplemented("GetPluginInfo")),
            }
        }
        async fn probe(
            &self,
            _r: Request<ProbeRequest>,
        ) -> Result<Response<ProbeResponse>, Status> {
            let hang = {
                let mut h = self.probe_hangs.lock().unwrap();
                let hang = *h > 0;
                *h = h.saturating_sub(1);
                hang
            };
            if hang {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            let mut a = self.probe_answers.lock().unwrap();
            if a.is_empty() {
                return Err(Status::unimplemented("Probe"));
            }
            let ready = a.remove(0);
            Ok(Response::new(ProbeResponse { ready }))
        }
        async fn get_plugin_capabilities(
            &self,
            _r: Request<GetPluginCapabilitiesRequest>,
        ) -> Result<Response<GetPluginCapabilitiesResponse>, Status> {
            Ok(Response::new(GetPluginCapabilitiesResponse {
                capabilities: self
                    .plugin_caps
                    .iter()
                    .map(|t| PluginCapability {
                        r#type: Some(plugin_capability::Type::Service(
                            plugin_capability::Service { r#type: *t as i32 },
                        )),
                    })
                    .collect(),
            }))
        }
    }

    #[tonic::async_trait]
    impl Controller for Fake {
        async fn controller_get_capabilities(
            &self,
            _r: Request<ControllerGetCapabilitiesRequest>,
        ) -> Result<Response<ControllerGetCapabilitiesResponse>, Status> {
            Ok(Response::new(ControllerGetCapabilitiesResponse {
                capabilities: self
                    .ctrl_caps
                    .iter()
                    .map(|t| ControllerServiceCapability {
                        r#type: Some(controller_service_capability::Type::Rpc(
                            controller_service_capability::Rpc { r#type: *t as i32 },
                        )),
                    })
                    .collect(),
            }))
        }
        async fn create_volume(
            &self,
            r: Request<CreateVolumeRequest>,
        ) -> Result<Response<CreateVolumeResponse>, Status> {
            let req = r.into_inner();
            self.rec.lock().unwrap().create_volume.push(req.clone());
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if let Some(c) = self.create_code {
                return Err(Status::new(c, "fake create failure"));
            }
            Ok(Response::new(CreateVolumeResponse {
                volume: Some(Volume {
                    capacity_bytes: req.capacity_range.map_or(0, |c| c.required_bytes),
                    volume_id: "vol-1".into(),
                    content_source: req.volume_content_source,
                    ..Default::default()
                }),
            }))
        }
        async fn delete_volume(
            &self,
            r: Request<DeleteVolumeRequest>,
        ) -> Result<Response<DeleteVolumeResponse>, Status> {
            self.rec.lock().unwrap().delete_volume.push(r.into_inner());
            tokio::time::sleep(self.delete_delay).await;
            if let Some(c) = self.delete_code {
                return Err(Status::new(c, "fake delete failure"));
            }
            Ok(Response::new(DeleteVolumeResponse {}))
        }
        async fn get_capacity(
            &self,
            _r: Request<GetCapacityRequest>,
        ) -> Result<Response<GetCapacityResponse>, Status> {
            self.capacity
                .map(Response::new)
                .ok_or_else(|| Status::unimplemented("not exercised"))
        }
        async fn list_volumes(
            &self,
            r: Request<ListVolumesRequest>,
        ) -> Result<Response<ListVolumesResponse>, Status> {
            self.rec
                .lock()
                .unwrap()
                .list_volumes
                .push(r.get_ref().clone());
            self.list_pages
                .get(&r.get_ref().starting_token)
                .cloned()
                .map(Response::new)
                .ok_or_else(|| Status::aborted("unknown starting_token"))
        }
        async fn controller_publish_volume(
            &self,
            _r: Request<ControllerPublishVolumeRequest>,
        ) -> Result<Response<ControllerPublishVolumeResponse>, Status> {
            Err(Status::unimplemented("not exercised"))
        }
        async fn controller_unpublish_volume(
            &self,
            _r: Request<ControllerUnpublishVolumeRequest>,
        ) -> Result<Response<ControllerUnpublishVolumeResponse>, Status> {
            Err(Status::unimplemented("not exercised"))
        }
        async fn create_snapshot(
            &self,
            r: Request<CreateSnapshotRequest>,
        ) -> Result<Response<CreateSnapshotResponse>, Status> {
            let req = r.into_inner();
            self.rec.lock().unwrap().create_snapshot.push(req.clone());
            Ok(Response::new(CreateSnapshotResponse {
                snapshot: Some(Snapshot {
                    snapshot_id: "snap-1".into(),
                    source_volume_id: req.source_volume_id,
                    ready_to_use: true,
                    ..Default::default()
                }),
            }))
        }
        async fn list_snapshots(
            &self,
            r: Request<ListSnapshotsRequest>,
        ) -> Result<Response<ListSnapshotsResponse>, Status> {
            let req = r.into_inner();
            self.rec.lock().unwrap().list_snapshots.push(req.clone());
            Ok(Response::new(ListSnapshotsResponse {
                entries: vec![list_snapshots_response::Entry {
                    snapshot: Some(Snapshot {
                        snapshot_id: req.snapshot_id,
                        ready_to_use: false,
                        ..Default::default()
                    }),
                }],
                next_token: String::new(),
            }))
        }
        async fn validate_volume_capabilities(
            &self,
            r: Request<ValidateVolumeCapabilitiesRequest>,
        ) -> Result<Response<ValidateVolumeCapabilitiesResponse>, Status> {
            let req = r.into_inner();
            self.rec.lock().unwrap().validate.push(req.clone());
            Ok(Response::new(ValidateVolumeCapabilitiesResponse {
                confirmed: Some(validate_volume_capabilities_response::Confirmed {
                    volume_capabilities: req.volume_capabilities,
                    ..Default::default()
                }),
                message: String::new(),
            }))
        }
        async fn controller_expand_volume(
            &self,
            r: Request<ControllerExpandVolumeRequest>,
        ) -> Result<Response<ControllerExpandVolumeResponse>, Status> {
            let req = r.into_inner();
            self.rec.lock().unwrap().expand.push(req.clone());
            Ok(Response::new(ControllerExpandVolumeResponse {
                capacity_bytes: req.capacity_range.map_or(0, |c| c.required_bytes),
                node_expansion_required: true,
            }))
        }
        async fn controller_modify_volume(
            &self,
            r: Request<ControllerModifyVolumeRequest>,
        ) -> Result<Response<ControllerModifyVolumeResponse>, Status> {
            self.rec.lock().unwrap().modify.push(r.into_inner());
            Ok(Response::new(ControllerModifyVolumeResponse {}))
        }
        async fn delete_snapshot(
            &self,
            r: Request<DeleteSnapshotRequest>,
        ) -> Result<Response<DeleteSnapshotResponse>, Status> {
            self.rec
                .lock()
                .unwrap()
                .delete_snapshot
                .push(r.into_inner());
            Ok(Response::new(DeleteSnapshotResponse {}))
        }
    }

    #[tonic::async_trait]
    impl GroupController for Fake {
        async fn group_controller_get_capabilities(
            &self,
            _r: Request<GroupControllerGetCapabilitiesRequest>,
        ) -> Result<Response<GroupControllerGetCapabilitiesResponse>, Status> {
            Ok(Response::new(GroupControllerGetCapabilitiesResponse {
                capabilities: self
                    .group_caps
                    .iter()
                    .map(|t| GroupControllerServiceCapability {
                        r#type: Some(group_controller_service_capability::Type::Rpc(
                            group_controller_service_capability::Rpc { r#type: *t as i32 },
                        )),
                    })
                    .collect(),
            }))
        }
        async fn create_volume_group_snapshot(
            &self,
            r: Request<CreateVolumeGroupSnapshotRequest>,
        ) -> Result<Response<CreateVolumeGroupSnapshotResponse>, Status> {
            let req = r.into_inner();
            self.rec.lock().unwrap().create_group.push(req.clone());
            Ok(Response::new(CreateVolumeGroupSnapshotResponse {
                group_snapshot: Some(VolumeGroupSnapshot {
                    group_snapshot_id: "group-1".into(),
                    snapshots: req
                        .source_volume_ids
                        .iter()
                        .map(|v| Snapshot {
                            snapshot_id: format!("snap-of-{v}"),
                            source_volume_id: v.clone(),
                            group_snapshot_id: "group-1".into(),
                            ready_to_use: true,
                            ..Default::default()
                        })
                        .collect(),
                    creation_time: None,
                    ready_to_use: true,
                }),
            }))
        }
        async fn delete_volume_group_snapshot(
            &self,
            r: Request<DeleteVolumeGroupSnapshotRequest>,
        ) -> Result<Response<DeleteVolumeGroupSnapshotResponse>, Status> {
            self.rec.lock().unwrap().delete_group.push(r.into_inner());
            Ok(Response::new(DeleteVolumeGroupSnapshotResponse {}))
        }
        async fn get_volume_group_snapshot(
            &self,
            r: Request<GetVolumeGroupSnapshotRequest>,
        ) -> Result<Response<GetVolumeGroupSnapshotResponse>, Status> {
            let req = r.into_inner();
            self.rec.lock().unwrap().get_group.push(req.clone());
            Ok(Response::new(GetVolumeGroupSnapshotResponse {
                group_snapshot: Some(VolumeGroupSnapshot {
                    group_snapshot_id: req.group_snapshot_id,
                    ready_to_use: true,
                    ..Default::default()
                }),
            }))
        }
    }

    fn start(fake: Fake) -> (tempfile::TempDir, CsiControllerClient, Arc<Mutex<Recorded>>) {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("csi.sock");
        let rec = fake.rec.clone();
        let listener = tokio::net::UnixListener::bind(&sock).unwrap();
        let incoming = tokio_stream::wrappers::UnixListenerStream::new(listener);
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(IdentityServer::new(fake.clone()))
                .add_service(ControllerServer::new(fake.clone()))
                .add_service(GroupControllerServer::new(fake))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        (dir, CsiControllerClient::with_endpoint(sock), rec)
    }

    fn cap() -> VolumeCapability {
        VolumeCapability {
            access_type: Some(AccessType::Mount(MountVolume {
                fs_type: "ext4".into(),
                mount_flags: vec!["noatime".into()],
                volume_mount_group: String::new(),
            })),
            access_mode: Some(AccessMode {
                mode: Mode::SingleNodeWriter as i32,
            }),
        }
    }

    fn create_req() -> CreateVolumeRequest {
        CreateVolumeRequest {
            name: "pvc-1234".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 1 << 30,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![cap()],
            parameters: [("type".to_string(), "fast".to_string())].into(),
            secrets: [("k".to_string(), "v".to_string())].into(),
            ..Default::default()
        }
    }

    fn snap_source() -> VolumeContentSource {
        VolumeContentSource {
            r#type: Some(SourceType::Snapshot(SnapshotSource {
                snapshot_id: "snap-9".into(),
            })),
        }
    }

    /// csi-lib-utils `rpc.GetDriverName` / `rpc.ProbeForever`: unset `ready` is
    /// ready, `ready=false` is retried, an empty name is an error.
    #[tokio::test]
    async fn probe_and_driver_name() {
        let mut f = Fake::full();
        f.plugin_name = Some("csi.example.com".into());
        f.probe_answers = Arc::new(Mutex::new(vec![
            Some(false),
            Some(false),
            None,
            Some(true),
            Some(false),
        ]));
        let (_d, client, _rec) = start(f);
        assert_eq!(client.get_driver_name().await.unwrap(), "csi.example.com");
        client
            .probe_forever(Duration::from_millis(5))
            .await
            .expect("ready after two not-ready probes");
        assert!(client.probe().await.unwrap(), "explicit ready=true");
        // Probe Unimplemented fails (upstream only retries DeadlineExceeded).
        let (_d2, c2, _r) = start(Fake::full());
        let err = c2
            .probe_forever(Duration::from_millis(5))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("CSI driver probe failed"), "{err}");
    }

    /// `ProbeForever` retries a `DeadlineExceeded` probe (`probeOnce` timed out)
    /// and returns once the driver answers ready.
    #[tokio::test]
    async fn probe_forever_retries_deadline_exceeded() {
        let mut f = Fake::full();
        f.probe_hangs = Arc::new(Mutex::new(2));
        f.probe_answers = Arc::new(Mutex::new(vec![None]));
        let (_d, client, _rec) = start(f);
        let client = client.with_timeout(Duration::from_millis(50));
        client
            .probe_forever(Duration::from_millis(5))
            .await
            .expect("two timed-out probes are retried, the third is ready");
    }

    #[tokio::test]
    async fn verify_driver_checks_the_name() {
        let ready = || Arc::new(Mutex::new(vec![None, None, None]));
        let mut f = Fake::full();
        f.plugin_name = Some("csi.example.com".into());
        f.probe_answers = ready();
        let (_d, client, _rec) = start(f);
        client.verify_driver("csi.example.com").await.unwrap();
        let err = client.verify_driver("other.example.com").await.unwrap_err();
        assert!(matches!(err, ControllerError::InvalidArgument(_)));
        // GetPluginInfo Unimplemented is an error (rpc.GetDriverName).
        let mut f = Fake::full();
        f.probe_answers = ready();
        let (_d2, c2, _r) = start(f);
        let err = c2.verify_driver("anything").await.unwrap_err();
        assert_eq!(err.status().unwrap().code(), tonic::Code::Unimplemented);
    }

    /// `ListSnapshots` is gated on `LIST_SNAPSHOTS` and sends the request as is.
    #[tokio::test]
    async fn list_snapshots_is_capability_gated() {
        let (_d, client, rec) = start(Fake::full());
        let err = client
            .list_snapshots(ListSnapshotsRequest::default())
            .await
            .unwrap_err();
        assert!(matches!(err, ControllerError::UnsupportedCapability(_)));
        assert!(rec.lock().unwrap().list_snapshots.is_empty());

        let mut f = Fake::full();
        f.ctrl_caps.push(ControllerRpc::ListSnapshots);
        let (_d, client, rec) = start(f);
        let resp = client
            .list_snapshots(ListSnapshotsRequest {
                snapshot_id: "snap-1".into(),
                max_entries: 7,
                starting_token: "tok".into(),
                source_volume_id: "vol-1".into(),
                secrets: [("k".to_string(), "v".to_string())].into(),
            })
            .await
            .unwrap();
        assert_eq!(resp.entries.len(), 1);
        assert_eq!(
            resp.entries[0].snapshot.as_ref().unwrap().snapshot_id,
            "snap-1"
        );
        let sent = rec.lock().unwrap().list_snapshots[0].clone();
        assert_eq!(sent.snapshot_id, "snap-1");
        assert_eq!(sent.max_entries, 7);
        assert_eq!(sent.starting_token, "tok");
        assert_eq!(sent.source_volume_id, "vol-1");
        assert_eq!(sent.secrets.get("k").map(String::as_str), Some("v"));
    }

    #[tokio::test]
    async fn validate_volume_capabilities_requires_id_and_capabilities() {
        let (_d, client, rec) = start(Fake::full());
        let err = client
            .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest::default())
            .await
            .unwrap_err();
        assert!(matches!(err, ControllerError::InvalidArgument(_)));
        let err = client
            .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
                volume_id: "v".into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ControllerError::InvalidArgument(_)));
        assert!(rec.lock().unwrap().validate.is_empty());
        let resp = client
            .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
                volume_id: "v".into(),
                volume_capabilities: vec![VolumeCapability::default()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(resp.confirmed.unwrap().volume_capabilities.len(), 1);
        assert_eq!(rec.lock().unwrap().validate[0].volume_id, "v");
    }

    #[tokio::test]
    async fn create_volume_sends_the_whole_request_and_returns_the_volume() {
        let (_d, client, rec) = start(Fake::full());
        let mut req = create_req();
        req.volume_content_source = Some(snap_source());
        req.accessibility_requirements = Some(TopologyRequirement {
            requisite: vec![Topology {
                segments: [("zone".to_string(), "a".to_string())].into(),
            }],
            preferred: vec![],
        });
        let vol = client.create_volume(req.clone()).await.unwrap();
        assert_eq!(vol.volume_id, "vol-1");
        assert_eq!(vol.capacity_bytes, 1 << 30);
        assert_eq!(vol.content_source, req.volume_content_source);
        assert_eq!(rec.lock().unwrap().create_volume, vec![req]);
    }

    #[tokio::test]
    async fn snapshot_source_needs_create_delete_snapshot_and_sends_no_rpc() {
        let mut f = Fake::full();
        f.ctrl_caps = vec![ControllerRpc::CreateDeleteVolume];
        let (_d, client, rec) = start(f);
        let mut req = create_req();
        req.volume_content_source = Some(snap_source());
        let err = client.create_volume(req).await.unwrap_err();
        assert!(matches!(err, ControllerError::UnsupportedCapability(_)));
        assert_eq!(
            err.to_string(),
            "CSI driver does not support snapshot restore: controller CREATE_DELETE_SNAPSHOT capability is not reported"
        );
        assert!(rec.lock().unwrap().create_volume.is_empty());
    }

    #[tokio::test]
    async fn volume_source_needs_clone_volume() {
        let mut f = Fake::full();
        f.ctrl_caps = vec![ControllerRpc::CreateDeleteVolume];
        let (_d, client, rec) = start(f);
        let mut req = create_req();
        req.volume_content_source = Some(VolumeContentSource {
            r#type: Some(SourceType::Volume(VolumeSource {
                volume_id: "v0".into(),
            })),
        });
        let err = client.create_volume(req).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "CSI driver does not support clone operations: controller CLONE_VOLUME capability is not reported"
        );
        assert!(rec.lock().unwrap().create_volume.is_empty());
    }

    #[tokio::test]
    async fn mutable_parameters_need_modify_volume() {
        let mut f = Fake::full();
        f.ctrl_caps = vec![ControllerRpc::CreateDeleteVolume];
        let (_d, client, _rec) = start(f);
        let mut req = create_req();
        req.mutable_parameters = [("iops".to_string(), "3000".to_string())].into();
        let err = client.create_volume(req).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "CSI driver does not support VolumeAttributesClass: controller MODIFY_VOLUME capability is not reported"
        );
    }

    #[tokio::test]
    async fn driver_without_controller_service_or_create_delete_is_rejected() {
        let mut f = Fake::full();
        f.plugin_caps = vec![];
        let (_d, client, rec) = start(f);
        let err = client.create_volume(create_req()).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "CSI driver does not support dynamic provisioning: plugin CONTROLLER_SERVICE capability is not reported"
        );
        let mut f = Fake::full();
        f.ctrl_caps = vec![];
        let (_d2, client2, _) = start(f);
        let err = client2.create_volume(create_req()).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "CSI driver does not support dynamic provisioning: controller CREATE_DELETE_VOLUME capability is not reported"
        );
        assert!(rec.lock().unwrap().create_volume.is_empty());
    }

    #[tokio::test]
    async fn create_volume_rejects_empty_name_and_capabilities_locally() {
        let (_d, client, rec) = start(Fake::full());
        let mut req = create_req();
        req.name.clear();
        assert!(matches!(
            client.create_volume(req).await.unwrap_err(),
            ControllerError::InvalidArgument(_)
        ));
        let mut req = create_req();
        req.volume_capabilities.clear();
        assert!(matches!(
            client.create_volume(req).await.unwrap_err(),
            ControllerError::InvalidArgument(_)
        ));
        assert!(rec.lock().unwrap().create_volume.is_empty());
    }

    #[test]
    fn provisioning_state_matches_check_error() {
        use tonic::Code::*;
        let st = |c| tonic::Status::new(c, "x");
        assert_eq!(
            provisioning_state(&st(ResourceExhausted), true),
            ProvisioningState::Reschedule
        );
        assert_eq!(
            provisioning_state(&st(ResourceExhausted), false),
            ProvisioningState::Finished
        );
        for c in [Cancelled, DeadlineExceeded, Unavailable, Aborted] {
            assert_eq!(
                provisioning_state(&st(c), true),
                ProvisioningState::InBackground
            );
        }
        for c in [InvalidArgument, NotFound, AlreadyExists, Internal, Unknown] {
            assert_eq!(
                provisioning_state(&st(c), true),
                ProvisioningState::Finished
            );
        }
        let local = ControllerError::UnsupportedCapability("x".into());
        assert_eq!(local.provisioning_state(true), ProvisioningState::NoChange);
    }

    #[tokio::test]
    async fn grpc_failure_keeps_the_status_and_maps_to_a_state() {
        let mut f = Fake::full();
        f.create_code = Some(tonic::Code::ResourceExhausted);
        let (_d, client, _rec) = start(f);
        let err = client.create_volume(create_req()).await.unwrap_err();
        assert_eq!(err.status().unwrap().code(), tonic::Code::ResourceExhausted);
        assert_eq!(err.provisioning_state(true), ProvisioningState::Reschedule);
    }

    #[tokio::test]
    async fn operation_timeout_is_deadline_exceeded_and_in_background() {
        let mut f = Fake::full();
        f.delay = Duration::from_secs(5);
        let (_d, client, _rec) = start(f);
        let client = client.with_timeout(Duration::from_millis(200));
        let err = client.create_volume(create_req()).await.unwrap_err();
        assert_eq!(err.status().unwrap().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(
            err.provisioning_state(false),
            ProvisioningState::InBackground
        );
    }

    #[tokio::test]
    async fn delete_volume_sends_id_and_secrets() {
        let (_d, client, rec) = start(Fake::full());
        let req = DeleteVolumeRequest {
            volume_id: "vol-1".into(),
            secrets: [("k".to_string(), "v".to_string())].into(),
        };
        client.delete_volume(req.clone()).await.unwrap();
        assert_eq!(rec.lock().unwrap().delete_volume, vec![req]);
        assert!(matches!(
            client
                .delete_volume(DeleteVolumeRequest::default())
                .await
                .unwrap_err(),
            ControllerError::InvalidArgument(_)
        ));
    }

    // `cleanupVolume` (controller.go:2074-2086) makes ONE
    // `context.WithTimeout(ctx, p.timeout)` and runs all
    // `deleteVolumeRetryCount` attempts under it: once the deadline passes the
    // remaining attempts fail at once, so a slow driver costs `timeout`, not
    // `attempts * timeout`.
    #[tokio::test]
    async fn delete_volume_retries_share_one_timeout() {
        let mut f = Fake::full();
        f.delete_delay = Duration::from_millis(150);
        f.delete_code = Some(tonic::Code::Internal);
        let (_d, client, rec) = start(f);
        let client = client.with_timeout(Duration::from_millis(400));
        let req = DeleteVolumeRequest {
            volume_id: "vol-1".into(),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let err = client.delete_volume_with_retries(req, 5).await.unwrap_err();
        assert!(
            started.elapsed() < Duration::from_millis(600),
            "took {:?}",
            started.elapsed()
        );
        assert_eq!(err.status().unwrap().code(), tonic::Code::DeadlineExceeded);
        assert!(rec.lock().unwrap().delete_volume.len() < 5);
    }

    #[tokio::test]
    async fn delete_volume_retries_stop_at_first_success_and_try_five_times() {
        let (_d, client, rec) = start(Fake::full());
        let req = DeleteVolumeRequest {
            volume_id: "vol-1".into(),
            ..Default::default()
        };
        client
            .delete_volume_with_retries(req.clone(), 5)
            .await
            .unwrap();
        assert_eq!(rec.lock().unwrap().delete_volume.len(), 1);

        let mut f = Fake::full();
        f.delete_code = Some(tonic::Code::Internal);
        let (_d, client, rec) = start(f);
        client.delete_volume_with_retries(req, 5).await.unwrap_err();
        assert_eq!(rec.lock().unwrap().delete_volume.len(), 5);
    }

    #[tokio::test]
    async fn snapshots_round_trip_and_are_capability_gated() {
        let (_d, client, rec) = start(Fake::full());
        let req = CreateSnapshotRequest {
            source_volume_id: "vol-1".into(),
            name: "snapshot-abc".into(),
            parameters: [("p".to_string(), "q".to_string())].into(),
            ..Default::default()
        };
        let snap = client.create_snapshot(req.clone()).await.unwrap();
        assert_eq!(snap.snapshot_id, "snap-1");
        assert!(snap.ready_to_use);
        client
            .delete_snapshot(DeleteSnapshotRequest {
                snapshot_id: "snap-1".into(),
                secrets: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(rec.lock().unwrap().create_snapshot, vec![req.clone()]);
        assert_eq!(rec.lock().unwrap().delete_snapshot.len(), 1);

        let mut f = Fake::full();
        f.ctrl_caps = vec![ControllerRpc::CreateDeleteVolume];
        let (_d2, client2, rec2) = start(f);
        let err = client2.create_snapshot(req).await.unwrap_err();
        assert!(matches!(err, ControllerError::UnsupportedCapability(_)));
        assert!(rec2.lock().unwrap().create_snapshot.is_empty());
    }

    #[tokio::test]
    async fn controller_expand_volume_round_trips_and_is_capability_gated() {
        let (_d, client, rec) = start(Fake::full());
        let req = ControllerExpandVolumeRequest {
            volume_id: "vol-1".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 2 << 30,
                limit_bytes: 0,
            }),
            secrets: [("k".to_string(), "v".to_string())].into(),
            volume_capability: Some(cap()),
        };
        let resp = client.controller_expand_volume(req.clone()).await.unwrap();
        assert_eq!(resp.capacity_bytes, 2 << 30);
        assert!(resp.node_expansion_required);
        assert_eq!(rec.lock().unwrap().expand, vec![req.clone()]);

        let no_id = ControllerExpandVolumeRequest {
            volume_id: String::new(),
            ..req.clone()
        };
        assert!(matches!(
            client.controller_expand_volume(no_id).await.unwrap_err(),
            ControllerError::InvalidArgument(_)
        ));

        let mut f = Fake::full();
        f.ctrl_caps = vec![ControllerRpc::CreateDeleteVolume];
        let (_d2, client2, rec2) = start(f);
        let err = client2.controller_expand_volume(req).await.unwrap_err();
        assert!(matches!(err, ControllerError::UnsupportedCapability(_)));
        assert!(rec2.lock().unwrap().expand.is_empty());
    }

    #[tokio::test]
    async fn controller_modify_volume_round_trips_and_is_capability_gated() {
        let (_d, client, rec) = start(Fake::full());
        let req = ControllerModifyVolumeRequest {
            volume_id: "vol-1".into(),
            secrets: [("k".to_string(), "v".to_string())].into(),
            mutable_parameters: [("iops".to_string(), "5000".to_string())].into(),
        };
        client.controller_modify_volume(req.clone()).await.unwrap();
        assert_eq!(rec.lock().unwrap().modify, vec![req.clone()]);

        // volume_id and mutable_parameters are REQUIRED.
        let no_id = ControllerModifyVolumeRequest {
            volume_id: String::new(),
            ..req.clone()
        };
        assert!(matches!(
            client.controller_modify_volume(no_id).await.unwrap_err(),
            ControllerError::InvalidArgument(_)
        ));
        let no_params = ControllerModifyVolumeRequest {
            mutable_parameters: Default::default(),
            ..req.clone()
        };
        assert!(matches!(
            client
                .controller_modify_volume(no_params)
                .await
                .unwrap_err(),
            ControllerError::InvalidArgument(_)
        ));
        assert_eq!(rec.lock().unwrap().modify.len(), 1);

        // Fails closed without MODIFY_VOLUME: nothing reaches the driver.
        let mut f = Fake::full();
        f.ctrl_caps = vec![ControllerRpc::CreateDeleteVolume];
        let (_d2, client2, rec2) = start(f);
        let err = client2.controller_modify_volume(req).await.unwrap_err();
        assert!(matches!(err, ControllerError::UnsupportedCapability(_)));
        assert!(rec2.lock().unwrap().modify.is_empty());
    }

    #[tokio::test]
    async fn volume_group_snapshots_round_trip_and_are_capability_gated() {
        let mut f = Fake::full();
        f.plugin_caps.push(PluginService::GroupControllerService);
        let (_d, client, rec) = start(f);
        let req = CreateVolumeGroupSnapshotRequest {
            name: "groupsnapshot-abc".into(),
            source_volume_ids: vec!["vol-1".into(), "vol-2".into()],
            ..Default::default()
        };
        let g = client
            .create_volume_group_snapshot(req.clone())
            .await
            .unwrap();
        assert_eq!(g.group_snapshot_id, "group-1");
        assert_eq!(g.snapshots.len(), 2);
        assert_eq!(g.snapshots[1].group_snapshot_id, "group-1");
        let got = client
            .get_volume_group_snapshot(GetVolumeGroupSnapshotRequest {
                group_snapshot_id: "group-1".into(),
                snapshot_ids: vec!["snap-of-vol-1".into()],
                secrets: Default::default(),
            })
            .await
            .unwrap();
        assert!(got.ready_to_use);
        client
            .delete_volume_group_snapshot(DeleteVolumeGroupSnapshotRequest {
                group_snapshot_id: "group-1".into(),
                snapshot_ids: vec!["snap-of-vol-1".into()],
                secrets: Default::default(),
            })
            .await
            .unwrap();
        {
            let r = rec.lock().unwrap();
            assert_eq!(r.create_group, vec![req.clone()]);
            assert_eq!(r.get_group.len(), 1);
            assert_eq!(r.delete_group[0].snapshot_ids, vec!["snap-of-vol-1"]);
        }

        // Identity does not advertise GROUP_CONTROLLER_SERVICE.
        let (_d2, client2, rec2) = start(Fake::full());
        let err = client2
            .create_volume_group_snapshot(req.clone())
            .await
            .unwrap_err();
        assert!(matches!(err, ControllerError::UnsupportedCapability(_)));
        // Group controller lacks the group-snapshot capability.
        let mut f = Fake::full();
        f.plugin_caps.push(PluginService::GroupControllerService);
        f.group_caps = vec![];
        let (_d3, client3, rec3) = start(f);
        let err = client3.create_volume_group_snapshot(req).await.unwrap_err();
        assert!(matches!(err, ControllerError::UnsupportedCapability(_)));
        assert!(rec2.lock().unwrap().create_group.is_empty());
        assert!(rec3.lock().unwrap().create_group.is_empty());
    }

    #[tokio::test]
    async fn get_driver_capabilities_reports_both_sets() {
        let mut f = Fake::full();
        f.plugin_caps = vec![
            PluginService::ControllerService,
            PluginService::VolumeAccessibilityConstraints,
        ];
        let (_d, client, _rec) = start(f);
        let caps = client.get_driver_capabilities().await.unwrap();
        assert!(caps.supports_topology());
        assert!(caps.controller.contains(&ControllerRpc::CloneVolume));
        assert!(caps.plugin.contains(&PluginService::ControllerService));
    }

    fn entry(id: &str, nodes: &[&str]) -> list_volumes_response::Entry {
        list_volumes_response::Entry {
            volume: Some(Volume {
                volume_id: id.into(),
                ..Default::default()
            }),
            status: Some(list_volumes_response::VolumeStatus {
                published_node_ids: nodes.iter().map(|n| n.to_string()).collect(),
            }),
        }
    }

    /// `CSIVolumeLister.ListVolumes` (`pkg/attacher/lister.go:41-69`): follows
    /// `next_token` until empty, passes `max_entries`, maps volume ID to its
    /// published nodes and skips entries lacking a volume or a status.
    #[tokio::test]
    async fn list_volumes_pages_and_maps_published_nodes() {
        let mut f = Fake::full();
        f.list_pages.insert(
            String::new(),
            ListVolumesResponse {
                entries: vec![
                    entry("v1", &["n1", "n2"]),
                    list_volumes_response::Entry {
                        volume: Some(Volume {
                            volume_id: "no-status".into(),
                            ..Default::default()
                        }),
                        status: None,
                    },
                ],
                next_token: "t2".into(),
            },
        );
        f.list_pages.insert(
            "t2".into(),
            ListVolumesResponse {
                entries: vec![
                    entry("v2", &[]),
                    list_volumes_response::Entry {
                        volume: None,
                        status: Some(Default::default()),
                    },
                ],
                next_token: String::new(),
            },
        );
        let (_d, client, rec) = start(f);
        let got = client.list_volumes(7).await.unwrap();
        assert_eq!(
            got,
            HashMap::from([
                ("v1".to_string(), vec!["n1".to_string(), "n2".to_string()]),
                ("v2".to_string(), vec![]),
            ])
        );
        let reqs = rec.lock().unwrap().list_volumes.clone();
        assert_eq!(
            reqs.iter()
                .map(|r| (r.starting_token.as_str(), r.max_entries))
                .collect::<Vec<_>>(),
            vec![("", 7), ("t2", 7)]
        );
    }

    /// A `ListVolumes` page above tonic's 4 MiB default decode limit still
    /// decodes: the client raises the limit to [`MAX_MSG_SIZE`].
    #[tokio::test]
    async fn list_volumes_accepts_response_larger_than_tonic_default() {
        let mut f = Fake::full();
        let entries = (0..6)
            .map(|i| entry(&format!("{i}-{}", "x".repeat(1024 * 1024)), &["n1"]))
            .collect::<Vec<_>>();
        f.list_pages.insert(
            String::new(),
            ListVolumesResponse {
                entries,
                next_token: String::new(),
            },
        );
        let (_d, client, _rec) = start(f);
        let got = client.list_volumes(0).await.expect("large page decodes");
        assert_eq!(got.len(), 6);
    }

    /// A driver error is surfaced (`failed to list volumes: ...`), not an
    /// empty map: an empty map would read as "nothing is published".
    #[tokio::test]
    async fn list_volumes_error_is_not_an_empty_listing() {
        let (_d, client, _rec) = start(Fake::full());
        let err = client.list_volumes(0).await.unwrap_err();
        assert!(err.to_string().contains("failed to list volumes"), "{err}");
    }

    /// external-provisioner `pkg/capacity/capacity.go:606-614` reads
    /// `AvailableCapacity` and the optional `MaximumVolumeSize` (an
    /// `Int64Value`, nil when the driver leaves it unset).
    #[tokio::test]
    async fn get_capacity_response_surfaces_maximum_volume_size() {
        let mut fake = Fake::full();
        fake.capacity = Some(GetCapacityResponse {
            available_capacity: 10,
            maximum_volume_size: Some(7),
            minimum_volume_size: Some(3),
        });
        let (_d, client, _rec) = start(fake);
        let r = client
            .get_capacity_response(GetCapacityRequest::default())
            .await
            .unwrap();
        assert_eq!(r.available_capacity, 10);
        assert_eq!(r.maximum_volume_size, Some(7));
        assert_eq!(r.minimum_volume_size, Some(3));

        let mut fake = Fake::full();
        fake.capacity = Some(GetCapacityResponse {
            available_capacity: 10,
            ..Default::default()
        });
        let (_d, client, _rec) = start(fake);
        let r = client
            .get_capacity_response(GetCapacityRequest::default())
            .await
            .unwrap();
        assert_eq!(r.maximum_volume_size, None);
    }
}
