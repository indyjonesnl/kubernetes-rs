//! In-process fake CRI `RuntimeService` backed by an in-memory container and
//! sandbox store, served over a unix socket. Lets the kubelet's CRI-facing
//! paths (stale-incarnation exists-checks, same-name sync races) run in a unit
//! test with no containerd (#1115).
//!
//! Implemented: the `ImageService` (`ListImages`, `ImageStatus`, `PullImage`,
//! `RemoveImage`, `ImageFsInfo`), the list RPCs, the pod sandbox stats, metrics and resource
//! update RPCs, plus the sandbox/container lifecycle RPCs
//! (`RunPodSandbox`, `StopPodSandbox`, `RemovePodSandbox`, `CreateContainer`,
//! `StartContainer`, `StopContainer`, `RemoveContainer`) and `ContainerStatus`.
//! Every other RPC answers `UNIMPLEMENTED`, like a runtime that lacks the
//! feature.
//!
//! Ported from upstream's `FakeRuntimeService`
//! (`staging/src/k8s.io/cri-api/pkg/apis/testing/fake_runtime_service.go`:
//! `RunPodSandbox`, `StopPodSandbox`, `RemovePodSandbox`, `CreateContainer`,
//! `StartContainer`, `StopContainer`, `RemoveContainer`) and served the way
//! `cri-client/pkg/fake/fake_runtime.go` (`RemoteRuntime`) serves it. One
//! deliberate deviation: upstream derives the ID from the metadata, so a
//! duplicate silently overwrites; here IDs are unique and a duplicate name is
//! rejected with `AlreadyExists`, which is what containerd's CRI plugin does
//! (`containerNameIndex.Reserve` / `sandboxNameIndex.Reserve`) and is the
//! collision `computePodActions` must avoid (#1112). List filtering
//! follows the CRI proto's `label_selector` contract (`proto/runtime/v1/api.proto`,
//! `ContainerFilter`): "Only api.MatchLabels is supported for now and the
//! requirements are ANDed" — i.e. exact key/value match, all pairs required.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};

use tonic::{Request, Response, Status};

use crate::v1;
use crate::v1::image_service_server::{ImageService, ImageServiceServer};
use crate::v1::runtime_service_server::{RuntimeService, RuntimeServiceServer};

/// Shared, mutable runtime state a test can seed and inspect.
#[derive(Default)]
struct FakeState {
    /// The filesystems `ImageFsInfo` reports.
    image_filesystems: Vec<v1::FilesystemUsage>,
    containers: Vec<v1::Container>,
    sandboxes: Vec<v1::PodSandbox>,
    next_id: u64,
    /// Upstream `FakeRuntimeService.Errors`: per RPC, the errors its next calls
    /// fail with, oldest first.
    errors: HashMap<String, VecDeque<Status>>,
    /// RPC names in call order (upstream `FakeRuntimeService.Called`).
    called: Vec<String>,
    /// Image store (upstream `FakeImageService.Images`), keyed by image name.
    images: HashMap<String, v1::Image>,
    /// `PullImageRequest.Auth` of each `PullImage`, in call order.
    pull_auths: Vec<Option<v1::AuthConfig>>,
    /// `PullImageRequest.SandboxConfig` of each `PullImage`, in call order.
    pull_sandbox_configs: Vec<Option<v1::PodSandboxConfig>>,
    create_configs: Vec<v1::ContainerConfig>,
    /// `sandbox_config.metadata.attempt` of each `CreateContainer`.
    create_sandbox_attempts: Vec<u32>,
    /// The IPs the sandboxes report; unset is one IPv4 address.
    sandbox_ips: Option<Vec<String>>,
    /// The network namespace mode each `RunPodSandbox` asked for, by sandbox
    /// id, as `PodSandboxStatus` reports it back.
    sandbox_network_modes: std::collections::HashMap<String, i32>,
    /// Per-sandbox IPs by sandbox id, over `sandbox_ips`.
    sandbox_ips_by_id: std::collections::HashMap<String, Vec<String>>,
    /// `ContainerStatus.StartedAt` / `FinishedAt` (unix nanos) by container id:
    /// the part of upstream's embedded `ContainerStatus` that `v1::Container`
    /// (the list item) does not carry.
    container_times: HashMap<String, (i64, i64)>,
    /// Upstream `FakeImageService.InjectError` for `ImageStatus`: the gRPC
    /// status message every `ImageStatus` fails with.
    image_status_error: Option<String>,
    /// Upstream `FakeImageService.InjectError` for `PullImage`.
    pull_error: Option<String>,
    /// Upstream `FakeRuntimeService.InjectError("RunPodSandbox", ..)`.
    run_pod_sandbox_error: Option<String>,
    /// `ContainerStatus.ExitCode` by container id.
    exit_codes: HashMap<String, i32>,
    /// `ContainerStatus.LogPath` by container id (upstream's embedded
    /// `ContainerStatus` of `FakeContainer`; `v1::Container` has no such field).
    log_paths: HashMap<String, String>,
    /// Upstream `FakeRuntimeService.InjectError("ReopenContainerLog", ..)`.
    reopen_log_error: Option<String>,
    /// Pod CIDRs received through `UpdateRuntimeConfig`, in order.
    pod_cidrs: Vec<String>,
    /// Upstream `FakeRuntimeService.InjectError("UpdateRuntimeConfig", ..)`.
    update_runtime_config_error: Option<String>,
    /// Every `UpdateContainerResourcesRequest`, in call order.
    resource_updates: Vec<v1::UpdateContainerResourcesRequest>,
    /// `StopContainerRequest.Timeout` of each `StopContainer`, in call order.
    stop_timeouts: Vec<i64>,
    /// Upstream `FakeRuntimeService.InjectError("StopContainer", ..)`: the gRPC
    /// status message every `StopContainer` fails with.
    stop_container_error: Option<String>,
    /// `ListContainers` fails `UNAVAILABLE` with this message.
    list_containers_error: Option<String>,
    /// `ContainerStatus` fails with this message for containers whose
    /// `io.kubernetes.container.name` label is the key.
    container_status_errors: HashMap<String, String>,
    /// RPCs held at their entry until released (see [`FakeCri::block_rpc`]).
    gates: HashMap<String, Arc<tokio::sync::Semaphore>>,
    /// `StopContainer` removes the container and fails `NotFound` (it
    /// vanished between `ListContainers` and the stop).
    vanish_on_stop: bool,
    /// `ListPodSandboxStats` answers `UNIMPLEMENTED` (a runtime that predates
    /// the RPC) instead of the stats in `pod_sandbox_stats`.
    pod_sandbox_stats_unimplemented: bool,
    /// `ListPodSandboxStats` fails `INTERNAL` with this message (a legitimate
    /// runtime failure, not `UNIMPLEMENTED`).
    pod_sandbox_stats_error: Option<String>,
    container_stats_error: Option<String>,
    /// Upstream `FakeRuntimeService.FakePodSandboxStats`, by sandbox ID.
    pod_sandbox_stats: BTreeMap<String, v1::PodSandboxStats>,
    /// Stats returned by `ListContainerStats`.
    container_stats: Vec<v1::ContainerStats>,
    /// Upstream `FakeRuntimeService.FakeMetricDescriptors`, by name.
    metric_descriptors: BTreeMap<String, v1::MetricDescriptor>,
    /// Upstream `FakeRuntimeService.FakePodSandboxMetrics`, by sandbox ID.
    pod_sandbox_metrics: BTreeMap<String, v1::PodSandboxMetrics>,
    /// Every `UpdatePodSandboxResourcesRequest`, in call order.
    sandbox_resource_updates: Vec<v1::UpdatePodSandboxResourcesRequest>,
    /// The `grpc-timeout` header of the last call of each pod stats, metrics
    /// and sandbox resources RPC, by RPC name.
    grpc_timeouts: HashMap<String, String>,
    /// `ExecSync` exit codes: the first entry whose needle is contained in the
    /// space-joined command wins; no match exits 0.
    exec_exit_codes: Vec<(String, i32)>,
    /// `ExecSync` gRPC errors, matched like `exec_exit_codes` and taking
    /// precedence over them.
    exec_errors: Vec<(String, tonic::Code)>,
    /// `(container id, space-joined command)` of every `ExecSync`.
    exec_calls: Vec<(String, String)>,
}

impl FakeState {
    fn record(&mut self, rpc: &str) {
        self.called.push(rpc.to_string());
    }

    fn record_with_deadline<T>(&mut self, rpc: &str, request: &Request<T>) {
        self.record(rpc);
        if let Some(t) = request.metadata().get("grpc-timeout") {
            if let Ok(t) = t.to_str() {
                self.grpc_timeouts.insert(rpc.to_string(), t.to_string());
            }
        }
    }

    /// `FakeRuntimeService.popError`. The large `Err` is the handlers' own
    /// error type.
    #[allow(clippy::result_large_err)]
    fn pop_error(&mut self, rpc: &str) -> Result<(), Status> {
        match self.errors.get_mut(rpc).and_then(VecDeque::pop_front) {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn new_id(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("{prefix}-{}", self.next_id)
    }
}

/// Handle to the fake runtime: seed state, then point a `CriClient` at the
/// socket passed to [`FakeCri::serve`].
#[derive(Clone, Default)]
pub struct FakeCri {
    state: Arc<Mutex<FakeState>>,
}

fn now_nanos() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

fn labels_match(have: &HashMap<String, String>, want: &HashMap<String, String>) -> bool {
    want.iter().all(|(k, v)| have.get(k) == Some(v))
}

impl FakeCri {
    pub fn new() -> Self {
        Self::default()
    }

    /// `FakeRuntimeService.InjectError` and `FakeImageService.InjectError`
    /// (fake_image_service.go): the next call of the RPC `rpc`, by its proto
    /// name, fails with `error`; several injections fail successive calls.
    /// `GetContainerEvents` takes none, as upstream.
    pub fn inject_error(&self, rpc: &str, error: Status) {
        self.state
            .lock()
            .unwrap()
            .errors
            .entry(rpc.to_string())
            .or_default()
            .push_back(error);
    }

    /// Seed a container with the given labels.
    pub fn add_container(&self, id: &str, labels: &[(&str, &str)], state: v1::ContainerState) {
        self.state.lock().unwrap().containers.push(v1::Container {
            id: id.to_string(),
            state: state as i32,
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        });
    }

    /// Seed a container that belongs to `sandbox_id`.
    pub fn add_container_in_sandbox(
        &self,
        id: &str,
        sandbox_id: &str,
        labels: &[(&str, &str)],
        state: v1::ContainerState,
    ) {
        self.state.lock().unwrap().containers.push(v1::Container {
            id: id.to_string(),
            pod_sandbox_id: sandbox_id.to_string(),
            state: state as i32,
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        });
    }

    /// Seed a container of `sandbox_id` created at `created_at` (nanoseconds
    /// since the epoch): garbage collection orders and ages containers by it.
    pub fn add_container_created_at(
        &self,
        id: &str,
        sandbox_id: &str,
        labels: &[(&str, &str)],
        state: v1::ContainerState,
        created_at: i64,
    ) {
        self.state.lock().unwrap().containers.push(v1::Container {
            id: id.to_string(),
            pod_sandbox_id: sandbox_id.to_string(),
            state: state as i32,
            created_at,
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        });
    }

    /// Seed a container whose `ContainerStatus.LogPath` is `log_path`
    /// (upstream `FakeContainer{ContainerStatus: {Id, State, LogPath}}`).
    pub fn add_container_with_log_path(&self, id: &str, state: v1::ContainerState, log_path: &str) {
        self.add_container(id, &[], state);
        self.state
            .lock()
            .unwrap()
            .log_paths
            .insert(id.to_string(), log_path.to_string());
    }

    /// Set the `ContainerStatus.ExitCode` a container reports.
    pub fn set_exit_code(&self, id: &str, code: i32) {
        self.state
            .lock()
            .unwrap()
            .exit_codes
            .insert(id.to_string(), code);
    }

    /// Set the creation time (nanoseconds) of a seeded container.
    pub fn set_created_at(&self, id: &str, created_at: i64) {
        let mut st = self.state.lock().unwrap();
        for c in st.containers.iter_mut().filter(|c| c.id == id) {
            c.created_at = created_at;
        }
    }

    /// `(container id, space-joined command)` of every `ExecSync`.
    pub fn exec_calls(&self) -> Vec<(String, String)> {
        self.state.lock().unwrap().exec_calls.clone()
    }

    /// Make `ExecSync` exit with `code` for commands containing `needle`.
    pub fn set_exec_exit_code(&self, needle: &str, code: i32) {
        let mut st = self.state.lock().unwrap();
        st.exec_exit_codes.retain(|(n, _)| n != needle);
        st.exec_exit_codes.push((needle.to_string(), code));
    }

    /// Make `ExecSync` fail with `code` for commands containing `needle`.
    pub fn fail_exec(&self, needle: &str, code: tonic::Code) {
        self.state
            .lock()
            .unwrap()
            .exec_errors
            .push((needle.to_string(), code));
    }

    /// Set `ContainerStatus.StartedAt` (unix nanos) of a seeded container.
    pub fn set_container_started_at(&self, id: &str, started_at: i64) {
        self.state
            .lock()
            .unwrap()
            .container_times
            .entry(id.to_string())
            .or_default()
            .0 = started_at;
    }

    /// Make every `ReopenContainerLog` fail with this status message
    /// (upstream `InjectError("ReopenContainerLog", err)`).
    pub fn fail_reopen_container_log(&self, message: &str) {
        self.state.lock().unwrap().reopen_log_error = Some(message.to_string());
    }

    /// Pod CIDRs the kubelet handed over with `UpdateRuntimeConfig`.
    /// Make every `UpdateRuntimeConfig` fail with this status message
    /// (`None` clears it).
    pub fn fail_update_runtime_config(&self, message: Option<&str>) {
        self.state.lock().unwrap().update_runtime_config_error = message.map(str::to_string);
    }

    pub fn pod_cidrs(&self) -> Vec<String> {
        self.state.lock().unwrap().pod_cidrs.clone()
    }

    /// Seed an image the runtime already holds (`FakeImageService.Images`).
    pub fn add_image(&self, name: &str) {
        self.state.lock().unwrap().images.insert(
            name.to_string(),
            v1::Image {
                id: name.to_string(),
                repo_tags: vec![name.to_string()],
                size: 1,
                ..Default::default()
            },
        );
    }

    /// `SetFakePodSandboxStats` (fake_runtime_service.go:635-643): replaces
    /// the stats, keyed by sandbox ID.
    pub fn set_pod_sandbox_stats(&self, stats: Vec<v1::PodSandboxStats>) {
        self.state.lock().unwrap().pod_sandbox_stats = stats
            .into_iter()
            .map(|s| (s.attributes.clone().unwrap_or_default().id, s))
            .collect();
    }

    /// `SetFakeMetricDescriptors` (fake_runtime_service.go:725-733):
    /// replaces the descriptors, keyed by name.
    pub fn set_metric_descriptors(&self, descriptors: Vec<v1::MetricDescriptor>) {
        self.state.lock().unwrap().metric_descriptors = descriptors
            .into_iter()
            .map(|d| (d.name.clone(), d))
            .collect();
    }

    /// `SetFakePodSandboxMetrics` (fake_runtime_service.go:754-762):
    /// replaces the metrics, keyed by sandbox ID.
    pub fn set_pod_sandbox_metrics(&self, metrics: Vec<v1::PodSandboxMetrics>) {
        self.state.lock().unwrap().pod_sandbox_metrics = metrics
            .into_iter()
            .map(|m| (m.pod_sandbox_id.clone(), m))
            .collect();
    }

    /// Every `UpdatePodSandboxResources` request received.
    pub fn sandbox_resource_updates(&self) -> Vec<v1::UpdatePodSandboxResourcesRequest> {
        self.state.lock().unwrap().sandbox_resource_updates.clone()
    }

    /// The `grpc-timeout` header of the last `rpc` call (recorded for the pod
    /// stats, metrics and sandbox resources RPCs).
    pub fn grpc_timeout(&self, rpc: &str) -> Option<String> {
        self.state.lock().unwrap().grpc_timeouts.get(rpc).cloned()
    }

    /// Seed the image filesystems `ImageFsInfo` returns.
    pub fn set_image_filesystems(&self, filesystems: Vec<v1::FilesystemUsage>) {
        self.state.lock().unwrap().image_filesystems = filesystems;
    }

    /// Seed the stats `ListContainerStats` returns.
    pub fn set_container_stats(&self, stats: Vec<v1::ContainerStats>) {
        self.state.lock().unwrap().container_stats = stats;
    }

    /// Make `ListPodSandboxStats` answer `UNIMPLEMENTED`, as a CRI runtime
    /// that does not support the RPC does.
    pub fn unimplement_list_pod_sandbox_stats(&self) {
        self.state.lock().unwrap().pod_sandbox_stats_unimplemented = true;
    }

    /// Make `ListContainerStats` fail with `INTERNAL` and this message.
    pub fn fail_list_container_stats(&self, message: &str) {
        self.state.lock().unwrap().container_stats_error = Some(message.to_string());
    }

    /// Make `ListPodSandboxStats` fail with `INTERNAL` and this message.
    pub fn fail_list_pod_sandbox_stats(&self, message: &str) {
        self.state.lock().unwrap().pod_sandbox_stats_error = Some(message.to_string());
    }

    /// Make every `ImageStatus` fail with this status message.
    pub fn fail_image_status(&self, message: &str) {
        self.state.lock().unwrap().image_status_error = Some(message.to_string());
    }

    /// Make every `PullImage` fail with this status message.
    pub fn fail_pull_image(&self, message: &str) {
        self.state.lock().unwrap().pull_error = Some(message.to_string());
    }

    /// Make every `RunPodSandbox` fail with this status message.
    pub fn fail_run_pod_sandbox(&self, message: &str) {
        self.state.lock().unwrap().run_pod_sandbox_error = Some(message.to_string());
    }

    /// Make every `StopContainer` fail with this status message (the container
    /// is left running, as when a runtime cannot kill it).
    pub fn fail_stop_container(&self, message: &str) {
        self.state.lock().unwrap().stop_container_error = Some(message.to_string());
    }

    /// Make every `ListContainers` fail with this status message.
    pub fn fail_list_containers(&self, message: &str) {
        self.state.lock().unwrap().list_containers_error = Some(message.to_string());
    }

    /// Undo [`FakeCri::fail_list_containers`].
    pub fn clear_list_containers_failure(&self) {
        self.state.lock().unwrap().list_containers_error = None;
    }

    /// Make `ContainerStatus` fail with `message` for every container whose
    /// `io.kubernetes.container.name` label is `container_name`.
    pub fn fail_container_status_for(&self, container_name: &str, message: &str) {
        self.state
            .lock()
            .unwrap()
            .container_status_errors
            .insert(container_name.to_string(), message.to_string());
    }

    /// Hold every call to `rpc` (e.g. `"RunPodSandbox"`) at its entry, after it
    /// is recorded in [`FakeCri::called`], until [`FakeCri::release_rpc`]:
    /// a deterministic stand-in for a slow runtime, for race tests.
    pub fn block_rpc(&self, rpc: &str) {
        self.state
            .lock()
            .unwrap()
            .gates
            .insert(rpc.to_string(), Arc::new(tokio::sync::Semaphore::new(0)));
    }

    /// Let every held call to `rpc` proceed and stop holding later ones.
    pub fn release_rpc(&self, rpc: &str) {
        if let Some(gate) = self.state.lock().unwrap().gates.remove(rpc) {
            gate.add_permits(1 << 20);
        }
    }

    /// Make `StopContainer` find the container gone: it is removed from the
    /// store and the call fails `NotFound`.
    pub fn vanish_containers_on_stop(&self) {
        self.state.lock().unwrap().vanish_on_stop = true;
    }

    async fn pass_gate(&self, rpc: &str) {
        let gate = self.state.lock().unwrap().gates.get(rpc).cloned();
        if let Some(gate) = gate {
            if let Ok(permit) = gate.acquire().await {
                permit.forget();
            }
        }
    }

    /// Undo [`FakeCri::fail_stop_container`].
    pub fn clear_stop_container_failure(&self) {
        self.state.lock().unwrap().stop_container_error = None;
    }

    /// Seed a fully specified sandbox (upstream `FakePodSandbox` with its
    /// `Metadata`, `CreatedAt` and `State`).
    pub fn add_pod_sandbox(&self, sandbox: v1::PodSandbox) {
        self.state.lock().unwrap().sandboxes.push(sandbox);
    }

    /// Seed a fully specified container (upstream `FakeContainer`).
    pub fn add_full_container(&self, container: v1::Container) {
        self.state.lock().unwrap().containers.push(container);
    }

    /// Seed a `SANDBOX_READY` sandbox with the given labels (a stale sandbox
    /// next to the one `RunPodSandbox` made for the same pod UID).
    pub fn add_sandbox(&self, id: &str, labels: &[(&str, &str)]) {
        self.state.lock().unwrap().sandboxes.push(v1::PodSandbox {
            id: id.to_string(),
            state: v1::PodSandboxState::SandboxReady as i32,
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        });
    }

    /// Seed a sandbox created at `created_at` (nanoseconds since the epoch)
    /// in `state`, reporting `ips`.
    pub fn add_sandbox_created_at(
        &self,
        id: &str,
        labels: &[(&str, &str)],
        state: v1::PodSandboxState,
        created_at: i64,
        ips: &[&str],
    ) {
        self.add_sandbox(id, labels);
        let mut st = self.state.lock().unwrap();
        for sb in st.sandboxes.iter_mut().filter(|s| s.id == id) {
            sb.state = state as i32;
            sb.created_at = created_at;
        }
        let ips = ips.iter().map(|i| i.to_string()).collect();
        st.sandbox_ips_by_id.insert(id.to_string(), ips);
    }

    /// RPC names received so far, in order (upstream `Called`).
    /// The `auth` of every `PullImage` call, in order.
    pub fn pull_auths(&self) -> Vec<Option<v1::AuthConfig>> {
        self.state.lock().unwrap().pull_auths.clone()
    }

    /// The primary and additional IPs `PodSandboxStatus` reports; empty is a
    /// sandbox without a network.
    pub fn set_sandbox_ips(&self, ips: &[&str]) {
        self.state.lock().unwrap().sandbox_ips = Some(ips.iter().map(|i| i.to_string()).collect());
    }

    /// The `ContainerConfig` of every `CreateContainer`, in order.
    pub fn create_configs(&self) -> Vec<v1::ContainerConfig> {
        self.state.lock().unwrap().create_configs.clone()
    }

    /// The `sandbox_config` of every `PullImage` call, in order.
    pub fn pull_sandbox_configs(&self) -> Vec<Option<v1::PodSandboxConfig>> {
        self.state.lock().unwrap().pull_sandbox_configs.clone()
    }

    /// The `timeout` (grace period, seconds) of every `StopContainer`, in order.
    pub fn stop_timeouts(&self) -> Vec<i64> {
        self.state.lock().unwrap().stop_timeouts.clone()
    }

    /// Every `UpdateContainerResourcesRequest` received, in call order.
    pub fn resource_updates(&self) -> Vec<v1::UpdateContainerResourcesRequest> {
        self.state.lock().unwrap().resource_updates.clone()
    }

    /// Every RPC received, by proto name, in order, whether it then failed or
    /// not (upstream `Called`, appended before `popError`).
    pub fn called(&self) -> Vec<String> {
        self.state.lock().unwrap().called.clone()
    }

    /// `(id, state)` of every container currently in the store.
    pub fn containers(&self) -> Vec<(String, v1::ContainerState)> {
        let st = self.state.lock().unwrap();
        st.containers
            .iter()
            .map(|c| (c.id.clone(), v1::ContainerState::try_from(c.state).unwrap()))
            .collect()
    }

    /// `metadata.attempt` of every sandbox currently in the store.
    pub fn sandbox_attempts(&self) -> Vec<u32> {
        let st = self.state.lock().unwrap();
        st.sandboxes
            .iter()
            .filter_map(|s| s.metadata.as_ref().map(|m| m.attempt))
            .collect()
    }

    /// The sandbox config attempt each `CreateContainer` carried.
    pub fn create_sandbox_attempts(&self) -> Vec<u32> {
        self.state.lock().unwrap().create_sandbox_attempts.clone()
    }

    /// `(id, state)` of every sandbox currently in the store.
    pub fn sandboxes(&self) -> Vec<(String, v1::PodSandboxState)> {
        let st = self.state.lock().unwrap();
        st.sandboxes
            .iter()
            .map(|s| {
                (
                    s.id.clone(),
                    v1::PodSandboxState::try_from(s.state).unwrap(),
                )
            })
            .collect()
    }

    /// Bind `socket` and serve the fake until the returned task is aborted.
    pub fn serve(&self, socket: &Path) -> tokio::task::JoinHandle<()> {
        let listener = tokio::net::UnixListener::bind(socket).expect("bind fake CRI socket");
        let incoming = tokio_stream::wrappers::UnixListenerStream::new(listener);
        let svc = RuntimeServiceServer::new(self.clone());
        let img = ImageServiceServer::new(self.clone());
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .add_service(img)
                .serve_with_incoming(incoming)
                .await;
        })
    }
}

/// `#[async_trait]` cannot see through a macro invoked inside the impl, so the
/// whole impl is generated by one macro: the real handlers are passed in
/// verbatim and the remaining RPCs are stamped out as `UNIMPLEMENTED`.
macro_rules! fake_runtime_service {
    (
        handlers { $($handlers:tt)* }
        stubs { $($name:ident $rpc:literal: $req:ident => $resp:ident),* $(,)? }
    ) => {
        #[tonic::async_trait]
        impl RuntimeService for FakeCri {
            $($handlers)*
            $(
                async fn $name(
                    &self,
                    _request: Request<v1::$req>,
                ) -> Result<Response<v1::$resp>, Status> {
                    let mut st = self.state.lock().unwrap();
                    st.record($rpc);
                    st.pop_error($rpc)?;
                    Err(Status::unimplemented(stringify!($name)))
                }
            )*
        }
    };
}

fake_runtime_service! {
    handlers {
    /// `FakeRuntimeService.Version` (staging/src/k8s.io/cri-api/pkg/apis/testing/
    /// fake_runtime_service.go:173): `FakeVersion` = "0.1.0" for the version
    /// fields and `FakeRuntimeName` = "fakeRuntime", so container ids read
    /// `fakeRuntime://<id>`.
    async fn version(
        &self,
        _request: Request<v1::VersionRequest>,
    ) -> Result<Response<v1::VersionResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record("Version");
        st.pop_error("Version")?;
        Ok(Response::new(v1::VersionResponse {
            version: "0.1.0".to_string(),
            runtime_name: "fakeRuntime".to_string(),
            runtime_version: "0.1.0".to_string(),
            runtime_api_version: "0.1.0".to_string(),
        }))
    }

    async fn list_containers(
        &self,
        request: Request<v1::ListContainersRequest>,
    ) -> Result<Response<v1::ListContainersResponse>, Status> {
        let filter = request.into_inner().filter.unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        st.record("ListContainers");
        st.pop_error("ListContainers")?;
        if let Some(message) = st.list_containers_error.clone() {
            return Err(Status::unavailable(message));
        }
        let containers = st
            .containers
            .iter()
            .filter(|c| filter.id.is_empty() || c.id == filter.id)
            .filter(|c| {
                filter.pod_sandbox_id.is_empty() || c.pod_sandbox_id == filter.pod_sandbox_id
            })
            .filter(|c| filter.state.as_ref().is_none_or(|v| c.state == v.state))
            .filter(|c| labels_match(&c.labels, &filter.label_selector))
            .cloned()
            .collect();
        Ok(Response::new(v1::ListContainersResponse { containers }))
    }

    async fn list_container_stats(
        &self,
        _request: Request<v1::ListContainerStatsRequest>,
    ) -> Result<Response<v1::ListContainerStatsResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record("ListContainerStats");
        st.pop_error("ListContainerStats")?;
        if let Some(msg) = &st.container_stats_error {
            return Err(Status::internal(msg.clone()));
        }
        Ok(Response::new(v1::ListContainerStatsResponse {
            stats: st.container_stats.clone(),
        }))
    }

    async fn list_pod_sandbox_stats(
        &self,
        request: Request<v1::ListPodSandboxStatsRequest>,
    ) -> Result<Response<v1::ListPodSandboxStatsResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record_with_deadline("ListPodSandboxStats", &request);
        st.pop_error("ListPodSandboxStats")?;
        let filter = request.into_inner().filter.unwrap_or_default();
        if st.pod_sandbox_stats_unimplemented {
            return Err(Status::unimplemented("list_pod_sandbox_stats"));
        }
        if let Some(msg) = &st.pod_sandbox_stats_error {
            return Err(Status::internal(msg.clone()));
        }
        // `FakeRuntimeService.ListPodSandboxStats`
        // (fake_runtime_service.go:663-690): the sandboxes are filtered by id
        // and labels, and those with stats are returned.
        let stats = st
            .sandboxes
            .iter()
            .filter(|sb| filter.id.is_empty() || sb.id == filter.id)
            .filter(|sb| labels_match(&sb.labels, &filter.label_selector))
            .filter_map(|sb| st.pod_sandbox_stats.get(&sb.id).cloned())
            .collect();
        Ok(Response::new(v1::ListPodSandboxStatsResponse { stats }))
    }

    /// `FakeRuntimeService.PodSandboxStats`
    /// (fake_runtime_service.go:646-660).
    async fn pod_sandbox_stats(
        &self,
        request: Request<v1::PodSandboxStatsRequest>,
    ) -> Result<Response<v1::PodSandboxStatsResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record_with_deadline("PodSandboxStats", &request);
        st.pop_error("PodSandboxStats")?;
        let id = request.into_inner().pod_sandbox_id;
        let stats = st
            .pod_sandbox_stats
            .get(&id)
            .cloned()
            .ok_or_else(|| Status::unknown(format!("no stats for pod sandbox {id:?}")))?;
        Ok(Response::new(v1::PodSandboxStatsResponse {
            stats: Some(stats),
        }))
    }

    async fn update_pod_sandbox_resources(
        &self,
        request: Request<v1::UpdatePodSandboxResourcesRequest>,
    ) -> Result<Response<v1::UpdatePodSandboxResourcesResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record_with_deadline("UpdatePodSandboxResources", &request);
        st.pop_error("UpdatePodSandboxResources")?;
        st.sandbox_resource_updates.push(request.into_inner());
        Ok(Response::new(v1::UpdatePodSandboxResourcesResponse {}))
    }

    async fn list_metric_descriptors(
        &self,
        request: Request<v1::ListMetricDescriptorsRequest>,
    ) -> Result<Response<v1::ListMetricDescriptorsResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record_with_deadline("ListMetricDescriptors", &request);
        st.pop_error("ListMetricDescriptors")?;
        Ok(Response::new(v1::ListMetricDescriptorsResponse {
            descriptors: st.metric_descriptors.values().cloned().collect(),
        }))
    }

    async fn list_pod_sandbox_metrics(
        &self,
        request: Request<v1::ListPodSandboxMetricsRequest>,
    ) -> Result<Response<v1::ListPodSandboxMetricsResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record_with_deadline("ListPodSandboxMetrics", &request);
        st.pop_error("ListPodSandboxMetrics")?;
        // `FakeRuntimeService.ListPodSandboxMetrics`
        // (fake_runtime_service.go:765-783): only the sandboxes' metrics.
        let pod_metrics = st
            .sandboxes
            .iter()
            .filter_map(|sb| st.pod_sandbox_metrics.get(&sb.id).cloned())
            .collect();
        Ok(Response::new(v1::ListPodSandboxMetricsResponse {
            pod_metrics,
        }))
    }

    async fn list_pod_sandbox(
        &self,
        request: Request<v1::ListPodSandboxRequest>,
    ) -> Result<Response<v1::ListPodSandboxResponse>, Status> {
        let filter = request.into_inner().filter.unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        st.record("ListPodSandbox");
        st.pop_error("ListPodSandbox")?;
        let items = st
            .sandboxes
            .iter()
            .filter(|s| filter.id.is_empty() || s.id == filter.id)
            .filter(|s| filter.state.as_ref().is_none_or(|v| s.state == v.state))
            .filter(|s| labels_match(&s.labels, &filter.label_selector))
            .cloned()
            .collect();
        Ok(Response::new(v1::ListPodSandboxResponse { items }))
    }

    /// `RunPodSandbox`: new sandbox in `SANDBOX_READY`. A second sandbox with
    /// the same (name, namespace, uid, attempt) is `AlreadyExists`, as with
    /// containerd's `sandboxNameIndex.Reserve`.
    async fn run_pod_sandbox(
        &self,
        request: Request<v1::RunPodSandboxRequest>,
    ) -> Result<Response<v1::RunPodSandboxResponse>, Status> {
        let config = request.into_inner().config.unwrap_or_default();
        let meta = config.metadata.clone().unwrap_or_default();
        {
            // `record` then `popError` under one lock, before the gate, so an
            // error injected while this call waits belongs to the next one.
            let mut st = self.state.lock().unwrap();
            st.record("RunPodSandbox");
            st.pop_error("RunPodSandbox")?;
        }
        self.pass_gate("RunPodSandbox").await;
        let mut st = self.state.lock().unwrap();
        if let Some(message) = st.run_pod_sandbox_error.clone() {
            return Err(Status::internal(message));
        }
        if st.sandboxes.iter().any(|s| s.metadata.as_ref() == Some(&meta)) {
            return Err(Status::already_exists(format!(
                "failed to reserve sandbox name \"{}_{}_{}_{}\"",
                meta.name, meta.namespace, meta.uid, meta.attempt
            )));
        }
        let id = st.new_id("sandbox");
        let network_mode = config
            .linux
            .as_ref()
            .and_then(|l| l.security_context.as_ref())
            .and_then(|s| s.namespace_options.as_ref())
            .map(|o| o.network);
        if let Some(mode) = network_mode {
            st.sandbox_network_modes.insert(id.clone(), mode);
        }
        st.sandboxes.push(v1::PodSandbox {
            id: id.clone(),
            metadata: Some(meta),
            state: v1::PodSandboxState::SandboxReady as i32,
            labels: config.labels,
            annotations: config.annotations,
            ..Default::default()
        });
        Ok(Response::new(v1::RunPodSandboxResponse { pod_sandbox_id: id }))
    }

    /// `StopPodSandbox`: NOTREADY, and the sandbox's containers exit.
    async fn stop_pod_sandbox(
        &self,
        request: Request<v1::StopPodSandboxRequest>,
    ) -> Result<Response<v1::StopPodSandboxResponse>, Status> {
        let id = request.into_inner().pod_sandbox_id;
        let mut st = self.state.lock().unwrap();
        st.record("StopPodSandbox");
        st.pop_error("StopPodSandbox")?;
        let Some(sb) = st.sandboxes.iter_mut().find(|s| s.id == id) else {
            return Err(Status::not_found(format!("pod sandbox {id} not found")));
        };
        sb.state = v1::PodSandboxState::SandboxNotready as i32;
        for c in st.containers.iter_mut().filter(|c| c.pod_sandbox_id == id) {
            c.state = v1::ContainerState::ContainerExited as i32;
        }
        Ok(Response::new(v1::StopPodSandboxResponse {}))
    }

    /// `RemovePodSandbox`: drops the sandbox and its containers. Removing an
    /// unknown sandbox succeeds (CRI: no such sandbox is a no-op; upstream's
    /// fake `delete`s unconditionally).
    async fn remove_pod_sandbox(
        &self,
        request: Request<v1::RemovePodSandboxRequest>,
    ) -> Result<Response<v1::RemovePodSandboxResponse>, Status> {
        let id = request.into_inner().pod_sandbox_id;
        let mut st = self.state.lock().unwrap();
        st.record("RemovePodSandbox");
        st.pop_error("RemovePodSandbox")?;
        st.sandboxes.retain(|s| s.id != id);
        st.containers.retain(|c| c.pod_sandbox_id != id);
        Ok(Response::new(v1::RemovePodSandboxResponse {}))
    }

    /// `CreateContainer`: new container in `CONTAINER_CREATED`. A duplicate
    /// (sandbox, name, attempt) is `AlreadyExists` like containerd's
    /// `containerNameIndex.Reserve`.
    async fn create_container(
        &self,
        request: Request<v1::CreateContainerRequest>,
    ) -> Result<Response<v1::CreateContainerResponse>, Status> {
        let req = request.into_inner();
        let config = req.config.unwrap_or_default();
        let meta = config.metadata.clone().unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        st.record("CreateContainer");
        st.pop_error("CreateContainer")?;
        st.create_configs.push(config.clone());
        st.create_sandbox_attempts.push(
            req.sandbox_config
                .as_ref()
                .and_then(|c| c.metadata.as_ref())
                .map_or(0, |m| m.attempt),
        );
        if !st.sandboxes.iter().any(|s| s.id == req.pod_sandbox_id) {
            return Err(Status::not_found(format!(
                "pod sandbox {} not found",
                req.pod_sandbox_id
            )));
        }
        if let Some(existing) = st
            .containers
            .iter()
            .find(|c| c.pod_sandbox_id == req.pod_sandbox_id && c.metadata.as_ref() == Some(&meta))
        {
            return Err(Status::already_exists(format!(
                "failed to reserve container name \"{}_{}\": name is reserved for \"{}\"",
                meta.name, meta.attempt, existing.id
            )));
        }
        let id = st.new_id("container");
        // containerd reports the absolute path:
        // `PodSandboxConfig.log_directory` joined with `ContainerConfig.log_path`.
        if let Some(sandbox) = req.sandbox_config.filter(|_| !config.log_path.is_empty()) {
            let path = std::path::Path::new(&sandbox.log_directory).join(&config.log_path);
            st.log_paths.insert(id.clone(), path.display().to_string());
        }
        st.containers.push(v1::Container {
            id: id.clone(),
            pod_sandbox_id: req.pod_sandbox_id,
            metadata: Some(meta),
            image: config.image,
            created_at: now_nanos(),
            state: v1::ContainerState::ContainerCreated as i32,
            labels: config.labels,
            annotations: config.annotations,
            ..Default::default()
        });
        Ok(Response::new(v1::CreateContainerResponse { container_id: id }))
    }

    async fn start_container(
        &self,
        request: Request<v1::StartContainerRequest>,
    ) -> Result<Response<v1::StartContainerResponse>, Status> {
        let id = request.into_inner().container_id;
        let mut st = self.state.lock().unwrap();
        st.record("StartContainer");
        st.pop_error("StartContainer")?;
        let Some(c) = st.containers.iter_mut().find(|c| c.id == id) else {
            return Err(Status::not_found(format!("container {id} not found")));
        };
        c.state = v1::ContainerState::ContainerRunning as i32;
        // Upstream: `c.StartedAt = time.Now().UnixNano()`.
        st.container_times.entry(id).or_default().0 = now_nanos();
        Ok(Response::new(v1::StartContainerResponse {}))
    }

    /// `ExecSync`: records the call, waits at its gate, and succeeds with
    /// exit code 0 (the fake runs no process).
    async fn exec_sync(
        &self,
        request: Request<v1::ExecSyncRequest>,
    ) -> Result<Response<v1::ExecSyncResponse>, Status> {
        let request = request.into_inner();
        let cmd = request.cmd.join(" ");
        let (error, exit_code) = {
            let mut st = self.state.lock().unwrap();
            st.record("ExecSync");
            st.pop_error("ExecSync")?;
            st.exec_calls.push((request.container_id, cmd.clone()));
            let error = st
                .exec_errors
                .iter()
                .find(|(needle, _)| cmd.contains(needle.as_str()))
                .map(|(_, code)| *code);
            let exit_code = st
                .exec_exit_codes
                .iter()
                .find(|(needle, _)| cmd.contains(needle.as_str()))
                .map(|(_, code)| *code)
                .unwrap_or(0);
            (error, exit_code)
        };
        self.pass_gate("ExecSync").await;
        if let Some(code) = error {
            return Err(Status::new(code, "injected ExecSync error"));
        }
        Ok(Response::new(v1::ExecSyncResponse {
            exit_code,
            ..Default::default()
        }))
    }

    async fn stop_container(
        &self,
        request: Request<v1::StopContainerRequest>,
    ) -> Result<Response<v1::StopContainerResponse>, Status> {
        let request = request.into_inner();
        let id = request.container_id;
        {
            let mut st = self.state.lock().unwrap();
            st.record("StopContainer");
            st.pop_error("StopContainer")?;
            st.stop_timeouts.push(request.timeout);
        }
        self.pass_gate("StopContainer").await;
        let mut st = self.state.lock().unwrap();
        if st.vanish_on_stop {
            st.containers.retain(|c| c.id != id);
            return Err(Status::not_found(format!("container {id} not found")));
        }
        if let Some(message) = st.stop_container_error.clone() {
            return Err(Status::internal(message));
        }
        let Some(c) = st.containers.iter_mut().find(|c| c.id == id) else {
            return Err(Status::not_found(format!("container {id} not found")));
        };
        c.state = v1::ContainerState::ContainerExited as i32;
        // Upstream: `c.FinishedAt = time.Now().UnixNano()`.
        st.container_times.entry(id).or_default().1 = now_nanos();
        Ok(Response::new(v1::StopContainerResponse {}))
    }

    async fn remove_container(
        &self,
        request: Request<v1::RemoveContainerRequest>,
    ) -> Result<Response<v1::RemoveContainerResponse>, Status> {
        let id = request.into_inner().container_id;
        let mut st = self.state.lock().unwrap();
        st.record("RemoveContainer");
        st.pop_error("RemoveContainer")?;
        st.containers.retain(|c| c.id != id);
        st.container_times.remove(&id);
        Ok(Response::new(v1::RemoveContainerResponse {}))
    }

    /// `ContainerStatus` (upstream `FakeRuntimeService.ContainerStatus`,
    /// `fake_runtime_service.go:501-517`): a copy of the stored container's
    /// status, `not found` for an unknown id. The fake keeps no exit code or
    /// reason, as upstream's (`StopContainer` only sets `State` and
    /// `FinishedAt`).
    async fn container_status(
        &self,
        request: Request<v1::ContainerStatusRequest>,
    ) -> Result<Response<v1::ContainerStatusResponse>, Status> {
        let id = request.into_inner().container_id;
        let mut st = self.state.lock().unwrap();
        st.record("ContainerStatus");
        st.pop_error("ContainerStatus")?;
        let Some(c) = st.containers.iter().find(|c| c.id == id) else {
            return Err(Status::not_found(format!("container {id:?} not found")));
        };
        if let Some(message) = c
            .labels
            .get("io.kubernetes.container.name")
            .and_then(|n| st.container_status_errors.get(n))
        {
            return Err(Status::internal(message.clone()));
        }
        let (started_at, finished_at) = st.container_times.get(&id).copied().unwrap_or_default();
        // Real runtimes always report an image (cri-client verifyContainerStatus
        // rejects a status without one), so default it when a test created the
        // container without one.
        let image = c.image.clone().filter(|i| !i.image.is_empty()).unwrap_or(v1::ImageSpec {
            image: "fake-image".to_string(),
            ..Default::default()
        });
        let image_ref = image.image.clone();
        let status = v1::ContainerStatus {
            id: c.id.clone(),
            metadata: Some(c.metadata.clone().map_or_else(
                || v1::ContainerMetadata {
                    name: "fake".into(),
                    attempt: 0,
                },
                |mut m| {
                    if m.name.is_empty() {
                        m.name = "fake".into();
                    }
                    m
                },
            )),
            state: c.state,
            created_at: if c.created_at == 0 { 1 } else { c.created_at },
            started_at,
            finished_at,
            image: Some(image),
            image_ref: if c.image_ref.is_empty() {
                image_ref
            } else {
                c.image_ref.clone()
            },
            labels: c.labels.clone(),
            annotations: c.annotations.clone(),
            log_path: st.log_paths.get(&id).cloned().unwrap_or_default(),
            exit_code: st.exit_codes.get(&id).copied().unwrap_or_default(),
            ..Default::default()
        };
        Ok(Response::new(v1::ContainerStatusResponse {
            status: Some(status),
            info: HashMap::new(),
        }))
    }

    /// `UpdateRuntimeConfig`: records the pod CIDR (upstream
    /// `FakeRuntimeService.UpdateRuntimeConfig` is a no-op).
    async fn update_runtime_config(
        &self,
        request: Request<v1::UpdateRuntimeConfigRequest>,
    ) -> Result<Response<v1::UpdateRuntimeConfigResponse>, Status> {
        let cidr = request
            .into_inner()
            .runtime_config
            .and_then(|c| c.network_config)
            .map(|n| n.pod_cidr)
            .unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        st.record("UpdateRuntimeConfig");
        st.pop_error("UpdateRuntimeConfig")?;
        if let Some(message) = st.update_runtime_config_error.clone() {
            return Err(Status::unknown(message));
        }
        st.pod_cidrs.push(cidr);
        Ok(Response::new(v1::UpdateRuntimeConfigResponse {}))
    }

    /// `UpdateContainerResources`: records the request and succeeds.
    async fn update_container_resources(
        &self,
        request: Request<v1::UpdateContainerResourcesRequest>,
    ) -> Result<Response<v1::UpdateContainerResourcesResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record("UpdateContainerResources");
        st.pop_error("UpdateContainerResources")?;
        st.resource_updates.push(request.into_inner());
        Ok(Response::new(v1::UpdateContainerResourcesResponse {}))
    }

    /// `ReopenContainerLog` (upstream `FakeRuntimeService.ReopenContainerLog`):
    /// records the call and returns the injected error, if any.
    async fn reopen_container_log(
        &self,
        _request: Request<v1::ReopenContainerLogRequest>,
    ) -> Result<Response<v1::ReopenContainerLogResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record("ReopenContainerLog");
        st.pop_error("ReopenContainerLog")?;
        if let Some(msg) = &st.reopen_log_error {
            return Err(Status::unknown(msg.clone()));
        }
        Ok(Response::new(v1::ReopenContainerLogResponse {}))
    }

    /// `PodSandboxStatus` (upstream `FakeRuntimeService.PodSandboxStatus`,
    /// `fake_runtime_service.go`): the stored sandbox's id/metadata/state/labels
    /// with `Network.Ip` = `FakePodSandboxIPs[0]` (`192.168.192.168`), so a
    /// kubelet waiting for a pod IP observes one instead of timing out.
    async fn pod_sandbox_status(
        &self,
        request: Request<v1::PodSandboxStatusRequest>,
    ) -> Result<Response<v1::PodSandboxStatusResponse>, Status> {
        let id = request.into_inner().pod_sandbox_id;
        let mut st = self.state.lock().unwrap();
        let mut ips = st
            .sandbox_ips_by_id
            .get(&id)
            .or(st.sandbox_ips.as_ref())
            .cloned()
            .unwrap_or_else(|| vec!["192.168.192.168".to_string()])
            .into_iter();
        st.record("PodSandboxStatus");
        st.pop_error("PodSandboxStatus")?;
        let Some(sb) = st.sandboxes.iter().find(|s| s.id == id) else {
            return Err(Status::not_found(format!("pod sandbox {id} not found")));
        };
        let status = v1::PodSandboxStatus {
            id: sb.id.clone(),
            // Real runtimes always report these (cri-client verifySandboxStatus
            // rejects a status without them); default them for sloppy test configs.
            metadata: Some(sb.metadata.clone().map_or_else(
                || v1::PodSandboxMetadata {
                    name: "fake".into(),
                    namespace: "fake".into(),
                    uid: "fake".into(),
                    attempt: 0,
                },
                |mut m| {
                    for f in [&mut m.name, &mut m.namespace, &mut m.uid] {
                        if f.is_empty() {
                            *f = "fake".into();
                        }
                    }
                    m
                },
            )),
            created_at: if sb.created_at == 0 { 1 } else { sb.created_at },
            state: sb.state,
            labels: sb.labels.clone(),
            annotations: sb.annotations.clone(),
            linux: st.sandbox_network_modes.get(&sb.id).map(|&network| {
                v1::LinuxPodSandboxStatus {
                    namespaces: Some(v1::Namespace {
                        options: Some(v1::NamespaceOption {
                            network,
                            ..Default::default()
                        }),
                    }),
                }
            }),
            network: ips.next().map(|ip| v1::PodSandboxNetworkStatus {
                ip,
                additional_ips: ips.map(|ip| v1::PodIp { ip }).collect(),
            }),
            ..Default::default()
        };
        Ok(Response::new(v1::PodSandboxStatusResponse {
            status: Some(status),
            ..Default::default()
        }))
    }

        type GetContainerEventsStream =
            tokio_stream::Empty<Result<v1::ContainerEventResponse, Status>>;

        async fn get_container_events(
            &self,
            _request: Request<v1::GetEventsRequest>,
        ) -> Result<Response<Self::GetContainerEventsStream>, Status> {
            Err(Status::unimplemented("get_container_events"))
        }
    }
    stubs {
        exec "Exec": ExecRequest => ExecResponse,
        attach "Attach": AttachRequest => AttachResponse,
        port_forward "PortForward": PortForwardRequest => PortForwardResponse,
        container_stats "ContainerStats": ContainerStatsRequest => ContainerStatsResponse,
        status "Status": StatusRequest => StatusResponse,
        checkpoint_container "CheckpointContainer": CheckpointContainerRequest => CheckpointContainerResponse,
        runtime_config "RuntimeConfig": RuntimeConfigRequest => RuntimeConfigResponse,
    }
}

/// Image service, ported from upstream `FakeImageService`
/// (`staging/src/k8s.io/cri-api/pkg/apis/testing/fake_image_service.go`:
/// `ListImages`, `ImageStatus`, `PullImage`, `RemoveImage`, `ImageFsInfo`).
/// The image ID is the image name, as in `PullImage`/`makeFakeImage`; an
/// absent image yields an `ImageStatusResponse` with no image.
#[tonic::async_trait]
impl ImageService for FakeCri {
    async fn list_images(
        &self,
        request: Request<v1::ListImagesRequest>,
    ) -> Result<Response<v1::ListImagesResponse>, Status> {
        let filter = request.into_inner().filter.and_then(|f| f.image);
        let mut st = self.state.lock().unwrap();
        st.record("ListImages");
        st.pop_error("ListImages")?;
        let images = st
            .images
            .values()
            .filter(|i| {
                filter
                    .as_ref()
                    .is_none_or(|f| i.repo_tags.contains(&f.image))
            })
            .cloned()
            .collect();
        Ok(Response::new(v1::ListImagesResponse { images }))
    }

    async fn image_status(
        &self,
        request: Request<v1::ImageStatusRequest>,
    ) -> Result<Response<v1::ImageStatusResponse>, Status> {
        let spec = request.into_inner().image.unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        st.record("ImageStatus");
        st.pop_error("ImageStatus")?;
        if let Some(m) = st.image_status_error.clone() {
            return Err(Status::unknown(m));
        }
        Ok(Response::new(v1::ImageStatusResponse {
            image: st.images.get(&spec.image).cloned(),
            ..Default::default()
        }))
    }

    async fn pull_image(
        &self,
        request: Request<v1::PullImageRequest>,
    ) -> Result<Response<v1::PullImageResponse>, Status> {
        let req = request.into_inner();
        let spec = req.image.unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        st.record("PullImage");
        st.pop_error("PullImage")?;
        if let Some(m) = st.pull_error.clone() {
            return Err(Status::unknown(m));
        }
        st.pull_auths.push(req.auth);
        st.pull_sandbox_configs.push(req.sandbox_config);
        let id = spec.image.clone();
        st.images.entry(id.clone()).or_insert_with(|| v1::Image {
            id: id.clone(),
            repo_tags: vec![spec.image.clone()],
            spec: Some(spec),
            // ImageStatus requires a non-zero size (remote_image.go:175).
            size: 1,
            ..Default::default()
        });
        Ok(Response::new(v1::PullImageResponse { image_ref: id }))
    }

    async fn remove_image(
        &self,
        request: Request<v1::RemoveImageRequest>,
    ) -> Result<Response<v1::RemoveImageResponse>, Status> {
        let spec = request.into_inner().image.unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        st.record("RemoveImage");
        st.pop_error("RemoveImage")?;
        st.images.remove(&spec.image);
        Ok(Response::new(v1::RemoveImageResponse {}))
    }

    async fn image_fs_info(
        &self,
        _request: Request<v1::ImageFsInfoRequest>,
    ) -> Result<Response<v1::ImageFsInfoResponse>, Status> {
        let mut st = self.state.lock().unwrap();
        st.record("ImageFsInfo");
        st.pop_error("ImageFsInfo")?;
        Ok(Response::new(v1::ImageFsInfoResponse {
            image_filesystems: st.image_filesystems.clone(),
            ..Default::default()
        }))
    }
}
