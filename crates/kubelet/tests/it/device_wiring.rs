//! The kubelet and its device manager: allocation at admission
//! (`cm/topologymanager/scope.go` `admitPolicyNone`), the capacity of
//! `nodestatus.MachineInfo`, and `GenerateRunContainerOptions` handing the
//! `Allocate` response to the container.

#![allow(clippy::result_large_err)] // tonic::Status is tonic's own error type

use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::devicemanager::checkpoint::DevicesPerNuma;
use kubernetes_rs_kubelet::devicemanager::manager::Manager;
use kubernetes_rs_kubelet::devicemanager::pluginapi::device_plugin_server::{
    DevicePlugin, DevicePluginServer,
};
use kubernetes_rs_kubelet::devicemanager::pluginapi::*;
use kubernetes_rs_kubelet::kubelet::{Kubelet, PodWorkerState};
use kubernetes_rs_kubelet::podcertificate::NoOpManager;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use tokio_stream::wrappers::{ReceiverStream, UnixListenerStream};
use tonic::{Request, Response, Status};

use crate::devicemanager_server::{registration_client, request};

const RESOURCE: &str = "example.com/dongle";

#[derive(Clone, Default)]
struct Plugin {
    pre_starts: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl DevicePlugin for Plugin {
    type ListAndWatchStream =
        Pin<Box<dyn futures::Stream<Item = Result<ListAndWatchResponse, Status>> + Send>>;

    async fn get_device_plugin_options(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<DevicePluginOptions>, Status> {
        Ok(Response::new(DevicePluginOptions {
            pre_start_required: true,
            ..Default::default()
        }))
    }

    async fn list_and_watch(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ListAndWatchStream>, Status> {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let devices = ["d1", "d2"]
            .map(|id| Device {
                id: id.to_string(),
                health: HEALTHY.to_string(),
                ..Default::default()
            })
            .to_vec();
        tokio::spawn(async move {
            let _ = tx.send(Ok(ListAndWatchResponse { devices })).await;
            std::future::pending::<()>().await;
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn get_preferred_allocation(
        &self,
        _: Request<PreferredAllocationRequest>,
    ) -> Result<Response<PreferredAllocationResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn allocate(
        &self,
        _: Request<AllocateRequest>,
    ) -> Result<Response<AllocateResponse>, Status> {
        let response = ContainerAllocateResponse {
            envs: [("DONGLE", "plugin"), ("SHARED", "plugin")]
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .into(),
            mounts: vec![Mount {
                container_path: "/opt/dongle".into(),
                host_path: "/usr/lib/dongle".into(),
                read_only: true,
            }],
            devices: vec![DeviceSpec {
                container_path: "/dev/dongle".into(),
                host_path: "/dev/ttyUSB0".into(),
                permissions: "rw".into(),
            }],
            annotations: [("example.com/note".to_string(), "n".to_string())].into(),
            cdi_devices: vec![CdiDevice {
                name: "example.com/dongle=d1".into(),
            }],
        };
        Ok(Response::new(AllocateResponse {
            container_responses: vec![response],
        }))
    }

    async fn pre_start_container(
        &self,
        _: Request<PreStartContainerRequest>,
    ) -> Result<Response<PreStartContainerResponse>, Status> {
        self.pre_starts.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(PreStartContainerResponse {}))
    }
}

fn serve_plugin(path: &Path, plugin: Plugin) {
    let listener = tokio::net::UnixListener::bind(path).unwrap();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(DevicePluginServer::new(plugin))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });
}

struct T {
    kubelet: Arc<Kubelet>,
    storage: Arc<StorageBackend>,
    fake: FakeCri,
    plugin: Plugin,
    manager: Arc<Manager>,
    _dir: tempfile::TempDir,
}

/// A registered node whose plugin offers two devices. Callers must be
/// `#[serial_test::serial]`: `Kubelet::new` reads the CRI endpoint from the
/// environment.
async fn kubelet_with_plugin() -> T {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Arc::new(
        Kubelet::new(
            "node-test".into(),
            storage.clone(),
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap(),
    );
    let plugins = dir.path().join("device-plugins");
    let socket = plugins.join("kubelet.sock");
    let socket = socket.to_str().unwrap();
    let (manager, _updates) = Manager::new(socket).unwrap();
    let manager = Arc::new(manager);
    kubelet.set_device_manager(manager.clone());
    kubelet.start_device_manager().await.unwrap();
    kubelet.register_node().await.unwrap();

    let plugin = Plugin::default();
    serve_plugin(&plugins.join("dongle.sock"), plugin.clone());
    registration_client(socket)
        .await
        .register(request(VERSION, "dongle.sock", RESOURCE))
        .await
        .unwrap();
    let t = T {
        kubelet,
        storage,
        fake,
        plugin,
        manager,
        _dir: dir,
    };
    // The first ListAndWatch answer arrives after Register returns.
    for _ in 0..500 {
        t.kubelet.update_node_status().await.unwrap();
        if node_list(&t, false).await.as_deref() == Some("2") {
            return t;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the plugin's devices never reached the node status");
}

async fn node_list(t: &T, allocatable: bool) -> Option<String> {
    let node: Node = t
        .storage
        .get(&build_key("nodes", None, "node-test"))
        .await
        .unwrap();
    let status = node.status?;
    let list = if allocatable {
        status.allocatable
    } else {
        status.capacity
    };
    list?.get(RESOURCE).cloned()
}

async fn create_pod(t: &T, name: &str, devices: &str) -> Pod {
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default", "uid": format!("uid-{name}")},
        "spec": {"nodeName": "node-test", "hostNetwork": true, "containers": [{
            "name": "c", "image": "busybox:latest", "imagePullPolicy": "Never",
            "command": ["run", "$(DONGLE)", "$(SHARED)"],
            "env": [{"name": "SHARED", "value": "container"}],
            "resources": {"limits": {RESOURCE: devices}, "requests": {RESOURCE: devices}}
        }]}
    }))
    .unwrap();
    t.storage
        .create(&build_key("pods", Some("default"), name), &pod)
        .await
        .unwrap();
    pod
}

/// `sync_pod` down to `CreateContainer` needs more than a test thread's 2 MiB
/// in a debug build (#5781); the kubelet images set `RUST_MIN_STACK` to 8 MiB.
#[serial_test::serial]
#[test]
fn an_admitted_pod_gets_its_devices() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(admitted_pod_gets_its_devices())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn admitted_pod_gets_its_devices() {
    let t = kubelet_with_plugin().await;
    assert_eq!(node_list(&t, true).await.as_deref(), Some("2"));
    let pod = create_pod(&t, "p", "1").await;

    assert!(t.kubelet.admit_pod(&pod).await);
    t.kubelet.sync_pod(&pod).await.unwrap();

    let config = t.fake.create_configs().pop().expect("a container");
    assert_eq!(config.command, ["run", "plugin", "container"]);
    let env: Vec<(&str, &[u8])> = config
        .envs
        .iter()
        .filter(|e| e.key == "DONGLE" || e.key == "SHARED")
        .map(|e| (e.key.as_str(), e.value.as_slice()))
        .collect();
    // The container's own variable comes last, so it wins.
    assert_eq!(
        env,
        [
            ("DONGLE", &b"plugin"[..]),
            ("SHARED", &b"plugin"[..]),
            ("SHARED", &b"container"[..])
        ]
    );
    let device = &config.devices[0];
    assert_eq!(
        (
            device.host_path.as_str(),
            device.container_path.as_str(),
            device.permissions.as_str()
        ),
        ("/dev/ttyUSB0", "/dev/dongle", "rw")
    );
    assert!(config
        .mounts
        .iter()
        .any(|m| m.container_path == "/opt/dongle" && m.readonly));
    assert_eq!(config.annotations["example.com/note"], "n");
    assert_eq!(config.cdi_devices[0].name, "example.com/dongle=d1");
    assert_eq!(t.plugin.pre_starts.load(Ordering::SeqCst), 1);
}

#[serial_test::serial]
#[tokio::test]
async fn a_pod_is_rejected_when_the_devices_are_taken() {
    let t = kubelet_with_plugin().await;
    let first = create_pod(&t, "first", "2").await;
    assert!(t.kubelet.admit_pod(&first).await);
    let second = create_pod(&t, "second", "1").await;

    assert!(!t.kubelet.admit_pod(&second).await);

    let stored: Pod = t
        .storage
        .get(&build_key("pods", Some("default"), "second"))
        .await
        .unwrap();
    let status = stored.status.unwrap();
    assert_eq!(status.reason.as_deref(), Some("UnexpectedAdmissionError"));
    assert!(
        status
            .message
            .as_deref()
            .is_some_and(|m| m.contains("requested number of devices unavailable")),
        "{:?}",
        status.message
    );
}

fn holds_devices(t: &T, uid: &str) -> bool {
    !t.manager.get_devices(uid, "c").is_empty()
}

/// `UpdateAllocatedDevices` takes `GetActivePods` as it is now, not as it was
/// at the last admission: a running pod known only from the pod manager (as
/// after a kubelet restart) keeps its devices, a terminated one loses them.
/// The PodResources `List` calls it.
#[serial_test::serial]
#[tokio::test]
async fn update_allocated_devices_uses_the_current_active_pods() {
    let t = kubelet_with_plugin().await;
    let admitted = create_pod(&t, "admitted", "1").await;
    assert!(t.kubelet.admit_pod(&admitted).await);
    let running = create_pod(&t, "running", "1").await;
    t.manager.pod_devices().insert(
        "uid-running",
        "c",
        RESOURCE,
        DevicesPerNuma::from([(-1, vec!["d2".to_string()])]),
        None,
    );
    t.kubelet
        .pod_cache
        .reconcile(&[admitted, running], &NoOpManager);
    t.kubelet.set_pods_synced_for_test();

    t.manager.update_allocated_devices();
    assert!(holds_devices(&t, "uid-admitted"));
    assert!(holds_devices(&t, "uid-running"));

    t.kubelet
        .pod_states
        .lock()
        .unwrap()
        .insert("uid-admitted".into(), PodWorkerState::TerminatedPod);
    t.manager.update_allocated_devices();
    assert!(!holds_devices(&t, "uid-admitted"));
    assert!(holds_devices(&t, "uid-running"));
}
