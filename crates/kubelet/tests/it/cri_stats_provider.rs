//! Tests for `cri_stats_provider` (`cri_stats_provider_test.go`).

use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::{v1, CriClient, CriError};
use kubernetes_rs_kubelet::cri_stats_provider::*;
use tonic::Code;

fn sandbox_stats(id: &str) -> v1::PodSandboxStats {
    v1::PodSandboxStats {
        attributes: Some(v1::PodSandboxAttributes {
            id: id.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn container_stats(id: &str) -> v1::ContainerStats {
    v1::ContainerStats {
        attributes: Some(v1::ContainerAttributes {
            id: id.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn setup(name: &str) -> (FakeCri, CriClient, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join(format!("{name}.sock"));
    let fake = FakeCri::new();
    fake.set_pod_sandbox_stats(vec![sandbox_stats("sandbox0")]);
    fake.set_container_stats(vec![container_stats("container0")]);
    std::mem::drop(fake.serve(&sock));
    let cri = CriClient::connect(&sock).await.unwrap();
    (fake, cri, dir)
}

/// `TestListPodStatsStrictlyFromCRI`: the gate on reads sandbox stats only.
#[tokio::test]
async fn strictly_from_cri_uses_sandbox_stats() {
    let (fake, mut cri, _d) = setup("strict").await;
    let got = list_cri_stats(&mut cri, true).await.unwrap();
    assert_eq!(got, CriStats::PodSandbox(vec![sandbox_stats("sandbox0")]));
    assert_eq!(fake.called(), vec!["ListPodSandboxStats"]);
}

/// `listPodStats` fallback: `Unimplemented` falls back to container stats.
#[tokio::test]
async fn unimplemented_falls_back_to_container_stats() {
    let (fake, mut cri, _d) = setup("fallback").await;
    fake.unimplement_list_pod_sandbox_stats();
    let got = list_cri_stats(&mut cri, true).await.unwrap();
    assert_eq!(
        got,
        CriStats::Container(vec![container_stats("container0")])
    );
    assert_eq!(
        fake.called(),
        vec!["ListPodSandboxStats", "ListContainerStats"]
    );
}

/// The gate off never calls `ListPodSandboxStats`.
#[tokio::test]
async fn gate_off_uses_container_stats() {
    let (fake, mut cri, _d) = setup("gateoff").await;
    let got = list_cri_stats(&mut cri, false).await.unwrap();
    assert_eq!(
        got,
        CriStats::Container(vec![container_stats("container0")])
    );
    assert_eq!(fake.called(), vec!["ListContainerStats"]);
}

#[test]
fn only_unimplemented_rpc_status_is_a_fallback() {
    let rpc = |code| CriError::Rpc {
        rpc: "ListPodSandboxStats",
        source: Box::new(tonic::Status::new(code, "x")),
    };
    assert!(is_unimplemented(&rpc(Code::Unimplemented)));
    assert!(!is_unimplemented(&rpc(Code::Unavailable)));
    assert!(!is_unimplemented(&CriError::Invalid("x".into())));
}

// ---- TestListPodStatsStrictlyFromCRI (cri_stats_provider_test.go:353) ----

fn u(v: u64) -> Option<v1::UInt64Value> {
    Some(v1::UInt64Value { value: v })
}

/// `makeFakePodSandbox`: a sandbox with metadata `name`/`uid`/`ns`.
fn fake_sandbox(name: &str, uid: &str, ns: &str, created_at: i64, ready: bool) -> v1::PodSandbox {
    v1::PodSandbox {
        id: format!("{uid}-id"),
        metadata: Some(v1::PodSandboxMetadata {
            name: name.into(),
            uid: uid.into(),
            namespace: ns.into(),
            attempt: 0,
        }),
        created_at,
        state: if ready {
            v1::PodSandboxState::SandboxReady
        } else {
            v1::PodSandboxState::SandboxNotready
        } as i32,
        ..Default::default()
    }
}

/// `makeFakeContainer`: a container of `sandbox`.
fn fake_container(
    sandbox: &v1::PodSandbox,
    name: &str,
    created_at: i64,
    running: bool,
) -> v1::Container {
    v1::Container {
        id: format!("{}-{name}", sandbox.id),
        pod_sandbox_id: sandbox.id.clone(),
        metadata: Some(v1::ContainerMetadata {
            name: name.into(),
            attempt: 0,
        }),
        created_at,
        state: if running {
            v1::ContainerState::ContainerRunning
        } else {
            v1::ContainerState::ContainerExited
        } as i32,
        ..Default::default()
    }
}

/// `makeFakeContainerStatsStrictlyFromCRI` with `seed`-derived values.
fn fake_container_stats(c: &v1::Container, seed: u64) -> v1::ContainerStats {
    v1::ContainerStats {
        attributes: Some(v1::ContainerAttributes {
            id: c.id.clone(),
            metadata: c.metadata.clone(),
            ..Default::default()
        }),
        cpu: Some(v1::CpuUsage {
            timestamp: 1_000 + seed as i64,
            usage_core_nano_seconds: u(seed * 10),
            usage_nano_cores: u(seed * 11),
            psi: None,
        }),
        memory: Some(v1::MemoryUsage {
            timestamp: 2_000 + seed as i64,
            working_set_bytes: u(seed * 20),
            usage_bytes: u(seed * 21),
            rss_bytes: u(seed * 22),
            ..Default::default()
        }),
        writable_layer: Some(v1::FilesystemUsage {
            timestamp: 4_000 + seed as i64,
            fs_id: None,
            used_bytes: u(seed * 30),
            inodes_used: u(seed * 31),
        }),
        ..Default::default()
    }
}

/// `makeFakePodSandboxStatsStrictlyFromCRI`.
fn fake_sandbox_stats(
    sandbox: &v1::PodSandbox,
    seed: u64,
    containers: Vec<v1::ContainerStats>,
) -> v1::PodSandboxStats {
    v1::PodSandboxStats {
        attributes: Some(v1::PodSandboxAttributes {
            id: sandbox.id.clone(),
            metadata: sandbox.metadata.clone(),
            ..Default::default()
        }),
        linux: Some(v1::LinuxPodSandboxStats {
            cpu: Some(v1::CpuUsage {
                timestamp: 3_000 + seed as i64,
                usage_core_nano_seconds: u(seed * 30),
                usage_nano_cores: u(seed * 31),
                psi: None,
            }),
            memory: Some(v1::MemoryUsage {
                timestamp: 4_000 + seed as i64,
                available_bytes: u(seed * 40),
                usage_bytes: u(seed * 41),
                working_set_bytes: u(seed * 42),
                rss_bytes: u(seed * 43),
                page_faults: u(seed * 44),
                major_page_faults: u(seed * 45),
                psi: None,
            }),
            network: Some(v1::NetworkUsage {
                timestamp: 5_000 + seed as i64,
                default_interface: Some(v1::NetworkInterfaceUsage {
                    name: "eth0".into(),
                    rx_bytes: u(seed * 50),
                    rx_errors: u(seed * 51),
                    tx_bytes: u(seed * 52),
                    tx_errors: u(seed * 53),
                }),
                interfaces: vec![v1::NetworkInterfaceUsage {
                    name: "eth1".into(),
                    rx_bytes: u(seed * 60),
                    ..Default::default()
                }],
            }),
            process: Some(v1::ProcessUsage {
                timestamp: 6_000,
                process_count: u(seed * 7),
            }),
            containers,
            io: None,
        }),
        ..Default::default()
    }
}

async fn serve_two_pods(name: &str) -> (CriClient, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join(format!("{name}.sock"));
    let fake = FakeCri::new();
    let sandbox0 = fake_sandbox("sandbox0-name", "sandbox0-uid", "sandbox0-ns", 100, true);
    let sandbox1 = fake_sandbox("sandbox1-name", "sandbox1-uid", "sandbox1-ns", 200, true);
    // A terminated sandbox of the same pod as sandbox1 (removeTerminatedPods).
    let stale = fake_sandbox(
        "sandbox1-name",
        "sandbox1-uid-old",
        "sandbox1-ns",
        50,
        false,
    );
    let c0 = fake_container(&sandbox0, "c0", 110, true);
    let c1 = fake_container(&sandbox0, "c1", 120, true);
    let c2 = fake_container(&sandbox1, "c2", 210, true);
    // Not running: dropped by removeTerminatedContainers.
    let dead = fake_container(&sandbox1, "dead", 211, false);
    fake.set_pod_sandbox_stats(vec![
        fake_sandbox_stats(
            &sandbox0,
            1,
            vec![fake_container_stats(&c0, 2), fake_container_stats(&c1, 3)],
        ),
        fake_sandbox_stats(
            &sandbox1,
            4,
            vec![fake_container_stats(&c2, 5), fake_container_stats(&dead, 6)],
        ),
        // A sandbox absent from ListPodSandbox is skipped.
        fake_sandbox_stats(&stale, 9, vec![]),
    ]);
    for s in [sandbox0, sandbox1, stale] {
        fake.add_pod_sandbox(s);
    }
    for c in [c0, c1, c2, dead] {
        fake.add_full_container(c);
    }
    std::mem::drop(fake.serve(&sock));
    (CriClient::connect(&sock).await.unwrap(), dir)
}

#[tokio::test]
async fn list_pod_stats_strictly_from_cri_builds_pod_stats() {
    let (mut cri, _d) = serve_two_pods("strict-pods").await;
    let mut stats = list_pod_stats(&mut cri, true).await.unwrap().unwrap();
    stats.sort_by(|a, b| a.pod_ref.name.cmp(&b.pod_ref.name));
    assert_eq!(stats.len(), 2);

    let p0 = &stats[0];
    assert_eq!(p0.pod_ref.name, "sandbox0-name");
    assert_eq!(p0.pod_ref.uid, "sandbox0-uid");
    assert_eq!(p0.pod_ref.namespace, "sandbox0-ns");
    assert_eq!(p0.start_time.unwrap().timestamp_nanos_opt(), Some(100));
    assert_eq!(p0.containers.len(), 2);
    let c0 = &p0.containers[0];
    assert_eq!(c0.name, "c0");
    assert_eq!(c0.start_time.unwrap().timestamp_nanos_opt(), Some(110));
    assert_eq!(c0.cpu.usage_core_nano_seconds, Some(20));
    assert_eq!(c0.cpu.usage_nano_cores, Some(22));
    assert_eq!(c0.memory.working_set_bytes, Some(40));
    assert_eq!(c0.memory.rss_bytes, Some(44));
    // Absent swap stats are zero-filled, as in makeContainerStats.
    assert_eq!(c0.swap.swap_usage_bytes, Some(0));
    // checkCRIRootfsStats without imageFsInfo: the writable layer feeds
    // time/usedBytes/inodesUsed, the capacity fields stay unset.
    assert_eq!(c0.rootfs.time.unwrap().timestamp_nanos_opt(), Some(4_002));
    assert_eq!(c0.rootfs.used_bytes, Some(60));
    assert_eq!(c0.rootfs.inodes_used, Some(62));
    assert_eq!(c0.rootfs.available_bytes, None);
    assert_eq!(c0.rootfs.capacity_bytes, None);
    assert_eq!(c0.rootfs.inodes_free, None);
    assert_eq!(c0.rootfs.inodes, None);

    // checkCRIPodCPUAndMemoryStatsStrictlyFromCRI
    let cpu = p0.cpu.as_ref().unwrap();
    assert_eq!(cpu.time.unwrap().timestamp_nanos_opt(), Some(3_001));
    assert_eq!(cpu.usage_core_nano_seconds, Some(30));
    assert_eq!(cpu.usage_nano_cores, Some(31));
    let mem = p0.memory.as_ref().unwrap();
    assert_eq!(mem.available_bytes, Some(40));
    assert_eq!(mem.working_set_bytes, Some(42));
    assert_eq!(mem.page_faults, Some(44));
    assert_eq!(mem.major_page_faults, Some(45));
    // Network and process stats.
    let net = p0.network.as_ref().unwrap();
    assert_eq!(net.interface.name, "eth0");
    assert_eq!(net.interface.rx_bytes, Some(50));
    assert_eq!(net.interfaces.len(), 1);
    assert_eq!(net.interfaces[0].name, "eth1");
    assert_eq!(net.interfaces[0].tx_bytes, None);
    assert_eq!(p0.process_stats.as_ref().unwrap().process_count, Some(7));

    // The not-running container is not in the container map.
    let p1 = &stats[1];
    assert_eq!(p1.pod_ref.uid, "sandbox1-uid");
    assert_eq!(p1.containers.len(), 1);
    assert_eq!(p1.containers[0].name, "c2");
}

#[tokio::test]
async fn list_pod_stats_gate_off_or_unimplemented_is_none() {
    let (mut cri, _d) = serve_two_pods("strict-none").await;
    assert!(list_pod_stats(&mut cri, false).await.unwrap().is_none());

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("unimpl.sock");
    let fake = FakeCri::new();
    fake.unimplement_list_pod_sandbox_stats();
    std::mem::drop(fake.serve(&sock));
    let mut cri = CriClient::connect(&sock).await.unwrap();
    assert!(list_pod_stats(&mut cri, true).await.unwrap().is_none());
    assert_eq!(
        fake.called(),
        vec!["ListPodSandboxStats", "ListContainerStats"]
    );
}

#[test]
fn pod_stats_serialize_like_statsapi() {
    let ps = PodStats {
        pod_ref: PodReference {
            name: "n".into(),
            namespace: "ns".into(),
            uid: "u".into(),
        },
        process_stats: Some(ProcessStats {
            process_count: Some(3),
        }),
        ..Default::default()
    };
    let v = serde_json::to_value(&ps).unwrap();
    assert_eq!(v["podRef"]["uid"], "u");
    assert_eq!(v["process_stats"]["process_count"], 3);
    assert!(v.get("cpu").is_none());
}

#[test]
fn container_without_writable_layer_has_empty_rootfs() {
    let c = v1::Container {
        created_at: 5,
        ..Default::default()
    };
    let cs = make_container_stats(&v1::ContainerStats::default(), &c);
    assert_eq!(cs.rootfs, FsStats::default());
    let v = serde_json::to_value(&cs).unwrap();
    assert!(v["rootfs"]["time"].is_null());
    assert!(v["rootfs"].get("usedBytes").is_none());
}
