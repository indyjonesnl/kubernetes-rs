//! Tests for `cri_stats_provider` (`cri_stats_provider_test.go`).

use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::{v1, CriClient, CriError};
use kubernetes_rs_kubelet::cri_stats_provider::*;
use kubernetes_rs_kubelet::host_stats_provider::HostStats;
use kubernetes_rs_kubelet::server_stats::VolumeStats;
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
    fake.add_sandbox("sandbox0", &[]);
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
    let host = tempfile::tempdir().unwrap();
    let mut stats = list_pod_stats(&mut cri, true, &host_stats(host.path()), &|_| vec![])
        .await
        .unwrap();
    stats.sort_by(|a, b| a.pod_ref.name.cmp(&b.pod_ref.name));
    assert_eq!(stats.len(), 2);

    let p0 = &stats[0];
    assert_eq!(p0.pod_ref.name, "sandbox0-name");
    assert_eq!(p0.pod_ref.uid, "sandbox0-uid");
    assert_eq!(p0.pod_ref.namespace, "sandbox0-ns");
    assert_eq!(p0.start_time.unwrap().timestamp_nanos_opt(), Some(100));
    assert_eq!(p0.containers.as_ref().unwrap().len(), 2);
    let c0 = &p0.containers.as_ref().unwrap()[0];
    assert_eq!(c0.name, "c0");
    assert_eq!(c0.start_time.unwrap().timestamp_nanos_opt(), Some(110));
    assert_eq!(c0.cpu.usage_core_nano_seconds, Some(20));
    assert_eq!(c0.cpu.usage_nano_cores, Some(22));
    assert_eq!(c0.memory.working_set_bytes, Some(40));
    assert_eq!(c0.memory.rss_bytes, Some(44));
    // Absent swap stats are zero-filled, as in makeContainerStats.
    assert_eq!(c0.swap.swap_usage_bytes, Some(0));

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
    assert_eq!(p1.containers.as_ref().unwrap().len(), 1);
    assert_eq!(p1.containers.as_ref().unwrap()[0].name, "c2");
}

fn host_stats(dir: &std::path::Path) -> HostStats {
    let dir = dir.to_str().unwrap();
    HostStats::new(dir, Some(dir), dir).unwrap()
}

/// `listPodStatsPartiallyFromCRI` without cAdvisor: gate off and
/// `Unimplemented` both build the pods from `ListContainerStats`, the pod
/// CPU and memory being the sum of its containers (`addPodCPUMemoryStats`).
#[tokio::test]
async fn list_pod_stats_partially_from_cri_sums_containers() {
    let sandbox = fake_sandbox("name", "uid", "ns", 100, true);
    let c0 = fake_container(&sandbox, "c0", 110, true);
    let c1 = fake_container(&sandbox, "c1", 120, true);
    for unimplemented in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("partial.sock");
        let fake = FakeCri::new();
        if unimplemented {
            fake.unimplement_list_pod_sandbox_stats();
        }
        fake.set_container_stats(vec![
            fake_container_stats(&c0, 2),
            fake_container_stats(&c1, 3),
        ]);
        fake.add_pod_sandbox(sandbox.clone());
        fake.add_full_container(c0.clone());
        fake.add_full_container(c1.clone());
        std::mem::drop(fake.serve(&sock));
        let mut cri = CriClient::connect(&sock).await.unwrap();
        let stats = list_pod_stats(
            &mut cri,
            unimplemented,
            &host_stats(dir.path()),
            &|_| vec![],
        )
        .await
        .unwrap();
        assert_eq!(stats.len(), 1);
        let p = &stats[0];
        assert_eq!(p.pod_ref.uid, "uid");
        assert_eq!(p.containers.as_ref().unwrap().len(), 2);
        assert_eq!(p.cpu.as_ref().unwrap().usage_core_nano_seconds, Some(50));
        assert_eq!(p.cpu.as_ref().unwrap().usage_nano_cores, Some(55));
        assert_eq!(p.memory.as_ref().unwrap().working_set_bytes, Some(100));
        assert!(p.network.is_none());
    }
}

/// `TestCRIListPodStats` (`cri_stats_provider_test.go:101`),
/// `checkCRILogsStats` and `checkEphemeralStorageStats`: container logs, the
/// writable layer's filesystem capacity and the pod's ephemeral storage.
#[tokio::test]
async fn list_pod_stats_reports_log_rootfs_and_ephemeral_storage() {
    let host = tempfile::tempdir().unwrap();
    let root = host.path().to_str().unwrap();
    let pod_logs = host.path().join("ns_name_uid");
    std::fs::create_dir_all(pod_logs.join("c0")).unwrap();
    std::fs::write(pod_logs.join("c0/0.log"), vec![b'a'; 8192]).unwrap();
    std::fs::write(pod_logs.join("pod.log"), vec![b'b'; 4096]).unwrap();
    let pod_dir = host.path().join("pods/uid");
    std::fs::create_dir_all(&pod_dir).unwrap();
    std::fs::write(pod_dir.join("etc-hosts"), "127.0.0.1 localhost").unwrap();
    let du = |p: std::path::PathBuf| {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(p).unwrap().blocks() * 512
    };
    let logs = du(pod_logs.join("c0/0.log"));
    let pod_log = du(pod_logs.join("pod.log"));
    let etc_hosts = du(pod_dir.join("etc-hosts"));

    let sandbox = fake_sandbox("name", "uid", "ns", 100, true);
    let c0 = fake_container(&sandbox, "c0", 110, true);
    let mut stats = fake_container_stats(&c0, 2);
    stats.writable_layer = Some(v1::FilesystemUsage {
        timestamp: 7,
        fs_id: Some(v1::FilesystemIdentifier {
            mountpoint: root.to_string(),
        }),
        used_bytes: u(1000),
        inodes_used: u(3),
    });
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fs.sock");
    let fake = FakeCri::new();
    fake.set_pod_sandbox_stats(vec![fake_sandbox_stats(&sandbox, 1, vec![stats])]);
    fake.add_pod_sandbox(sandbox);
    fake.add_full_container(c0);
    std::mem::drop(fake.serve(&sock));
    let mut cri = CriClient::connect(&sock).await.unwrap();

    let volume = VolumeStats {
        time: None,
        available_bytes: None,
        capacity_bytes: None,
        used_bytes: Some(500),
        inodes_free: None,
        inodes: None,
        inodes_used: Some(2),
        name: "scratch".into(),
        pvc_ref: None,
        volume_health_stats: None,
    };
    let got = list_pod_stats(&mut cri, true, &host_stats(host.path()), &|uid| {
        assert_eq!(uid, "uid");
        vec![volume.clone()]
    })
    .await
    .unwrap();

    let c = &got[0].containers.as_ref().unwrap()[0];
    assert!(c.rootfs.capacity_bytes.unwrap() > 0);
    assert!(c.rootfs.available_bytes.is_some());
    assert!(c.rootfs.inodes.is_some() && c.rootfs.inodes_free.is_some());
    let log_stats = c.logs.as_ref().unwrap();
    assert_eq!(log_stats.used_bytes, Some(logs));
    assert_eq!(log_stats.inodes_used, Some(1));
    assert!(log_stats.capacity_bytes.unwrap() > 0);

    let eph = got[0].ephemeral_storage.as_ref().unwrap();
    assert_eq!(
        eph.used_bytes,
        Some(1000 + logs + 500 + pod_log + etc_hosts)
    );
    assert_eq!(eph.inodes_used, Some(3 + 1 + 2 + 1 + 1));
    assert!(eph.capacity_bytes.unwrap() > 0);
    let json = serde_json::to_value(&got[0]).unwrap();
    assert!(json["ephemeral-storage"]["usedBytes"].is_u64());
    assert!(json["containers"][0]["logs"]["usedBytes"].is_u64());
}

/// A missing log directory omits the logs; a filesystem unknown to this node
/// omits the capacity (`getFsInfo`, `cri_stats_provider.go:564-584`).
#[test]
fn absent_log_directory_and_unknown_filesystem_are_omitted() {
    let dir = tempfile::tempdir().unwrap();
    let host = host_stats(dir.path());
    assert!(host.container_log_stats("ns", "name", "uid", "c").is_err());
    assert!(host.fs_info("/nonexistent/image/fs").unwrap().is_none());
    assert!(host.etc_hosts_stats("uid").unwrap().is_none());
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

fn psi(total: u64) -> Option<v1::PsiStats> {
    Some(v1::PsiStats {
        full: Some(v1::PsiData {
            total,
            avg10: 1.5,
            avg60: 2.5,
            avg300: 3.5,
        }),
        some: None,
    })
}

/// `makeContainerStats` copies the CRI writable layer into the container
/// rootfs (time, usedBytes, inodesUsed) and does not copy the container
/// memory `availableBytes` / page faults (`cri_stats_provider.go:788-796`).
#[test]
fn container_rootfs_from_writable_layer() {
    let container = v1::Container::default();
    let mut stats = container_stats("c");
    stats.writable_layer = Some(v1::FilesystemUsage {
        timestamp: 77,
        fs_id: None,
        used_bytes: u(5),
        inodes_used: u(6),
    });
    stats.memory = Some(v1::MemoryUsage {
        available_bytes: u(1),
        page_faults: u(2),
        major_page_faults: u(3),
        ..Default::default()
    });
    let got = make_container_stats(&stats, &container);
    assert_eq!(got.rootfs.time.unwrap().timestamp_nanos_opt(), Some(77));
    assert_eq!(got.rootfs.used_bytes, Some(5));
    assert_eq!(got.rootfs.inodes_used, Some(6));
    assert_eq!(got.memory.available_bytes, None);
    assert_eq!(got.memory.page_faults, None);
    assert_eq!(got.memory.major_page_faults, None);
    // No writable layer: empty rootfs, as upstream's `&FsStats{}`.
    let empty = make_container_stats(&container_stats("c"), &container);
    assert_eq!(empty.rootfs, FsStats::default());
}

/// `makePSIStats` / `addCRIPodIOStats`: PSI and IO stats only with `KubeletPSI`.
#[test]
#[serial_test::serial]
fn psi_and_io_stats_follow_kubelet_psi_gate() {
    let container = v1::Container::default();
    let mut stats = container_stats("c");
    stats.cpu = Some(v1::CpuUsage {
        timestamp: 1,
        psi: psi(9),
        ..Default::default()
    });
    stats.io = Some(v1::IoUsage {
        timestamp: 4,
        psi: psi(8),
    });
    let sandbox = v1::PodSandboxStats {
        linux: Some(v1::LinuxPodSandboxStats {
            io: Some(v1::IoUsage {
                timestamp: 5,
                psi: psi(7),
            }),
            memory: Some(v1::MemoryUsage {
                timestamp: 6,
                psi: psi(6),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let set = |on: bool| {
        kubernetes_rs_common::feature_gates::set_from_map(&[("KubeletPSI".to_string(), on)])
            .unwrap()
    };
    // `KubeletPSI` is Beta (default on) in 1.35: switch it off first.
    set(false);
    let off = make_container_stats(&stats, &container);
    let mut ps_off = PodStats::default();
    add_cri_pod_stats(&mut ps_off, &sandbox);
    set(true);
    let on = make_container_stats(&stats, &container);
    let mut ps = PodStats::default();
    add_cri_pod_stats(&mut ps, &sandbox);
    let missing_io = make_container_stats(&container_stats("c"), &container);
    assert!(off.cpu.psi.is_none() && off.io.is_none());
    assert!(ps_off.io.is_none() && ps_off.memory.unwrap().psi.is_none());

    let cpu_psi = on.cpu.psi.unwrap();
    assert_eq!(cpu_psi.full.total, 9);
    assert_eq!(cpu_psi.full.avg300, 3.5);
    assert_eq!(cpu_psi.some, PsiData::default());
    let io = on.io.unwrap();
    assert_eq!(io.time.unwrap().timestamp_nanos_opt(), Some(4));
    assert_eq!(io.psi.unwrap().full.total, 8);
    assert_eq!(ps.io.unwrap().psi.unwrap().full.total, 7);
    assert_eq!(ps.memory.unwrap().psi.unwrap().full.total, 6);
    // No CRI io usage: IOStats is still present with a time and no PSI.
    let io = missing_io.io.unwrap();
    assert!(io.time.is_some() && io.psi.is_none());
}

/// `ListPodCPUAndMemoryStats` (`cri_stats_provider.go:382-406`): only pod CPU
/// and memory; no containers (nil, so `null`), network, process, IO or rootfs stats.
#[tokio::test]
async fn pod_cpu_and_memory_stats_only() {
    let (mut cri, _d) = serve_two_pods("cpumem").await;
    assert!(list_pod_cpu_and_memory_stats(&mut cri, false)
        .await
        .unwrap()
        .is_none());
    let mut stats = list_pod_cpu_and_memory_stats(&mut cri, true)
        .await
        .unwrap()
        .unwrap();
    stats.sort_by(|a, b| a.pod_ref.name.cmp(&b.pod_ref.name));
    assert_eq!(stats.len(), 2);
    let p0 = &stats[0];
    assert_eq!(p0.pod_ref.uid, "sandbox0-uid");
    assert_eq!(p0.start_time.unwrap().timestamp_nanos_opt(), Some(100));
    assert_eq!(p0.cpu.as_ref().unwrap().usage_core_nano_seconds, Some(30));
    assert_eq!(p0.memory.as_ref().unwrap().working_set_bytes, Some(42));
    assert_eq!(p0.memory.as_ref().unwrap().page_faults, Some(44));
    let json = serde_json::to_value(p0).unwrap();
    let mut keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, ["containers", "cpu", "memory", "podRef", "startTime"]);
    // `Containers` has no omitempty and stays nil here: `null` on the wire.
    assert!(p0.containers.is_none());
    assert_eq!(json["containers"], serde_json::Value::Null);
}

/// A non-`Unimplemented` `ListPodSandboxStats` failure is returned by both
/// listings (`cri_stats_provider.go:175-181`, `:410-413`), which the
/// `/stats/summary` handler turns into HTTP 500.
#[tokio::test]
async fn legitimate_cri_error_is_returned() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("err.sock");
    let fake = FakeCri::new();
    fake.fail_list_pod_sandbox_stats("runtime broke");
    std::mem::drop(fake.serve(&sock));
    let mut cri = CriClient::connect(&sock).await.unwrap();
    let err = list_pod_stats(&mut cri, true, &host_stats(dir.path()), &|_| vec![])
        .await
        .unwrap_err();
    assert!(!is_unimplemented(&err) && err.to_string().contains("runtime broke"));
    let err = list_pod_cpu_and_memory_stats(&mut cri, true)
        .await
        .unwrap_err();
    assert!(!is_unimplemented(&err));
}
