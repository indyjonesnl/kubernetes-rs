//! `cgroup_manager`: the files `fs2` writes for the pod cgroup manager
//! (`pod_container_manager_linux.go`, `cgroup_manager_linux.go`).

use std::path::Path;

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet_runtime::cgroup_manager::{
    CgroupConfig, CgroupManager, PodContainerManager,
};
use kubernetes_rs_kubelet_runtime::cgroup_name::{CgroupName, QosContainersInfo};
use kubernetes_rs_kubelet_runtime::cpuset::parse;
use serde_json::json;

const CONTROLLERS: &str = "cpuset cpu io memory hugetlb pids";

fn manager(root: &Path) -> PodContainerManager {
    std::fs::write(root.join("cgroup.controllers"), CONTROLLERS).unwrap();
    let kubepods = CgroupName(vec!["kubepods".into()]);
    PodContainerManager {
        qos_containers: QosContainersInfo::new(&kubepods),
        cgroup_manager: CgroupManager::new(root, vec![2 << 20]).with_created_files(),
        pod_pids_limit: 100,
        enforce_cpu_limits: true,
        cpu_cfs_quota_period: 100_000,
    }
}

fn pod(uid: &str, resources: serde_json::Value) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": uid},
        "spec": {"containers": [{"name": "c", "image": "i", "resources": resources}]}
    }))
    .unwrap()
}

fn read(root: &Path, file: &str) -> String {
    std::fs::read_to_string(root.join(file)).unwrap_or_else(|e| panic!("{file}: {e}"))
}

#[test]
fn ensure_exists_writes_the_pod_resources() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let pods = manager(root);
    let burstable = pod(
        "a-1",
        json!({"requests": {"cpu": "250m"}, "limits": {"cpu": "500m", "memory": "64Mi"}}),
    );
    // `QOSContainerManager` creates these in a later slice.
    std::fs::create_dir_all(root.join("kubepods/burstable")).unwrap();
    pods.ensure_exists(&burstable).unwrap();

    let cgroup = "kubepods/burstable/poda-1";
    assert_eq!(read(root, &format!("{cgroup}/cpu.weight")), "10");
    assert_eq!(read(root, &format!("{cgroup}/cpu.max")), "50000 100000");
    assert_eq!(read(root, &format!("{cgroup}/memory.max")), "67108864");
    assert_eq!(read(root, &format!("{cgroup}/pids.max")), "100");
    assert_eq!(read(root, &format!("{cgroup}/hugetlb.2MB.max")), "0");
    assert_eq!(read(root, &format!("{cgroup}/hugetlb.2MB.rsvd.max")), "0");
    // Every controller is enabled on the ancestors, not on the leaf.
    let enabled = "+cpu +cpuset +hugetlb +io +memory +pids";
    for parent in ["", "kubepods/", "kubepods/burstable/"] {
        assert_eq!(
            read(root, &format!("{parent}cgroup.subtree_control")),
            enabled
        );
    }
    assert!(!root.join(cgroup).join("cgroup.subtree_control").exists());
}

#[test]
fn best_effort_pod_has_only_minimum_shares() {
    let dir = tempfile::tempdir().unwrap();
    let pods = manager(dir.path());
    pods.ensure_exists(&pod("b", json!({}))).unwrap();
    let cgroup = dir.path().join("kubepods/besteffort/podb");
    assert_eq!(read(&cgroup, "cpu.weight"), "1");
    assert!(!cgroup.join("cpu.max").exists());
    assert!(!cgroup.join("memory.max").exists());
}

/// `cgroupV2impl.Validate`: every kubelet controller the kernel offers.
#[test]
fn exists_needs_the_kubelet_controllers() {
    let dir = tempfile::tempdir().unwrap();
    let pods = manager(dir.path());
    let pod = pod("c", json!({}));
    assert!(!pods.exists(&pod));
    let cgroup = dir.path().join("kubepods/besteffort/podc");
    std::fs::create_dir_all(&cgroup).unwrap();
    std::fs::write(cgroup.join("cgroup.controllers"), "cpu cpuset memory pids").unwrap();
    let name = pods.pod_container_name(&pod).unwrap();
    let err = pods.cgroup_manager.validate(&name).unwrap_err();
    assert!(
        err.to_string().contains("missing controllers: hugetlb"),
        "{err}"
    );
    std::fs::write(cgroup.join("cgroup.controllers"), CONTROLLERS).unwrap();
    assert!(pods.exists(&pod));
    // An existing cgroup is left alone.
    pods.ensure_exists(&pod).unwrap();
    assert!(!cgroup.join("cpu.weight").exists());
}

#[test]
fn config_reads_back_and_cpu_limits_reduce() {
    let dir = tempfile::tempdir().unwrap();
    let pods = manager(dir.path());
    let pod = pod(
        "d",
        json!({"limits": {"cpu": "1", "memory": "1Mi"}, "requests": {"cpu": "1", "memory": "1Mi"}}),
    );
    pods.ensure_exists(&pod).unwrap();
    let name = pods.pod_container_name(&pod).unwrap();
    let cgroups = &pods.cgroup_manager;
    let cpu = cgroups.cpu_config(&name).unwrap();
    assert_eq!(cpu.cpu_quota, Some(100_000));
    assert_eq!(cpu.cpu_period, Some(100_000));
    // cpu.weight 39 reads back as the shares of that weight.
    assert_eq!(cpu.cpu_shares, Some(998));
    assert_eq!(cgroups.memory_config(&name).unwrap().memory, Some(1 << 20));
    cgroups.reduce_cpu_limits(&name).unwrap();
    assert_eq!(read(&cgroups.path(&name), "cpu.weight"), "1");
}

#[test]
fn pods_are_listed_from_the_cgroups_and_removed() {
    let dir = tempfile::tempdir().unwrap();
    let pods = manager(dir.path());
    for cgroup in [
        "kubepods/pod-g/container",
        "kubepods/burstable/podbu",
        "kubepods/besteffort/podbe",
        "kubepods/besteffort/unrelated",
    ] {
        std::fs::create_dir_all(dir.path().join(cgroup)).unwrap();
    }
    let found = pods.all_pods_from_cgroups().unwrap();
    assert_eq!(found.keys().collect::<Vec<_>>(), ["-g", "be", "bu"]);
    // `RemovePath`: sub-cgroups go first.
    pods.destroy(&found["-g"]).unwrap();
    assert!(!dir.path().join("kubepods/pod-g").exists());
    pods.destroy(&found["-g"]).unwrap();
}

/// `tryKillingCgroupProcesses`: processes of the pod cgroup and of the
/// container cgroups below it are killed before the cgroup is removed.
#[test]
fn destroy_kills_the_processes_left_in_the_cgroup() {
    use std::os::unix::process::ExitStatusExt;
    let dir = tempfile::tempdir().unwrap();
    let pods = manager(dir.path());
    let container = dir.path().join("kubepods/besteffort/pode/container");
    std::fs::create_dir_all(&container).unwrap();
    let mut child = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    std::fs::write(container.join("cgroup.procs"), format!("{}\n", child.id())).unwrap();
    let name = pods.all_pods_from_cgroups().unwrap()["e"].clone();
    assert_eq!(pods.cgroup_manager.pids(&name), [child.id() as i32]);
    // The fake cgroup.procs file keeps the directory from being removed.
    assert!(pods.destroy(&name).is_err());
    assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
}

/// `toResources` passes the CPU set on to `setCpuset`.
#[test]
fn update_writes_the_cpu_set() {
    let dir = tempfile::tempdir().unwrap();
    let pods = manager(dir.path());
    let name = CgroupName(vec!["kubepods".into()]);
    std::fs::create_dir_all(dir.path().join("kubepods")).unwrap();
    pods.cgroup_manager
        .update(&CgroupConfig {
            name,
            cpu_set: parse("0,1,2,5").unwrap(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(read(dir.path(), "kubepods/cpuset.cpus"), "0-2,5");
}

/// `containsDomainController`: huge page sizes of a node without the
/// `hugetlb` controller do not make a threaded parent fail.
#[test]
fn threaded_parent_takes_a_cgroup_without_domain_resources() {
    let dir = tempfile::tempdir().unwrap();
    let pods = manager(dir.path());
    std::fs::write(dir.path().join("cgroup.controllers"), "cpu cpuset pids").unwrap();
    let parent = dir.path().join("kubepods");
    std::fs::create_dir_all(&parent).unwrap();
    std::fs::write(parent.join("cgroup.type"), "threaded\n").unwrap();
    let config = CgroupConfig {
        name: CgroupName(vec!["kubepods".into()]),
        pids_limit: Some(10),
        ..Default::default()
    };
    pods.cgroup_manager.create(&config).unwrap();
    assert_eq!(read(&parent, "pids.max"), "10");
}
