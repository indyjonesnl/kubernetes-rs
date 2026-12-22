//! Ported from `pkg/kubelet/nodestatus/setters_test.go` (`TestMachineInfo`,
//! `TestVersionInfo`, `TestGoRuntime`) and cadvisor's machine info readers,
//! over a fake `/proc` + `/sys` + `/etc` tree.

use kubernetes_rs_kubelet_core::machine_info::*;
use std::collections::HashMap;
use std::path::Path;

fn put(root: &Path, rel: &str, body: &str) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, body).unwrap();
}

fn cpu(root: &Path, base: &str, id: u32) {
    put(
        root,
        &format!("{base}/cpu{id}/topology/core_id"),
        &format!("{id}\n"),
    );
    put(
        root,
        &format!("{base}/cpu{id}/topology/physical_package_id"),
        "0\n",
    );
}

fn fake_machine(root: &Path, cpus: u32) {
    put(
        root,
        "proc/meminfo",
        "MemTotal:        2048000 kB\nMemFree: 1 kB\nSwapTotal:       1024 kB\n",
    );
    put(root, "proc/cpuinfo", "");
    put(root, "etc/machine-id", "mid\n");
    put(root, "proc/sys/kernel/random/boot_id", "boot\n");
    put(root, "sys/class/dmi/id/product_uuid", "uuid\n");
    for i in 0..cpus {
        cpu(root, "sys/devices/system/cpu", i);
    }
}

#[test]
fn machine_info_reads_identifiers_cpu_memory() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 4);
    let m = read_machine_info(d.path()).unwrap();
    assert_eq!(m.num_cores, 4);
    assert_eq!(m.memory_capacity, 2048000 * 1024);
    assert_eq!(m.swap_capacity, 1024 * 1024);
    assert_eq!(
        (
            m.machine_id.as_str(),
            m.boot_id.as_str(),
            m.system_uuid.as_str()
        ),
        ("mid", "boot", "uuid")
    );
    assert!(m.huge_pages.is_empty());
}

#[test]
fn machine_info_machine_id_and_uuid_fallbacks() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 1);
    std::fs::remove_file(d.path().join("etc/machine-id")).unwrap();
    std::fs::remove_file(d.path().join("sys/class/dmi/id/product_uuid")).unwrap();
    put(d.path(), "var/lib/dbus/machine-id", "dbus\n");
    put(d.path(), "proc/device-tree/system-id", "ppc-id\0");
    let m = read_machine_info(d.path()).unwrap();
    assert_eq!(m.machine_id, "dbus");
    assert_eq!(m.system_uuid, "ppc-id");
}

/// cadvisor `getCPUTopology` (sysinfo.go:291-309): without NUMA node
/// directories the count is the number of CPU directories, offline CPUs and
/// missing core ids included, as long as the topology is readable.
#[test]
fn machine_info_without_numa_counts_cpu_directories() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 4);
    put(d.path(), "sys/devices/system/cpu/online", "0-1,3\n");
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 4);
    std::fs::remove_file(
        d.path()
            .join("sys/devices/system/cpu/cpu3/topology/core_id"),
    )
    .unwrap();
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 4);
}

/// No `physical_package_id` anywhere: the CPU count (sysinfo.go:305-308).
#[test]
fn machine_info_no_package_ids_falls_back_to_cpu_count() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 3);
    for i in 0..3 {
        std::fs::remove_file(d.path().join(format!(
            "sys/devices/system/cpu/cpu{i}/topology/physical_package_id"
        )))
        .unwrap();
    }
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 3);
}

/// A malformed topology value makes `GetTopology` fail; `NumCores` stays 0
/// (info.go:112-115) and the machine info itself is still produced.
#[test]
fn machine_info_malformed_topology_gives_zero_cores() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 2);
    put(
        d.path(),
        "sys/devices/system/cpu/cpu1/topology/physical_package_id",
        "x\n",
    );
    let m = read_machine_info(d.path()).unwrap();
    assert_eq!(m.num_cores, 0);
    assert_eq!(m.machine_id, "mid");
    // Package ids present but a core id is malformed: getCoresInfo errors.
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 2);
    put(
        d.path(),
        "sys/devices/system/cpu/cpu0/topology/core_id",
        "?\n",
    );
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 0);
}

/// With NUMA nodes (getCoresInfo, sysinfo.go:432-508) offline CPUs and CPUs
/// without `core_id` / `physical_package_id` are not counted.
#[test]
fn machine_info_numa_skips_offline_and_incomplete_cpus() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 0);
    for id in 0..4 {
        cpu(d.path(), "sys/devices/system/node/node0", id);
    }
    put(d.path(), "sys/devices/system/cpu/online", "0-1,3\n");
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 3);
    std::fs::remove_file(
        d.path()
            .join("sys/devices/system/node/node0/cpu3/topology/core_id"),
    )
    .unwrap();
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 2);
    std::fs::remove_file(
        d.path()
            .join("sys/devices/system/node/node0/cpu1/topology/physical_package_id"),
    )
    .unwrap();
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 1);
}

/// A malformed per-node `meminfo`, `distance` or `hugepages` entry fails the
/// whole topology (sysinfo.go:391-429, 165-201): cores 0.
#[test]
fn machine_info_numa_node_files_must_parse() {
    for (rel, body) in [
        ("meminfo", "garbage\n"),
        ("distance", "10 x\n"),
        ("hugepages/hugepages-2048kB/nr_hugepages", "none\n"),
    ] {
        let d = tempfile::tempdir().unwrap();
        fake_machine(d.path(), 0);
        cpu(d.path(), "sys/devices/system/node/node0", 0);
        assert_eq!(
            read_machine_info(d.path()).unwrap().num_cores,
            1,
            "{rel} baseline"
        );
        put(
            d.path(),
            &format!("sys/devices/system/node/node0/{rel}"),
            body,
        );
        assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 0, "{rel}");
    }
    // A well-formed node meminfo/distance is fine.
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 0);
    cpu(d.path(), "sys/devices/system/node/node0", 0);
    put(
        d.path(),
        "sys/devices/system/node/node0/meminfo",
        "Node 0 MemTotal:  1024 kB\n",
    );
    put(
        d.path(),
        "sys/devices/system/node/node0/distance",
        "10 21\n",
    );
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 1);
}

/// A malformed `online` file marks every CPU offline (sysfs.go:456-501).
#[test]
fn machine_info_malformed_online_file_means_all_offline() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 0);
    for id in 0..2 {
        cpu(d.path(), "sys/devices/system/node/node0", id);
    }
    put(d.path(), "sys/devices/system/cpu/online", "1-2-3\n");
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 0);
}

#[test]
fn machine_info_counts_cpus_per_numa_node() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 0);
    for (node, ids) in [(0, [0, 1]), (1, [2, 3])] {
        for id in ids {
            cpu(d.path(), &format!("sys/devices/system/node/node{node}"), id);
        }
    }
    assert_eq!(read_machine_info(d.path()).unwrap().num_cores, 4);
}

#[test]
fn machine_info_errors_without_cpus_or_meminfo() {
    let d = tempfile::tempdir().unwrap();
    assert!(read_machine_info(d.path()).is_err());
    put(d.path(), "proc/meminfo", "garbage\n");
    assert!(read_machine_info(d.path()).is_err());
}

#[test]
fn machine_info_hugepages() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 1);
    put(
        d.path(),
        "sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages",
        "4\n",
    );
    put(
        d.path(),
        "sys/kernel/mm/hugepages/hugepages-1048576kB/nr_hugepages",
        "1\n",
    );
    let m = read_machine_info(d.path()).unwrap();
    assert_eq!(m.huge_pages.len(), 2);
    let cap = capacity_from_machine_info(&m, 110, 0);
    assert_eq!(cap["hugepages-2Mi"], "8Mi");
    assert_eq!(cap["hugepages-1Gi"], "1Gi");
    put(
        d.path(),
        "sys/kernel/mm/hugepages/hugepages-64kB/nr_hugepages",
        "x\n",
    );
    assert!(read_machine_info(d.path()).is_err());
}

fn info(cores: u64, mem: u64) -> MachineInfo {
    MachineInfo {
        num_cores: cores,
        memory_capacity: mem,
        ..Default::default()
    }
}

/// `TestMachineInfo` "machine identifiers, basic capacity and allocatable".
#[test]
fn machine_info_capacity_and_allocatable_basic() {
    let cap = capacity_from_machine_info(&info(2, 1024), 110, 0);
    assert_eq!(cap["cpu"], "2");
    assert_eq!(cap["memory"], "1Ki");
    assert_eq!(cap["pods"], "110");
    assert_eq!(allocatable_from_capacity(&cap, &HashMap::new()), cap);
}

/// `TestMachineInfo` podsPerCore cases.
#[test]
fn machine_info_pods_per_core() {
    // podsPerCore greater than zero, but less than maxPods/cores
    assert_eq!(
        capacity_from_machine_info(&info(2, 1024), 10, 4)["pods"],
        "8"
    );
    // podsPerCore greater than maxPods/cores
    assert_eq!(
        capacity_from_machine_info(&info(2, 1024), 10, 6)["pods"],
        "10"
    );
}

/// `TestMachineInfo`: reservations are subtracted, never below zero, and
/// huge pages come out of allocatable memory.
#[test]
fn machine_info_allocatable_reservation_and_hugepages() {
    let mut m = info(2, 10 * 1024 * 1024);
    m.huge_pages = vec![HugePagesInfo {
        page_size: 2048,
        num_pages: 2,
    }];
    let cap = capacity_from_machine_info(&m, 110, 0);
    let res = HashMap::from([
        ("cpu".to_string(), "500m".to_string()),
        ("memory".to_string(), "1Mi".to_string()),
        ("pods".to_string(), "200".to_string()),
    ]);
    let a = allocatable_from_capacity(&cap, &res);
    assert_eq!(a["cpu"], "1500m");
    assert_eq!(a["memory"], "5Mi"); // 10Mi - 1Mi reserved - 4Mi hugepages
    assert_eq!(a["pods"], "0");
    assert_eq!(a["hugepages-2Mi"], "4Mi");
}

/// `TestMachineInfo` "machine info error".
#[test]
fn machine_info_error_capacity() {
    let c = capacity_without_machine_info(110);
    assert_eq!(
        (c["cpu"].as_str(), c["memory"].as_str(), c["pods"].as_str()),
        ("0", "0", "110")
    );
}

/// `TestVersionInfo`.
#[test]
fn machine_info_version_info() {
    let d = tempfile::tempdir().unwrap();
    put(d.path(), "proc/sys/kernel/osrelease", "6.1.0-test\n");
    put(
        d.path(),
        "etc/os-release",
        "NAME=\"X\"\nPRETTY_NAME=\"Debian GNU/Linux 12 (bookworm)\"\n",
    );
    let v = read_version_info(d.path());
    assert_eq!(v.kernel_version, "6.1.0-test");
    assert_eq!(v.container_os_version, "Debian GNU/Linux 12 (bookworm)");

    put(d.path(), "etc/os-release", "NAME=x\n");
    assert_eq!(read_version_info(d.path()).container_os_version, "Linux");
    std::fs::remove_file(d.path().join("etc/os-release")).unwrap();
    put(d.path(), "usr/lib/os-release", "PRETTY_NAME=Stateless\n");
    assert_eq!(
        read_version_info(d.path()).container_os_version,
        "Stateless"
    );
    std::fs::remove_file(d.path().join("usr/lib/os-release")).unwrap();
    assert_eq!(read_version_info(d.path()).container_os_version, "Unknown");
    std::fs::remove_file(d.path().join("proc/sys/kernel/osrelease")).unwrap();
    assert_eq!(read_version_info(d.path()).kernel_version, "Unknown");
}

/// `TestGoRuntime`: the Go names of this build.
#[test]
fn machine_info_go_runtime() {
    assert_eq!(go_os(), "linux");
    let arch = go_arch();
    #[cfg(target_arch = "x86_64")]
    assert_eq!(arch, "amd64");
    #[cfg(target_arch = "aarch64")]
    assert_eq!(arch, "arm64");
    assert!(!arch.is_empty());
}

#[test]
fn machine_info_ephemeral_storage_capacity() {
    let d = tempfile::tempdir().unwrap();
    let s = ephemeral_storage_capacity(d.path()).unwrap();
    assert_ne!(s, "0");
    assert!(ephemeral_storage_capacity(&d.path().join("nope")).is_err());
}

// --- NodeCapacityInfo ------------------------------------------------------

fn capacity_info_root(root: &Path) {
    fake_machine(root, 2);
    put(root, "proc/sys/kernel/osrelease", "6.1.0-test\n");
    put(root, "etc/os-release", "PRETTY_NAME=\"Test OS 1.0\"\n");
}

#[test]
fn node_capacity_info_build_machine_readable() {
    let d = tempfile::tempdir().unwrap();
    capacity_info_root(d.path());
    let info = NodeCapacityInfo::build(d.path(), 110, 0);
    // Capacity: machine-derived, plus ephemeral-storage from the rootfs.
    assert_eq!(info.capacity["cpu"], "2");
    assert_eq!(info.capacity["memory"], "2000Mi"); // 2048000 kB
    assert_eq!(info.capacity["pods"], "110");
    assert!(
        info.capacity
            .get("ephemeral-storage")
            .map(|s| !s.is_empty())
            .unwrap_or(false),
        "ephemeral-storage from the root fs expected, got {:?}",
        info.capacity.get("ephemeral-storage")
    );
    // Allocable copies capacity (empty reservation, no hugepages).
    assert_eq!(info.allocatable, info.capacity);
    // Identity inputs.
    let m = info.machine_info.clone().expect("machine info readable");
    assert_eq!(m.num_cores, 2);
    assert_eq!(m.swap_capacity, 1024 * 1024);
    assert_eq!(m.machine_id, "mid");
    assert_eq!(m.system_uuid, "uuid");
    assert_eq!(m.boot_id, "boot");
    assert_eq!(info.version_info.kernel_version, "6.1.0-test");
    assert_eq!(info.version_info.container_os_version, "Test OS 1.0");
}

#[test]
fn node_capacity_info_build_with_hugepages() {
    let d = tempfile::tempdir().unwrap();
    capacity_info_root(d.path());
    put(
        d.path(),
        "sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages",
        "4\n",
    );
    let info = NodeCapacityInfo::build(d.path(), 110, 0);
    // hugepage capacity comes from the machine (4 x 2Mi = 8Mi), and the
    // reserved memory comes out of allocatable (but not hugepages themselves).
    assert_eq!(info.capacity["hugepages-2Mi"], "8Mi");
    // allocatable subtracts the hugepages from memory: 2000Mi - 8Mi = 1992Mi
    assert_eq!(info.allocatable["memory"], "1992Mi");
    assert_eq!(info.allocatable["hugepages-2Mi"], "8Mi");
    // cpu/pods are unchanged by hugepages.
    assert_eq!(info.allocatable["cpu"], "2");
    assert_eq!(info.allocatable["pods"], "110");
}

#[test]
fn node_capacity_info_build_machine_unreadable() {
    // Nonexistent root: machine info read fails.
    let d = tempfile::tempdir().unwrap();
    let bogus = d.path().join("nope");
    let info = NodeCapacityInfo::build(&bogus, 110, 0);
    // Error branch of MachineInfo setter: cpu 0 / memory 0 / pods maxPods and
    // NO ephemeral-storage entry (the Ready condition reports the missing key).
    assert_eq!(info.capacity["cpu"], "0");
    assert_eq!(info.capacity["memory"], "0");
    assert_eq!(info.capacity["pods"], "110");
    assert!(!info.capacity.contains_key("ephemeral-storage"));
    assert_eq!(info.allocatable, info.capacity);
    assert!(info.machine_info.is_none());
    // Version info degrades gracefully: the readers never fail, they answer
    // "Unknown" (osrelease/os-release missing).
    assert_eq!(info.version_info.kernel_version, "Unknown");
    assert_eq!(info.version_info.container_os_version, "Unknown");
}

#[test]
fn node_capacity_info_build_uses_max_pods_and_pods_per_core() {
    let d = tempfile::tempdir().unwrap();
    capacity_info_root(d.path());
    // podsPerCore 0: pods == maxPods; podsPerCore 2 with 2 cores: 4.
    let info = NodeCapacityInfo::build(d.path(), 7, 0);
    assert_eq!(info.capacity["pods"], "7");
    let info = NodeCapacityInfo::build(d.path(), 110, 2);
    assert_eq!(info.capacity["pods"], "4");
    // podsPerCore capped by maxPods.
    let info = NodeCapacityInfo::build(d.path(), 3, 2);
    assert_eq!(info.capacity["pods"], "3");
}

/// `GetPhysicalCores` / `GetSockets` (machine.go:72-98): unique `core id` and
/// `physical id` lines of `/proc/cpuinfo` — the same core id on two sockets
/// counts once, as the regexp match text is what is made unique.
#[test]
fn physical_cores_and_sockets_from_proc_cpuinfo() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 4);
    put(
        d.path(),
        "proc/cpuinfo",
        "processor\t: 0\nphysical id\t: 0\ncore id\t\t: 0\n\n\
         processor\t: 1\nphysical id\t: 0\ncore id\t\t: 1\n\n\
         processor\t: 2\nphysical id\t: 1\ncore id\t\t: 0\n\n\
         processor\t: 3\nphysical id\t: 1\ncore id\t\t: 1\n",
    );
    let m = read_machine_info(d.path()).unwrap();
    assert_eq!(m.num_physical_cores, 2);
    assert_eq!(m.num_sockets, 2);
}

/// Without `core id` / `physical id` in `/proc/cpuinfo` (arm) both fall back
/// to the unique sysfs topology values (`GetUniqueCPUPropertyCount`).
#[test]
fn physical_cores_and_sockets_fall_back_to_sysfs() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 4);
    for (i, (core, pkg)) in [(0, 0), (1, 0), (0, 1), (1, 1)].iter().enumerate() {
        put(
            d.path(),
            &format!("sys/devices/system/cpu/cpu{i}/topology/core_id"),
            &format!("{core}\n"),
        );
        put(
            d.path(),
            &format!("sys/devices/system/cpu/cpu{i}/topology/physical_package_id"),
            &format!("{pkg}\n"),
        );
    }
    let m = read_machine_info(d.path()).unwrap();
    // `<core_id>_<package_id>` pairs are unique per socket here.
    assert_eq!(m.num_physical_cores, 4);
    assert_eq!(m.num_sockets, 2);

    // An offline CPU is skipped.
    put(d.path(), "sys/devices/system/cpu/online", "0-2\n");
    assert_eq!(read_machine_info(d.path()).unwrap().num_physical_cores, 3);
}

/// `GetMachineMemoryByType` (machine.go:154-200) over EDAC `mc*/dimm*`.
#[test]
fn memory_by_type_from_edac() {
    let d = tempfile::tempdir().unwrap();
    fake_machine(d.path(), 2);
    // No EDAC directory (arm): empty, not an error.
    assert!(read_machine_info(d.path())
        .unwrap()
        .memory_by_type
        .is_empty());
    for (mc, dimm, ty, mb) in [
        ("mc0", "dimm0", "DDR4", "8192"),
        ("mc0", "dimm1", "DDR4", "8192"),
        ("mc1", "dimm0", "DDR3", "4096"),
    ] {
        let base = format!("sys/devices/system/edac/mc/{mc}/{dimm}");
        put(
            d.path(),
            &format!("{base}/dimm_mem_type"),
            &format!("{ty}\n"),
        );
        put(d.path(), &format!("{base}/size"), &format!("{mb}\n"));
    }
    let m = read_machine_info(d.path()).unwrap();
    assert_eq!(
        m.memory_by_type["DDR4"],
        MemoryInfo {
            capacity: 16384 * 1024 * 1024,
            dimm_count: 2
        }
    );
    assert_eq!(
        m.memory_by_type["DDR3"],
        MemoryInfo {
            capacity: 4096 * 1024 * 1024,
            dimm_count: 1
        }
    );
    assert_eq!(
        m.timestamp_ms, 0,
        "kubelet.go:679 clears MachineInfo.Timestamp"
    );
}
