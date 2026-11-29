//! Tests for the machine `machine_*` metrics served on `/metrics/cadvisor`
//! (`server_machine_metrics.rs` + the merged render in `server_cri_metrics.rs`).
//!
//! Ported behavioral expectations from cadvisor's
//! `metrics/prometheus_machine.go` (`NewPrometheusMachineCollector` /
//! `Collect`): base labels machine_id, system_uuid, boot_id; the
//! machine_scrape_error gauge always emitted (1 on error, 0 otherwise);
//! metric families omitted on the error path; families sorted by name.

use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::machine_info::MachineInfo;
use kubernetes_rs_kubelet::server_cri_metrics::{render_with_machine, CriMetricsCollector};
use kubernetes_rs_kubelet::server_machine_metrics::render_machine_metrics;

fn machine_info() -> MachineInfo {
    MachineInfo {
        num_cores: 4,
        memory_capacity: 2048 * 1024 * 1024,
        swap_capacity: 1024 * 1024 * 1024,
        huge_pages: vec![],
        machine_id: "mid".to_string(),
        system_uuid: "uuid".to_string(),
        boot_id: "boot".to_string(),
    }
}

#[test]
fn renders_base_metrics_with_base_labels() {
    let out = render_machine_metrics(Some(&machine_info()));
    // Sorted by family name: all four families present, scrape_error 0.
    assert!(out.contains("# HELP machine_cpu_cores Number of logical CPU cores."));
    assert!(out.contains("# HELP machine_memory_bytes Amount of memory installed on the machine."));
    assert!(out.contains("# HELP machine_scrape_error 1 if there was an error while getting machine metrics, 0 otherwise."));
    assert!(
        out.contains("# HELP machine_swap_bytes Amount of swap memory available on the machine.")
    );
    assert!(out.contains("# TYPE machine_cpu_cores gauge"));
    assert!(out.contains("machine_scrape_error 0\n"));
    assert!(out.contains(
        "machine_cpu_cores{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\"} 4\n"
    ));
    assert!(out.contains("machine_memory_bytes{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\"} 2147483648\n"));
    assert!(out.contains(
        "machine_swap_bytes{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\"} 1073741824\n"
    ));
}

#[test]
fn error_path_emits_only_scrape_error() {
    let out = render_machine_metrics(None);
    assert_eq!(
        out,
        "# HELP machine_scrape_error 1 if there was an error while getting machine metrics, 0 otherwise.\n\
         # TYPE machine_scrape_error gauge\n\
         machine_scrape_error 1\n"
    );
}

#[test]
fn label_values_are_escaped() {
    let mut info = machine_info();
    info.machine_id = "a\"b\\c\nd".to_string();
    let out = render_machine_metrics(Some(&info));
    assert!(out.contains("machine_id=\"a\\\"b\\\\c\\nd\""));
}

#[test]
fn renders_machine_families_in_family_order() {
    let out = render_machine_metrics(Some(&machine_info()));
    let cpu_pos = out.find("# HELP machine_cpu_cores").unwrap();
    let mem_pos = out.find("# HELP machine_memory_bytes").unwrap();
    let err_pos = out.find("# HELP machine_scrape_error").unwrap();
    let swap_pos = out.find("# HELP machine_swap_bytes").unwrap();
    assert!(cpu_pos < mem_pos, "cpu before memory");
    assert!(mem_pos < err_pos, "memory before scrape_error");
    assert!(err_pos < swap_pos, "scrape_error before swap");
}

#[test]
fn merged_render_interleaves_machine_and_cri_families_by_name() {
    let descs = vec![v1::MetricDescriptor {
        name: "container_memory_usage_bytes".to_string(),
        help: "mem".to_string(),
        label_keys: vec!["container".to_string()],
    }];
    let collector = CriMetricsCollector::new(&descs);
    let pods = vec![v1::PodSandboxMetrics {
        pod_sandbox_id: "s1".to_string(),
        metrics: vec![],
        container_metrics: vec![v1::ContainerMetrics {
            container_id: "c1".to_string(),
            metrics: vec![v1::Metric {
                name: "container_memory_usage_bytes".to_string(),
                timestamp: 0,
                metric_type: v1::MetricType::Gauge as i32,
                label_values: vec!["app".to_string()],
                value: Some(v1::UInt64Value { value: 7 }),
            }],
        }],
    }];
    let out = render_with_machine(Some(&machine_info()), Some(&collector), &pods);
    // "container_*" sorts before "machine_*".
    let container_pos = out.find("# HELP container_memory_usage_bytes").unwrap();
    let cpu_pos = out.find("# HELP machine_cpu_cores").unwrap();
    let mem_pos = out.find("# HELP machine_memory_bytes").unwrap();
    let err_pos = out.find("# HELP machine_scrape_error").unwrap();
    let swap_pos = out.find("# HELP machine_swap_bytes").unwrap();
    assert!(container_pos < cpu_pos);
    assert!(cpu_pos < mem_pos);
    assert!(mem_pos < err_pos);
    assert!(err_pos < swap_pos);
    assert!(out.contains("container_memory_usage_bytes{container=\"app\"} 7\n"));
    assert!(out.contains(
        "machine_cpu_cores{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\"} 4\n"
    ));
}

#[test]
fn merged_render_without_cri_still_emits_machine_families() {
    let out = render_with_machine(Some(&machine_info()), None, &[]);
    assert!(out.contains(
        "machine_cpu_cores{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\"} 4\n"
    ));
    assert!(out.contains("machine_scrape_error 0\n"));
    assert!(!out.contains("container_"));
}

#[test]
fn merged_render_with_machine_failure_emits_only_scrape_error() {
    let out = render_with_machine(None, None, &[]);
    assert!(out.contains("machine_scrape_error 1\n"));
    assert!(!out.contains("machine_cpu_cores"));
    assert!(!out.contains("machine_memory_bytes"));
    assert!(!out.contains("machine_swap_bytes"));
}
