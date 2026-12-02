//! Tests for the machine `machine_*` metrics served on `/metrics/cadvisor`
//! (`server_machine_metrics.rs` + the merged render in `server_cri_metrics.rs`).
//!
//! Ported behavioral expectations from cadvisor's
//! `metrics/prometheus_machine.go` (`NewPrometheusMachineCollector` /
//! `Collect`): base labels machine_id, system_uuid, boot_id on every series
//! except the machine_scrape_error gauge (always emitted: 1 on error, 0
//! otherwise); samples stamped with MachineInfo.Timestamp; metric families
//! omitted on the error path; families sorted by name.

use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::machine_info::{MachineInfo, MemoryInfo};
use kubernetes_rs_kubelet::server_cri_metrics::{render_with_machine, CriMetricsCollector};
use kubernetes_rs_kubelet::server_machine_metrics::render_machine_metrics;

fn machine_info() -> MachineInfo {
    MachineInfo {
        timestamp_ms: 1_700_000_000_123,
        num_physical_cores: 2,
        num_sockets: 1,
        num_cores: 4,
        memory_capacity: 2048 * 1024 * 1024,
        swap_capacity: 1024 * 1024 * 1024,
        huge_pages: vec![],
        machine_id: "mid".to_string(),
        system_uuid: "uuid".to_string(),
        boot_id: "boot".to_string(),
        ..Default::default()
    }
}

const LBL: &str = "{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\"}";

#[test]
fn renders_default_metrics_with_base_labels_and_timestamps() {
    let out = render_machine_metrics(Some(&machine_info()));
    // The scrape-error gauge has no base labels and no timestamp.
    assert!(out.contains("machine_scrape_error 0\n"));
    assert!(out.contains("# TYPE machine_cpu_cores gauge"));
    // Every other series: base labels, Go `%g` value, MachineInfo.Timestamp.
    for (name, value) in [
        ("machine_cpu_physical_cores", "2"),
        ("machine_cpu_cores", "4"),
        ("machine_cpu_sockets", "1"),
        ("machine_memory_bytes", "2.147483648e+09"),
        ("machine_swap_bytes", "1.073741824e+09"),
        ("machine_nvm_avg_power_budget_watts", "0"),
    ] {
        let line = format!("{name}{LBL} {value} 1700000000123\n");
        assert!(out.contains(&line), "missing {line:?} in:\n{out}");
    }
    assert!(out.contains("# HELP machine_cpu_physical_cores Number of physical CPU cores."));
    assert!(out.contains("# HELP machine_cpu_sockets Number of CPU sockets."));
    assert!(out.contains("# HELP machine_nvm_avg_power_budget_watts NVM power budget."));
}

#[test]
fn nvm_capacity_has_a_mode_label_per_series() {
    let out = render_machine_metrics(Some(&machine_info()));
    let l = |mode: &str| {
        format!(
            "machine_nvm_capacity{{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\",mode=\"{mode}\"}} 0 1700000000123\n"
        )
    };
    let app = out.find(&l("app_direct_mode")).expect("app_direct_mode");
    let mem = out.find(&l("memory_mode")).expect("memory_mode");
    assert!(app < mem, "series sorted by label value");
}

/// `condition: len(MemoryByType) != 0` — the DIMM families exist only with
/// EDAC data, labeled by memory type (`getMemoryByType`).
#[test]
fn dimm_families_only_with_memory_by_type() {
    let without = render_machine_metrics(Some(&machine_info()));
    assert!(!without.contains("machine_dimm_"));

    let mut info = machine_info();
    info.memory_by_type.insert(
        "DDR4".to_string(),
        MemoryInfo {
            capacity: 16 * 1024 * 1024 * 1024,
            dimm_count: 2,
        },
    );
    info.memory_by_type.insert(
        "DDR3".to_string(),
        MemoryInfo {
            capacity: 4096,
            dimm_count: 1,
        },
    );
    let out = render_machine_metrics(Some(&info));
    assert!(out.contains("# HELP machine_dimm_count Number of RAM DIMM (all types memory modules) value labeled by dimm type."));
    assert!(out.contains("# HELP machine_dimm_capacity_bytes Total RAM DIMM capacity (all types memory modules) value labeled by dimm type."));
    let ddr3 = "machine_dimm_count{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\",type=\"DDR3\"} 1 1700000000123\n".to_string();
    let ddr4 = "machine_dimm_capacity_bytes{machine_id=\"mid\",system_uuid=\"uuid\",boot_id=\"boot\",type=\"DDR4\"} 1.7179869184e+10 1700000000123\n".to_string();
    assert!(out.contains(&ddr3), "{out}");
    assert!(out.contains(&ddr4), "{out}");
}

/// A zero timestamp is not stamped (`metricValue.timestamp.IsZero()`).
#[test]
fn zero_timestamp_is_not_emitted() {
    let mut info = machine_info();
    info.timestamp_ms = 0;
    let out = render_machine_metrics(Some(&info));
    assert!(out.contains(&format!("machine_cpu_cores{LBL} 4\n")));
}

#[test]
fn go_float_formats_like_strconv_g() {
    // Through the rendered memory values: 6+ digit exponents switch to e+NN.
    let mut info = machine_info();
    info.timestamp_ms = 0;
    for (bytes, want) in [
        (123_456u64, "123456"),
        (1_000_000, "1e+06"),
        (1_234_567, "1.234567e+06"),
        (0, "0"),
    ] {
        info.memory_capacity = bytes;
        let out = render_machine_metrics(Some(&info));
        assert!(
            out.contains(&format!("machine_memory_bytes{LBL} {want}\n")),
            "{bytes} -> {want}\n{out}"
        );
    }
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
    assert!(out.contains(&format!("machine_cpu_cores{LBL} 4 1700000000123\n")));
}

#[test]
fn merged_render_without_cri_still_emits_machine_families() {
    let out = render_with_machine(Some(&machine_info()), None, &[]);
    assert!(out.contains(&format!("machine_cpu_cores{LBL} 4 1700000000123\n")));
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
