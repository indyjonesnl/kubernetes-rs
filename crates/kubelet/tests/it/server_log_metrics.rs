//! `pkg/kubelet/metrics/collectors/log_metrics_test.go`.

use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::{v1, CriClient};
use kubernetes_rs_kubelet::cri_stats_provider::{ContainerStats, FsStats, PodReference, PodStats};
use kubernetes_rs_kubelet::host_stats_provider::HostStats;
use kubernetes_rs_kubelet::server_log_metrics::{collect, render};

/// `TestNoMetricsCollected`.
#[test]
fn no_pods_no_series() {
    assert_eq!(render(&[]), "");
}

/// `TestMetricsCollected`; a container without a usage has no series.
#[test]
fn one_series_per_container_with_logs() {
    let container = |name: &str, used_bytes| ContainerStats {
        name: name.to_string(),
        logs: Some(FsStats {
            used_bytes,
            ..Default::default()
        }),
        ..Default::default()
    };
    let pod = PodStats {
        pod_ref: PodReference {
            namespace: "some-namespace".to_string(),
            name: "podName1".to_string(),
            uid: "UID_some_id".to_string(),
        },
        containers: Some(vec![
            container("containerName1", Some(18)),
            container("unknown", None),
        ]),
        ..Default::default()
    };
    assert_eq!(
        render(&[pod]),
        "# HELP kubelet_container_log_filesystem_used_bytes [ALPHA] Bytes used by the container's logs on the filesystem.\n\
         # TYPE kubelet_container_log_filesystem_used_bytes gauge\n\
         kubelet_container_log_filesystem_used_bytes{container=\"containerName1\",namespace=\"some-namespace\",pod=\"podName1\",uid=\"UID_some_id\"} 18\n"
    );
}

/// The series of a scrape come from the log files `ListPodStats` measures.
#[tokio::test]
async fn collects_the_log_usage_of_listed_pods() {
    let fake = FakeCri::new();
    fake.add_pod_sandbox(v1::PodSandbox {
        id: "sb".to_string(),
        metadata: Some(v1::PodSandboxMetadata {
            name: "p".to_string(),
            namespace: "ns".to_string(),
            uid: "u".to_string(),
            attempt: 0,
        }),
        ..Default::default()
    });
    fake.add_full_container(v1::Container {
        id: "c".to_string(),
        pod_sandbox_id: "sb".to_string(),
        metadata: Some(v1::ContainerMetadata {
            name: "app".to_string(),
            attempt: 0,
        }),
        state: v1::ContainerState::ContainerRunning as i32,
        ..Default::default()
    });
    fake.set_container_stats(vec![v1::ContainerStats {
        attributes: Some(v1::ContainerAttributes {
            id: "c".to_string(),
            metadata: Some(v1::ContainerMetadata {
                name: "app".to_string(),
                attempt: 0,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }]);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let logs = dir.path().join("ns_p_u/app");
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::write(logs.join("0.log"), "line\n").unwrap();
    let sock = dir.path().join("log-metrics.sock");
    std::mem::drop(fake.serve(&sock));
    let mut cri = CriClient::connect(&sock).await.unwrap();
    let host = HostStats::new(root, None, root).unwrap();

    let body = collect(&mut cri, false, &host, &|_| Vec::new()).await;

    assert!(
        body.contains(
            "kubelet_container_log_filesystem_used_bytes{container=\"app\",namespace=\"ns\",pod=\"p\",uid=\"u\"} "
        ),
        "{body}"
    );
}
