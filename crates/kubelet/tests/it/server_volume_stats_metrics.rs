//! `pkg/kubelet/metrics/collectors/volume_stats_test.go`.

use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::{v1, CriClient};
use kubernetes_rs_kubelet::host_stats_provider::HostStats;
use kubernetes_rs_kubelet::server_stats::{
    PodVolumeStats, PvcReference, VolumeHealthStats, VolumeStats,
};
use kubernetes_rs_kubelet::server_volume_stats_metrics::{collect, render};

fn volume(pvc: Option<&str>, abnormal: Option<bool>) -> VolumeStats {
    VolumeStats {
        time: None,
        available_bytes: Some(5_663_154_176),
        capacity_bytes: Some(10_434_699_264),
        used_bytes: Some(4_217_896_960),
        inodes_free: Some(655_344),
        inodes: Some(655_360),
        inodes_used: Some(16),
        name: "test".to_string(),
        pvc_ref: pvc.map(|name| PvcReference {
            name: name.to_string(),
            namespace: "testns".to_string(),
        }),
        volume_health_stats: abnormal.map(|abnormal| VolumeHealthStats { abnormal }),
    }
}

fn samples(body: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = body.lines().filter(|l| !l.starts_with('#')).collect();
    lines.sort_unstable();
    lines
}

const LABELS: &str = r#"{namespace="testns",persistentvolumeclaim="testpvc"}"#;

fn expected(health: bool) -> Vec<String> {
    let mut want = vec![
        format!("kubelet_volume_stats_available_bytes{LABELS} 5663154176"),
        format!("kubelet_volume_stats_capacity_bytes{LABELS} 10434699264"),
        format!("kubelet_volume_stats_inodes{LABELS} 655360"),
        format!("kubelet_volume_stats_inodes_free{LABELS} 655344"),
        format!("kubelet_volume_stats_inodes_used{LABELS} 16"),
        format!("kubelet_volume_stats_used_bytes{LABELS} 4217896960"),
    ];
    if health {
        want.push(format!(
            "kubelet_volume_stats_health_status_abnormal{LABELS} 1"
        ));
    }
    want.sort_unstable();
    want
}

/// `TestVolumeStatsCollector`: a volume without a claim is left out and a
/// claim two pods mount is collected once.
#[test]
fn one_series_per_claim() {
    let volumes = [
        volume(None, None),
        volume(Some("testpvc"), Some(true)),
        volume(Some("testpvc"), Some(true)),
    ];
    let body = render(&volumes);
    assert_eq!(samples(&body), expected(true));
    assert!(body.contains(
        "# HELP kubelet_volume_stats_capacity_bytes [ALPHA] Capacity in bytes of the volume\n# TYPE kubelet_volume_stats_capacity_bytes gauge\n"
    ));
}

/// `TestVolumeStatsCollectorWithNullVolumeStatus`.
#[test]
fn no_health_series_without_health_stats() {
    let body = render(&[volume(Some("testpvc"), None)]);
    assert_eq!(samples(&body), expected(false));
    assert!(!body.contains("health_status_abnormal"), "{body}");
}

#[test]
fn no_claims_no_series() {
    assert_eq!(render(&[volume(None, None)]), "");
}

/// Two pods with a sandbox; only `with-stats` has stats in the runtime.
fn fake_pods() -> FakeCri {
    let fake = FakeCri::new();
    for uid in ["with-stats", "without-stats"] {
        fake.add_pod_sandbox(v1::PodSandbox {
            id: uid.to_string(),
            metadata: Some(v1::PodSandboxMetadata {
                name: uid.to_string(),
                namespace: "testns".to_string(),
                uid: uid.to_string(),
                attempt: 0,
            }),
            ..Default::default()
        });
        fake.add_container_in_sandbox(
            &format!("{uid}-c"),
            uid,
            &[],
            v1::ContainerState::ContainerRunning,
        );
    }
    fake.set_pod_sandbox_stats(vec![v1::PodSandboxStats {
        attributes: Some(v1::PodSandboxAttributes {
            id: "with-stats".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }]);
    fake.set_container_stats(vec![v1::ContainerStats {
        attributes: Some(v1::ContainerAttributes {
            id: "with-stats-c".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }]);
    fake
}

async fn scrape(fake: FakeCri, from_cri: bool) -> String {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("volume-metrics.sock");
    std::mem::drop(fake.serve(&sock));
    let mut cri = CriClient::connect(&sock).await.unwrap();
    let root = dir.path().to_str().unwrap();
    let host = HostStats::new(root, None, root).unwrap();
    collect(&mut cri, from_cri, &host, &|uid| {
        let claim = if uid == "with-stats" {
            "testpvc"
        } else {
            "stale"
        };
        Some(PodVolumeStats {
            ephemeral_volumes: vec![volume(None, None)],
            persistent_volumes: vec![volume(Some(claim), None)],
        })
    })
    .await
}

/// `ListPodStats` partially from CRI (gate off): the pods of
/// `ListContainerStats`, so a sandbox without stats is not collected.
#[tokio::test]
async fn collects_the_pods_with_container_stats() {
    let body = scrape(fake_pods(), false).await;
    assert_eq!(samples(&body), expected(false));
}

/// Strictly from CRI: the pods of `ListPodSandboxStats`.
#[tokio::test]
async fn collects_the_pods_with_sandbox_stats() {
    let fake = fake_pods();
    fake.set_container_stats(Vec::new());
    let body = scrape(fake, true).await;
    assert_eq!(samples(&body), expected(false));
}

#[tokio::test]
async fn unimplemented_sandbox_stats_fall_back_to_container_stats() {
    let fake = fake_pods();
    fake.set_pod_sandbox_stats(Vec::new());
    fake.unimplement_list_pod_sandbox_stats();
    let body = scrape(fake, true).await;
    assert_eq!(samples(&body), expected(false));
}

/// `CollectWithStability` returns when `ListPodStats` fails.
#[tokio::test]
async fn nothing_when_pod_stats_cannot_be_listed() {
    let fake = fake_pods();
    fake.fail_list_pod_sandbox_stats("boom");
    assert_eq!(scrape(fake, true).await, "");
}
