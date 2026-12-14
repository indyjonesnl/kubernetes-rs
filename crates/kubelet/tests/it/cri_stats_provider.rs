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
