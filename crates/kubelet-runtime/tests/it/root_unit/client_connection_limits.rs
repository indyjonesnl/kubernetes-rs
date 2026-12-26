//! `eventRecordQPS`/`eventBurst`/`kubeAPIQPS`/`kubeAPIBurst`: the v1beta1
//! defaults (`pkg/kubelet/apis/config/v1beta1/defaults.go:116-121, 220-225`),
//! the JSON names (all-caps `QPS`, as in `types.go:258, 265, 531, 536`) and
//! `ValidateKubeletConfiguration` (`validation.go:72-77, 111-116`).

use kubernetes_rs_kubelet_runtime::config::{validate_client_connection, KubeletConfiguration};

#[test]
fn defaults_follow_v1beta1() {
    let c = KubeletConfiguration::default();
    assert_eq!(c.effective_event_record_qps(), 50);
    assert_eq!(c.effective_event_burst(), 100);
    assert_eq!(c.effective_kube_api_qps(), 50);
    assert_eq!(c.effective_kube_api_burst(), 100);
}

#[test]
fn zero_burst_is_unset_but_zero_qps_is_kept() {
    // `if obj.EventBurst == 0 { obj.EventBurst = 100 }` but
    // `if obj.EventRecordQPS == nil { ... = 50 }`: an explicit 0 QPS survives
    // (client-go then substitutes its own DefaultQPS of 5).
    let c = KubeletConfiguration {
        event_burst: Some(0),
        event_record_qps: Some(0),
        kube_api_burst: Some(0),
        kube_api_qps: Some(0),
        ..Default::default()
    };
    assert_eq!(c.effective_event_burst(), 100);
    assert_eq!(c.effective_kube_api_burst(), 100);
    assert_eq!(c.effective_event_record_qps(), 0);
    assert_eq!(c.effective_kube_api_qps(), 0);

    let c = KubeletConfiguration {
        event_burst: Some(7),
        event_record_qps: Some(3),
        kube_api_burst: Some(9),
        kube_api_qps: Some(4),
        ..Default::default()
    };
    assert_eq!(
        (
            c.effective_event_burst(),
            c.effective_event_record_qps(),
            c.effective_kube_api_burst(),
            c.effective_kube_api_qps()
        ),
        (7, 3, 9, 4)
    );
}

#[test]
fn the_config_file_names_are_the_v1beta1_ones() {
    let c: KubeletConfiguration = serde_yaml::from_str(
        "apiVersion: kubelet.config.k8s.io/v1beta1\n\
         kind: KubeletConfiguration\n\
         eventRecordQPS: 0\n\
         eventBurst: 12\n\
         kubeAPIQPS: 25\n\
         kubeAPIBurst: 60\n",
    )
    .unwrap();
    assert_eq!(c.event_record_qps, Some(0));
    assert_eq!(c.event_burst, Some(12));
    assert_eq!(c.kube_api_qps, Some(25));
    assert_eq!(c.kube_api_burst, Some(60));
    let out = serde_yaml::to_string(&c).unwrap();
    for key in [
        "eventRecordQPS: 0",
        "eventBurst: 12",
        "kubeAPIQPS: 25",
        "kubeAPIBurst: 60",
    ] {
        assert!(out.contains(key), "{key} missing from:\n{out}");
    }
}

#[test]
fn negative_values_are_rejected_with_the_upstream_messages() {
    let c = KubeletConfiguration {
        event_burst: Some(-1),
        event_record_qps: Some(-2),
        kube_api_burst: Some(-3),
        kube_api_qps: Some(-4),
        ..Default::default()
    };
    let errs = c.validate().unwrap_err().to_string();
    for want in [
        "invalid configuration: eventBurst (--event-burst) -1 must not be a negative number",
        "invalid configuration: eventRecordQPS (--event-qps) -2 must not be a negative number",
        "invalid configuration: kubeAPIBurst (--kube-api-burst) -3 must not be a negative number",
        "invalid configuration: kubeAPIQPS (--kube-api-qps) -4 must not be a negative number",
    ] {
        assert!(errs.contains(want), "{want}\nin: {errs}");
    }
    // Zero is valid for all four.
    assert!(validate_client_connection(Some(0), Some(0), Some(0), Some(0)).is_empty());
    assert!(validate_client_connection(None, None, None, None).is_empty());
}

/// `validation_test.go`, "invalid NodeStatusMaxImages" (validation.go:117-119).
#[test]
fn node_status_max_images_below_minus_one_is_rejected() {
    let with = |n| KubeletConfiguration {
        node_status_max_images: Some(n),
        ..Default::default()
    };
    assert_eq!(
        with(-2).validation_errors(),
        ["invalid configuration: nodeStatusMaxImages (--node-status-max-images) -2 must be -1 or greater"]
    );
    assert!(with(-1).validation_errors().is_empty());
}
