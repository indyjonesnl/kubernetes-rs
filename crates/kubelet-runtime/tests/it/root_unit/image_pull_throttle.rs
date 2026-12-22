//! `throttleImagePulling` (`pkg/kubelet/images/helpers.go:29-53`) and the
//! `registryPullQPS`/`registryBurst` defaults and validation
//! (`v1beta1/defaults.go:110-115`, `validation.go:138-143`). Upstream has no
//! direct unit test for the throttle; `image_manager_test.go` always passes
//! `qps: 0.0, burst: 0` (no throttling), covered by `zero_qps_is_unthrottled`.

use kubernetes_rs_kubelet_runtime::config::KubeletConfiguration;
use kubernetes_rs_kubelet_runtime::image_manager::image_pull_throttle::PullThrottle;
use std::time::{Duration, Instant};

#[test]
fn zero_qps_is_unthrottled() {
    assert!(PullThrottle::new(0.0, 0).is_none());
    assert!(PullThrottle::new(0.0, 10).is_none());
}

#[test]
fn burst_then_reject_then_refill() {
    let t0 = Instant::now();
    let t = PullThrottle::new_at(5.0, 3, t0).unwrap();
    assert!(t.try_accept_at(t0));
    assert!(t.try_accept_at(t0));
    assert!(t.try_accept_at(t0));
    // "pull QPS exceeded"
    assert!(!t.try_accept_at(t0));
    // 5 qps: one token per 200ms.
    assert!(!t.try_accept_at(t0 + Duration::from_millis(100)));
    assert!(t.try_accept_at(t0 + Duration::from_millis(200)));
    assert!(!t.try_accept_at(t0 + Duration::from_millis(200)));
}

#[test]
fn refill_is_capped_at_burst() {
    let t0 = Instant::now();
    let t = PullThrottle::new_at(5.0, 2, t0).unwrap();
    let later = t0 + Duration::from_secs(60);
    assert!(t.try_accept_at(later));
    assert!(t.try_accept_at(later));
    assert!(!t.try_accept_at(later));
}

#[test]
fn zero_burst_with_qps_never_accepts() {
    // rate.NewLimiter(qps, 0).Allow() is always false.
    let t0 = Instant::now();
    let t = PullThrottle::new_at(5.0, 0, t0).unwrap();
    assert!(!t.try_accept_at(t0 + Duration::from_secs(10)));
}

#[test]
fn config_defaults_and_validation() {
    let mut c = KubeletConfiguration::default();
    assert_eq!(c.effective_registry_pull_qps(), 5);
    assert_eq!(c.effective_registry_burst(), 10);
    c.registry_burst = Some(0);
    assert_eq!(c.effective_registry_burst(), 10);
    c.registry_pull_qps = Some(0);
    assert_eq!(c.effective_registry_pull_qps(), 0);

    c.registry_burst = Some(-1);
    c.registry_pull_qps = Some(-2);
    let errs = c.validate().unwrap_err().to_string();
    assert!(errs.contains("registryBurst (--registry-burst) -1 must not be a negative number"));
    assert!(errs.contains("registryPullQPS (--registry-qps) -2 must not be a negative number"));
}

/// The v1beta1 JSON name is `registryPullQPS` (all caps), not what
/// `rename_all = "camelCase"` gives (`registryPullQps`): a KubeletConfiguration
/// file must set it, and `0` (no limit) must not be mistaken for unset.
#[test]
fn config_file_keys_are_registry_pull_qps_and_registry_burst() {
    let c: KubeletConfiguration = serde_yaml::from_str(
        "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nregistryPullQPS: 0\nregistryBurst: 3\n",
    )
    .unwrap();
    assert_eq!(c.registry_pull_qps, Some(0));
    assert_eq!(c.effective_registry_pull_qps(), 0);
    assert_eq!(c.effective_registry_burst(), 3);
    assert!(PullThrottle::new(c.effective_registry_pull_qps() as f32, 3).is_none());

    let out = serde_yaml::to_string(&c).unwrap();
    assert!(out.contains("registryPullQPS: 0"), "{out}");
    assert!(out.contains("registryBurst: 3"), "{out}");
}
