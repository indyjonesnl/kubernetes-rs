//! Unit tests for the K3 config surface: maxPods/podsPerCore/podPidsLimit/
//! serializeImagePulls/maxParallelImagePulls/failSwapOn/memorySwap/
//! kubeReserved/systemReserved/registerWithTaints + the --node-labels flag.
#![allow(unused_imports, dead_code)]

mod tests {
    use kubernetes_rs_common::resources::Taint;
    use kubernetes_rs_kubelet::config::*;
    use kubernetes_rs_kubelet::kubelet::{apply_node_labels, build_registration_taints};
    use std::collections::HashMap;

    fn bad_taint() -> Taint {
        Taint {
            key: "!!!bad!!!".to_string(),
            value: None,
            effect: "NoSchedule".to_string(),
            time_added: None,
        }
    }

    // ---- defaults / accessors ----

    #[test]
    fn effective_max_pods_defaults_to_110() {
        let c = KubeletConfiguration::default();
        assert_eq!(c.effective_max_pods(), 110);

        // The file's 0 is defaulted on load; `--max-pods=0` stays.
        let c = KubeletConfiguration {
            max_pods: Some(0),
            ..Default::default()
        };
        assert_eq!(c.effective_max_pods(), 0);

        let c = KubeletConfiguration {
            max_pods: Some(50),
            ..Default::default()
        };
        assert_eq!(c.effective_max_pods(), 50);
    }

    #[test]
    fn effective_pods_per_core_defaults_to_zero() {
        let c = KubeletConfiguration::default();
        assert_eq!(c.effective_pods_per_core(), 0);

        let c = KubeletConfiguration {
            pods_per_core: Some(5),
            ..Default::default()
        };
        assert_eq!(c.effective_pods_per_core(), 5);
    }

    #[test]
    fn effective_pod_pids_limit_defaults_to_minus_one() {
        let c = KubeletConfiguration::default();
        assert_eq!(c.effective_pod_pids_limit(), -1);

        let c = KubeletConfiguration {
            pod_pids_limit: Some(-1),
            ..Default::default()
        };
        assert_eq!(c.effective_pod_pids_limit(), -1);

        let c = KubeletConfiguration {
            pod_pids_limit: Some(0),
            ..Default::default()
        };
        assert_eq!(c.effective_pod_pids_limit(), 0);

        let c = KubeletConfiguration {
            pod_pids_limit: Some(12345),
            ..Default::default()
        };
        assert_eq!(c.effective_pod_pids_limit(), 12345);
    }

    #[test]
    fn effective_serialize_image_pulls_defaults() {
        // Unset + max_parallel unset -> true.
        let c = KubeletConfiguration::default();
        assert!(c.effective_serialize_image_pulls());

        // Unset + max_parallel = 1 -> true.
        let c = KubeletConfiguration {
            max_parallel_image_pulls: Some(1),
            ..Default::default()
        };
        assert!(c.effective_serialize_image_pulls());

        // Unset + max_parallel = 2 -> false.
        let c = KubeletConfiguration {
            max_parallel_image_pulls: Some(2),
            ..Default::default()
        };
        assert!(!c.effective_serialize_image_pulls());

        // Explicit true wins even with max_parallel = 2.
        let c = KubeletConfiguration {
            serialize_image_pulls: Some(true),
            max_parallel_image_pulls: Some(2),
            ..Default::default()
        };
        assert!(c.effective_serialize_image_pulls());

        // Explicit false wins.
        let c = KubeletConfiguration {
            serialize_image_pulls: Some(false),
            max_parallel_image_pulls: Some(2),
            ..Default::default()
        };
        assert!(!c.effective_serialize_image_pulls());
    }

    #[test]
    fn effective_fail_swap_on_defaults_true() {
        let c = KubeletConfiguration::default();
        assert!(c.effective_fail_swap_on());

        let c = KubeletConfiguration {
            fail_swap_on: Some(false),
            ..Default::default()
        };
        assert!(!c.effective_fail_swap_on());
    }

    #[test]
    fn resolve_fail_swap_on_default_flag_and_file_precedence() {
        use kubernetes_rs_kubelet::config::resolve_fail_swap_on;
        // Upstream default is true with neither flag nor config.
        assert!(resolve_fail_swap_on(None, None));
        assert!(resolve_fail_swap_on(
            None,
            Some(&KubeletConfiguration::default())
        ));
        // --fail-swap-on=false disables it.
        assert!(!resolve_fail_swap_on(Some(false), None));
        // The flag wins over the config file (kubeletConfigFlagPrecedence).
        let off = KubeletConfiguration {
            fail_swap_on: Some(false),
            ..Default::default()
        };
        let on = KubeletConfiguration {
            fail_swap_on: Some(true),
            ..Default::default()
        };
        assert!(resolve_fail_swap_on(Some(true), Some(&off)));
        assert!(!resolve_fail_swap_on(Some(false), Some(&on)));
        // No flag: the file value applies.
        assert!(!resolve_fail_swap_on(None, Some(&off)));
        assert!(resolve_fail_swap_on(None, Some(&on)));
    }

    /// server.go:1312 ORs the flag and the config field.
    #[test]
    fn resolve_seccomp_default_is_flag_or_file() {
        use kubernetes_rs_kubelet::config::resolve_seccomp_default;
        let parse = |yaml: &str| -> KubeletConfiguration { serde_yaml::from_str(yaml).unwrap() };
        let on = parse("seccompDefault: true");
        let off = parse("seccompDefault: false");
        assert!(!resolve_seccomp_default(None, None));
        assert!(resolve_seccomp_default(Some(true), Some(&off)));
        assert!(resolve_seccomp_default(None, Some(&on)));
        assert!(resolve_seccomp_default(Some(false), Some(&on)));
        assert!(!resolve_seccomp_default(None, Some(&off)));
    }

    /// options.go:468-469: the flags override `cpuCFSQuota` in `--config`.
    #[test]
    fn cpu_cfs_quota_flag_overrides_the_file() {
        use clap::Parser;
        use kubernetes_rs_kubelet::cli::{cpu_cfs, Args};
        let off: KubeletConfiguration = serde_yaml::from_str("cpuCFSQuota: false").unwrap();
        let args =
            |flags: &[&str]| Args::try_parse_from(["kubelet"].iter().chain(flags.iter())).unwrap();
        assert!(!cpu_cfs(&args(&[]), Some(&off)).quota);
        assert!(cpu_cfs(&args(&["--cpu-cfs-quota"]), Some(&off)).quota);
        assert!(!cpu_cfs(&args(&["--cpu-cfs-quota=false"]), None).quota);
        assert!(cpu_cfs(&args(&[]), None).quota);
    }

    // ---- validation ----

    #[test]
    fn validate_rejects_negative_max_pods() {
        let c = KubeletConfiguration {
            max_pods: Some(-1),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("maxPods"), "err: {err}");
    }

    #[test]
    fn validate_rejects_negative_pods_per_core() {
        let c = KubeletConfiguration {
            pods_per_core: Some(-1),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("podsPerCore"), "err: {err}");
    }

    #[test]
    fn validate_rejects_max_parallel_image_pulls_below_one() {
        let c = KubeletConfiguration {
            max_parallel_image_pulls: Some(0),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("must be a positive number"), "err: {err}");
    }

    // validation.go:153-155 (RunOnce is deprecated; runonce.go was removed).
    #[test]
    fn validate_rejects_run_once() {
        let c = KubeletConfiguration {
            run_once: true,
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert_eq!(err, RUN_ONCE_DEPRECATED);
        let parsed: KubeletConfiguration = serde_yaml::from_str(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nrunOnce: true\n",
        )
        .unwrap();
        assert!(parsed.run_once);
        assert!(!KubeletConfiguration::default().run_once);
    }

    #[test]
    fn validate_rejects_serialize_with_max_parallel_above_one() {
        // serialize defaults to true when unset; explicit true with a
        // max_parallel >= 2 must fail validation.
        let c = KubeletConfiguration {
            max_parallel_image_pulls: Some(2),
            serialize_image_pulls: Some(true),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("cannot be larger than 1"), "err: {err}");
    }

    #[test]
    fn validate_accepts_serialize_false_with_max_parallel_above_one() {
        let c = KubeletConfiguration {
            max_parallel_image_pulls: Some(2),
            serialize_image_pulls: Some(false),
            ..Default::default()
        };
        c.validate().unwrap();
    }

    #[test]
    fn validate_rejects_bad_taint_key() {
        let c = KubeletConfiguration {
            register_with_taints: Some(vec![bad_taint()]),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("invalid taint"), "err: {err}");
    }

    #[test]
    fn validate_rejects_bad_taint_effect() {
        let c = KubeletConfiguration {
            register_with_taints: Some(vec![Taint {
                key: "foo".to_string(),
                value: None,
                effect: "NotARealEffect".to_string(),
                time_added: None,
            }]),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("invalid taint"), "err: {err}");
    }

    #[test]
    fn validate_rejects_bad_taint_value() {
        let c = KubeletConfiguration {
            register_with_taints: Some(vec![Taint {
                key: "foo".to_string(),
                value: Some("!!!not-a-label-value!!!".to_string()),
                effect: "NoSchedule".to_string(),
                time_added: None,
            }]),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("invalid taint"), "err: {err}");
    }

    #[test]
    fn validate_rejects_taint_with_time_added() {
        let c = KubeletConfiguration {
            register_with_taints: Some(vec![Taint {
                key: "foo".to_string(),
                value: None,
                effect: "NoSchedule".to_string(),
                time_added: Some(chrono::Utc::now()),
            }]),
            ..Default::default()
        };
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("taint.TimeAdded is not nil"), "err: {err}");
    }

    #[test]
    fn validate_accepts_good_register_with_taints() {
        let c = KubeletConfiguration {
            register_with_taints: Some(vec![Taint {
                key: "foo".to_string(),
                value: Some("bar".to_string()),
                effect: "NoSchedule".to_string(),
                time_added: None,
            }]),
            ..Default::default()
        };
        c.validate().unwrap();
    }

    // ---- memorySwap ----

    #[test]
    fn validate_memory_swap_gate_on_accepts_valid_behaviors() {
        let bad = MemorySwapConfiguration {
            swap_behavior: "NotARealBehavior".to_string(),
        };
        let err = validate_memory_swap(Some(&bad), true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("must be one of"), "err: {err}");

        for behavior in ["", "NoSwap", "LimitedSwap"] {
            let ms = MemorySwapConfiguration {
                swap_behavior: behavior.to_string(),
            };
            validate_memory_swap(Some(&ms), true).unwrap();
        }
        validate_memory_swap(None, true).unwrap();
    }

    #[test]
    fn validate_memory_swap_gate_off_rejects_set_behavior() {
        let ms = MemorySwapConfiguration {
            swap_behavior: "NoSwap".to_string(),
        };
        let err = validate_memory_swap(Some(&ms), false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("cannot be set"), "err: {err}");

        // Gate off + set-but-empty behavior is equivalent to unset.
        let ms = MemorySwapConfiguration {
            swap_behavior: String::new(),
        };
        validate_memory_swap(Some(&ms), false).unwrap();
        validate_memory_swap(None, false).unwrap();
    }

    #[test]
    fn memory_swap_serde_roundtrip() {
        let ms = MemorySwapConfiguration {
            swap_behavior: "NoSwap".to_string(),
        };
        let yaml = serde_yaml::to_string(&ms).unwrap();
        assert!(yaml.contains("swapBehavior: NoSwap"), "yaml: {yaml}");
        let back: MemorySwapConfiguration = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(back, ms);
    }

    // ---- kubeReserved / systemReserved (stored verbatim, no validation) ----

    #[test]
    fn kube_and_system_reserved_roundtrip() {
        let yaml =
            "kubeReserved:\n  memory: 100Mi\n  cpu: \"500m\"\nsystemReserved:\n  memory: 100Mi\n";
        let c: KubeletConfiguration = serde_yaml::from_str(yaml).unwrap();
        let kube = c.kube_reserved.clone().expect("kube_reserved");
        assert_eq!(kube.get("memory").map(String::as_str), Some("100Mi"));
        assert_eq!(kube.get("cpu").map(String::as_str), Some("500m"));
        let system = c.system_reserved.clone().expect("system_reserved");
        assert_eq!(system.get("memory").map(String::as_str), Some("100Mi"));
        c.validate().unwrap();
    }

    // ---- full config YAML roundtrips ----

    #[test]
    fn k3_fields_roundtrip_and_validate() {
        let yaml = "maxPods: 110\npodsPerCore: 5\npodPidsLimit: 12345\nserializeImagePulls: false\nmaxParallelImagePulls: 2\nfailSwapOn: false\nmemorySwap:\n  swapBehavior: NoSwap\nkubeReserved:\n  memory: 1Gi\nsystemReserved:\n  cpu: 2\nregisterWithTaints:\n  - key: foo\n    value: bar\n    effect: NoSchedule\n";
        let c: KubeletConfiguration = serde_yaml::from_str(yaml).unwrap();
        c.validate().unwrap();
        assert_eq!(c.effective_max_pods(), 110);
        assert_eq!(c.effective_pods_per_core(), 5);
        assert_eq!(c.effective_pod_pids_limit(), 12345);
        assert!(!c.effective_serialize_image_pulls());
        assert_eq!(c.max_parallel_image_pulls, Some(2));
        assert!(!c.effective_fail_swap_on());
        assert_eq!(c.memory_swap.swap_behavior, "NoSwap");
        let taints = c.register_with_taints.as_ref().expect("taints");
        assert_eq!(taints.len(), 1);
        assert_eq!(taints[0].key, "foo");
        assert_eq!(taints[0].value.as_deref(), Some("bar"));
        assert_eq!(taints[0].effect, "NoSchedule");

        let back: KubeletConfiguration =
            serde_yaml::from_str(&serde_yaml::to_string(&c).unwrap()).unwrap();
        back.validate().unwrap();
        assert_eq!(back.max_pods, Some(110));
        assert_eq!(back.fail_swap_on, Some(false));
        assert_eq!(back.memory_swap.swap_behavior, "NoSwap");
        assert_eq!(
            back.register_with_taints.as_ref().expect("taints")[0].key,
            "foo"
        );
    }

    // ---- parse_node_labels ----

    #[test]
    fn parse_node_labels_parses_and_errors() {
        let items = vec!["a=b".to_string(), "c=d".to_string()];
        let map = parse_node_labels(&items).unwrap();
        assert_eq!(map.get("a").map(String::as_str), Some("b"));
        assert_eq!(map.get("c").map(String::as_str), Some("d"));

        // ConfigurationMap.Set: no "=" -> empty value; whitespace trimmed; later dup wins.
        let m = parse_node_labels(&["dedicated".to_string()]).unwrap();
        assert_eq!(m.get("dedicated").map(String::as_str), Some(""));
        let m =
            parse_node_labels(&[" a = b ".to_string(), "a=c".to_string(), "".to_string()]).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(m.get("a").map(String::as_str), Some("c"));
        // Empty key parses; validate_node_labels rejects it (IsQualifiedName).
        let m = parse_node_labels(&["=".to_string()]).unwrap();
        assert!(validate_node_labels(&m).is_err());
    }

    #[test]
    fn node_swap_gate_resolved_from_config_feature_gates() {
        use std::collections::BTreeMap;
        let on = BTreeMap::from([("NodeSwap".to_string(), true)]);
        let off = BTreeMap::from([("NodeSwap".to_string(), false)]);
        let bad = BTreeMap::from([("NoSuchGate".to_string(), true)]);
        assert!(KubeletConfiguration {
            feature_gates: Some(bad),
            ..Default::default()
        }
        .validate()
        .is_err());
        // NodeSwap is GA and LockToDefault in 1.35: SetFromMap rejects `false`.
        let e = KubeletConfiguration {
            feature_gates: Some(off.clone()),
            ..Default::default()
        }
        .validate()
        .unwrap_err()
        .to_string();
        assert!(e.contains("locked to true"), "{e}");

        let mut cfg = KubeletConfiguration {
            memory_swap: MemorySwapConfiguration {
                swap_behavior: "LimitedSwap".into(),
            },
            feature_gates: Some(on),
            ..Default::default()
        };
        cfg.validate().unwrap();
        cfg.feature_gates = Some(off);
        assert!(cfg.validate().is_err());
        // The gate-off validation arm stays covered by validate_memory_swap(.., false).
    }

    /// `MemorySwap` is a value type upstream (v1beta1/types.go:649). Go's
    /// `omitempty` never drops a struct, so the zero value encodes as
    /// `memorySwap: {}` (as in a real kubelet's /configz).
    #[test]
    fn memory_swap_zero_value_serialized_like_upstream() {
        let cfg = KubeletConfiguration::default();
        let json = serde_json::to_value(&cfg).unwrap();
        assert_eq!(json["memorySwap"], serde_json::json!({}));
        let back: KubeletConfiguration = serde_json::from_value(json).unwrap();
        assert_eq!(back.memory_swap, MemorySwapConfiguration::default());
        let cfg = KubeletConfiguration {
            memory_swap: MemorySwapConfiguration {
                swap_behavior: "NoSwap".into(),
            },
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(&cfg).unwrap()["memorySwap"]["swapBehavior"],
            "NoSwap"
        );
    }

    /// Validation resolves gates on a copy (validation.go:58-64): it must not
    /// change the process gate state.
    #[test]
    fn validation_does_not_mutate_global_gates() {
        use std::collections::BTreeMap;
        let before = kubernetes_rs_common::feature_gates::gate_enabled("NodeSwap");
        let cfg = KubeletConfiguration {
            feature_gates: Some(BTreeMap::from([("NodeSwap".to_string(), true)])),
            ..Default::default()
        };
        cfg.validate().unwrap();
        assert_eq!(
            kubernetes_rs_common::feature_gates::gate_enabled("NodeSwap"),
            before
        );
    }

    #[test]
    fn register_with_taints_empty_effect_accepted_like_upstream() {
        // CheckTaintValidation (pkg/util/taints/taints.go:273) skips an empty effect.
        let t = Taint {
            key: "dedicated".into(),
            value: Some("workloads".into()),
            effect: String::new(),
            time_added: None,
        };
        validate_register_with_taint(&t).unwrap();
    }

    // ---- validate_node_labels ----

    #[test]
    fn validate_node_labels_rejects_unknown_kubernetes_io_keys() {
        let labels = HashMap::from([("kubernetes.io/foo".to_string(), "x".to_string())]);
        let err = validate_node_labels(&labels).unwrap_err().to_string();
        assert!(
            err.contains("unknown 'kubernetes.io' or 'k8s.io' labels"),
            "err: {err}"
        );
    }

    #[test]
    fn validate_node_labels_rejects_bad_key() {
        let labels = HashMap::from([("!!!bad!!!".to_string(), "x".to_string())]);
        let err = validate_node_labels(&labels).unwrap_err().to_string();
        assert!(err.contains("invalid node labels"), "err: {err}");
    }

    #[test]
    fn validate_node_labels_accepts_valid_labels() {
        let labels = HashMap::from([
            ("my-label".to_string(), "value".to_string()),
            ("kubernetes.io/hostname".to_string(), "node1".to_string()),
            (
                "topology.kubernetes.io/zone".to_string(),
                "us-east-1a".to_string(),
            ),
            ("kubelet.kubernetes.io/foo".to_string(), "value".to_string()),
        ]);
        validate_node_labels(&labels).unwrap();
    }

    // ---- apply_node_labels ----

    #[test]
    fn apply_node_labels_overwrites_defaults_and_adds_new() {
        let mut defaults = HashMap::from([
            ("kubernetes.io/hostname".to_string(), "node1".to_string()),
            ("kubernetes.io/os".to_string(), "linux".to_string()),
        ]);
        let node_labels = HashMap::from([
            (
                "kubernetes.io/hostname".to_string(),
                "overwritten".to_string(),
            ),
            ("my-label".to_string(), "v".to_string()),
        ]);
        let result = apply_node_labels(defaults.clone(), &node_labels);
        defaults.clear();
        assert_eq!(
            result.get("kubernetes.io/hostname").map(String::as_str),
            Some("overwritten")
        );
        assert_eq!(
            result.get("kubernetes.io/os").map(String::as_str),
            Some("linux")
        );
        assert_eq!(result.get("my-label").map(String::as_str), Some("v"));
    }

    // ---- build_registration_taints ----

    #[test]
    fn build_registration_taints_empty() {
        assert!(build_registration_taints(false, &[]).is_none());
    }

    #[test]
    fn build_registration_taints_register_only() {
        let taints = vec![Taint {
            key: "foo".to_string(),
            value: Some("bar".to_string()),
            effect: "NoSchedule".to_string(),
            time_added: None,
        }];
        let out = build_registration_taints(false, &taints).expect("taints");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].key, "foo");
        assert_eq!(out[0].value.as_deref(), Some("bar"));
        assert_eq!(out[0].effect, "NoSchedule");
        assert_eq!(out[0].time_added, None);
    }

    #[test]
    fn build_registration_taints_cloud_provider_taint_last() {
        let taints = vec![Taint {
            key: "foo".to_string(),
            value: None,
            effect: "NoSchedule".to_string(),
            time_added: None,
        }];
        let out = build_registration_taints(true, &taints).expect("taints");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].key, "foo");
        assert_eq!(
            out[1].key,
            kubernetes_rs_kubelet::node_ip::TAINT_EXTERNAL_CLOUD_PROVIDER
        );
        assert_eq!(out[1].value.as_deref(), Some("true"));
        assert_eq!(out[1].effect, "NoSchedule");
    }

    #[test]
    fn build_registration_taints_cloud_only() {
        let out = build_registration_taints(true, &[]).expect("taints");
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].key,
            kubernetes_rs_kubelet::node_ip::TAINT_EXTERNAL_CLOUD_PROVIDER
        );
    }
}

mod runtime_endpoint_and_register_node {
    use kubernetes_rs_kubelet::config::{
        resolve_container_runtime_endpoint, resolve_register_node, KubeletConfiguration,
    };

    #[test]
    fn flags_override_the_file_which_is_read() {
        let file: KubeletConfiguration = serde_yaml::from_str(
            "registerNode: false\ncontainerRuntimeEndpoint: unix:///run/crio/crio.sock\n",
        )
        .unwrap();
        assert!(!resolve_register_node(None, Some(&file)));
        assert!(resolve_register_node(Some(true), Some(&file)));
        assert!(resolve_register_node(None, None));

        let resolve = |flag, file| resolve_container_runtime_endpoint(flag, file).unwrap();
        assert_eq!(
            resolve(None, Some(&file)).as_deref(),
            Some("unix:///run/crio/crio.sock")
        );
        assert_eq!(
            resolve(Some("unix:///a.sock"), Some(&file)).as_deref(),
            Some("unix:///a.sock")
        );
        let empty = KubeletConfiguration {
            container_runtime_endpoint: Some(String::new()),
            ..Default::default()
        };
        assert_eq!(resolve(None, Some(&empty)), None);
        assert!(resolve_container_runtime_endpoint(Some(""), None).is_err());
    }
}
