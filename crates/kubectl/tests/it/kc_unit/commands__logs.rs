//! Unit tests moved from `src/commands/logs.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use kubernetes_rs_client::http::ApiClient;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::logs::*;

    #[test]
    fn test_log_url_basic() {
        let url = format!("/api/v1/namespaces/{}/pods/{}/log", "default", "my-pod");
        assert_eq!(url, "/api/v1/namespaces/default/pods/my-pod/log");
    }

    #[test]
    fn test_log_url_with_params() {
        let ns = "prod";
        let pod = "web";
        let mut url = format!("/api/v1/namespaces/{}/pods/{}/log", ns, pod);
        let params = [
            "container=nginx".to_string(),
            "follow=true".to_string(),
            format!("tailLines={}", 100),
        ];
        url.push('?');
        url.push_str(&params.join("&"));

        assert_eq!(
            url,
            "/api/v1/namespaces/prod/pods/web/log?container=nginx&follow=true&tailLines=100"
        );
    }

    #[test]
    fn test_parse_duration_seconds() {
        assert_eq!(parse_duration_to_seconds("5s").unwrap(), 5);
    }

    #[test]
    fn test_parse_duration_minutes() {
        assert_eq!(parse_duration_to_seconds("2m").unwrap(), 120);
    }

    #[test]
    fn test_parse_duration_hours() {
        assert_eq!(parse_duration_to_seconds("1h").unwrap(), 3600);
    }

    #[test]
    fn test_parse_duration_days() {
        assert_eq!(parse_duration_to_seconds("1d").unwrap(), 86400);
    }

    #[test]
    fn test_parse_duration_raw_number_defaults_seconds() {
        assert_eq!(parse_duration_to_seconds("30").unwrap(), 30);
    }

    #[test]
    fn test_parse_duration_empty_fails() {
        assert!(parse_duration_to_seconds("").is_err());
    }

    #[test]
    fn test_parse_duration_milliseconds() {
        assert_eq!(parse_duration_to_seconds("5000ms").unwrap(), 5);
    }

    #[test]
    fn test_parse_duration_invalid_unit() {
        assert!(parse_duration_to_seconds("10x").is_err());
    }

    #[test]
    fn test_parse_duration_invalid_value() {
        assert!(parse_duration_to_seconds("abcs").is_err());
    }

    #[test]
    fn test_log_url_with_timestamps_and_previous() {
        let ns = "default";
        let pod = "app";
        let mut url = format!("/api/v1/namespaces/{}/pods/{}/log", ns, pod);
        let params = ["timestamps=true".to_string(), "previous=true".to_string()];
        url.push('?');
        url.push_str(&params.join("&"));
        assert_eq!(
            url,
            "/api/v1/namespaces/default/pods/app/log?timestamps=true&previous=true"
        );
    }

    #[test]
    fn test_log_url_with_since_seconds() {
        let ns = "default";
        let pod = "app";
        let mut url = format!("/api/v1/namespaces/{}/pods/{}/log", ns, pod);
        let seconds = parse_duration_to_seconds("5m").unwrap();
        let params = [format!("sinceSeconds={}", seconds)];
        url.push('?');
        url.push_str(&params.join("&"));
        assert_eq!(
            url,
            "/api/v1/namespaces/default/pods/app/log?sinceSeconds=300"
        );
    }

    #[test]
    fn test_log_url_no_params() {
        let ns = "default";
        let pod = "nginx";
        let url = format!("/api/v1/namespaces/{}/pods/{}/log", ns, pod);
        let params: Vec<String> = Vec::new();
        // When no params, no '?' should be appended
        assert!(params.is_empty());
        assert_eq!(url, "/api/v1/namespaces/default/pods/nginx/log");
    }

    #[test]
    fn test_parse_duration_zero_ms() {
        assert_eq!(parse_duration_to_seconds("0ms").unwrap(), 0);
    }

    #[test]
    fn test_log_url_with_all_params() {
        let ns = "prod";
        let pod = "web";
        let mut url = format!("/api/v1/namespaces/{}/pods/{}/log", ns, pod);
        let params = [
            "container=app".to_string(),
            "follow=true".to_string(),
            "tailLines=50".to_string(),
            "timestamps=true".to_string(),
            "sinceTime=2024-01-01T00:00:00Z".to_string(),
            "previous=true".to_string(),
        ];
        url.push('?');
        url.push_str(&params.join("&"));
        assert!(url.contains("container=app"));
        assert!(url.contains("follow=true"));
        assert!(url.contains("tailLines=50"));
        assert!(url.contains("timestamps=true"));
        assert!(url.contains("sinceTime="));
        assert!(url.contains("previous=true"));
    }

    fn args(res: &[&str]) -> LogsArgs {
        LogsArgs {
            resources: res.iter().map(|s| s.to_string()).collect(),
            namespace: "default".into(),
            selector: None,
            container: None,
            all_containers: false,
            all_pods: false,
            prefix: false,
            follow: false,
            previous: false,
            timestamps: false,
            limit_bytes: 0,
            tail: None,
            since_time: None,
            since: None,
            ignore_errors: false,
            max_log_requests: 5,
            pod_running_timeout: std::time::Duration::from_secs(20),
            insecure_skip_tls_verify_backend: false,
        }
    }

    // logs.go:348-349: a negative --since is rejected, not turned into "all logs".
    #[test]
    fn negative_since_is_rejected() {
        let mut a = args(&["pod"]);
        a.since = Some("-5m".into());
        assert_eq!(
            validate(&mut a).unwrap_err().to_string(),
            "--since must be greater than 0"
        );
        let mut a = args(&["pod"]);
        a.since = Some("5m".into());
        validate(&mut a).unwrap();
    }

    // logs.go:234-238 rounds to the nearest second; Validate checks the rounded
    // value, so `-100ms` (rounds to 0) is accepted and still sends sinceSeconds=0.
    #[test]
    fn since_is_rounded_before_validation() {
        let q = |since: &str| {
            let mut a = args(&["pod"]);
            a.since = Some(since.into());
            validate(&mut a).map(|_| log_query(&a, "c").unwrap())
        };
        assert!(q("-100ms").unwrap().contains("sinceSeconds=0"));
        assert!(q("400ms").unwrap().contains("sinceSeconds=0"));
        assert!(q("1500ms").unwrap().contains("sinceSeconds=2"));
        assert!(q("90s").unwrap().contains("sinceSeconds=90"));
        assert_eq!(
            q("-1500ms").unwrap_err().to_string(),
            "--since must be greater than 0"
        );
        assert!(!q("0s").unwrap().contains("sinceSeconds"));
    }

    // util.ParseRFC3339 accepts RFC3339Nano and offsets (kubectl util.go:31-40), but
    // PodLogOptions goes out as a query parameter through
    // metav1.Time.MarshalQueryParameter = `t.UTC().Format(time.RFC3339)`
    // (apimachinery meta/v1/time.go:203-211): whole seconds, UTC, `Z`.
    #[test]
    fn since_time_is_sent_as_utc_whole_seconds() {
        let q = |t: &str| {
            let mut a = args(&["pod"]);
            a.since_time = Some(t.into());
            log_query(&a, "c").unwrap()
        };
        assert!(q("2026-12-04T10:15:30.750Z").contains("sinceTime=2026-12-04T10%3A15%3A30Z"));
        assert!(q("2026-12-04T10:15:30.123456789Z").contains("sinceTime=2026-12-04T10%3A15%3A30Z"));
        assert!(q("2026-12-04T12:15:30+02:00").contains("sinceTime=2026-12-04T10%3A15%3A30Z"));
        let mut a = args(&["pod"]);
        a.since_time = Some("not-a-time".into());
        assert!(log_query(&a, "c").is_err());
    }

    // cli-runtime builder.go:911-913: a selector with a POD argument is refused.
    #[test]
    fn selector_with_positional_arguments_is_rejected() {
        let mut a = args(&["pod", "c1"]);
        a.selector = Some("app=x".into());
        assert_eq!(
            validate(&mut a).unwrap_err().to_string(),
            "selectors and the all flag cannot be used when passing resource/name arguments"
        );
        let mut a = args(&[]);
        a.selector = Some("app=x".into());
        validate(&mut a).unwrap();
    }

    // logs_test.go TestValidateLogFlags / Complete arg handling.
    #[test]
    fn validate_follows_upstream_rules() {
        assert!(validate(&mut args(&[])).is_err());
        let mut a = args(&["pod"]);
        a.selector = Some("a=b".into());
        assert_eq!(
            validate(&mut a).unwrap_err().to_string(),
            "only a selector (-l) or a POD name is allowed"
        );
        let mut a = args(&["pod", "c1"]);
        validate(&mut a).unwrap();
        assert_eq!(a.container.as_deref(), Some("c1"));
        let mut a = args(&["pod", "c1"]);
        a.container = Some("c2".into());
        assert!(validate(&mut a).is_err());
        let mut a = args(&["pod"]);
        a.all_containers = true;
        a.container = Some("c".into());
        assert!(validate(&mut a)
            .unwrap_err()
            .to_string()
            .contains("--all-containers=true should not be specified"));
        let mut a = args(&["pod"]);
        a.limit_bytes = -1;
        assert!(validate(&mut a).is_err());
        let mut a = args(&["pod"]);
        a.all_pods = true;
        validate(&mut a).unwrap();
        assert!(a.prefix);
        let mut a = args(&["pod"]);
        a.since = Some("1m".into());
        a.since_time = Some("2020-01-01T00:00:00Z".into());
        assert!(validate(&mut a).is_err());
    }

    fn pod(name: &str, containers: &[&str]) -> serde_json::Value {
        serde_json::json!({
            "metadata": {"name": name, "namespace": "ns"},
            "spec": {
                "containers": containers.iter().map(|c| serde_json::json!({"name": c})).collect::<Vec<_>>(),
                "initContainers": [{"name": "init"}]
            }
        })
    }

    // logsforobject_test.go: default container, all containers, invalid container.
    #[test]
    fn requests_for_pod_defaults_and_all_containers() {
        let p = pod("p", &["a", "b"]);
        let mut warn = Vec::new();
        let r = requests_for_pod(&p, &args(&["p"]), false, &mut warn).unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].container, "a");
        assert!(String::from_utf8(warn)
            .unwrap()
            .contains("Defaulted container \"a\" out of: a, b, init (init)"));

        let mut a = args(&["p"]);
        a.all_containers = true;
        let r = requests_for_pod(&p, &a, false, &mut Vec::new()).unwrap();
        let names: Vec<_> = r.iter().map(|r| r.container.as_str()).collect();
        assert_eq!(names, vec!["init", "a", "b"]);

        let mut a = args(&["p"]);
        a.container = Some("zzz".into());
        assert_eq!(
            requests_for_pod(&p, &a, false, &mut Vec::new())
                .unwrap_err()
                .to_string(),
            "container zzz is not valid for pod p"
        );
    }

    // ByLogging: running before pending, assigned before unassigned.
    #[test]
    fn by_logging_orders_best_pod_first() {
        let running = serde_json::json!({"spec":{"nodeName":"n"},"status":{"phase":"Running"}});
        let pending = serde_json::json!({"spec":{"nodeName":"n"},"status":{"phase":"Pending"}});
        let unassigned = serde_json::json!({"spec":{},"status":{"phase":"Running"}});
        assert!(by_logging_less(&running, &pending));
        assert!(!by_logging_less(&pending, &running));
        assert!(by_logging_less(&running, &unassigned));
    }

    #[test]
    fn log_query_matches_pod_log_options() {
        let mut a = args(&["p"]);
        a.follow = true;
        a.timestamps = true;
        a.limit_bytes = 100;
        a.tail = Some(5);
        a.since = Some("1m30s".into());
        assert_eq!(
            log_query(&a, "c").unwrap(),
            "container=c&follow=true&timestamps=true&limitBytes=100&sinceSeconds=90&tailLines=5"
        );
        // selector without --tail defaults to 10 lines
        let mut a = args(&[]);
        a.selector = Some("a=b".into());
        assert_eq!(log_query(&a, "c").unwrap(), "container=c&tailLines=10");
    }
}
