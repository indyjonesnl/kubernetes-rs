//! Unit tests of `src/commands/events.rs`.

/// Ports of `kubectl/pkg/cmd/events/events.go` `eventTime` / list options.
mod events_upstream {
    use kubernetes_rs_kubectl::commands::events::*;
    use serde_json::json;

    fn at(time: &str) -> chrono::DateTime<chrono::Utc> {
        time.parse().unwrap()
    }

    #[test]
    fn events_list_path_adds_limit_and_continue() {
        assert_eq!(DEFAULT_CHUNK_SIZE, 500);
        assert_eq!(
            list_path("/api/v1/events", 500, ""),
            "/api/v1/events?limit=500"
        );
        assert_eq!(
            list_path("/api/v1/events?fieldSelector=a%3Db", 500, "tok=en"),
            "/api/v1/events?fieldSelector=a%3Db&limit=500&continue=tok%3Den"
        );
    }

    // eventTime: series.lastObservedTime > lastTimestamp > eventTime.
    #[test]
    fn events_event_time_precedence() {
        let e = json!({
            "series": {"lastObservedTime": "2026-01-03T00:00:00.000000Z"},
            "lastTimestamp": "2026-01-02T00:00:00Z",
            "eventTime": "2026-01-01T00:00:00.000000Z",
        });
        assert_eq!(event_time(&e), at("2026-01-03T00:00:00Z"));
        let e = json!({"lastTimestamp": "2026-01-02T00:00:00Z", "eventTime": "2026-01-01T00:00:00.000000Z"});
        assert_eq!(event_time(&e), at("2026-01-02T00:00:00Z"));
        let e = json!({"eventTime": "2026-01-01T00:00:00.000000Z"});
        assert_eq!(event_time(&e), at("2026-01-01T00:00:00Z"));
        // ordering is by instant, not by string
        let a = json!({"lastTimestamp": "2026-01-02T00:00:00Z"});
        let b = json!({"eventTime": "2026-01-02T00:00:00.5Z"});
        assert!(event_time(&a) < event_time(&b));
    }
}
