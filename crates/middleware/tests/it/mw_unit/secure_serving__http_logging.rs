//! Unit tests for `secure_serving::http_logging`.
//!
//! Ports of upstream `staging/src/k8s.io/apiserver/pkg/server/httplog/httplog_test.go`
//! (`TestDefaultStacktracePred`, `TestStatusIsNot`) and the `NormalizedVerb`
//! behaviour of `staging/src/k8s.io/apiserver/pkg/endpoints/metrics/metrics_test.go`
//! (`TestCleanVerb`), for the no-RequestInfo variant used by the secure
//! serving chain.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use axum::http::Method;
    pub use kubernetes_rs_middleware::secure_serving::http_logging::*;
    pub use std::time::Duration;
}

mod tests {
    use super::__parent::*;

    fn query_verb(method: &str, query: &str, content_type: &str) -> String {
        normalized_verb(
            &Method::from_bytes(method.as_bytes()).unwrap(),
            query,
            content_type,
        )
    }

    // TestDefaultStacktracePred: {101,200,204,302,400,404} do not log; {500,100} do.
    #[test]
    fn default_stacktrace_pred_matches_upstream() {
        for s in [101u16, 200, 204, 302, 400, 404] {
            assert!(
                !default_stacktrace_pred(s),
                "status {s} should not log by default"
            );
        }
        for s in [500u16, 100] {
            assert!(
                default_stacktrace_pred(s),
                "status {s} should log by default"
            );
        }
    }

    // The backtrace is only taken when TRACE is enabled and the predicate fires.
    #[test]
    fn status_stack_needs_trace_and_predicate() {
        assert!(status_stack(500, true).is_some());
        assert!(status_stack(500, false).is_none());
        assert!(status_stack(200, true).is_none());
        assert!(status_stack(404, true).is_none());
    }

    // TestStatusIsNot: {200, []} -> true; {200, [200]} -> false; {201, [200, 202]} -> true.
    #[test]
    fn status_is_not_matches_upstream() {
        assert!(StatusIsNot::new(&[]).should_log(200));
        assert!(!StatusIsNot::new(&[200]).should_log(200));
        assert!(StatusIsNot::new(&[200, 202]).should_log(201));
    }

    #[test]
    fn normalized_verb_get_head_and_plain_verbs() {
        assert_eq!(query_verb("GET", "", ""), "GET");
        // No RequestInfo: upstream skips `CanonicalVerb`, so HEAD stays HEAD.
        assert_eq!(query_verb("HEAD", "", ""), "HEAD");
        assert_eq!(query_verb("GET", "blah=asdf&something=else", ""), "GET");
        assert_eq!(query_verb("DELETE", "", ""), "DELETE");
        assert_eq!(query_verb("POST", "", ""), "POST");
    }

    #[test]
    fn normalized_verb_watch_detection() {
        // GET with a truthy `watch` query param -> WATCH (watch_query_value matches
        // `url.Values` semantics: any value except "0"/"false" (case-insensitive)).
        assert_eq!(query_verb("GET", "watch=true", ""), "WATCH");
        assert_eq!(query_verb("GET", "watch=1", ""), "WATCH");
        assert_eq!(query_verb("GET", "watch=2", ""), "WATCH");
        assert_eq!(query_verb("GET", "watch=foo", ""), "WATCH");
        assert_eq!(query_verb("GET", "watch", ""), "WATCH");
        assert_eq!(query_verb("GET", "watch=TRUE", ""), "WATCH");
        // GET/LIST are transformed to WATCH by the query param even without `LIST`.
        assert_eq!(query_verb("LIST", "watch=true", ""), "WATCH");
        // watch=0 / watch=false do not trigger the WATCH verb.
        assert_eq!(query_verb("GET", "watch=0", ""), "GET");
        assert_eq!(query_verb("GET", "watch=false", ""), "GET");
        assert_eq!(query_verb("GET", "watch=FALSE", ""), "GET");
        assert_eq!(query_verb("LIST", "watch=0", ""), "LIST");
        assert_eq!(query_verb("LIST", "watch=false", ""), "LIST");
        // `LIST` without watch stays LIST.
        assert_eq!(query_verb("LIST", "", ""), "LIST");
        assert_eq!(query_verb("LIST", "foo=bar", ""), "LIST");
        // WATCHLIST normalizes to WATCH.
        assert_eq!(query_verb("WATCHLIST", "", ""), "WATCH");
        assert_eq!(query_verb("WATCHLIST", "watch=0", ""), "WATCH");
    }

    // `NormalizedVerb` only upper-cases the method when RequestInfo is present
    // (metrics.go:670-677). Without it the method is kept as sent; only
    // `getVerbIfWatch` upper-cases (for its GET/LIST test), and the
    // WATCHLIST / apply-patch comparisons are exact.
    #[test]
    fn normalized_verb_keeps_method_case_without_request_info() {
        assert_eq!(query_verb("get", "", ""), "get");
        assert_eq!(query_verb("delete", "", ""), "delete");
        assert_eq!(query_verb("FOO", "", ""), "FOO");
        assert_eq!(query_verb("get", "watch=true", ""), "WATCH");
        assert_eq!(query_verb("list", "watch=true", ""), "WATCH");
        assert_eq!(query_verb("get", "watch=false", ""), "get");
        assert_eq!(query_verb("watchlist", "", ""), "watchlist");
        assert_eq!(
            query_verb("patch", "", "application/apply-patch+yaml"),
            "patch"
        );
        // Only the first `watch` value counts (`values[0]`).
        assert_eq!(query_verb("GET", "watch=false&watch=true", ""), "GET");
        assert_eq!(query_verb("GET", "watch=true&watch=false", ""), "WATCH");
    }

    #[test]
    fn normalized_verb_apply_patch_detection() {
        assert_eq!(
            query_verb("PATCH", "", "application/apply-patch+yaml"),
            "APPLY"
        );
        assert_eq!(
            query_verb("PATCH", "", "application/apply-patch+yaml; charset=utf-8"),
            // exact match only — parameters do not count (upstream compares the whole header).
            "PATCH"
        );
        assert_eq!(
            query_verb("PATCH", "", "application/json-patch+json"),
            "PATCH"
        );
        assert_eq!(
            query_verb("PATCH", "", "application/apply-patch+json"),
            "PATCH"
        );
        assert_eq!(query_verb("PATCH", "", ""), "PATCH");
    }

    #[test]
    fn truncate_audit_id_caps_at_64_bytes() {
        assert_eq!(truncate_audit_id(""), "");
        assert_eq!(truncate_audit_id("short"), "short");
        let exact = "a".repeat(64);
        assert_eq!(truncate_audit_id(&exact), exact);
        let long = "a".repeat(100);
        let truncated = truncate_audit_id(&long);
        assert_eq!(truncated.len(), 64);
        assert_eq!(truncated, "a".repeat(64));
    }

    #[test]
    fn truncate_audit_id_never_splits_a_char() {
        // 63 ASCII bytes followed by a 2-byte UTF-8 character: truncate to 63, not 64.
        let input = format!("{}é", "x".repeat(63));
        let truncated = truncate_audit_id(&input);
        assert!(truncated.len() <= 64);
        assert!(std::str::from_utf8(truncated.as_bytes()).is_ok());
        assert!(!truncated.ends_with('é'));
    }

    #[test]
    fn truncate_audit_id_multibyte_boundaries() {
        // A multibyte char entirely before the boundary is kept whole.
        let input = format!("é{}", "x".repeat(100));
        let t = truncate_audit_id(&input);
        assert_eq!(t.len(), 64);
        assert!(t.starts_with('é'));
        // Exactly 64 bytes ending in a multibyte char is not truncated.
        let exact = format!("{}é", "x".repeat(62));
        assert_eq!(exact.len(), 64);
        assert_eq!(truncate_audit_id(&exact), exact);
        // Several multibyte chars crossing the boundary (4-byte emoji, 61 + 4).
        let input = format!("{}😀😀", "x".repeat(61));
        let t = truncate_audit_id(&input);
        assert_eq!(t, "x".repeat(61));
        assert!(t.len() <= 64);
    }

    #[test]
    fn record_render_is_single_line_with_stack() {
        let record = HttpLogRecord {
            verb: "GET".to_string(),
            uri: "/api/v1/pods?watch=true".to_string(),
            latency: Duration::from_millis(123),
            user_agent: "kubectl/1.30.0".to_string(),
            audit_id: "audit-123".to_string(),
            src_ip: "203.0.113.1:55331".to_string(),
            status: 500,
            status_stack: Some("\nstack line 1\nstack line 2".to_string()),
        };
        let line = record.render();
        assert!(!line.contains('\n'), "render must be single-line: {line}");
        assert!(line.contains("verb=GET"));
        assert!(line.contains("URI=/api/v1/pods?watch=true"));
        assert!(line.contains("userAgent=kubectl/1.30.0"));
        assert!(line.contains("audit-ID=audit-123"));
        assert!(line.contains("srcIP=203.0.113.1:55331"));
        assert!(line.contains("resp=500"));
        assert!(line.contains("statusStack="));
    }

    #[test]
    fn record_render_without_stack_omits_status_stack() {
        let record = HttpLogRecord {
            verb: "GET".to_string(),
            uri: "/metrics".to_string(),
            latency: Duration::from_millis(5),
            user_agent: String::new(),
            audit_id: String::new(),
            src_ip: String::new(),
            status: 200,
            status_stack: None,
        };
        let line = record.render();
        assert!(line.contains("resp=200"));
        assert!(!line.contains("statusStack"));
    }

    #[test]
    fn capture_stack_has_newline_prefix_and_is_non_empty() {
        let stack = capture_stack();
        assert!(
            stack.starts_with('\n'),
            "stack starts with newline: {stack:?}"
        );
        assert!(stack.len() > 1, "stack has content");
    }
}
