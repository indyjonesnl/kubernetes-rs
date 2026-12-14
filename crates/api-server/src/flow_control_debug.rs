//! `/debug/api_priority_and_fairness/dump_priority_levels` and `dump_queues`.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/util/flowcontrol/apf_controller_debug.go`
//! (`Install`, `dumpPriorityLevels`, `dumpQueues`, `row`, `tabPrint`) and
//! `fairqueuing/queueset/queueset.go` `Dump` (`queueSet.Dump(false)`).
//!
//! `dump_requests` (`dumpRequests`, a row per request, `includeRequestDetails`
//! adding user and `RequestInfo` columns) reads the per-request digests the
//! queueset now retains (`QueueSet::dump_requests`, `queueSet.Dump(true)`).
//!
//! Output is the CSV-ish text upstream writes through
//! `tabwriter.NewWriter(w, 8, 0, 1, ' ', 0)`: cells are joined with `",\t"`,
//! and the tab-terminated columns are padded to `max(8, widest cell + 1)`.

use std::sync::Arc;

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use kubernetes_rs_storage::Storage;

use crate::flow_control::FlowControlEngine;

pub const DUMP_PRIORITY_LEVELS_PATH: &str = "/debug/api_priority_and_fairness/dump_priority_levels";
pub const DUMP_QUEUES_PATH: &str = "/debug/api_priority_and_fairness/dump_queues";
pub const DUMP_REQUESTS_PATH: &str = "/debug/api_priority_and_fairness/dump_requests";
/// `queryIncludeRequestDetails` (apf_controller_debug.go:36).
const QUERY_INCLUDE_REQUEST_DETAILS: &str = "includeRequestDetails";

/// The dump source behind the debug routes (`configController`).
pub trait ApfDebug: Send + Sync {
    fn dump_priority_levels(&self) -> String;
    fn dump_queues(&self) -> String;
    fn dump_requests(&self, include_request_details: bool) -> String;
}

/// `cfgCtlr.Install(c)`: three `UnlistedHandleFunc` routes (here two). They
/// live behind authn/authz like every non-resource URL.
///
/// Like upstream's `Install(c, pathRecorderMux)`, which takes the controller
/// as an argument, the dump source is passed in (it lives on
/// `ApiServerState::apf_debug`, not in a process-global) so two api-server
/// instances never share state. `None` means flow control is off
/// (`c.FlowControl == nil`, `server/config.go` `installAPI`): no routes.
pub fn install<S>(router: axum::Router<S>, d: Option<Arc<dyn ApfDebug>>) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let Some(d) = d else {
        return router;
    };
    install_with(router, d)
}

pub fn install_with<S>(router: axum::Router<S>, d: Arc<dyn ApfDebug>) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let a = d.clone();
    let b = d.clone();
    let c = d;
    router
        .route(
            DUMP_REQUESTS_PATH,
            get(move |axum::extract::RawQuery(q): axum::extract::RawQuery| {
                let c = c.clone();
                async move {
                    // `len(r.URL.Query().Get(queryIncludeRequestDetails)) > 0`
                    let include = url::form_urlencoded::parse(q.unwrap_or_default().as_bytes())
                        .find(|(k, _)| k == QUERY_INCLUDE_REQUEST_DETAILS)
                        .is_some_and(|(_, v)| !v.is_empty());
                    text(c.dump_requests(include))
                }
            }),
        )
        .route(
            DUMP_PRIORITY_LEVELS_PATH,
            get(move || {
                let a = a.clone();
                async move { text(a.dump_priority_levels()) }
            }),
        )
        .route(
            DUMP_QUEUES_PATH,
            get(move || {
                let b = b.clone();
                async move { text(b.dump_queues()) }
            }),
        )
}

fn text(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        body,
    )
        .into_response()
}

/// `tabwriter.NewWriter(w, 8, 0, 1, ' ', 0)` over rows whose cells are all
/// tab-terminated except the last (`row`: `strings.Join(columns, ",\t")`).
/// Every row has the same column count here, so each column is one block.
fn tab_format(rows: &[Vec<String>]) -> String {
    const MIN_WIDTH: usize = 8;
    const PADDING: usize = 1;
    let ncols = rows.iter().map(Vec::len).max().unwrap_or(0);
    let mut widths = vec![MIN_WIDTH; ncols.saturating_sub(1)];
    for r in rows {
        for (j, cell) in r.iter().enumerate().take(r.len().saturating_sub(1)) {
            // The terminated cell includes the comma `row` appends.
            widths[j] = widths[j].max(cell.chars().count() + 1 + PADDING);
        }
    }
    let mut out = String::new();
    for r in rows {
        for (j, cell) in r.iter().enumerate() {
            if j + 1 < r.len() {
                let c = format!("{cell},");
                out.push_str(&c);
                for _ in c.chars().count()..widths[j] {
                    out.push(' ');
                }
            } else {
                out.push_str(cell);
            }
        }
        out.push('\n');
    }
    out
}

fn header(cols: &[&str]) -> Vec<String> {
    cols.iter().map(|s| s.to_string()).collect()
}

impl<S: Storage> ApfDebug for FlowControlEngine<S> {
    /// `dumpPriorityLevels` (apf_controller_debug.go:50). Levels are sorted by
    /// name; `ActiveQueues` counts queues with waiting requests.
    fn dump_priority_levels(&self) -> String {
        let config = self.config.read().unwrap().clone();
        let mut rows = vec![header(&[
            "PriorityLevelName",
            "ActiveQueues",
            "IsIdle",
            "IsQuiescing",
            "WaitingRequests",
            "ExecutingRequests",
            "DispatchedRequests",
            "RejectedRequests",
            "TimedoutRequests",
            "CancelledRequests",
        ])];
        let mut names: Vec<&String> = config.levels.keys().collect();
        names.sort();
        for name in names {
            let l = &config.levels[name];
            // One lock for the whole row (`Dump(false)` + `IsIdle`); the
            // mutex is not reentrant, so no `stats()`/`is_idle()` here.
            let (active, stats, idle) = {
                let g = l.queues.lock();
                (
                    g.queues.iter().filter(|q| !q.waiting.is_empty()).count(),
                    (
                        g.tot_requests_waiting,
                        g.tot_requests_executing,
                        g.tot_requests_dispatched,
                        g.tot_requests_rejected,
                        g.tot_requests_timedout,
                        g.tot_requests_cancelled,
                    ),
                    g.tot_requests_waiting == 0 && g.tot_requests_executing == 0,
                )
            };
            rows.push(vec![
                name.clone(),
                active.to_string(),
                idle.to_string(),
                l.quiescing.to_string(),
                stats.0.to_string(),
                stats.1.to_string(),
                stats.2.to_string(),
                stats.3.to_string(),
                stats.4.to_string(),
                stats.5.to_string(),
            ]);
        }
        tab_format(&rows)
    }

    /// `dumpQueues` (apf_controller_debug.go:101): a row per queue.
    fn dump_queues(&self) -> String {
        let config = self.config.read().unwrap().clone();
        let mut rows = vec![header(&[
            "PriorityLevelName",
            "Index",
            "PendingRequests",
            "ExecutingRequests",
            "SeatsInUse",
            "NextDispatchR",
            "InitialSeatsSum",
            "MaxSeatsSum",
            "TotalWorkSum",
        ])];
        let mut names: Vec<&String> = config.levels.keys().collect();
        names.sort();
        for name in names {
            let g = config.levels[name].queues.lock();
            for (i, q) in g.queues.iter().enumerate() {
                rows.push(vec![
                    name.clone(),
                    i.to_string(),
                    q.waiting.len().to_string(),
                    q.executing.len().to_string(),
                    q.seats_in_use.to_string(),
                    q.next_dispatch_r.to_string(),
                    q.sum.initial_seats_sum.to_string(),
                    q.sum.max_seats_sum.to_string(),
                    q.sum.total_work_sum.to_string(),
                ]);
            }
        }
        tab_format(&rows)
    }

    /// `dumpRequests` (apf_controller_debug.go:127): a row per request, in
    /// priority-level name order; with `includeRequestDetails` the user and
    /// request-info columns follow.
    fn dump_requests(&self, include_request_details: bool) -> String {
        let config = self.config.read().unwrap().clone();
        let mut head = vec![
            "PriorityLevelName",
            "FlowSchemaName",
            "QueueIndex",
            "RequestIndexInQueue",
            "FlowDistingsher", // sic, as upstream spells it
            "ArriveTime",
            "InitialSeats",
            "FinalSeats",
            "AdditionalLatency",
            "StartTime",
        ];
        if include_request_details {
            head.extend([
                "UserName",
                "Verb",
                "APIPath",
                "Namespace",
                "Name",
                "APIVersion",
                "Resource",
                "SubResource",
            ]);
        }
        let mut rows = vec![header(&head)];
        let mut names: Vec<&String> = config.levels.keys().collect();
        names.sort();
        for name in names {
            for d in config.levels[name]
                .queues
                .dump_requests(include_request_details)
            {
                let r = d.request;
                let mut row = vec![
                    name.clone(),
                    r.matched_flow_schema,
                    d.queue_index.to_string(),
                    d.request_index.to_string(),
                    r.flow_distinguisher,
                    rfc3339_nano(Some(r.arrive_time)),
                    r.initial_seats.to_string(),
                    r.final_seats.to_string(),
                    kubernetes_rs_common::go_duration::format_go_duration(r.additional_latency_ns),
                    rfc3339_nano(r.start_time),
                ];
                if let Some(i) = r.info {
                    row.extend([
                        i.user_name,
                        i.verb,
                        i.path,
                        i.namespace,
                        i.name,
                        // `schema.GroupVersion{Group, Version}.String()`
                        group_version_string(&i.api_group, &i.api_version),
                        i.resource,
                        i.subresource,
                    ]);
                }
                rows.push(row);
            }
        }
        tab_format(&rows)
    }
}

/// `time.Time.UTC().Format(time.RFC3339Nano)`: nanoseconds without trailing
/// zeros; Go's zero time (a request that has not started) prints as
/// `0001-01-01T00:00:00Z`.
fn rfc3339_nano(t: Option<chrono::DateTime<chrono::Utc>>) -> String {
    let Some(t) = t else {
        return "0001-01-01T00:00:00Z".to_string();
    };
    let s = t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    // `...:SS.nnnnnnnnnZ` -> trim trailing zeros of the fraction (and the dot).
    let body = &s[..s.len() - 1];
    if body.contains('.') {
        format!("{}Z", body.trim_end_matches('0').trim_end_matches('.'))
    } else {
        s
    }
}

/// `schema.GroupVersion.String()` (apimachinery runtime/schema/group_version.go).
fn group_version_string(group: &str, version: &str) -> String {
    if !group.is_empty() {
        format!("{group}/{version}")
    } else {
        version.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `Format(time.RFC3339Nano)` drops trailing zeros of the fraction (and
    /// the dot when it is all zeros); Go's zero time is the unstarted case.
    #[test]
    fn rfc3339_nano_matches_go() {
        use chrono::TimeZone;
        let t = chrono::Utc
            .timestamp_opt(1_700_000_000, 120_000_000)
            .unwrap();
        assert_eq!(rfc3339_nano(Some(t)), "2023-11-14T22:13:20.12Z");
        let whole = chrono::Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        assert_eq!(rfc3339_nano(Some(whole)), "2023-11-14T22:13:20Z");
        assert_eq!(rfc3339_nano(None), "0001-01-01T00:00:00Z");
    }

    /// `schema.GroupVersion.String()`: the core group has no prefix.
    #[test]
    fn group_version_string_matches_schema() {
        assert_eq!(group_version_string("", "v1"), "v1");
        assert_eq!(group_version_string("apps", "v1"), "apps/v1");
    }

    /// `row` + `tabwriter(8, 0, 1, ' ')`: a short cell pads to the 8 minimum,
    /// a long one to its width plus the comma plus one space of padding.
    #[test]
    fn tab_format_matches_tabwriter_widths() {
        let rows = vec![
            vec!["A".to_string(), "B".to_string(), "C".to_string()],
            vec![
                "workload-high".to_string(),
                "10".to_string(),
                "x".to_string(),
            ],
        ];
        let out = tab_format(&rows);
        let lines: Vec<&str> = out.lines().collect();
        // widest col0 cell "workload-high" = 13 chars + comma + padding = 15.
        assert_eq!(
            lines[0],
            format!("A,{}B,{}C", " ".repeat(13), " ".repeat(6))
        );
        assert_eq!(lines[1], format!("workload-high, 10,{}x", " ".repeat(5)));
    }
}
