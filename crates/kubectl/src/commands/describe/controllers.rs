//! `kubectl describe` for Job, CronJob, DaemonSet and StatefulSet.
//!
//! Ports, from `staging/src/k8s.io/kubectl/pkg/describe/describe.go`:
//! `describeVolumeClaimTemplates` (:2141), `describeJob` (:2341),
//! `capIndexesListOrNone`, `describeCronJob` (:2439), `describeJobTemplate`,
//! `printActiveJobs`, `describeDaemonSet` (:2551) and
//! `describeStatefulSet` (:3660).

use super::events::{
    describe_events_at, human_duration, print_annotations_multiline, print_labels_multiline,
    PrefixWriter, LEVEL_0, LEVEL_1,
};
use super::workloads::{describe_pod_template, print_controller};
use crate::commands::exec::label_selector_string;
use chrono::{DateTime, Local, Utc};
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::Event;
use serde_json::Value;
use std::collections::BTreeMap;

/// `(running, waiting, succeeded, failed)` of `getPodStatusForController`.
pub type PodCounts = (usize, usize, usize, usize);

fn str_at<'a>(obj: &'a Value, ptr: &str) -> &'a str {
    obj.pointer(ptr).and_then(Value::as_str).unwrap_or("")
}

fn int_at(obj: &Value, ptr: &str) -> i64 {
    obj.pointer(ptr).and_then(Value::as_i64).unwrap_or(0)
}

fn opt_int(obj: &Value, ptr: &str) -> Option<i64> {
    obj.pointer(ptr).and_then(Value::as_i64)
}

fn string_map(obj: &Value, ptr: &str) -> BTreeMap<String, String> {
    obj.pointer(ptr)
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                .collect()
        })
        .unwrap_or_default()
}

fn time_at(obj: &Value, ptr: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(obj.pointer(ptr)?.as_str()?)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// `Time.Format(time.RFC1123Z)` of a `metav1.Time`; the zero time when absent.
///
/// The offset the server sent is deliberately not kept: upstream decodes a
/// `metav1.Time` into the client's local zone, `t.Time = pt.Local()`
/// (apimachinery/pkg/apis/meta/v1/time.go:117, `UnmarshalJSON`), before
/// `describe.go` formats it.
pub(super) fn rfc1123z_at(obj: &Value, ptr: &str) -> String {
    match time_at(obj, ptr) {
        Some(t) => t
            .with_timezone(&Local)
            .format("%a, %d %b %Y %H:%M:%S %z")
            .to_string(),
        None => "Mon, 01 Jan 0001 00:00:00 +0000".to_string(),
    }
}

/// `Name`, `Namespace`.
fn name_namespace(w: &mut PrefixWriter, obj: &Value) {
    let name = str_at(obj, "/metadata/name");
    let namespace = str_at(obj, "/metadata/namespace");
    w.write(LEVEL_0, &format!("Name:\t{name}\n"));
    w.write(LEVEL_0, &format!("Namespace:\t{namespace}\n"));
}

fn labels_annotations(w: &mut PrefixWriter, obj: &Value) {
    print_labels_multiline(w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(w, "Annotations", &string_map(obj, "/metadata/annotations"));
}

/// The `Selector` line of a `LabelSelectorAsSelector` result.
fn write_selector(w: &mut PrefixWriter, selector: Option<&Value>) {
    match label_selector_string(selector) {
        Ok(s) => w.write(LEVEL_0, &format!("Selector:\t{s}\n")),
        Err(e) => w.write(
            LEVEL_0,
            &format!("Selector:\tFailed to get selector: {e}\n"),
        ),
    }
}

/// `Label:\t<value>`, `<unset>` when absent.
fn write_or_unset(w: &mut PrefixWriter, label: &str, value: Option<i64>, unit: &str) {
    let value = value.map_or_else(|| "<unset>".to_string(), |v| format!("{v}{unit}"));
    w.write(LEVEL_0, &format!("{label}:\t{value}\n"));
}

fn finish(mut w: PrefixWriter, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    if let Some(events) = events {
        describe_events_at(events, &mut w, now);
    }
    w.finish()
}

fn cap_indexes_list_or_none(indexes: &str, soft_limit: usize) -> String {
    if indexes.is_empty() {
        return "<none>".to_string();
    }
    match indexes
        .bytes()
        .enumerate()
        .skip(soft_limit)
        .find(|(_, b)| *b == b',')
    {
        Some((i, _)) => format!("{}...", &indexes[..=i]),
        None => indexes.to_string(),
    }
}

/// `describeJob`.
pub fn describe_job(job: &Value, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    let mut w = PrefixWriter::new();
    name_namespace(&mut w, job);
    write_selector(&mut w, job.pointer("/spec/selector"));
    labels_annotations(&mut w, job);
    let controlled_by = print_controller(job);
    if !controlled_by.is_empty() {
        w.write(LEVEL_0, &format!("Controlled By:\t{controlled_by}\n"));
    }
    if let Some(p) = opt_int(job, "/spec/parallelism") {
        w.write(LEVEL_0, &format!("Parallelism:\t{p}\n"));
    }
    write_or_unset(&mut w, "Completions", opt_int(job, "/spec/completions"), "");
    let mode = job.pointer("/spec/completionMode").and_then(Value::as_str);
    if let Some(mode) = mode {
        w.write(LEVEL_0, &format!("Completion Mode:\t{mode}\n"));
    }
    if let Some(s) = job.pointer("/spec/suspend").and_then(Value::as_bool) {
        w.write(LEVEL_0, &format!("Suspend:\t{s}\n"));
    }
    if let Some(v) = opt_int(job, "/spec/backoffLimit") {
        w.write(LEVEL_0, &format!("Backoff Limit:\t{v}\n"));
    }
    if let Some(v) = opt_int(job, "/spec/ttlSecondsAfterFinished") {
        w.write(LEVEL_0, &format!("TTL Seconds After Finished:\t{v}\n"));
    }
    let start = time_at(job, "/status/startTime");
    let completion = time_at(job, "/status/completionTime");
    if start.is_some() {
        let at = rfc1123z_at(job, "/status/startTime");
        w.write(LEVEL_0, &format!("Start Time:\t{at}\n"));
    }
    if completion.is_some() {
        let at = rfc1123z_at(job, "/status/completionTime");
        w.write(LEVEL_0, &format!("Completed At:\t{at}\n"));
    }
    if let (Some(start), Some(completion)) = (start, completion) {
        let d = human_duration(completion - start);
        w.write(LEVEL_0, &format!("Duration:\t{d}\n"));
    }
    if let Some(v) = opt_int(job, "/spec/activeDeadlineSeconds") {
        w.write(LEVEL_0, &format!("Active Deadline Seconds:\t{v}s\n"));
    }
    let active = int_at(job, "/status/active");
    let ready = opt_int(job, "/status/ready").map_or_else(String::new, |r| format!(" ({r} Ready)"));
    w.write(
        LEVEL_0,
        &format!(
            "Pods Statuses:\t{active} Active{ready} / {} Succeeded / {} Failed\n",
            int_at(job, "/status/succeeded"),
            int_at(job, "/status/failed")
        ),
    );
    if mode == Some("Indexed") {
        let indexes = cap_indexes_list_or_none(str_at(job, "/status/completedIndexes"), 50);
        w.write(LEVEL_0, &format!("Completed Indexes:\t{indexes}\n"));
    }
    describe_pod_template(job.pointer("/spec/template"), &mut w);
    finish(w, events, now)
}

/// `describeJobTemplate`.
fn describe_job_template(spec: &Value, w: &mut PrefixWriter) {
    match spec.pointer("/selector").filter(|s| !s.is_null()) {
        Some(selector) => write_selector(w, Some(selector)),
        None => w.write(LEVEL_0, "Selector:\t<unset>\n"),
    }
    write_or_unset(w, "Parallelism", opt_int(spec, "/parallelism"), "");
    write_or_unset(w, "Completions", opt_int(spec, "/completions"), "");
    if let Some(v) = opt_int(spec, "/activeDeadlineSeconds") {
        w.write(LEVEL_0, &format!("Active Deadline Seconds:\t{v}s\n"));
    }
    describe_pod_template(spec.pointer("/template"), w);
}

/// `describeCronJob`: the fields of release-1.35 (describe.go:2439-2476), which
/// prints no time zone line.
pub fn describe_cron_job(cj: &Value, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    let mut w = PrefixWriter::new();
    name_namespace(&mut w, cj);
    labels_annotations(&mut w, cj);
    let schedule = str_at(cj, "/spec/schedule");
    w.write(LEVEL_0, &format!("Schedule:\t{schedule}\n"));
    let policy = str_at(cj, "/spec/concurrencyPolicy");
    w.write(LEVEL_0, &format!("Concurrency Policy:\t{policy}\n"));
    let suspend = match cj.pointer("/spec/suspend").and_then(Value::as_bool) {
        Some(true) => "True",
        Some(false) => "False",
        None => "<unset>",
    };
    w.write(LEVEL_0, &format!("Suspend:\t{suspend}\n"));
    for (label, ptr, unit) in [
        (
            "Successful Job History Limit",
            "/spec/successfulJobsHistoryLimit",
            "",
        ),
        (
            "Failed Job History Limit",
            "/spec/failedJobsHistoryLimit",
            "",
        ),
        (
            "Starting Deadline Seconds",
            "/spec/startingDeadlineSeconds",
            "s",
        ),
    ] {
        write_or_unset(&mut w, label, opt_int(cj, ptr), unit);
    }
    let job_spec = cj.pointer("/spec/jobTemplate/spec").unwrap_or(&Value::Null);
    describe_job_template(job_spec, &mut w);
    let last = match time_at(cj, "/status/lastScheduleTime") {
        Some(_) => rfc1123z_at(cj, "/status/lastScheduleTime"),
        None => "<unset>".to_string(),
    };
    w.write(LEVEL_0, &format!("Last Schedule Time:\t{last}\n"));
    let active: Vec<&str> = cj
        .pointer("/status/active")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|j| str_at(j, "/name"))
        .collect();
    let active = if active.is_empty() {
        "<none>".to_string()
    } else {
        active.join(", ")
    };
    w.write(LEVEL_0, &format!("Active Jobs:\t{active}\n"));
    finish(w, events, now)
}

/// `describeDaemonSet`.
pub fn describe_daemon_set(
    ds: &Value,
    selector: &str,
    events: Option<&[Event]>,
    (running, waiting, succeeded, failed): PodCounts,
    now: DateTime<Utc>,
) -> String {
    let mut w = PrefixWriter::new();
    name_namespace(&mut w, ds);
    w.write(LEVEL_0, &format!("Selector:\t{selector}\n"));
    let node_selector = string_map(ds, "/spec/template/spec/nodeSelector")
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",");
    let node_selector = if node_selector.is_empty() {
        "<none>"
    } else {
        &node_selector
    };
    w.write(LEVEL_0, &format!("Node-Selector:\t{node_selector}\n"));
    labels_annotations(&mut w, ds);
    for (label, ptr) in [
        (
            "Desired Number of Nodes Scheduled",
            "/status/desiredNumberScheduled",
        ),
        (
            "Current Number of Nodes Scheduled",
            "/status/currentNumberScheduled",
        ),
        (
            "Number of Nodes Scheduled with Up-to-date Pods",
            "/status/updatedNumberScheduled",
        ),
        (
            "Number of Nodes Scheduled with Available Pods",
            "/status/numberAvailable",
        ),
        ("Number of Nodes Misscheduled", "/status/numberMisscheduled"),
    ] {
        w.write(LEVEL_0, &format!("{label}: {}\n", int_at(ds, ptr)));
    }
    w.write(
        LEVEL_0,
        &format!(
            "Pods Status:\t{running} Running / {waiting} Waiting / {succeeded} Succeeded / {failed} Failed\n"
        ),
    );
    describe_pod_template(ds.pointer("/spec/template"), &mut w);
    finish(w, events, now)
}

/// `printLabelsMultilineWithIndent` with initial indent `"  "`.
fn print_claim_map(w: &mut PrefixWriter, title: &str, map: &BTreeMap<String, String>) {
    w.write(LEVEL_0, &format!("  {title}:\t"));
    if map.is_empty() {
        w.write_line("<none>");
        return;
    }
    for (i, (k, v)) in map.iter().enumerate() {
        if i != 0 {
            w.write(LEVEL_0, "  \t");
        }
        w.write(LEVEL_0, &format!("{k}={v}\n"));
    }
}

/// `describeVolumeClaimTemplates`.
fn describe_volume_claim_templates(templates: &[Value], w: &mut PrefixWriter) {
    if templates.is_empty() {
        w.write(LEVEL_0, "Volume Claims:\t<none>\n");
        return;
    }
    w.write(LEVEL_0, "Volume Claims:\n");
    for pvc in templates {
        let name = str_at(pvc, "/metadata/name");
        w.write(LEVEL_1, &format!("Name:\t{name}\n"));
        let class = super::storage::persistent_volume_claim_class(pvc);
        w.write(LEVEL_1, &format!("StorageClass:\t{class}\n"));
        print_claim_map(w, "Labels", &string_map(pvc, "/metadata/labels"));
        print_claim_map(w, "Annotations", &string_map(pvc, "/metadata/annotations"));
        let capacity = pvc
            .pointer("/spec/resources/requests/storage")
            .and_then(Value::as_str)
            .map_or_else(
                || "<default>".to_string(),
                |raw| {
                    Quantity::parse(raw)
                        .map(|q| q.canonical_string())
                        .unwrap_or_else(|_| raw.to_string())
                },
            );
        w.write(LEVEL_1, &format!("Capacity:\t{capacity}\n"));
        let modes: Vec<&str> = pvc
            .pointer("/spec/accessModes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        w.write(LEVEL_1, &format!("Access Modes:\t[{}]\n", modes.join(" ")));
    }
}

/// `describeStatefulSet`: the fields of release-1.35 (describe.go:3660-3690),
/// which prints no service name, pod management or claim retention policy.
pub fn describe_stateful_set(
    sts: &Value,
    selector: &str,
    events: Option<&[Event]>,
    (running, waiting, succeeded, failed): PodCounts,
    now: DateTime<Utc>,
) -> String {
    let mut w = PrefixWriter::new();
    name_namespace(&mut w, sts);
    let created = rfc1123z_at(sts, "/metadata/creationTimestamp");
    w.write(LEVEL_0, &format!("CreationTimestamp:\t{created}\n"));
    w.write(LEVEL_0, &format!("Selector:\t{selector}\n"));
    labels_annotations(&mut w, sts);
    w.write(
        LEVEL_0,
        &format!(
            "Replicas:\t{} desired | {} total\n",
            int_at(sts, "/spec/replicas"),
            int_at(sts, "/status/replicas")
        ),
    );
    let strategy = str_at(sts, "/spec/updateStrategy/type");
    w.write(LEVEL_0, &format!("Update Strategy:\t{strategy}\n"));
    if let Some(partition) = opt_int(sts, "/spec/updateStrategy/rollingUpdate/partition") {
        w.write(LEVEL_1, &format!("Partition:\t{partition}\n"));
        // `intstr.IntOrString.String()`.
        if let Some(max) = sts.pointer("/spec/updateStrategy/rollingUpdate/maxUnavailable") {
            let max = max.as_str().map_or_else(|| max.to_string(), str::to_string);
            w.write(LEVEL_1, &format!("MaxUnavailable:\t{max}\n"));
        }
    }
    w.write(
        LEVEL_0,
        &format!(
            "Pods Status:\t{running} Running / {waiting} Waiting / {succeeded} Succeeded / {failed} Failed\n"
        ),
    );
    describe_pod_template(sts.pointer("/spec/template"), &mut w);
    let claims = sts
        .pointer("/spec/volumeClaimTemplates")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    describe_volume_claim_templates(claims, &mut w);
    finish(w, events, now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn job_lists_status_and_indexes() {
        let job = json!({
            "metadata": {"name": "pi", "namespace": "default"},
            "spec": {
                "selector": {"matchLabels": {"job-name": "pi"}},
                "parallelism": 2, "completionMode": "Indexed", "backoffLimit": 6,
                "template": {"spec": {"containers": [{"name": "c", "image": "perl"}]}}
            },
            "status": {"active": 1, "ready": 1, "succeeded": 2, "completedIndexes": "0,1"}
        });
        let out = describe_job(&job, None, Utc::now());
        for line in [
            "Selector:          job-name=pi\n",
            "Completions:       <unset>\n",
            "Pods Statuses:     1 Active (1 Ready) / 2 Succeeded / 0 Failed\n",
            "Completed Indexes: 0,1\n",
            "Pod Template:\n",
        ] {
            let squeeze = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(squeeze(&out).contains(&squeeze(line)), "{line:?} in {out}");
        }
    }

    /// `TestDescribeJob` (describe_test.go).
    #[test]
    fn upstream_job_cases() {
        let job = |spec: Value, status: Value| {
            let job = json!({
                "metadata": {"name": "bar", "namespace": "foo"},
                "spec": spec,
                "status": status
            });
            describe_job(&job, None, Utc::now())
        };
        let empty = job(json!({}), json!({}));
        for absent in [
            "Completed Indexes:",
            "Suspend:",
            "Backoff Limit:",
            "TTL Seconds After Finished:",
        ] {
            assert!(!empty.contains(absent), "{absent:?} in {empty}");
        }
        for (indexes, printed) in [
            ("", "<none>"),
            (
                "0-5,7,9,10,12,13,15,16,18,20,21,23,24,26,27,29,30,32",
                "0-5,7,9,10,12,13,15,16,18,20,21,23,24,26,27,29,30,32",
            ),
            (
                "0-5,7,9,10,12,13,15,16,18,20,21,23,24,26,27,29,30,32-34,36,37",
                "0-5,7,9,10,12,13,15,16,18,20,21,23,24,26,27,29,30,32-34,...",
            ),
        ] {
            let out = job(
                json!({"completionMode": "Indexed"}),
                json!({"completedIndexes": indexes}),
            );
            let line = format!("Completed Indexes:  {printed}\n");
            assert!(out.contains(&line), "{line:?} in {out}");
        }
        let out = job(
            json!({"suspend": true, "ttlSecondsAfterFinished": 123, "backoffLimit": 1}),
            json!({}),
        );
        for line in [
            "Suspend:                     true",
            "TTL Seconds After Finished:  123",
            "Backoff Limit:               1",
        ] {
            assert!(out.contains(line), "{line:?} in {out}");
        }
    }

    #[test]
    fn completed_indexes_are_capped_at_the_next_comma() {
        assert_eq!(cap_indexes_list_or_none("", 50), "<none>");
        assert_eq!(cap_indexes_list_or_none("1,3,5,7", 2), "1,3,...");
        assert_eq!(cap_indexes_list_or_none("1,3", 2), "1,3");
    }

    #[test]
    fn cron_job_and_stateful_set_unset_fields() {
        let squeeze = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
        let cj =
            json!({"metadata": {"name": "c"}, "spec": {"schedule": "* * * * *", "suspend": false}});
        let out = squeeze(&describe_cron_job(&cj, None, Utc::now()));
        for line in [
            "Suspend: False",
            "Starting Deadline Seconds: <unset>",
            "Selector: <unset>",
            "Last Schedule Time: <unset>",
            "Active Jobs: <none>",
        ] {
            assert!(out.contains(line), "{line:?} in {out}");
        }
        let sts = json!({
            "metadata": {"name": "web"},
            "spec": {
                "replicas": 3,
                "updateStrategy": {"type": "RollingUpdate", "rollingUpdate": {"partition": 0}},
                "volumeClaimTemplates": [{
                    "metadata": {"name": "data"},
                    "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}
                }]
            },
            "status": {"replicas": 2}
        });
        let out = squeeze(&describe_stateful_set(
            &sts,
            "app=web",
            None,
            (2, 1, 0, 0),
            Utc::now(),
        ));
        for line in [
            "Replicas: 3 desired | 2 total",
            "Partition: 0",
            "Pods Status: 2 Running / 1 Waiting / 0 Succeeded / 0 Failed",
            "Capacity: 1Gi Access Modes: [ReadWriteOnce]",
        ] {
            assert!(out.contains(line), "{line:?} in {out}");
        }
    }
}
