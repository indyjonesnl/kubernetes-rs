//! Port of `pkg/controller/job/metrics/metrics.go`. The series live in the
//! process-wide prometheus registry, this project's `legacyregistry`.

use kubernetes_rs_common::observability::register_vec;
use prometheus::{
    default_registry, exponential_buckets, HistogramOpts, HistogramVec, IntCounterVec, Opts,
};
use std::sync::LazyLock;

const SUBSYSTEM: &str = "job_controller";

fn counter(name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    let c = IntCounterVec::new(Opts::new(name, help).subsystem(SUBSYSTEM), labels)
        .expect("valid metric");
    let _ = register_vec(default_registry(), &c);
    c
}

/// Labels: `completion_mode`, `result`, `action`.
pub static JOB_SYNC_DURATION_SECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
    let buckets = exponential_buckets(0.004, 2.0, 15).expect("valid buckets");
    let h = HistogramVec::new(
        HistogramOpts::new(
            "job_sync_duration_seconds",
            "The time it took to sync a job",
        )
        .subsystem(SUBSYSTEM)
        .buckets(buckets),
        &["completion_mode", "result", "action"],
    )
    .expect("valid metric");
    let _ = register_vec(default_registry(), &h);
    h
});

pub static JOB_SYNCS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "job_syncs_total",
        "The number of job syncs",
        &["completion_mode", "result", "action"],
    )
});

pub static JOBS_FINISHED_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "jobs_finished_total",
        "The number of finished jobs",
        &["completion_mode", "result", "reason"],
    )
});

pub static JOB_PODS_FINISHED_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "job_pods_finished_total",
        "The number of finished Pods that are fully tracked",
        &["completion_mode", "result"],
    )
});

pub static POD_FAILURES_HANDLED_BY_FAILURE_POLICY_TOTAL: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        counter(
            "pod_failures_handled_by_failure_policy_total",
            "The number of failed Pods handled by failure policy with respect to the failure \
             policy action applied based on the matched rule. Possible values of the action \
             label correspond to the possible values for the failure policy rule action, which \
             are: \"FailJob\", \"Ignore\" and \"Count\".",
            &["action"],
        )
    });

pub static JOB_FINISHED_INDEXES_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "job_finished_indexes_total",
        "The number of finished indexes. Possible values for the status label are: \
         \"succeeded\", \"failed\". Possible values for the backoffLimit label are: \
         \"perIndex\" and \"global\"",
        &["status", "backoffLimit"],
    )
});

pub static JOB_PODS_CREATION_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "job_pods_creation_total",
        "The number of Pods created by the Job controller labelled with a reason for the Pod \
         creation. This metric also distinguishes between Pods created using different \
         PodReplacementPolicy settings. Possible values of the \"reason\" label are: \"new\", \
         \"recreate_terminating_or_failed\", \"recreate_failed\". Possible values of the \
         \"status\" label are: \"succeeded\", \"failed\".",
        &["reason", "status"],
    )
});

/// Labels: `event` ("add" or "delete").
pub static TERMINATED_PODS_TRACKING_FINALIZER_TOTAL: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        counter(
            "terminated_pods_tracking_finalizer_total",
            "The number of terminated pods (phase=Failed|Succeeded)\nthat have the finalizer \
             batch.kubernetes.io/job-tracking\nThe event label can be \"add\" or \"delete\".",
            &["event"],
        )
    });

pub static JOBS_BY_EXTERNAL_CONTROLLER_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "jobs_by_external_controller_total",
        "The number of Jobs managed by an external controller",
        &["controller_name"],
    )
});
