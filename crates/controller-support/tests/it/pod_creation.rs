//! Unit tests moved from `controllers/replicationcontroller.rs` with the helpers they cover.

use kubernetes_rs_controller_support::pod_creation::*;

/// Pod creates must go out in upstream's slow-start batches, not one at a
/// time.
///
/// Upstream `slowStartBatch`
/// (pkg/controller/replicaset/replica_set.go:820-844) starts at
/// `SlowStartInitialBatchSize` and doubles each round, capping each batch
/// at what remains, and creates every pod WITHIN a batch concurrently.
/// The doubling is what bounds the damage when creates are being rejected
/// (a quota denial costs one create, not N) while still reaching a large
/// replica count in a logarithmic number of rounds.
///
/// This matters because our creates are not cheap. Measured on the kine
/// leg (run 33750828466), `create_pod` takes ~4s — a ServiceAccount GET, a
/// ResourceQuota LIST and the pod CREATE, at ~1.3s per api call — so a
/// serial loop needs ~400s for 100 replicas. The conformance specs give
/// `replicaSyncTimeout` 120s (garbage_collector.go:128), which is why
/// three `[sig-api-machinery] Garbage collector` specs fail in setup on
/// `rc.Status.Replicas (0)` never reaching `Spec.Replicas (100)` (#1847).
/// Batched, the same 100 creates take 7 rounds instead of 100.
#[test]
fn slow_start_batches_capped_respects_max_batch_size() {
    // statefulset slowStartBatch: min(min(2*batch, remaining), MaxBatchSize)
    assert_eq!(slow_start_batches_capped(10, 1, 4), vec![1, 2, 4, 3]);
    assert_eq!(
        slow_start_batches_capped(10, 1, 4).iter().sum::<usize>(),
        10
    );
}

#[test]
fn slow_start_batches_double_and_cap_at_remaining() {
    // Upstream's worked example: 100 pods from an initial batch of 1.
    assert_eq!(
        slow_start_batches(100, 1),
        vec![1, 2, 4, 8, 16, 32, 37],
        "batches double until the tail is capped by what remains"
    );
    assert_eq!(slow_start_batches(100, 1).iter().sum::<usize>(), 100);

    // Round counts follow upstream's 1+floor(log2(ceil(N/initial)))
    // (controller_utils.go:84-86): 100 pods is 7 rounds, not 100.
    assert_eq!(slow_start_batches(100, 1).len(), 7);

    assert_eq!(slow_start_batches(5, 1), vec![1, 2, 2]);
    assert_eq!(slow_start_batches(1, 1), vec![1]);
    assert!(slow_start_batches(0, 1).is_empty(), "nothing to create");

    // A larger initial batch is still capped by the count.
    assert_eq!(slow_start_batches(3, 8), vec![3]);
}

/// A create rejected because the namespace is terminating is not a replica
/// failure.
///
/// Upstream treats the admission rejection and the controller's reaction as
/// one design. `manageReplicas` inspects the create error and swallows this
/// specific cause:
///
/// ```text
/// if apierrors.HasStatusCause(err, v1.NamespaceTerminatingCause) {
///     // if the namespace is being terminated, we don't have to do
///     // anything because any creation will fail
///     return nil
/// }
/// ```
///
/// (pkg/controller/replicaset/replica_set.go:632-637)
///
/// We shipped the api-server half of that pair in #1849 — creates into a
/// Terminating namespace now return 403 with the `NamespaceTerminating`
/// cause — without the controller half. So every namespace teardown put the
/// RC into a retry loop against creates that can only ever fail, and
/// stamped a `ReplicaFailure` condition upstream deliberately does not set.
#[test]
fn namespace_terminating_rejection_is_recognised() {
    use kubernetes_rs_common::Error;

    // The message our api-server produces (#1849), as it reaches the
    // controller through ApiStorage's stringified error chain.
    assert!(is_namespace_terminating_rejection(&Error::Forbidden(
        "POST https://api-server:6443/api/v1/namespaces/ns-1/pods failed: \
         (Forbidden) pods is forbidden: unable to create new content in \
         namespace ns-1 because it is being terminated"
            .to_string()
    )));

    // The structured cause reason, if it ever reaches us intact — this is
    // what upstream actually matches on.
    assert!(is_namespace_terminating_rejection(&Error::Forbidden(
        "(Forbidden) NamespaceTerminating".to_string()
    )));

    // Any other Forbidden is a real failure and must still surface: a quota
    // denial is the case that ReplicaFailure exists for.
    assert!(!is_namespace_terminating_rejection(&Error::Forbidden(
        "exceeded quota: pods, requested: 1, used: 10, limited: 10".to_string()
    )));

    // Non-Forbidden errors are never this case.
    assert!(!is_namespace_terminating_rejection(&Error::Storage(
        "connection refused".to_string()
    )));
    assert!(!is_namespace_terminating_rejection(&Error::Conflict(
        "resourceVersion mismatch".to_string()
    )));
}
