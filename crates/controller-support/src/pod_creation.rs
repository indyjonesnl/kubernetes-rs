//! Pod-creation helpers shared by the workload controllers: slow-start batching, the burst cap,
//! generated pod names and the namespace-terminating rejection check.
//!
//! Moved out of `replicationcontroller` (#5473) so the controllers that use them can live in their own crates.

/// How many pods to create per round, following upstream's `slowStartBatch`
/// (pkg/controller/replicaset/replica_set.go:820-844): start at
/// `initial_batch_size`, double each round, and cap every batch at what
/// remains.
///
/// Upstream states the round count as
/// `1+floor(log_2(ceil(N/SlowStartInitialBatchSize)))`
/// (pkg/controller/controller_utils.go:84-86) — 7 rounds for 100 pods rather
/// than 100. The doubling is a damage bound as much as a speed-up: when
/// creates are being rejected (quota, admission) the first failing round costs
/// one create, not N.
pub fn slow_start_batches(count: usize, initial_batch_size: usize) -> Vec<usize> {
    slow_start_batches_capped(count, initial_batch_size, usize::MAX)
}

/// `slow_start_batches` with each batch additionally capped at `max_batch_size`,
/// as the StatefulSet controller's `slowStartBatch` does
/// (pkg/controller/statefulset/stateful_set_control.go:334,
/// `MaxBatchSize = 500` at :42).
pub fn slow_start_batches_capped(
    count: usize,
    initial_batch_size: usize,
    max_batch_size: usize,
) -> Vec<usize> {
    let mut batches = Vec::new();
    let mut remaining = count;
    let mut batch = initial_batch_size.min(remaining);
    while batch > 0 {
        batches.push(batch);
        remaining -= batch;
        batch = (2 * batch).min(remaining).min(max_batch_size);
    }
    batches
}

/// Whether a pod-create failure is the api-server refusing to add content to a
/// namespace that is being terminated.
///
/// Upstream pairs the admission rejection with a controller that expects it:
///
/// ```text
/// if apierrors.HasStatusCause(err, v1.NamespaceTerminatingCause) {
///     // if the namespace is being terminated, we don't have to do
///     // anything because any creation will fail
///     return nil
/// }
/// ```
///
/// (pkg/controller/replicaset/replica_set.go:632-637). It is deliberately NOT
/// a `ReplicaFailure`: the namespace is going away, so there is nothing wrong
/// with this ReplicaSet and nothing for an operator to act on.
///
/// Upstream matches the structured `StatusCause`; our storage layer renders an
/// api-server error into a string (`map_write_err`, crates/storage/src/
/// api_storage.rs), so we match the cause reason or the message text the
/// api-server emits (crates/middleware/src/lib.rs, added in #1849). Both
/// spellings are accepted so this keeps working if the cause is ever surfaced
/// structurally.
pub fn is_namespace_terminating_rejection(err: &kubernetes_rs_common::Error) -> bool {
    let kubernetes_rs_common::Error::Forbidden(message) = err else {
        return false;
    };
    message.contains("NamespaceTerminating") || message.contains("because it is being terminated")
}

/// How many times a create is retried under a freshly generated name when the
/// name collides.
///
/// Upstream's `maxNameGenerationCreateAttempts`
/// (staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go:440),
/// whose comment gives the arithmetic that makes this mandatory rather than
/// defensive:
///
/// ```text
/// Without retry, a 0.1% probability occurs at ~500
/// generated names and a 50% probability occurs at ~4500
/// generated names.
/// ```
pub const MAX_NAME_GENERATION_CREATE_ATTEMPTS: usize = 8;

/// Alphabet for generated name suffixes.
///
/// Upstream's `utilrand.String` alphabet
/// (staging/src/k8s.io/apiserver/pkg/storage/names/generate.go:53, via
/// k8s.io/apimachinery/pkg/util/rand): 27 consonants and digits, chosen to
/// avoid accidentally spelling words. It also matters for collisions — 27^5 is
/// ~14.3M names against ~1M for the 5 hex characters this previously took from
/// a UUID, i.e. a 14x larger space before the retry above is even needed.
const NAME_SUFFIX_ALPHABET: &[u8] = b"bcdfghjklmnpqrstvwxz2456789";

/// Length of a generated name suffix. Upstream's `randomLength`
/// (`generate.go:45`).
const NAME_SUFFIX_LENGTH: usize = 5;

/// A `<base>-<suffix>` name, as upstream's `simpleNameGenerator` builds it.
pub fn generate_pod_name(base: &str) -> String {
    use rand::Rng;
    let mut rng = rand::rng();
    let suffix: String = (0..NAME_SUFFIX_LENGTH)
        .map(|_| NAME_SUFFIX_ALPHABET[rng.random_range(0..NAME_SUFFIX_ALPHABET.len())] as char)
        .collect();
    format!("{base}-{suffix}")
}

/// Most pods one sync will create or delete for a single ReplicationController.
///
/// Upstream's `BurstReplicas` (pkg/controller/replicaset/replica_set.go:72),
/// applied to the diff in both directions (`:611-612` creates, `:653-654`
/// deletes).
///
/// Slow-start batching does not bound this on its own — its batches double
/// without limit — so without the cap one large object can issue an unbounded
/// burst at an api-server it shares with every other client. The cap is a
/// throttle rather than a ceiling: whatever is left is created by the next
/// sync.
pub const BURST_REPLICAS: usize = 500;

/// Upstream's `SlowStartInitialBatchSize` (pkg/controller/controller_utils.go).
pub const SLOW_START_INITIAL_BATCH_SIZE: usize = 1;
