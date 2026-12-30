//! The kubelet-side callbacks the graceful node shutdown manager runs on: the
//! active-pods lister, `killPodNow`, and `WaitForAllPodsUnmount`.
//!
//! They are free functions over the kubelet's pieces (pod-worker state map,
//! storage, a "stop this pod" closure, an unmount-wait closure) rather than
//! closures inside `Kubelet`, so each can be driven in a test with fakes.
//!
//! Upstream:
//! - `Kubelet.GetActivePods` / `filterOutInactivePods` / `isPodInactive` /
//!   `isAdmittedPodTerminal` (`pkg/kubelet/kubelet_pods.go:207`, `:1128-1175`)
//! - `killPodNow` (`pkg/kubelet/pod_workers.go:1683-1718`)
//! - `volumeManager.WaitForAllPodsUnmount`
//!   (`pkg/kubelet/volumemanager/volume_manager.go:513-527`)

use crate::cri_runtime::runtime::TerminatedPodStatuses;
use crate::lifecycle::PodGracePeriods;
use std::collections::HashMap;
use std::future::Future;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use kubernetes_rs_common::resources::{ObjectReference, Pod, PodStatus};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_common::Error;
use kubernetes_rs_storage::{build_key, Storage};
use tokio::runtime::Handle;
use tracing::warn;

use super::{Context, ContextError, EventRecorder, KillPodFunc, PodStatusFn};
use crate::kubelet::{stored_pod_of, PodWorkerState};
use crate::sync_locks::SyncLocks;

/// The kubelet's `podWorkers` state by pod UID. Pods that never left
/// `SyncPod` have no entry.
pub type PodStates = Arc<Mutex<HashMap<String, PodWorkerState>>>;

/// Stops one pod's containers with the given grace period (preStop hooks
/// included) and removes its sandbox: `stop_pod_for` on the CRI runtime. Scoped
/// to the pod's UID.
pub type StopPodFn = Arc<
    dyn Fn(Pod, i64) -> BoxFuture<'static, Result<Option<TerminatedPodStatuses>, String>>
        + Send
        + Sync,
>;

/// Waits for one pod's volumes to unmount for at most the given duration:
/// `VolumeManager::wait_for_unmount_within`.
pub type WaitForUnmountFn =
    Arc<dyn Fn(Arc<Pod>, Duration) -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

fn is_terminal_phase(pod: &Pod) -> bool {
    matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_ref()),
        Some(Phase::Succeeded | Phase::Failed)
    )
}

/// `podWorkers.IsPodKnownTerminated`: the worker finished the pod.
pub fn is_pod_known_terminated(states: &PodStates, uid: &str) -> bool {
    matches!(
        states.lock().unwrap().get(uid),
        Some(PodWorkerState::TerminatedPod)
    )
}

/// `podWorkers.IsPodTerminationRequested`: the pod is terminating or already
/// terminated (`status.IsTerminationRequested()`).
pub fn is_pod_termination_requested(states: &PodStates, uid: &str) -> bool {
    matches!(
        states.lock().unwrap().get(uid),
        Some(PodWorkerState::TerminatingPod | PodWorkerState::TerminatedPod)
    )
}

/// `isPodInactive` (`kubelet_pods.go:1143-1155`): a pod is inactive when the
/// pod worker finished it, or when it is terminal and not still terminating.
/// API-level deletion alone does not make a pod inactive: its containers and
/// volumes are still the kubelet's to tear down.
///
/// `isAdmittedPodTerminal` also consults the status manager for a phase the
/// config source has not observed yet. This kubelet has no separate status
/// manager: it writes phases to storage, which the pod cache mirrors, so the
/// pod's own phase is that same source.
pub fn is_pod_inactive(pod: &Pod, states: &PodStates) -> bool {
    let uid = pod.metadata.uid.as_str();
    if is_pod_known_terminated(states, uid) {
        return true;
    }
    is_terminal_phase(pod) && !is_pod_termination_requested(states, uid)
}

/// `Kubelet.filterOutInactivePods` (`kubelet_pods.go:1128`).
pub fn filter_out_inactive_pods(pods: Vec<Arc<Pod>>, states: &PodStates) -> Vec<Arc<Pod>> {
    pods.into_iter()
        .filter(|p| !is_pod_inactive(p, states))
        .collect()
}

/// `utilerrors.NewAggregate(errs).Error()`: the lone error as is, several as
/// `[a, b]`.
pub fn aggregate_errors(mut errs: Vec<String>) -> Result<(), String> {
    match errs.len() {
        0 => Ok(()),
        1 => Err(errs.remove(0)),
        _ => Err(format!("[{}]", errs.join(", "))),
    }
}

fn pod_identifier(pod: &Pod) -> String {
    format!(
        "{}/{} (uid {:?})",
        pod.metadata.namespace.as_deref().unwrap_or(""),
        pod.metadata.name,
        pod.metadata.uid
    )
}

/// Run `fut` on the kubelet's runtime and block this (non-runtime) thread
/// until it finishes. The manager invokes its callbacks from plain threads.
fn block_on<F, T>(handle: &Handle, fut: F) -> Result<T, String>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    handle.spawn(async move {
        let _ = tx.send(fut.await);
    });
    rx.recv()
        .map_err(|_| "task dropped before completing".to_string())
}

/// `volumeManager.WaitForAllPodsUnmount`: one wait per pod, all running
/// concurrently against the same shutdown deadline, results aggregated.
/// Failures are returned, never swallowed; the manager logs them and carries
/// on, since volume teardown is best effort.
pub struct VolumeUnmountShim {
    handle: Handle,
    wait_for_unmount: WaitForUnmountFn,
}

impl VolumeUnmountShim {
    pub fn new(handle: Handle, wait_for_unmount: WaitForUnmountFn) -> Self {
        Self {
            handle,
            wait_for_unmount,
        }
    }
}

/// How long past the shutdown deadline to wait for a wait task that ignores
/// its own timeout before giving up on it.
const UNMOUNT_STRAGGLER_GRACE: Duration = Duration::from_secs(1);

impl super::VolumeManager for VolumeUnmountShim {
    fn wait_for_all_pods_unmount(&self, ctx: &Context, pods: &[Arc<Pod>]) -> Result<(), String> {
        if pods.is_empty() {
            return Ok(());
        }
        // Every pod gets what is left of the one shutdown context, not a
        // share of it: a slow first pod must not starve the rest.
        let remaining = ctx.deadline_remaining().unwrap_or(Duration::ZERO);
        let (tx, rx) = mpsc::channel::<(usize, Result<(), String>)>();
        for (i, pod) in pods.iter().enumerate() {
            let id = pod_identifier(pod);
            let wait = (self.wait_for_unmount)(pod.clone(), remaining);
            let tx = tx.clone();
            self.handle.spawn(async move {
                let result = wait
                    .await
                    .map_err(|e| format!("error waiting for pod {id} to unmount volumes: {e}"));
                let _ = tx.send((i, result));
            });
        }
        drop(tx);

        let mut errors: Vec<(usize, String)> = Vec::new();
        let mut received = 0;
        let mut done_since: Option<Instant> = None;
        while received < pods.len() {
            match rx.recv_timeout(Duration::from_millis(25)) {
                Ok((i, result)) => {
                    received += 1;
                    if let Err(e) = result {
                        errors.push((i, e));
                    }
                }
                Err(RecvTimeoutError::Timeout) => match ctx.err() {
                    Some(ContextError::Canceled) => {
                        errors.push((usize::MAX, ContextError::Canceled.to_string()));
                        break;
                    }
                    Some(ContextError::DeadlineExceeded) => {
                        let since = *done_since.get_or_insert_with(Instant::now);
                        if since.elapsed() >= UNMOUNT_STRAGGLER_GRACE {
                            errors.push((usize::MAX, ContextError::DeadlineExceeded.to_string()));
                            break;
                        }
                    }
                    None => {}
                },
                Err(RecvTimeoutError::Disconnected) => {
                    errors.push((usize::MAX, "unmount wait task lost".to_string()));
                    break;
                }
            }
        }
        errors.sort_by_key(|(i, _)| *i);
        aggregate_errors(errors.into_iter().map(|(_, e)| e).collect())
    }
}

fn pod_reference(pod: &Pod) -> ObjectReference {
    ObjectReference {
        api_version: Some("v1".to_string()),
        kind: Some("Pod".to_string()),
        name: Some(pod.metadata.name.clone()),
        namespace: pod.metadata.namespace.clone(),
        uid: Some(pod.metadata.uid.clone()),
        ..Default::default()
    }
}

/// `killPodNow`'s wait budget: the grace period plus half again, never under
/// ten seconds (`pod_workers.go:1696-1702`).
pub fn kill_pod_timeout(grace_period: i64) -> Duration {
    let grace = grace_period.max(0);
    Duration::from_secs((grace + grace / 2).max(10) as u64)
}

const STATUS_UPDATE_ATTEMPTS: usize = 5;

/// `killPodNow` (`pod_workers.go:1683-1718`).
///
/// Upstream queues a `SyncPodKill` on the pod worker; the worker marks the pod
/// terminating, kills its containers with the grace-period override, applies
/// the status function to the status it is reconciling, and the pod ends
/// `TerminatedPod`. This kubelet's workers are driven by `pod_states`, so the
/// same steps run here against that map:
///
/// 1. mark the pod `TerminatingPod` (termination requested: the sync loop
///    stops restarting its containers, and it counts as active until done);
/// 2. wait for the pod's in-flight `sync_pod` (the shared `SyncLocks` key), so
///    the kill is serialized after it, as a `SyncPodKill` queued on the pod's
///    one worker is, then stop it through `stop_pod`, UID-scoped, with
///    the effective grace period ([`PodGracePeriods`]), within
///    `kill_pod_timeout` (exceeding it records `ExceededGracePeriod`);
/// 3. reconcile the container statuses from the runtime read after the stop
///    (`SyncTerminatingPod`: `GetPodStatus` then `generateAPIPodStatus`,
///    kubelet.go:2243-2288), apply `status_mut`, and write that over the
///    stored status, keeping every other field (pod IP, start time, ...),
///    retrying on a write conflict. Stale `Running` states are never kept;
///    when the pod had no sandbox there is nothing to read and the stored
///    container statuses are left as they are;
/// 4. mark it `TerminatedPod`, which lets the volume manager unmount, only if
///    step 3 succeeded; otherwise it stays `TerminatingPod` for a retry.
///
/// `is_evicted` only selects pod-worker metrics upstream; there is nothing to
/// select here.
#[allow(clippy::too_many_arguments)]
pub fn kill_pod_now(
    handle: Handle,
    storage: Arc<impl Storage + 'static>,
    pod_states: PodStates,
    grace_periods: Arc<PodGracePeriods>,
    sync_locks: Arc<SyncLocks>,
    stop_pod: StopPodFn,
    recorder: Arc<dyn EventRecorder>,
    statuses: Arc<crate::pod_status::PodStatusCache>,
) -> KillPodFunc {
    Arc::new(
        move |pod: &Pod,
              _is_evicted: bool,
              grace_period_override: Option<i64>,
              status_mut: PodStatusFn<'_>|
              -> Result<(), String> {
            // `killPodNow`'s own wait budget (pod_workers.go:1685-1702).
            let requested_grace_period = grace_period_override
                .or_else(|| {
                    pod.spec
                        .as_ref()
                        .and_then(|s| s.termination_grace_period_seconds)
                })
                .unwrap_or(0);
            let uid = pod.metadata.uid.clone();
            let id = pod_identifier(pod);

            {
                let mut states = pod_states.lock().unwrap();
                if !matches!(states.get(&uid), Some(PodWorkerState::TerminatedPod)) {
                    states.insert(uid.clone(), PodWorkerState::TerminatingPod);
                }
            }
            // `SyncPodKill` makes the pod terminating: cancel its sync.
            grace_periods.request_termination(&uid);

            // The kill runs after any in-flight `sync_pod` of this pod, never
            // beside it (one pod worker per pod upstream): a sync that already
            // passed its terminating check would otherwise create the sandbox
            // and containers after the kill found nothing to stop. The wait
            // counts against `kill_pod_timeout`, as `killPodNow` waits on the
            // worker.
            let lock_key = format!(
                "{}/{}",
                pod.metadata.namespace.as_deref().unwrap_or("default"),
                pod.metadata.name
            );
            // `UpdatePod` records the request on arrival (pod_workers.go:925),
            // and the worker reads the latest period when it gets to the kill:
            // another kill may shorten it while this one waits its turn.
            grace_periods.effective(pod, grace_period_override);
            let (stop_pod, periods, pod_to_stop) =
                (stop_pod.clone(), grace_periods.clone(), pod.clone());
            let locks = sync_locks.clone();
            let stop = async move {
                let _serialized = locks.acquire(lock_key).await;
                let grace_period = periods.effective(&pod_to_stop, grace_period_override);
                stop_pod(pod_to_stop, grace_period).await
            };
            let timeout = kill_pod_timeout(requested_grace_period);
            let stopped =
                match block_on(
                    &handle,
                    async move { tokio::time::timeout(timeout, stop).await },
                )? {
                    Err(_elapsed) => {
                        recorder.event(
                            &pod_reference(pod),
                            "Warning",
                            "ExceededGracePeriod",
                            "Container runtime did not kill the pod within specified grace period.",
                        );
                        return Err(format!("timeout waiting to kill pod {id}"));
                    }
                    Ok(Err(e)) => return Err(format!("failed to kill pod {id}: {e}")),
                    Ok(Ok(stopped)) => stopped,
                };

            let key = build_key(
                "pods",
                pod.metadata.namespace.as_deref(),
                &pod.metadata.name,
            );
            let mut result = Err(format!("failed to update status of pod {id}"));
            for _ in 0..STATUS_UPDATE_ATTEMPTS {
                let storage_get = storage.clone();
                let (get_key, get_uid) = (key.clone(), uid.clone());
                let Some(mut stored) = block_on(&handle, async move {
                    stored_pod_of(&*storage_get, &get_key, &get_uid).await
                })?
                else {
                    // Deleted, or recreated under a new UID: nothing of ours
                    // to write a status onto.
                    result = Ok(());
                    break;
                };
                let mut status: PodStatus = stored.status.take().unwrap_or_default();
                if let Some(runtime) = &stopped {
                    status.container_statuses = Some(runtime.container_statuses.clone());
                    if runtime.init_container_statuses.is_some() {
                        status.init_container_statuses = runtime.init_container_statuses.clone();
                    }
                    if runtime.ephemeral_container_statuses.is_some() {
                        status.ephemeral_container_statuses =
                            runtime.ephemeral_container_statuses.clone();
                    }
                }
                status_mut(&mut status);
                stored.status = Some(status);
                // `SetPodStatus` caches the status before anything is sent, or
                // the status manager would resend the one this replaces.
                crate::cri_runtime::status::normalize_status(&mut stored);
                if let Some(status) = &stored.status {
                    let is_static = crate::lifecycle_predicate::is_static_pod(pod);
                    statuses.set(&uid, status.clone(), is_static);
                }

                let storage_put = storage.clone();
                let put_key = key.clone();
                match block_on(&handle, async move {
                    storage_put.update_status_cas(&put_key, &stored).await
                })? {
                    Ok(_) => {
                        result = Ok(());
                        break;
                    }
                    Err(Error::Conflict(_)) => continue,
                    Err(e) => {
                        result = Err(format!("failed to update status of pod {id}: {e}"));
                        break;
                    }
                }
            }
            if let Err(e) = &result {
                warn!("{e}");
            }

            // `TerminatedPod` only once the status reconciliation landed
            // (`completeTerminating` follows a successful
            // `SyncTerminatingPod`, whose last step is the status write). A
            // failed write leaves the pod `TerminatingPod`: it stays active,
            // so the shutdown manager's next pass kills it again and the
            // status is retried. Stopping the containers does not make the
            // API status current.
            if result.is_ok() {
                pod_states
                    .lock()
                    .unwrap()
                    .insert(uid, PodWorkerState::TerminatedPod);
            }
            result
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodeshutdown::VolumeManager;
    use kubernetes_rs_storage::StorageBackend;

    fn pod(name: &str, uid: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "default", "uid": uid},
            "spec": {"containers": [{"name": "c", "image": "i"}]}
        }))
        .unwrap()
    }

    fn states() -> PodStates {
        Arc::new(Mutex::new(HashMap::new()))
    }

    #[test]
    fn aggregate_matches_utilerrors() {
        assert_eq!(aggregate_errors(vec![]), Ok(()));
        assert_eq!(aggregate_errors(vec!["a".into()]), Err("a".into()));
        assert_eq!(
            aggregate_errors(vec!["a".into(), "b".into()]),
            Err("[a, b]".into())
        );
    }

    #[test]
    fn kill_timeout_is_grace_plus_half_with_a_ten_second_floor() {
        assert_eq!(kill_pod_timeout(0), Duration::from_secs(10));
        assert_eq!(kill_pod_timeout(-5), Duration::from_secs(10));
        assert_eq!(kill_pod_timeout(6), Duration::from_secs(10));
        assert_eq!(kill_pod_timeout(30), Duration::from_secs(45));
    }

    #[test]
    fn inactive_means_worker_finished_or_idle_terminal() {
        let st = states();
        let mut running = pod("a", "u-a");
        running.status = Some(PodStatus {
            phase: Some(Phase::Running),
            ..Default::default()
        });
        assert!(!is_pod_inactive(&running, &st));

        // API deletion alone does not make a pod inactive.
        running.metadata.deletion_timestamp = Some(chrono::Utc::now());
        assert!(!is_pod_inactive(&running, &st));

        // Known terminated by the worker: inactive.
        st.lock()
            .unwrap()
            .insert("u-a".into(), PodWorkerState::TerminatedPod);
        assert!(is_pod_inactive(&running, &st));

        let mut failed = pod("b", "u-b");
        failed.status = Some(PodStatus {
            phase: Some(Phase::Failed),
            ..Default::default()
        });
        // Terminal and idle: inactive. Terminal but still terminating: active.
        assert!(is_pod_inactive(&failed, &st));
        st.lock()
            .unwrap()
            .insert("u-b".into(), PodWorkerState::TerminatingPod);
        assert!(!is_pod_inactive(&failed, &st));
    }

    fn shim(
        rt: &tokio::runtime::Runtime,
        f: impl Fn(Arc<Pod>, Duration) -> BoxFuture<'static, Result<(), String>> + Send + Sync + 'static,
    ) -> VolumeUnmountShim {
        VolumeUnmountShim::new(rt.handle().clone(), Arc::new(f))
    }

    #[test]
    fn unmount_waits_run_concurrently_against_one_deadline() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<Duration>::new()));
        let seen_in = seen.clone();
        let s = shim(&rt, move |_pod, budget| {
            seen_in.lock().unwrap().push(budget);
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(400)).await;
                Ok(())
            })
        });
        let pods: Vec<Arc<Pod>> = (0..5)
            .map(|i| Arc::new(pod(&format!("p{i}"), &format!("u{i}"))))
            .collect();
        let ctx = Context::with_timeout(Duration::from_secs(5));
        let start = Instant::now();
        s.wait_for_all_pods_unmount(&ctx, &pods).unwrap();
        let took = start.elapsed();
        assert!(
            took < Duration::from_millis(1200),
            "5 x 400ms waits must overlap, took {took:?}"
        );
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 5);
        // Each pod got (nearly) the whole remaining budget, not a slice of it.
        assert!(
            seen.iter().all(|d| *d > Duration::from_millis(4500)),
            "{seen:?}"
        );
    }

    #[test]
    fn unmount_failures_are_aggregated_not_swallowed() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let s = shim(&rt, |pod, _| {
            let name = pod.metadata.name.clone();
            Box::pin(async move {
                if name == "ok" {
                    Ok(())
                } else {
                    Err(format!("{name} is busy"))
                }
            })
        });
        let pods = vec![
            Arc::new(pod("bad-1", "u1")),
            Arc::new(pod("ok", "u2")),
            Arc::new(pod("bad-2", "u3")),
        ];
        let ctx = Context::with_timeout(Duration::from_secs(5));
        let err = s.wait_for_all_pods_unmount(&ctx, &pods).unwrap_err();
        assert!(err.starts_with('['), "{err}");
        assert!(
            err.contains("default/bad-1") && err.contains("bad-1 is busy"),
            "{err}"
        );
        assert!(
            err.contains("default/bad-2") && err.contains("bad-2 is busy"),
            "{err}"
        );
        assert!(!err.contains("default/ok"), "{err}");

        let one = vec![Arc::new(pod("bad-1", "u1"))];
        let err = s.wait_for_all_pods_unmount(&ctx, &one).unwrap_err();
        assert!(!err.starts_with('['), "{err}");
    }

    #[test]
    fn unmount_returns_promptly_when_the_context_is_cancelled() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let s = shim(&rt, |_pod, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            })
        });
        let pods = vec![Arc::new(pod("stuck", "u1"))];
        let ctx = Context::with_timeout(Duration::from_secs(120));
        let canceller = ctx.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            canceller.cancel();
        });
        let start = Instant::now();
        let err = s.wait_for_all_pods_unmount(&ctx, &pods).unwrap_err();
        assert!(start.elapsed() < Duration::from_secs(5));
        assert!(err.contains("context canceled"), "{err}");
    }

    struct Events(Mutex<Vec<(String, String)>>);
    impl EventRecorder for Events {
        fn event(&self, _o: &ObjectReference, t: &str, reason: &str, _m: &str) {
            self.0.lock().unwrap().push((t.into(), reason.into()));
        }
    }

    fn kill_with(
        rt: &tokio::runtime::Runtime,
        storage: Arc<StorageBackend>,
        st: PodStates,
        stop: StopPodFn,
        events: Arc<Events>,
    ) -> KillPodFunc {
        kill_pod_now(
            rt.handle().clone(),
            storage,
            st,
            Arc::new(PodGracePeriods::default()),
            Arc::new(SyncLocks::new()),
            stop,
            events,
            Arc::default(),
        )
    }

    /// `killPodNow`'s status goes through `SetPodStatus`, so the status
    /// manager resends it and not the one it replaces.
    #[test]
    fn a_killed_pods_status_is_cached() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let storage = Arc::new(StorageBackend::new_memory());
        let p = pod("cached", "u-c");
        let key = build_key("pods", Some("default"), "cached");
        rt.block_on(storage.create(&key, &p)).unwrap();
        let statuses = Arc::new(crate::pod_status::PodStatusCache::default());
        let kill = kill_pod_now(
            rt.handle().clone(),
            storage,
            states(),
            Arc::new(PodGracePeriods::default()),
            Arc::new(SyncLocks::new()),
            Arc::new(|_, _| Box::pin(async { Ok(None) })),
            Arc::new(Events(Mutex::new(vec![]))),
            statuses.clone(),
        );
        let mut mutate = |status: &mut PodStatus| status.phase = Some(Phase::Failed);
        kill(&p, false, Some(1), &mut mutate).unwrap();
        assert_eq!(statuses.get("u-c").unwrap().phase, Some(Phase::Failed));
    }

    #[test]
    fn a_queued_kill_uses_the_period_shortened_while_it_waited() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let used = Arc::new(Mutex::new(Vec::new()));
        let record = used.clone();
        let stop: StopPodFn = Arc::new(move |_, grace| {
            record.lock().unwrap().push(grace);
            Box::pin(async { Ok(None) })
        });
        let periods = Arc::new(PodGracePeriods::default());
        let locks = Arc::new(SyncLocks::new());
        let st = states();
        let kill = kill_pod_now(
            rt.handle().clone(),
            Arc::new(StorageBackend::new_memory()),
            st.clone(),
            periods.clone(),
            locks.clone(),
            stop,
            Arc::new(Events(Mutex::new(vec![]))),
            Arc::default(),
        );
        let p = pod("queued", "u-q");
        // The pod's in-flight sync.
        let in_flight = locks.try_acquire("default/queued").unwrap();
        let target = p.clone();
        let first = std::thread::spawn(move || {
            let mut mutate = |_: &mut PodStatus| {};
            kill(&target, false, Some(20), &mut mutate)
        });
        while !is_pod_termination_requested(&st, "u-q") {
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(Duration::from_millis(200));
        // A second kill arrives behind it with a shorter period.
        assert_eq!(periods.effective(&p, Some(7)), 7);
        drop(in_flight);
        first.join().unwrap().unwrap();
        assert_eq!(*used.lock().unwrap(), vec![7]);
    }

    #[test]
    fn a_failed_stop_is_reported_and_marks_the_pod_terminating() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let st = states();
        let stop: StopPodFn = Arc::new(|_, _| Box::pin(async { Err("runtime down".to_string()) }));
        let kill = kill_with(
            &rt,
            Arc::new(StorageBackend::new_memory()),
            st.clone(),
            stop,
            Arc::new(Events(Mutex::new(vec![]))),
        );
        let p = pod("w", "u-w");
        let mut mutate =
            |_: &mut PodStatus| panic!("status must not be written when the stop failed");
        let err = kill(&p, false, Some(1), &mut mutate).unwrap_err();
        assert!(err.contains("runtime down"), "{err}");
        assert!(is_pod_termination_requested(&st, "u-w"));
        assert!(!is_pod_known_terminated(&st, "u-w"));
    }

    #[test]
    fn a_failed_status_write_leaves_the_pod_terminating() {
        // Every CAS attempt loses to a concurrent writer (the status function
        // itself bumps the stored resourceVersion): the containers are
        // stopped but the API status is not current, so the pod must not
        // read as `TerminatedPod` and must stay active for a retry.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let storage = Arc::new(StorageBackend::new_memory());
        let p = pod("c", "u-c");
        rt.block_on(storage.create("/registry/pods/default/c", &p))
            .unwrap();
        let st = states();
        let stop: StopPodFn = Arc::new(|_, _| Box::pin(async { Ok(None) }));
        let kill = kill_with(
            &rt,
            storage.clone(),
            st.clone(),
            stop,
            Arc::new(Events(Mutex::new(vec![]))),
        );
        let handle = rt.handle().clone();
        let racing = storage.clone();
        let mut mutate = move |_: &mut PodStatus| {
            let racing = racing.clone();
            handle.block_on(async move {
                let mut fresh: Pod = racing.get("/registry/pods/default/c").await.unwrap();
                fresh
                    .metadata
                    .annotations
                    .get_or_insert_with(Default::default)
                    .insert("bump".into(), uuid_like());
                racing
                    .update("/registry/pods/default/c", &fresh)
                    .await
                    .unwrap();
            });
        };
        let err = kill(&p, false, Some(1), &mut mutate).unwrap_err();
        assert!(err.contains("failed to update status of pod"), "{err}");
        assert!(is_pod_termination_requested(&st, "u-c"));
        assert!(
            !is_pod_known_terminated(&st, "u-c"),
            "a failed status write must not mark the pod TerminatedPod"
        );
        let active = filter_out_inactive_pods(vec![Arc::new(p.clone())], &st);
        assert_eq!(active.len(), 1, "the pod stays active for the retry");
    }

    fn uuid_like() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static N: AtomicU64 = AtomicU64::new(0);
        N.fetch_add(1, Ordering::Relaxed).to_string()
    }

    #[test]
    fn a_stop_past_the_budget_records_exceeded_grace_period() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let events = Arc::new(Events(Mutex::new(vec![])));
        let stop: StopPodFn = Arc::new(|_, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok(None)
            })
        });
        let kill = kill_with(
            &rt,
            Arc::new(StorageBackend::new_memory()),
            states(),
            stop,
            events.clone(),
        );
        let p = pod("slow", "u-slow");
        let err = rt
            .block_on(async move {
                let h = tokio::task::spawn_blocking(move || {
                    let mut mutate = |_: &mut PodStatus| {};
                    kill(&p, false, Some(2), &mut mutate)
                });
                // Paused time does not auto-advance while a blocking task is
                // outstanding, so step the clock by hand until it finishes.
                while !h.is_finished() {
                    tokio::time::advance(Duration::from_secs(1)).await;
                    tokio::task::yield_now().await;
                    std::thread::sleep(Duration::from_millis(5));
                }
                h.await.unwrap()
            })
            .unwrap_err();
        assert!(err.contains("timeout waiting to kill pod"), "{err}");
        assert_eq!(
            events.0.lock().unwrap().as_slice(),
            [("Warning".to_string(), "ExceededGracePeriod".to_string())]
        );
    }
}
