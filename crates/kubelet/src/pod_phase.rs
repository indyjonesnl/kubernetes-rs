//! Port of `getPhase` (pkg/kubelet/kubelet_pods.go:1654, release-1.35): the
//! pod phase derived from the container statuses. Differentially tested
//! against the real Go function in `conformance/oracle/podphase/`.
//!
//! Feature gates take their release-1.35 defaults: `ContainerRestartRules`
//! on (Beta), `RestartAllContainersOnContainerExits` off (Alpha), so the
//! `RestartingAllContainers` reason never counts as restartable.

use kubernetes_rs_common::resources::{Container, ContainerStatus, Pod};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_common::validation::pod_status::container_should_restart;

use crate::cri_runtime::runtime::is_restartable_init_container;
use crate::lifecycle_predicate::is_static_pod;

/// `podutil.GetContainerStatus` over the given list.
fn status_of<'a>(info: &'a [ContainerStatus], name: &str) -> Option<&'a ContainerStatus> {
    info.iter().find(|s| s.name == name)
}

/// `getPhase(pod, info, podIsTerminal, podHasInitialized)`.
pub fn get_phase(
    pod: &Pod,
    info: &[ContainerStatus],
    pod_is_terminal: bool,
    pod_has_initialized: bool,
) -> Phase {
    let Some(spec) = pod.spec.as_ref() else {
        return Phase::Pending;
    };
    let empty: Vec<Container> = Vec::new();
    let init_containers = spec.init_containers.as_ref().unwrap_or(&empty);
    let containers = &spec.containers;

    let mut pending_restartable_init = 0;
    let mut pending_regular_init = 0;
    let mut failed_initialization_not_restartable = 0;

    // regular init containers
    for container in init_containers {
        if is_restartable_init_container(container) {
            // Handled separately below.
            continue;
        }
        let Some(cs) = status_of(info, &container.name) else {
            pending_regular_init += 1;
            continue;
        };
        let state = cs.state.as_ref();
        if state.is_some_and(|s| s.running.is_some()) {
            pending_regular_init += 1;
        } else if let Some(t) = state.and_then(|s| s.terminated.as_ref()) {
            if t.exit_code != 0 && !container_should_restart(container, spec, t.exit_code) {
                failed_initialization_not_restartable += 1;
            }
        } else if state.is_some_and(|s| s.waiting.is_some()) {
            match cs.last_state.as_ref().and_then(|s| s.terminated.as_ref()) {
                Some(t) => {
                    if t.exit_code != 0 && !container_should_restart(container, spec, t.exit_code) {
                        failed_initialization_not_restartable += 1;
                    }
                }
                None => pending_regular_init += 1,
            }
        } else {
            pending_regular_init += 1;
        }
    }

    // counters for restartable init and regular containers
    let mut unknown = 0;
    let mut running = 0;
    let mut waiting = 0;
    let mut stopped = 0;
    let mut stopped_not_restartable = 0;
    let mut succeeded = 0;

    // sidecar init containers
    for container in init_containers {
        if !is_restartable_init_container(container) {
            continue;
        }
        let Some(cs) = status_of(info, &container.name) else {
            unknown += 1;
            continue;
        };
        let state = cs.state.as_ref();
        if state.is_some_and(|s| s.running.is_some()) {
            if cs.started != Some(true) {
                pending_restartable_init += 1;
            }
            running += 1;
        } else if state.is_some_and(|s| s.terminated.is_some()) {
            // Terminated restartable init containers are not taken into
            // account for the pod phase.
        } else if state.is_some_and(|s| s.waiting.is_some()) {
            if cs
                .last_state
                .as_ref()
                .and_then(|s| s.terminated.as_ref())
                .is_none()
            {
                pending_restartable_init += 1;
                waiting += 1;
            }
        } else {
            pending_restartable_init += 1;
            unknown += 1;
        }
    }

    for container in containers {
        let Some(cs) = status_of(info, &container.name) else {
            unknown += 1;
            continue;
        };
        let state = cs.state.as_ref();
        if state.is_some_and(|s| s.running.is_some()) {
            running += 1;
        } else if let Some(t) = state.and_then(|s| s.terminated.as_ref()) {
            stopped += 1;
            if !container_should_restart(container, spec, t.exit_code) {
                stopped_not_restartable += 1;
            }
            if t.exit_code == 0 {
                succeeded += 1;
            }
        } else if state.is_some_and(|s| s.waiting.is_some()) {
            match cs.last_state.as_ref().and_then(|s| s.terminated.as_ref()) {
                Some(t) => {
                    stopped += 1;
                    if !container_should_restart(container, spec, t.exit_code) {
                        stopped_not_restartable += 1;
                    }
                }
                None => waiting += 1,
            }
        } else {
            unknown += 1;
        }
    }

    if failed_initialization_not_restartable > 0 {
        return Phase::Failed;
    }

    if pending_regular_init > 0
        // The pod has been initialized but its restartable init containers
        // are restarting: not back to Pending once regular containers ran.
        || (pending_restartable_init > 0 && !pod_has_initialized)
        || waiting > 0
    {
        // One or more containers has not been started.
        return Phase::Pending;
    }
    if running > 0 && unknown == 0 {
        // All containers have been started, and at least one is running.
        return Phase::Running;
    }
    if running == 0 && stopped > 0 && unknown == 0 {
        // A terminal pod's containers won't be restarted regardless of the
        // restart policy. TODO(#116484) upstream: static pods excluded.
        if pod_is_terminal && !is_static_pod(pod) {
            return if stopped == succeeded {
                Phase::Succeeded
            } else {
                Phase::Failed
            };
        }
        // All containers are terminated.
        if stopped != stopped_not_restartable {
            // At least one container is in the process of restarting.
            return Phase::Running;
        }
        return if stopped == succeeded {
            Phase::Succeeded
        } else {
            Phase::Failed
        };
    }
    Phase::Pending
}
