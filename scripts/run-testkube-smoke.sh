#!/usr/bin/env bash
# Testkube smoke — proves a real third-party test orchestrator installs and runs
# a workflow end-to-end on kubernetes-rs. Exercises, in one shot:
#   - a large Helm chart (kubeshop/testkube: operator, API server, MongoDB, NATS)
#   - CRD install + Established (testworkflows.testkube.io: TestWorkflow,
#     TestWorkflowExecution)
#   - the Testkube operator/API reconcile loop creating a workflow pod
#   - a pod whose containers set only securityContext.runAsGroup (#5407)
#   - the pod log path (kubectl logs; #5405 containerID runtime prefix)
#   - the execution recorded as passed by Testkube's own REST API (via the API
#     server's service proxy)
#
# Assumes a cluster is ALREADY up and KUBECONFIG points at it: in CI the
# ci/actions/bring-up-cluster action does that; locally bring one up first
# (docker compose -f compose.sqlite.yml ... + scripts/bootstrap-cluster.sh).
# Needs helm and kubectl on PATH. Self-contained: no Testkube cloud account.
#
# Usage:
#   TESTKUBE_VERSION=2.17.0 bash scripts/run-testkube-smoke.sh
#
# Environment:
#   TESTKUBE_VERSION    Helm chart version of kubeshop/testkube (default 2.17.0)
#   TESTKUBE_NAMESPACE  namespace to install into (default testkube)
#   WORKFLOW_IMAGE      image the TestWorkflow step runs in (default busybox:1.36)
#   WORKFLOW_NAME       TestWorkflow name (default kubernetes-rs-smoke-<epoch>): unique
#                       per invocation, so a rerun against the same cluster starts a
#                       new execution and never reads an earlier run's events
#   RESULTS_DIR         diagnostics output dir (default /tmp/testkube-smoke)
#   COMPOSE_STACK, GHCR_OVERLAY
#                       when set, component logs are collected from that stack
set -euo pipefail

TESTKUBE_VERSION="${TESTKUBE_VERSION:-2.17.0}"
NS="${TESTKUBE_NAMESPACE:-testkube}"
WORKFLOW_IMAGE="${WORKFLOW_IMAGE:-busybox:1.36}"
# Unique per invocation: the TestWorkflow is the object Testkube's result events
# are attached to, so a fresh name is what ties an event to THIS run. A fixed
# name made a rerun a no-op `kubectl apply` and let an earlier run's
# end-testworkflow-* event decide the result.
WORKFLOW_NAME="${WORKFLOW_NAME:-kubernetes-rs-smoke-$(date +%s)}"
EXECUTION_NAME="${WORKFLOW_NAME}-1"
RESULTS_DIR="${RESULTS_DIR:-/tmp/testkube-smoke}"
HELM_TIMEOUT="${HELM_TIMEOUT:-15m}"
EXEC_TIMEOUT_S="${EXEC_TIMEOUT_S:-600}"
mkdir -p "${RESULTS_DIR}"

for t in helm kubectl; do
    command -v "${t}" >/dev/null 2>&1 || { echo "missing required tool: ${t}" >&2; exit 1; }
done

collect() {
    echo "[teardown] collecting Testkube state..."
    kubectl get nodes -o wide >"${RESULTS_DIR}/nodes.txt" 2>&1 || true
    kubectl -n "${NS}" get pods -o wide >"${RESULTS_DIR}/pods.txt" 2>&1 || true
    kubectl -n "${NS}" get events --sort-by=.lastTimestamp >"${RESULTS_DIR}/events.txt" 2>&1 || true
    kubectl -n "${NS}" describe pods >"${RESULTS_DIR}/describe-pods.txt" 2>&1 || true
    kubectl -n "${NS}" get testworkflow,testworkflowexecution -o yaml \
        >"${RESULTS_DIR}/testworkflows.yaml" 2>&1 || true
    helm -n "${NS}" status testkube >"${RESULTS_DIR}/helm-status.txt" 2>&1 || true
    # One log file per pod/container: the workflow pods are short-lived and the
    # failing one is usually the interesting one.
    for p in $(kubectl -n "${NS}" get pods -o name 2>/dev/null); do
        kubectl -n "${NS}" logs "${p}" --all-containers --tail=300 \
            >"${RESULTS_DIR}/log-${p#pod/}.txt" 2>&1 || true
    done
    if [ -n "${COMPOSE_STACK:-}" ]; then
        for c in api-server controller-manager kubelet; do
            # shellcheck disable=SC2086
            docker compose -f "${COMPOSE_STACK}" ${GHCR_OVERLAY:-} logs --no-color --tail=400 "${c}" \
                >"${RESULTS_DIR}/compose-${c}.log" 2>&1 || true
        done
    fi
}
trap collect EXIT

echo "=== kubernetes-rs Testkube smoke (chart ${TESTKUBE_VERSION}) ==="

echo "[1/5] Adding the Testkube Helm repository..."
helm repo add kubeshop https://kubeshop.github.io/helm-charts --force-update
helm repo update kubeshop

echo "[2/5] Installing Testkube ${TESTKUBE_VERSION} into ${NS}..."
helm upgrade --install testkube kubeshop/testkube \
    --version "${TESTKUBE_VERSION}" \
    --namespace "${NS}" --create-namespace \
    --wait --timeout "${HELM_TIMEOUT}"

echo "[3/5] Waiting for the Testkube API server and CRDs..."
kubectl -n "${NS}" rollout status deploy/testkube-api-server --timeout=300s
for crd in testworkflows.testworkflows.testkube.io testworkflowexecutions.testworkflows.testkube.io; do
    kubectl wait --for=condition=Established "customresourcedefinitions.apiextensions.k8s.io/${crd}" --timeout=120s
done

echo "[4/5] Creating TestWorkflow ${WORKFLOW_NAME} and running it..."
# The CRD is validated by the API server on apply; the operator may still be
# starting its webhook, so retry briefly.
applied=0
for i in $(seq 1 30); do
    if cat <<EOF | kubectl apply -f - >"${RESULTS_DIR}/apply.log" 2>&1
apiVersion: testworkflows.testkube.io/v1
kind: TestWorkflow
metadata:
  name: ${WORKFLOW_NAME}
  namespace: ${NS}
spec:
  container:
    image: ${WORKFLOW_IMAGE}
  steps:
    - name: hello
      shell: echo "hello from Testkube on kubernetes-rs" && uname -a
---
apiVersion: testworkflows.testkube.io/v1
kind: TestWorkflowExecution
metadata:
  name: ${EXECUTION_NAME}
  namespace: ${NS}
spec:
  testWorkflow:
    name: ${WORKFLOW_NAME}
EOF
    then
        applied=1
        break
    fi
    sleep 4
done
if [ "${applied}" -ne 1 ]; then
    echo "ERROR: could not apply the TestWorkflow/TestWorkflowExecution. Last error:" >&2
    cat "${RESULTS_DIR}/apply.log" >&2 || true
    exit 1
fi

echo "[5/5] Waiting for the execution to finish (max ${EXEC_TIMEOUT_S}s)..."
# The result is read from Testkube's own REST API (the execution record it keeps
# in MongoDB), reached through the Kubernetes API server's service proxy:
#   GET /api/v1/namespaces/<ns>/services/testkube-api-server:8088/proxy/v1/test-workflow-executions
# It is NOT read from the TestWorkflowExecution CR: Testkube ${TESTKUBE_VERSION}
# in this (standalone, no control plane) mode writes only status.generation
# there and never status.latestExecution (the controller's own PUT to /status
# carries just {"status":{"generation":1}}), so that is not an API-server defect.
# Nor from the Kubernetes events Testkube emits: its event emitter is
# leader-elected and the API server container restarts a few times while MongoDB
# comes up, so the end-testworkflow-* event of a fast execution can be emitted
# while no emitter is leader and is then lost for good; the stored execution is not.
exec_url="/api/v1/namespaces/${NS}/services/testkube-api-server:8088/proxy/v1/test-workflow-executions"
deadline=$(( $(date +%s) + EXEC_TIMEOUT_S ))
status=""
while [ "$(date +%s)" -lt "${deadline}" ]; do
    # The API server restarts during startup, so a failed request is just "not yet".
    body="$(kubectl get --raw "${exec_url}" 2>/dev/null || true)"
    # The execution's `"name":"<exec>"` is followed, before any nested object,
    # by its `"result":{"status":"<status>"`. (No jq on the runner image.)
    status="$(grep -o "\"name\":\"${EXECUTION_NAME}\"[^{}]*\"result\":{\"status\":\"[a-z]*\"" <<<"${body}" \
        | sed 's/.*"status":"\([a-z]*\)"/\1/' | head -n 1 || true)"
    echo "  execution status: ${status:-<not recorded yet>}"
    case "${status}" in
        passed|failed|aborted|canceled) break ;;
    esac
    sleep 5
done
if [ "${status}" != "passed" ]; then
    echo "ERROR: the execution did not pass within ${EXEC_TIMEOUT_S}s (last status: ${status:-none})" >&2
    kubectl get --raw "${exec_url}" >&2 || true
    kubectl -n "${NS}" get events --sort-by=.lastTimestamp >&2 || true
    kubectl -n "${NS}" get pods -o wide >&2 || true
    exit 1
fi

echo "PASS: Testkube ${TESTKUBE_VERSION} installed and ran a TestWorkflow to completion on kubernetes-rs."
