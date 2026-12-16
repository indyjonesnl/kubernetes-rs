#!/usr/bin/env bash
# Testkube smoke — proves a real third-party test orchestrator installs and runs
# a workflow end-to-end on kubernetes-rs. Exercises, in one shot:
#   - a large Helm chart (kubeshop/testkube: operator, API server, MongoDB, NATS)
#   - CRD install + Established (testworkflows.testkube.io: TestWorkflow,
#     TestWorkflowExecution)
#   - the Testkube operator/API reconcile loop creating a workflow pod
#   - a pod whose containers set only securityContext.runAsGroup (#5407)
#   - the pod log path (kubectl logs; #5405 containerID runtime prefix)
#   - the execution ending in an end-testworkflow-success event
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
#   RESULTS_DIR         diagnostics output dir (default /tmp/testkube-smoke)
#   COMPOSE_STACK, GHCR_OVERLAY
#                       when set, component logs are collected from that stack
set -euo pipefail

TESTKUBE_VERSION="${TESTKUBE_VERSION:-2.17.0}"
NS="${TESTKUBE_NAMESPACE:-testkube}"
WORKFLOW_IMAGE="${WORKFLOW_IMAGE:-busybox:1.36}"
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
    kubectl wait --for=condition=Established "crd/${crd}" --timeout=120s
done

echo "[4/5] Creating a TestWorkflow and running it..."
# The CRD is validated by the API server on apply; the operator may still be
# starting its webhook, so retry briefly.
applied=0
for i in $(seq 1 30); do
    if cat <<EOF | kubectl apply -f - >"${RESULTS_DIR}/apply.log" 2>&1
apiVersion: testworkflows.testkube.io/v1
kind: TestWorkflow
metadata:
  name: kubernetes-rs-smoke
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
  name: kubernetes-rs-smoke-1
  namespace: ${NS}
spec:
  testWorkflow:
    name: kubernetes-rs-smoke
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
# The result is read from the Kubernetes events Testkube emits on the
# TestWorkflow (queue-/start-testworkflow, then end-testworkflow-success|
# failed|aborted|canceled; reason strings from the Testkube event emitter).
# It is NOT read from the TestWorkflowExecution CR: Testkube ${TESTKUBE_VERSION}
# in this (standalone, no control plane) mode writes only status.generation
# there and never status.latestExecution, which is not an API-server defect:
# the controller's own PUT to /status carries just {"status":{"generation":1}}.
deadline=$(( $(date +%s) + EXEC_TIMEOUT_S ))
result=""
while [ "$(date +%s)" -lt "${deadline}" ]; do
    result="$(kubectl -n "${NS}" get events \
        --field-selector involvedObject.kind=TestWorkflow,involvedObject.name=kubernetes-rs-smoke \
        -o jsonpath='{range .items[*]}{.reason}{"\n"}{end}' 2>/dev/null \
        | grep '^end-testworkflow-' | sort -u | head -n 1 || true)"
    echo "  execution result event: ${result:-<none yet>}"
    [ -n "${result}" ] && break
    sleep 5
done
if [ "${result}" != "end-testworkflow-success" ]; then
    echo "ERROR: the execution did not pass within ${EXEC_TIMEOUT_S}s (last result event: ${result:-none})" >&2
    kubectl -n "${NS}" get events --sort-by=.lastTimestamp >&2 || true
    kubectl -n "${NS}" get pods -o wide >&2 || true
    exit 1
fi

echo "PASS: Testkube ${TESTKUBE_VERSION} installed and ran a TestWorkflow to completion on kubernetes-rs."
