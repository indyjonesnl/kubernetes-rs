#!/usr/bin/env python3
"""Cases for the preemption oracle (deterministic)."""
import json, sys

def node(name, cpu="4", pods="110"):
    a = {"cpu": cpu, "memory": "8Gi", "pods": pods, "ephemeral-storage": "100Gi"}
    return {"metadata": {"name": name, "labels": {"kubernetes.io/hostname": name}},
            "spec": {}, "status": {"allocatable": dict(a), "capacity": dict(a)}}

def pod(name, cpu="1", prio=None, node_name=None, labels=None, ns="default", start=None,
        ports=None, extra_status=None, deletion=False, policy=None, nominated=None, uid=None):
    c = {"name": "c", "image": "busybox", "resources": {"requests": {"cpu": cpu}}}
    if ports: c["ports"] = ports
    p = {"metadata": {"name": name, "namespace": ns, "uid": uid or f"{ns}-{name}"},
         "spec": {"containers": [c]}, "status": {}}
    if prio is not None: p["spec"]["priority"] = prio
    if node_name: p["spec"]["nodeName"] = node_name
    if labels: p["metadata"]["labels"] = labels
    # A pod without startTime counts as started "now" upstream, which is
    # time-dependent; every case pod gets a fixed one.
    p["status"]["startTime"] = start or "2026-01-01T00:00:00Z"
    if policy: p["spec"]["preemptionPolicy"] = policy
    if nominated: p["status"]["nominatedNodeName"] = nominated
    if deletion: p["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
    if extra_status: p["status"].update(extra_status)
    return p

def pdb(name, sel, allowed, ns="default", disrupted=None):
    o = {"metadata": {"name": name, "namespace": ns}, "spec": {"selector": sel},
         "status": {"disruptionsAllowed": allowed}}
    if disrupted: o["status"]["disruptedPods"] = {k: "2026-01-01T00:00:00Z" for k in disrupted}
    return o

cases = []
def add(id, p, nodes, pods, pdbs=None, nominated=None):
    cases.append({"id": id, "pod": p, "nodes": nodes, "pods": pods, "pdbs": pdbs or [],
                  "nominatedCode": nominated or ""})

N2 = [node("n1"), node("n2")]
N3 = [node("n1"), node("n2"), node("n3")]
T = lambda i: f"2026-01-01T00:0{i}:00Z"

add("fits-no-victims-needed", pod("p", "1", 100), N2, [pod("a", "1", 10, "n1"), pod("b", "1", 10, "n2")])
add("single-victim", pod("p", "4", 100), N2, [pod("a", "4", 10, "n1"), pod("b", "4", 200, "n2")])
add("no-lower-priority", pod("p", "4", 10), N2, [pod("a", "4", 10, "n1"), pod("b", "4", 20, "n2")])
add("equal-priority-not-victim", pod("p", "4", 10), N2, [pod("a", "4", 10, "n1")])
add("nil-priority-pods", pod("p", "4", 5), N2, [pod("a", "4", None, "n1"), pod("b", "4", 10, "n2")])
add("preemptor-nil-priority", pod("p", "4", None), N2, [pod("a", "4", -5, "n1"), pod("b", "4", 3, "n2")])
add("reprieve-keeps-high", pod("p", "2", 100), [node("n1")], [pod("a", "2", 50, "n1"), pod("b", "2", 10, "n1")])
add("reprieve-order", pod("p", "3", 100), [node("n1")], [pod("a", "1", 10, "n1"), pod("b", "1", 20, "n1"), pod("c", "1", 30, "n1"), pod("d", "1", 40, "n1")])
add("all-needed", pod("p", "4", 100), [node("n1")], [pod("a", "1", 10, "n1"), pod("b", "1", 20, "n1"), pod("c", "2", 30, "n1")])
add("still-not-fit", pod("p", "8", 100), [node("n1")], [pod("a", "4", 10, "n1")])
add("pod-count-limit", pod("p", "1", 100), [node("n1", pods="2")], [pod("a", "1", 10, "n1"), pod("b", "1", 20, "n1")])
add("node-with-no-pods", pod("p", "4", 100), [node("n1"), node("n2")], [pod("a", "4", 10, "n2")])
# Terminal pods never reach the real scheduler cache (its pod informer filters
# status.phase Succeeded/Failed), so the snapshot-fed harness cannot cover them.
add("ports-conflict", pod("p", "1", 100, ports=[{"containerPort": 80, "hostPort": 80, "protocol": "TCP"}]), N2,
    [pod("a", "1", 10, "n1", ports=[{"containerPort": 80, "hostPort": 80, "protocol": "TCP"}]), pod("b", "1", 20, "n2", ports=[{"containerPort": 80, "hostPort": 81, "protocol": "TCP"}])])
add("ports-conflict-high-prio", pod("p", "1", 100, ports=[{"containerPort": 80, "hostPort": 80, "protocol": "TCP"}]), [node("n1")],
    [pod("a", "1", 100, "n1", ports=[{"containerPort": 80, "hostPort": 80, "protocol": "TCP"}])])

# pickOneNodeForPreemption: each criterion decides alone.
add("pick-fewest-pdb-violations", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 50, "n2")], [pdb("d", {"matchLabels": {"app": "x"}}, 0)])
add("pick-lowest-highest-priority", pod("p", "4", 100), N3,
    [pod("a", "4", 30, "n1"), pod("b", "4", 10, "n2"), pod("c", "4", 20, "n3")])
add("pick-lowest-highest-priority-two-victims", pod("p", "4", 100), N2,
    [pod("a1", "2", 10, "n1"), pod("a2", "2", 40, "n1"), pod("b1", "2", 30, "n2"), pod("b2", "2", 30, "n2")])
add("pick-smallest-sum", pod("p", "4", 100), N2,
    [pod("a1", "2", 20, "n1"), pod("a2", "2", 20, "n1"), pod("b1", "2", 20, "n2"), pod("b2", "2", 5, "n2")])
add("pick-sum-negative-priorities", pod("p", "4", 100), N2,
    [pod("a1", "2", -10, "n1"), pod("a2", "2", -10, "n1"), pod("b1", "4", -10, "n2")])
add("pick-fewest-victims", pod("p", "4", 100), N2,
    [pod("a1", "2", 20, "n1"), pod("a2", "2", 20, "n1"), pod("b1", "4", 20, "n2")])
add("pick-latest-start-time", pod("p", "4", 100), N2,
    [pod("a", "4", 20, "n1", start=T(1)), pod("b", "4", 20, "n2", start=T(5))])
add("pick-latest-start-two-victims", pod("p", "4", 100), N2,
    [pod("a1", "2", 20, "n1", start=T(1)), pod("a2", "2", 20, "n1", start=T(9)), pod("b1", "2", 20, "n2", start=T(4)), pod("b2", "2", 20, "n2", start=T(5))])
add("pick-start-time-only-highest-priority", pod("p", "4", 100), N2,
    [pod("a1", "2", 20, "n1", start=T(5)), pod("a2", "2", 10, "n1", start=T(1)), pod("b1", "2", 20, "n2", start=T(4)), pod("b2", "2", 10, "n2", start=T(9))])
add("pick-three-nodes-mixed", pod("p", "4", 100), N3,
    [pod("a", "4", 40, "n1"), pod("b1", "2", 10, "n2"), pod("b2", "2", 10, "n2"), pod("c", "4", 10, "n3")])
add("pick-pdb-beats-priority", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 90, "n2")], [pdb("d", {"matchLabels": {"app": "x"}}, 0)])
add("pick-one-candidate", pod("p", "4", 100), N2, [pod("a", "4", 10, "n1"), pod("b", "4", 200, "n2")])
add("pick-no-candidates", pod("p", "8", 100), N2, [pod("a", "4", 10, "n1")])

# PDB accounting.
SEL = {"matchLabels": {"app": "x"}}
add("pdb-allowed-1-two-matching", pod("p", "4", 100), [node("n1")],
    [pod("a", "2", 10, "n1", labels={"app": "x"}), pod("b", "2", 20, "n1", labels={"app": "x"})], [pdb("d", SEL, 1)])
add("pdb-allowed-0-reprieve-violating-first", pod("p", "2", 100), [node("n1")],
    [pod("a", "2", 10, "n1", labels={"app": "x"}), pod("b", "2", 5, "n1")], [pdb("d", SEL, 0)])
add("pdb-other-namespace", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 50, "n2")], [pdb("d", SEL, 0, ns="other")])
add("pdb-empty-selector", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 50, "n2")], [pdb("d", {}, 0)])
add("pdb-nil-selector", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 50, "n2")],
    [{"metadata": {"name": "d", "namespace": "default"}, "spec": {}, "status": {"disruptionsAllowed": 0}}])
add("pdb-disrupted-pod-not-violating", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 50, "n2")], [pdb("d", SEL, 0, disrupted=["a"])])
add("pdb-match-expressions", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 50, "n2")],
    [pdb("d", {"matchExpressions": [{"key": "app", "operator": "In", "values": ["x"]}]}, 0)])
add("pdb-invalid-selector", pod("p", "4", 100), N2,
    [pod("a", "4", 10, "n1", labels={"app": "x"}), pod("b", "4", 50, "n2")],
    [pdb("d", {"matchExpressions": [{"key": "app", "operator": "Bogus"}]}, 0)])
add("pdb-two-pdbs-one-pod", pod("p", "4", 100), [node("n1")],
    [pod("a", "2", 10, "n1", labels={"app": "x", "tier": "t"}), pod("b", "2", 20, "n1", labels={"tier": "t"})],
    [pdb("d1", SEL, 5), pdb("d2", {"matchLabels": {"tier": "t"}}, 1)])
add("pdb-both-violating-order", pod("p", "4", 100), [node("n1")],
    [pod("a", "2", 10, "n1", labels={"app": "x"}), pod("b", "2", 20, "n1", labels={"app": "x"})], [pdb("d", SEL, 0)])
add("pdb-mixed-sorted-after", pod("p", "6", 100), [node("n1")],
    [pod("a", "2", 10, "n1", labels={"app": "x"}), pod("b", "2", 30, "n1"), pod("c", "2", 20, "n1", labels={"app": "x"})], [pdb("d", SEL, 0)])
add("pdb-unlabelled-victims", pod("p", "4", 100), [node("n1")], [pod("a", "4", 10, "n1")], [pdb("d", SEL, 0)])

# MoreImportantPod tie-breaks (priority then start time).
add("importance-by-start-time", pod("p", "2", 100), [node("n1")],
    [pod("a", "2", 10, "n1", start=T(1)), pod("b", "2", 10, "n1", start=T(2))])
add("importance-same-time-keeps-input-order", pod("p", "2", 100), [node("n1")],
    [pod("a", "2", 10, "n1", start=T(1)), pod("b", "2", 10, "n1", start=T(1))])

# PodEligibleToPreemptOthers.
def term(name, node_name, prio, preempted=True):
    st = {"conditions": [{"type": "DisruptionTarget", "status": "True", "reason": "PreemptionByScheduler"}]} if preempted else {}
    return pod(name, "1", prio, node_name, deletion=True, extra_status=st)
add("elig-never-policy", pod("p", "4", 100, policy="Never"), N2, [pod("a", "4", 10, "n1")])
add("elig-lower-policy-preempt", pod("p", "4", 100, policy="PreemptLowerPriority"), N2, [pod("a", "4", 10, "n1"), pod("b", "4", 200, "n2")])
add("elig-nominated-no-terminating", pod("p", "4", 100, nominated="n1"), N2, [pod("a", "4", 10, "n1"), pod("b", "4", 200, "n2")], nominated="Unschedulable")
add("elig-nominated-terminating-preempted", pod("p", "4", 100, nominated="n1"), N2, [term("a", "n1", 10), pod("b", "4", 200, "n2")], nominated="Unschedulable")
add("elig-nominated-terminating-unresolvable", pod("p", "4", 100, nominated="n1"), N2, [term("a", "n1", 10), pod("b", "4", 200, "n2")], nominated="UnschedulableAndUnresolvable")
add("elig-nominated-terminating-not-preemption", pod("p", "4", 100, nominated="n1"), N2, [term("a", "n1", 10, preempted=False), pod("b", "4", 200, "n2")], nominated="Unschedulable")
add("elig-nominated-terminating-higher-priority", pod("p", "4", 100, nominated="n1"), N2, [term("a", "n1", 100), pod("b", "4", 200, "n2")], nominated="Unschedulable")
add("elig-nominated-terminating-other-node", pod("p", "4", 100, nominated="n1"), N2, [term("a", "n2", 10)], nominated="Unschedulable")
add("elig-nominated-wrong-reason", pod("p", "4", 100, nominated="n1"), N2,
    [pod("a", "1", 10, "n1", deletion=True, extra_status={"conditions": [{"type": "DisruptionTarget", "status": "True", "reason": "Other"}]})], nominated="Unschedulable")
add("elig-nominated-condition-false", pod("p", "4", 100, nominated="n1"), N2,
    [pod("a", "1", 10, "n1", deletion=True, extra_status={"conditions": [{"type": "DisruptionTarget", "status": "False", "reason": "PreemptionByScheduler"}]})], nominated="Unschedulable")
add("elig-nominated-first-disruption-condition-only", pod("p", "4", 100, nominated="n1"), N2,
    [pod("a", "1", 10, "n1", deletion=True, extra_status={"conditions": [{"type": "DisruptionTarget", "status": "False", "reason": "X"}, {"type": "DisruptionTarget", "status": "True", "reason": "PreemptionByScheduler"}]})], nominated="Unschedulable")
add("elig-nominated-missing-node", pod("p", "4", 100, nominated="zzz"), N2, [term("a", "n1", 10)], nominated="Unschedulable")
add("elig-never-and-nominated", pod("p", "4", 100, policy="Never", nominated="n1"), N2, [term("a", "n1", 10)], nominated="UnschedulableAndUnresolvable")

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")
