#!/usr/bin/env python3
"""Cases for the scheduling-queue oracle (deterministic)."""
import itertools, json, sys

def pod(name, prio=None, ns="default", labels=None):
    p = {"metadata": {"name": name, "namespace": ns, "uid": f"{ns}-{name}"}, "spec": {"containers": [{"name": "c", "image": "x"}]}}
    if prio is not None: p["spec"]["priority"] = prio
    if labels: p["metadata"]["labels"] = labels
    return p

cases = []
PRIOS = [None, -2147483648, -1, 0, 1, 100, 2147483647]
TIMES = [0, 5, 10]
# Pairwise PrioritySort.Less over (priority, timestamp).
less_ops = []
for (p1, t1), (p2, t2) in itertools.product(itertools.product(PRIOS, TIMES), repeat=2):
    less_ops.append({"op": "less", "a": {"pod": pod("a", p1), "ms": t1}, "b": {"pod": pod("b", p2), "ms": t2}})
for i in range(0, len(less_ops), 49):
    cases.append({"id": f"less/{i // 49}", "ops": less_ops[i:i + 49]})

def script(id, ops):
    cases.append({"id": id, "ops": ops})
A = lambda p: {"op": "add", "pod": p}
S = lambda ms: {"op": "step", "ms": ms}
POP = {"op": "pop"}
script("fifo-equal-priority", [A(pod("a", 0)), S(1), A(pod("b", 0)), S(1), A(pod("c", 0)), POP, POP, POP])
script("priority-order", [A(pod("a", 1)), S(1), A(pod("b", 10)), S(1), A(pod("c", 5)), POP, POP, POP])
script("priority-then-fifo", [A(pod("a", 5)), S(1), A(pod("b", 5)), S(1), A(pod("c", 9)), S(1), A(pod("d", 5)), POP, POP, POP, POP])
script("nil-priority-is-zero", [A(pod("a", None)), S(1), A(pod("b", 0)), S(1), A(pod("c", -1)), POP, POP, POP])
script("same-timestamp-tie", [A(pod("a", 3)), A(pod("b", 3)), POP, POP])
script("negative-priorities", [A(pod("a", -5)), S(1), A(pod("b", -10)), S(1), A(pod("c", -1)), POP, POP, POP])
script("extreme-priorities", [A(pod("a", 2147483647)), S(1), A(pod("b", -2147483648)), S(1), A(pod("c", 0)), POP, POP, POP])
script("interleaved-pops", [A(pod("a", 1)), A(pod("b", 2)), POP, A(pod("c", 3)), POP, POP])
script("update-priority-reorders", [A(pod("a", 1)), S(1), A(pod("b", 2)),
    {"op": "update", "old": pod("a", 1), "pod": pod("a", 9)}, POP, POP])
script("update-lowers-priority", [A(pod("a", 9)), S(1), A(pod("b", 2)),
    {"op": "update", "old": pod("a", 9), "pod": pod("a", 1)}, POP, POP])
script("update-keeps-timestamp", [A(pod("a", 1)), S(5), A(pod("b", 1)), S(5),
    {"op": "update", "old": pod("a", 1), "pod": pod("a", 1, labels={"x": "y"})}, POP, POP])
script("update-unknown-adds", [A(pod("a", 1)), S(1), {"op": "update", "old": pod("z", 5), "pod": pod("z", 5)}, POP, POP])
script("delete-active", [A(pod("a", 1)), S(1), A(pod("b", 2)), {"op": "delete", "pod": pod("b", 2)}, POP])
script("delete-unknown", [A(pod("a", 1)), {"op": "delete", "pod": pod("zzz", 1)}, POP])
script("delete-then-readd", [A(pod("a", 1)), {"op": "delete", "pod": pod("a", 1)}, S(1), A(pod("a", 1)), POP])
script("pending-remaining", [A(pod("a", 1)), A(pod("b", 2)), A(pod("c", 3)), POP])
script("same-name-two-namespaces", [A(pod("w", 1, ns="n1")), S(1), A(pod("w", 2, ns="n2")), POP, POP])
script("many-pods", [x for i in range(30) for x in (A(pod(f"p{i:02d}", (i * 7) % 5)), S(1))] + [POP] * 30)
script("many-pods-partial-pop", [x for i in range(20) for x in (A(pod(f"p{i:02d}", (i * 3) % 4)), S(1))] + [POP] * 11)

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")
