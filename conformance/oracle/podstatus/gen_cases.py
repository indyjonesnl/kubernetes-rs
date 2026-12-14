#!/usr/bin/env python3
"""Seeded cases for the podstatus oracle (generateAPIPodStatus merge)."""
import json, random, itertools
random.seed(4793)
PH = ["", "Pending", "Running", "Succeeded", "Failed"]
cases = []
def cond(t, st="True", gen=0, reason=""):
    c = {"type": t, "status": st}
    if gen: c["observedGeneration"] = gen
    if reason: c["reason"] = reason
    return c
def pod(phase, reason="", message="", conds=None, generation=0):
    st = {}
    if phase: st["phase"] = phase
    if reason: st["reason"] = reason
    if message: st["message"] = message
    if conds: st["conditions"] = conds
    meta = {"name": "p", "namespace": "d", "uid": "u1"}
    if generation: meta["generation"] = generation
    return {"metadata": meta, "spec": {"containers": [{"name": "c", "image": "i"}]}, "status": st}
n = 0
def add(cid, p, **kw):
    global n
    d = {"id": cid, "pod": p, "pod_is_terminal": False, "generated_phase": "Running",
         "evict": None, "resize_conditions": [], "generated_conditions": []}
    d.update(kw); cases.append(d)
for old, gen_ph, ev in itertools.product(PH, PH[1:], [None, {"evict": True, "reason": "Evicted", "message": "m"}, {"evict": False, "reason": "x", "message": "y"}]):
    for rm in [("", ""), ("OldReason", "old message")]:
        add(f"merge-{old or 'none'}-{gen_ph}-{'ev' if ev and ev['evict'] else 'noev' if ev else 'n'}-{rm[0] or 'norm'}",
            pod(old, *rm), generated_phase=gen_ph, evict=ev)
# non-kubelet / kubelet-owned conditions on the pod
extra = [cond("PodScheduled"), cond("Ready", "False"), cond("Initialized"), cond("ContainersReady"),
         cond("PodResizeInProgress"), cond("PodResizePending", "True", 2, "Deferred"),
         cond("DisruptionTarget", "True", 0, "EvictionByEvictionAPI"), cond("example.com/gate"),
         cond("PodReadyToStartContainers"), cond("AllContainersRestarting")]
for k in range(1, len(extra) + 1):
    add(f"conds-first{k}", pod("Running", conds=extra[:k]))
for e in extra:
    add(f"conds-only-{e['type']}", pod("Running", conds=[e], generation=3))
# resize conditions and observed generation rules
for terminal in (False, True):
    for g in (0, 1, 5):
        for prior_gen in (0, 5):
            old = [cond("PodScheduled", gen=prior_gen), cond("PodResizeInProgress", gen=prior_gen)]
            add(f"resize-t{int(terminal)}-g{g}-pg{prior_gen}", pod("Running", conds=old, generation=g),
                pod_is_terminal=terminal,
                resize_conditions=[cond("PodResizePending", "True", 4, "Infeasible"), cond("PodResizeInProgress", "True", 0)])
# generated kubelet conditions pass through
for g in (0, 4):
    add(f"generated-ready-g{g}", pod("Running", generation=g), generated_conditions=[cond("Initialized"), cond("Ready"), cond("ContainersReady")])
# random
for i in range(150):
    conds = random.sample(extra, random.randint(0, len(extra)))
    p = pod(random.choice(PH), random.choice(["", "R"]), random.choice(["", "M"]), conds or None, random.choice([0, 1, 7]))
    add(f"rand-{i}", p, pod_is_terminal=random.random() < .3, generated_phase=random.choice(PH[1:]),
        evict=random.choice([None, {"evict": True, "reason": "E", "message": "em"}]),
        resize_conditions=random.sample([cond("PodResizePending", "True", 3), cond("PodResizeInProgress", "True", 0)], random.randint(0, 2)),
        generated_conditions=[cond("Ready", random.choice(["True", "False"]))])
json.dump(cases, open("cases.json", "w"), indent=1)
print(len(cases))
