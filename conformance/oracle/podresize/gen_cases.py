#!/usr/bin/env python3
"""Seeded corpus for the podresize oracle. Usage: gen_cases.py <out.json>

One pod with a regular container (and optionally a restartable init container)
under test. Desired cpu/memory requests+limits, actuated resources (found /
missing / equal / different), resize policies, container running or not,
static-pod annotation. Full product on a small grid, then seeded random.
"""
import itertools, json, random, sys

rnd = random.Random(4793)
CPU = [None, "0", "100m", "200m", "1", "1500m"]
MEM = [None, "0", "64Mi", "128Mi", "1Gi", "1500M"]
POLS = [None, [("cpu", "RestartContainer")], [("memory", "RestartContainer")],
        [("cpu", "RestartContainer"), ("memory", "RestartContainer")],
        [("cpu", "NotRequired"), ("memory", "NotRequired")], [("memory", "NotRequired")]]


def res(cr, cl, mr, ml):
    req, lim = {}, {}
    if cr is not None: req["cpu"] = cr
    if cl is not None: lim["cpu"] = cl
    if mr is not None: req["memory"] = mr
    if ml is not None: lim["memory"] = ml
    out = {}
    if req: out["requests"] = req
    if lim: out["limits"] = lim
    return out


def mk(i, desired, actuated, found, pol, running, restartable, static, idx_pad):
    c = {"name": "c", "image": "i", "resources": desired}
    if pol:
        c["resizePolicy"] = [{"resourceName": n, "restartPolicy": p} for n, p in pol]
    pad = [{"name": "pad%d" % k, "image": "i", "resources": desired} for k in range(idx_pad)]
    spec = {}
    if restartable:
        c["restartPolicy"] = "Always"
        spec["initContainers"] = pad + [c]
        spec["containers"] = [{"name": "main", "image": "i"}]
        idx = len(pad)
    else:
        spec["containers"] = pad + [c]
        idx = len(pad)
    meta = {"name": "p", "namespace": "d", "uid": "u"}
    if static:
        meta["annotations"] = {"kubernetes.io/config.source": "file"}
    prior = [{"container_idx": k, "restartable_init": restartable, "running": True,
              "container_id": "containerd://pad%d-%d" % (i, k), "actuated_found": True,
              "actuated": res(*(rnd.choice(CPU), rnd.choice(CPU), rnd.choice(MEM), rnd.choice(MEM)))}
             for k in range(idx_pad)]
    return {"id": "resize-%d" % i, "prior": prior,
            "pod": {"metadata": meta, "spec": spec},
            "container_idx": idx, "restartable_init": restartable, "running": running,
            "container_id": "containerd://abc%d" % i,
            "actuated_found": found, "actuated": actuated}


cases = []
i = 0
# targeted grid: every single-field change vs a baseline
base = ("100m", "200m", "64Mi", "128Mi")
for pol in POLS:
    for f in range(4):
        for dv in (CPU if f < 2 else MEM):
            d = list(base); d[f] = dv
            cases.append(mk(i, res(*d), res(*base), True, pol, True, False, False, 0)); i += 1
            cases.append(mk(i, res(*base), res(*d), True, pol, True, True, False, 1)); i += 1
for pol in POLS:
    for running in (True, False):
        for found in (True, False):
            for static in (False, True):
                for restartable in (False, True):
                    cases.append(mk(i, res(*base), res("200m", "200m", "64Mi", "256Mi"), found, pol,
                                    running, restartable, static, 0)); i += 1
for _ in range(900):
    d = res(rnd.choice(CPU), rnd.choice(CPU), rnd.choice(MEM), rnd.choice(MEM))
    a = res(rnd.choice(CPU), rnd.choice(CPU), rnd.choice(MEM), rnd.choice(MEM))
    cases.append(mk(i, d, a, rnd.random() < .85, rnd.choice(POLS), rnd.random() < .9,
                    rnd.random() < .3, rnd.random() < .1, rnd.randrange(3))); i += 1
json.dump(cases, open(sys.argv[1], "w"), indent=1)
