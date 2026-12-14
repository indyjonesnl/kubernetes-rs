#!/usr/bin/env python3
"""Seeded corpus for the podphase oracle. Usage: gen_cases.py <out.json>

Every case is a pod (regular / init / restartable-init containers, pod and
container restart policies, restart rules, static-pod annotation), one status
per container chosen from absent / waiting / waiting-after-exit / running
(started nil/false/true) / terminated(exit code), plus podIsTerminal and
podHasInitialized. The whole product is enumerated for small pods; larger
pods are seeded random.
"""
import itertools, json, random, sys

rnd = random.Random(4793)
POLICIES = ["Always", "OnFailure", "Never", None]
CPOL = [None, "Always", "OnFailure", "Never"]
STATES = ["absent", "waiting", "waiting-exit0", "waiting-exit1", "running", "running-started",
          "running-notstarted", "term0", "term1", "term42", "unknown"]


def status(name, s):
    if s == "absent":
        return None
    st = dict(name=name, image="i", imageID="", ready=False, restartCount=0)
    if s == "waiting":
        st["state"] = {"waiting": {"reason": "ContainerCreating"}}
    elif s.startswith("waiting-exit"):
        st["state"] = {"waiting": {"reason": "CrashLoopBackOff"}}
        st["lastState"] = {"terminated": {"exitCode": int(s[len("waiting-exit"):])}}
    elif s == "running":
        st["state"] = {"running": {}}
    elif s == "running-started":
        st["state"] = {"running": {}}; st["started"] = True
    elif s == "running-notstarted":
        st["state"] = {"running": {}}; st["started"] = False
    elif s.startswith("term"):
        st["state"] = {"terminated": {"exitCode": int(s[4:])}}
    elif s == "unknown":
        st["state"] = {}
    return st


def mk(id, pol, regular, inits, sidecars, statuses, term, inited, static=False, rules=False):
    def c(n, cp):
        o = {"name": n, "image": "i"}
        if cp:
            o["restartPolicy"] = cp
        if rules and cp:
            o["restartPolicyRules"] = [{"action": "Restart", "exitCodes": {"operator": "In", "values": [42]}}]
        return o
    spec = {"containers": [c(f"c{i}", cp) for i, cp in enumerate(regular)]}
    ic = [c(f"i{i}", cp) for i, cp in enumerate(inits)]
    ic += [dict(c(f"s{i}", None), restartPolicy="Always") for i in range(len(sidecars))]
    if ic:
        spec["initContainers"] = ic
    if pol:
        spec["restartPolicy"] = pol
    meta = {"name": "p", "namespace": "d"}
    if static:
        meta["annotations"] = {"kubernetes.io/config.source": "file"}
    names = [f"c{i}" for i in range(len(regular))] + [f"i{i}" for i in range(len(inits))] + \
            [f"s{i}" for i in range(len(sidecars))]
    sts = [x for x in (status(n, s) for n, s in zip(names, statuses)) if x]
    return {"id": id, "pod": {"metadata": meta, "spec": spec}, "statuses": sts,
            "pod_is_terminal": term, "pod_has_initialized": inited}


cases = []
# exhaustive: 1 regular container, every state x policy x flags
for pol, s, term, inited, static in itertools.product(POLICIES, STATES, [False, True], [False, True], [False, True]):
    cases.append(mk(f"one-{pol}-{s}-t{int(term)}-i{int(inited)}-s{int(static)}", pol, [None], [], [], [s], term, inited, static))
# container-level policy and rules
for pol, cp, s in itertools.product(POLICIES, CPOL, ["term0", "term1", "term42", "waiting-exit1", "waiting-exit42"]):
    cases.append(mk(f"cpol-{pol}-{cp}-{s}", pol, [cp], [], [], [s], False, True, rules=True))
# one init container + one regular
for pol, i_s, c_s, inited in itertools.product(POLICIES, STATES, ["absent", "waiting", "running", "term0"], [False, True]):
    cases.append(mk(f"init-{pol}-{i_s}-{c_s}-i{int(inited)}", pol, [None], [None], [], [i_s, c_s], False, inited))
# sidecar + regular
for pol, sc_s, c_s, inited, term in itertools.product(POLICIES, STATES, ["absent", "waiting", "running", "term0", "term1"], [False, True], [False, True]):
    cases.append(mk(f"side-{pol}-{sc_s}-{c_s}-i{int(inited)}-t{int(term)}", pol, [None], [], [None], [c_s, sc_s], term, inited))
# seeded random larger pods
for n in range(400):
    nr, ni, ns = rnd.randint(0, 3), rnd.randint(0, 2), rnd.randint(0, 2)
    reg = [rnd.choice(CPOL) for _ in range(nr)]
    ini = [rnd.choice(CPOL) for _ in range(ni)]
    cases.append(mk(f"rand-{n}", rnd.choice(POLICIES), reg, ini, [None] * ns,
                    [rnd.choice(STATES) for _ in range(nr + ni + ns)],
                    rnd.random() < .3, rnd.random() < .5, rnd.random() < .1, rules=rnd.random() < .5))
json.dump(cases, open(sys.argv[1], "w"), indent=1)
print(len(cases), "cases", file=sys.stderr)
