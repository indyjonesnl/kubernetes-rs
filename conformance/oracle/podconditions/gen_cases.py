#!/usr/bin/env python3
"""Seeded corpus for the podconditions oracle. Usage: gen_cases.py <out.json>

Pods with regular, init and restartable-init containers, readiness gates, a
generation (0 or 3), container statuses absent/empty/partial/full over ready /
started / running / terminated, every pod phase, and a conditions list that
satisfies or breaks each readiness gate. Small pods are enumerated, larger ones
seeded random.
"""
import itertools, json, random, sys

rnd = random.Random(4823)
PHASES = ["Pending", "Running", "Succeeded", "Failed", "Unknown"]
STATES = ["absent", "ready", "unready", "running-started", "running-notstarted", "waiting", "term0", "term1"]


def status(name, s):
    if s == "absent":
        return None
    st = dict(name=name, image="i", imageID="", ready=False, restartCount=0)
    if s == "ready":
        st.update(ready=True, started=True, state={"running": {}})
    elif s == "unready":
        st.update(started=True, state={"running": {}})
    elif s == "running-started":
        st.update(started=True, state={"running": {}})
    elif s == "running-notstarted":
        st.update(started=False, state={"running": {}})
    elif s == "waiting":
        st["state"] = {"waiting": {"reason": "ContainerCreating"}}
    elif s.startswith("term"):
        st.update(ready=(s == "term0"), started=False, state={"terminated": {"exitCode": int(s[4:])}})
    return st


def cond(t, s):
    return {"type": t, "status": s}


def mk(id, nreg, ninit, nside, states, phase, gates, conds, gen, cs_mode, old_conds=None):
    spec = {"containers": [{"name": f"c{i}", "image": "i"} for i in range(nreg)]}
    ic = [{"name": f"i{i}", "image": "i"} for i in range(ninit)]
    ic += [{"name": f"s{i}", "image": "i", "restartPolicy": "Always"} for i in range(nside)]
    if ic:
        spec["initContainers"] = ic
    if gates:
        spec["readinessGates"] = [{"conditionType": g} for g in gates]
    names = [f"c{i}" for i in range(nreg)] + [f"i{i}" for i in range(ninit)] + [f"s{i}" for i in range(nside)]
    sts = [x for x in (status(n, s) for n, s in zip(names, states)) if x]
    case = {"id": id,
            "pod": {"metadata": {"name": "p", "namespace": "d", "generation": gen}, "spec": spec},
            "old_status": {"conditions": old_conds or []},
            "conditions": conds, "phase": phase}
    case["container_statuses"] = None if cs_mode == "nil" else sts
    return case


GATES = [[], ["g1"], ["g1", "g2"]]
CONDS = [[], [cond("g1", "True")], [cond("g1", "False")], [cond("g1", "True"), cond("g2", "True")],
         [cond("g1", "True"), cond("g2", "False")], [cond("g2", "True")]]
cases = []
for phase, s, gates, conds, gen, mode in itertools.product(
        PHASES, STATES, GATES, CONDS, [0, 3], ["nil", "list"]):
    cases.append(mk(f"one-{phase}-{s}-g{len(gates)}-c{CONDS.index(conds)}-gen{gen}-{mode}",
                    1, 0, 0, [s], phase, gates, conds, gen, mode))
for phase, i_s, c_s, mode in itertools.product(PHASES, STATES, STATES, ["nil", "list"]):
    cases.append(mk(f"init-{phase}-{i_s}-{c_s}-{mode}", 1, 1, 0, [c_s, i_s], phase, [], [], 3, mode))
for phase, sc_s, c_s, mode in itertools.product(PHASES, STATES, STATES, ["nil", "list"]):
    cases.append(mk(f"side-{phase}-{sc_s}-{c_s}-{mode}", 1, 0, 1, [c_s, sc_s], phase, [], [], 3, mode))
for n in range(400):
    nr, ni, ns = rnd.randint(0, 3), rnd.randint(0, 2), rnd.randint(0, 2)
    gates = rnd.choice(GATES)
    old = [cond("Initialized", "True"), dict(cond("Ready", "False"), observedGeneration=2)] if rnd.random() < .5 else []
    cases.append(mk(f"rand-{n}", nr, ni, ns, [rnd.choice(STATES) for _ in range(nr + ni + ns)],
                    rnd.choice(PHASES), gates, rnd.choice(CONDS), rnd.choice([0, 3]),
                    rnd.choice(["nil", "list", "list"]), old))
json.dump(cases, open(sys.argv[1], "w"), indent=1)
print(len(cases), "cases", file=sys.stderr)
