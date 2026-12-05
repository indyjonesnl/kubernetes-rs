#!/usr/bin/env python3
"""Seeded corpus for the containerstatus oracle. Usage: gen_cases.py <out.json>

Each case is a pod (regular / init / sidecar-init / ephemeral containers, pod
and container restart policies, deletionTimestamp, volume mounts with
readOnly / recursiveReadOnly modes, resources), the runtime's per-container
status history (0..3 entries per container, any state, distinct creation
times, resources, user), the previously reported API statuses (waiting /
running / terminated, restart counts, started, resources, volume mounts) and
the kubelet's start-failure reason cache. Fully random but seeded; at most 12
runtime statuses per case so upstream's unstable sort.Sort (insertion sort
for n <= 12) is deterministic.
"""
import json, random, sys

rnd = random.Random(4793)
T0 = 1700000000


def ts(n):
    import datetime
    return datetime.datetime.fromtimestamp(T0 + n, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def q(cpu=None, mem=None):
    d = {}
    if cpu is not None:
        d["cpu"] = cpu
    if mem is not None:
        d["memory"] = mem
    return d or None


CPUS = ["1m", "2m", "9m", "10m", "11m", "100m", "500m", "1", "2"]
MEMS = ["64Mi", "128Mi", "1Gi", "100M"]


def rres():
    if rnd.random() < 0.4:
        return None
    r = {}
    if rnd.random() < 0.5:
        r["limits"] = q(rnd.choice(CPUS) if rnd.random() < .8 else None, rnd.choice(MEMS) if rnd.random() < .8 else None)
    if rnd.random() < 0.5:
        r["requests"] = q(rnd.choice(CPUS) if rnd.random() < .8 else None, rnd.choice(MEMS) if rnd.random() < .8 else None)
    return {k: v for k, v in r.items() if v} or None


def container(name, kind):
    c = {"name": name, "image": f"img-{name}"}
    res = rres()
    if res:
        c["resources"] = res
    if rnd.random() < 0.4:
        vms = []
        for i in range(rnd.randint(1, 3)):
            vm = {"name": f"v{i}", "mountPath": f"/m{i}"}
            if rnd.random() < 0.6:
                vm["readOnly"] = rnd.random() < 0.8
            if rnd.random() < 0.6:
                vm["recursiveReadOnly"] = rnd.choice(["Disabled", "IfPossible", "Enabled", "Bogus"])
            if rnd.random() < 0.2:
                vm["mountPropagation"] = rnd.choice(["None", "HostToContainer", "Bidirectional"])
            vms.append(vm)
        c["volumeMounts"] = vms
    if kind == "init" and rnd.random() < 0.3:
        c["restartPolicy"] = "Always"
    elif kind != "ephemeral" and rnd.random() < 0.3:
        c["restartPolicy"] = rnd.choice(["Always", "OnFailure", "Never"])
    return c


def rstatus(name, n, created, state=None):
    st = state or rnd.choice(["running", "running", "created", "exited", "exited", "unknown"])
    s = {"id_type": "containerd", "id": f"{name}-{n}", "name": name, "state": st,
         "created_at": ts(created), "started_at": ts(created + 1), "finished_at": ts(created + 2),
         "exit_code": rnd.choice([0, 0, 1, 2, 42, 137]), "image": f"img-{name}", "image_ref": f"sha256:{name}{n}",
         "restart_count": rnd.randint(0, 5), "reason": rnd.choice(["", "Error", "Completed", "OOMKilled"]),
         "message": rnd.choice(["", "msg"])}
    if rnd.random() < 0.6:
        r = {}
        for k, vs in (("cpu_request", CPUS), ("cpu_limit", CPUS), ("memory_request", MEMS), ("memory_limit", MEMS)):
            if rnd.random() < 0.5:
                r[k] = rnd.choice(vs)
        s["resources"] = {"CPURequest": r.get("cpu_request"), "CPULimit": r.get("cpu_limit"),
                          "MemoryRequest": r.get("memory_request"), "MemoryLimit": r.get("memory_limit")}
    if rnd.random() < 0.3:
        s["user"] = {"Linux": {"UID": rnd.randint(0, 2000), "GID": rnd.randint(0, 2000), "SupplementalGroups": [rnd.randint(1, 9)]}} if rnd.random() < 0.8 else {"Linux": None}
    return s


def prev(name, spec):
    k = rnd.choice(["running", "waiting", "terminated", "terminated-reason", "lastterm", "running-lastterm"])
    s = {"name": name, "image": f"img-{name}", "imageID": "", "ready": rnd.random() < 0.5,
         "restartCount": rnd.randint(0, 4), "containerID": f"containerd://{name}-p"}
    if rnd.random() < 0.5:
        s["started"] = rnd.random() < 0.5
    if k.startswith("running"):
        s["state"] = {"running": {"startedAt": ts(5)}}
    elif k == "waiting":
        s["state"] = {"waiting": {"reason": rnd.choice(["ContainerCreating", "PodInitializing", "CrashLoopBackOff", ""])}}
    elif k.startswith("terminated"):
        s["state"] = {"terminated": {"exitCode": rnd.choice([0, 1, 137]), "reason": "Error", "startedAt": ts(3), "finishedAt": ts(4)}}
    else:
        s["state"] = {"waiting": {"reason": rnd.choice(["ContainerCreating", "PodInitializing"])}}
    if k in ("lastterm", "running-lastterm"):
        s["lastState"] = {"terminated": {"exitCode": 1, "reason": "Error", "startedAt": ts(1), "finishedAt": ts(2)}}
    if rnd.random() < 0.4:
        s["volumeMounts"] = [{"name": "v0", "mountPath": "/m0"}]
    if rnd.random() < 0.5:
        r = rres()
        if r:
            s["resources"] = r
    return s


cases = []
for i in range(3000):
    nm = rnd.randint(0, 3)
    ni = rnd.randint(0, 2)
    ne = rnd.randint(0, 2)
    cs = [container(f"c{j}", "main") for j in range(nm)]
    ics = [container(f"i{j}", "init") for j in range(ni)]
    ecs = [container(f"e{j}", "ephemeral") for j in range(ne)]
    spec = {"containers": cs}
    if ics:
        spec["initContainers"] = ics
    if ecs:
        spec["ephemeralContainers"] = [{k: v for k, v in e.items() if k != "restartPolicy"} for e in ecs]
    if rnd.random() < 0.7:
        spec["restartPolicy"] = rnd.choice(["Always", "OnFailure", "Never"])
    meta = {"name": "p", "namespace": "ns", "uid": "uid1"}
    if rnd.random() < 0.15:
        meta["deletionTimestamp"] = ts(100)
    allc = [c["name"] for c in cs + ics + ecs]
    statuses = []
    created = 10
    budget = 12
    for name in allc:
        if rnd.random() < 0.25:
            continue
        for n in range(rnd.randint(1, 3)):
            if budget == 0:
                break
            budget -= 1
            created += rnd.randint(1, 5)
            statuses.append(rstatus(name, n, created))
    if rnd.random() < 0.1 and budget:  # the sandbox / a container not in the spec is ignored
        statuses.append(rstatus("pause", 0, created + 1))
    rnd.shuffle(statuses)
    previous = {}
    for key, lst in (("containerStatuses", cs), ("initContainerStatuses", ics), ("ephemeralContainerStatuses", ecs)):
        ps = [prev(c["name"], c) for c in lst if rnd.random() < 0.6]
        if ps:
            previous[key] = ps
    reasons = {name: {"err": rnd.choice(["ErrImagePull", "CreateContainerError", "RunContainerError"]), "msg": "boom"}
               for name in allc if rnd.random() < 0.2}
    cases.append({"id": f"r{i}", "pod": {"metadata": meta, "spec": spec}, "statuses": statuses,
                  "previous": previous, "reasons": reasons, "supports_rro": rnd.random() < 0.5})
json.dump(cases, open(sys.argv[1], "w"), indent=1)
