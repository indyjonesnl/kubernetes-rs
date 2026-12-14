#!/usr/bin/env python3
"""Seeded corpus for the nodealloc oracle. Usage: gen_cases.py <out.json>"""
import json, random, sys

GI = 1 << 30
rnd = random.Random(4793)
EXT = ["example.com/gpu", "vendor.io/fpga"]
SIGNALS = ["memory.available", "nodefs.available", "nodefs.inodesFree",
           "imagefs.available", "imagefs.inodesFree", "pid.available"]


def base(id, **kw):
    c = dict(id=id, machine_error=False, num_cores=4, memory=8 * GI, huge_pages=[],
             max_pods=110, pods_per_core=0, ephemeral="100Gi", old_capacity=None,
             old_allocatable=None, system_reserved=None, kube_reserved=None, thresholds=[])
    c.update(kw)
    return c


cases = [
    base("plain"),
    base("machine-error", machine_error=True),
    base("hard-memory-quantity", thresholds=[dict(signal="memory.available", quantity="100Mi")]),
    base("hard-memory-percent", thresholds=[dict(signal="memory.available", percent=10)]),
    base("hard-nodefs-percent", thresholds=[dict(signal="nodefs.available", percent=10)]),
    base("hard-both", thresholds=[dict(signal="memory.available", quantity="100Mi"),
                                  dict(signal="nodefs.available", percent=10)]),
    base("hard-ignored-signals", thresholds=[dict(signal=s, percent=15) for s in SIGNALS[2:]]),
    base("hard-repeat-signal-last-wins", thresholds=[
        dict(signal="memory.available", quantity="1Gi"), dict(signal="memory.available", quantity="100Mi")]),
    base("hard-zero-overrides", thresholds=[
        dict(signal="memory.available", quantity="1Gi"), dict(signal="memory.available", quantity="0")]),
    base("kube-reserved", kube_reserved={"cpu": "200m", "memory": "512Mi"}),
    base("system-reserved", system_reserved={"cpu": "100m", "memory": "256Mi", "ephemeral-storage": "1Gi"}),
    base("kube-system-eviction-sum", kube_reserved={"memory": "512Mi"}, system_reserved={"memory": "256Mi"},
         thresholds=[dict(signal="memory.available", quantity="100Mi")]),
    base("reserved-pods", kube_reserved={"pods": "10"}),
    base("reserved-unknown-resource", kube_reserved={"example.com/gpu": "1"}),
    base("reserved-exceeds-capacity", kube_reserved={"memory": "16Gi", "cpu": "8"}),
    base("hugepages", huge_pages=[dict(page_size=2048, num_pages=512), dict(page_size=1048576, num_pages=2)]),
    base("hugepages-exceed-memory", memory=GI, huge_pages=[dict(page_size=2048, num_pages=1024)]),
    base("hugepages-with-reservation", kube_reserved={"memory": "1Gi"},
         huge_pages=[dict(page_size=2048, num_pages=1024)]),
    base("pods-per-core", pods_per_core=10), base("pods-per-core-above-max", pods_per_core=100),
    base("no-ephemeral", ephemeral=""),
    base("stale-extended-dropped", old_capacity={}, old_allocatable={EXT[0]: "2", "cpu": "1"}),
    base("extended-kept", old_capacity={EXT[0]: "4"}, old_allocatable={EXT[0]: "2"}),
    base("extended-reserved", old_capacity={EXT[0]: "4"}, kube_reserved={EXT[0]: "1"}),
    base("hard-percent-0.05", thresholds=[dict(signal="memory.available", percent=0.05)]),
    base("hard-percent-33.3", thresholds=[dict(signal="memory.available", percent=33.3)]),
    base("hard-quantity-huge", thresholds=[dict(signal="memory.available", quantity="9223372036854775807")]),
    base("odd-memory", memory=7516192769, kube_reserved={"memory": "1500m"}),
]

for i in range(120):
    hp = []
    if rnd.random() < 0.3:
        hp.append(dict(page_size=2048, num_pages=rnd.choice([0, 128, 1024, 4096])))
    if rnd.random() < 0.15:
        hp.append(dict(page_size=1048576, num_pages=rnd.choice([1, 2, 8])))
    res = lambda: {k: v for k, v in [
        ("cpu", rnd.choice(["100m", "250m", "1", "2"])),
        ("memory", rnd.choice(["128Mi", "1Gi", "1500Mi", "3G", "64Mi"])),
        ("ephemeral-storage", rnd.choice(["1Gi", "10G", "500Mi"])),
        ("pods", rnd.choice(["5", "20"])),
        (EXT[rnd.randrange(2)], "1")] if rnd.random() < 0.4}
    th = []
    for _ in range(rnd.randrange(4)):
        s = rnd.choice(SIGNALS)
        if rnd.random() < 0.5:
            th.append(dict(signal=s, quantity=rnd.choice(["50Mi", "100Mi", "1Gi", "5G", "0", "10Gi"])))
        else:
            th.append(dict(signal=s, percent=rnd.choice([0, 1, 5, 10, 12.5, 33.3, 50, 100])))
    oc = {EXT[0]: "3"} if rnd.random() < 0.3 else None
    oa = {EXT[rnd.randrange(2)]: "1"} if rnd.random() < 0.3 else None
    cases.append(base(f"rand-{i}", num_cores=rnd.choice([1, 2, 4, 8, 64]),
                      memory=rnd.choice([GI // 2, GI, 4 * GI, 7516192769, 64 * GI]),
                      huge_pages=hp, max_pods=rnd.choice([30, 110, 250]),
                      pods_per_core=rnd.choice([0, 0, 5, 10, 100]),
                      ephemeral=rnd.choice(["", "50Gi", "100Gi", "476940Mi"]),
                      old_capacity=oc, old_allocatable=oa,
                      system_reserved=res() or None, kube_reserved=res() or None, thresholds=th))

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
open(sys.argv[1], "a").write("\n")
