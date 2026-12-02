#!/usr/bin/env python3
"""Corpus for the podips oracle. Usage: gen_cases.py <out.json>

sort: node IP family (none / v4 / v6) x pod IP lists (orders, irregular
formats, invalid, duplicates, empty). host: node address sets (internal /
external / hostname / v4 / v6 / dual / none / invalid) x hostNetwork x prior
status (hostIP, podIP, podIPs).
"""
import itertools, json, random, sys

rnd = random.Random(4793)
V4 = ["10.0.0.1", "192.168.1.5", "010.0.0.2", "1.2.3.4"]
V6 = ["fd00::1", "2001:db8::2", "FD00::0:3", "::ffff:1.2.3.4"]
BAD = ["", "garbage", "1.2.3", "1.2.3.4.5", "fe80::1%eth0", " 1.2.3.4", "300.1.1.1"]
cases = []

nodes = [[], ["10.0.0.9"], ["fd00::9"], ["10.0.0.9", "fd00::9"], ["fd00::9", "10.0.0.9"], ["::ffff:1.1.1.1"]]
pool = V4 + V6 + BAD
lists = [[]] + [[x] for x in pool] + [[a, b] for a in pool for b in pool]
for _ in range(300):
    lists.append([rnd.choice(pool) for _ in range(rnd.randint(2, 5))])
n = 0
for ni, nodeips in enumerate(nodes):
    for li, l in enumerate(lists):
        cases.append(dict(id=f"sort-{ni}-{li}", kind="sort", node_ips=nodeips, pod_ips=l))

def addr(t, a):
    return {"type": t, "address": a}

addrsets = [[]]
addrsets += [[addr("InternalIP", x)] for x in ["10.0.0.1", "fd00::1", "bad", ""]]
addrsets += [[addr("ExternalIP", x)] for x in ["1.1.1.1", "2001:db8::1"]]
addrsets += [[addr("Hostname", "n1")], [addr("InternalIP", "10.0.0.1"), addr("InternalIP", "fd00::1")],
             [addr("InternalIP", "fd00::1"), addr("InternalIP", "10.0.0.1")],
             [addr("ExternalIP", "1.1.1.1"), addr("InternalIP", "10.0.0.1")],
             [addr("ExternalIP", "2001:db8::1"), addr("InternalIP", "10.0.0.1")],
             [addr("InternalIP", "10.0.0.1"), addr("InternalIP", "10.0.0.2")],
             [addr("InternalIP", "10.0.0.1"), addr("InternalIP", "fd00::1"), addr("InternalIP", "fd00::2")],
             [addr("ExternalIP", "1.1.1.1"), addr("ExternalIP", "2.2.2.2")],
             [addr("ExternalIP", "1.1.1.1"), addr("ExternalIP", "fd00::1")],
             [addr("InternalIP", "010.0.0.1")],
             [addr("InternalIP", "10.0.0.1"), addr("Hostname", "n1"), addr("InternalIP", "bad")]]
statuses = [{}, {"hostIP": "10.0.0.1"}, {"hostIP": "fd00::1"}, {"hostIP": "garbage"},
            {"podIP": "10.9.9.9", "podIPs": [{"ip": "10.9.9.9"}]},
            {"podIP": "fd00:9::9", "podIPs": [{"ip": "fd00:9::9"}]},
            {"podIP": "10.9.9.9", "podIPs": [{"ip": "10.9.9.9"}, {"ip": "fd00:9::9"}]},
            {"podIP": "10.9.9.9"}, {"podIPs": [{"ip": "10.9.9.9"}]},
            {"hostIP": "fd00::1", "podIP": "10.9.9.9", "podIPs": [{"ip": "10.9.9.9"}]}]
for ai, a in enumerate(addrsets):
    for si, s in enumerate(statuses):
        for hn in (False, True):
            cases.append(dict(id=f"host-{ai}-{si}-{int(hn)}", kind="host", host_network=hn, addresses=a, status=s))
json.dump(cases, open(sys.argv[1], "w"), indent=1)
