#!/usr/bin/env python3
"""Deterministic input corpus for the selectors oracle (seeded)."""
import json, random, sys

LABEL_SETS = [
    {},
    {"x": "y"},
    {"env": "prod", "tier": "frontend"},
    {"env": "qa", "tier": "backend", "count": "5"},
    {"a": "1", "b": "2", "c": "3"},
    {"count": "abc", "example.com/role": "web"},
]
FIELD_SETS = [
    {},
    {"metadata.name": "foo"},
    {"metadata.name": "foo", "metadata.namespace": "default", "status.phase": "Running"},
    {"spec.nodeName": "node-1", "status.phase": "Failed"},
    {"status.phase": "false"},
]

LABEL = [
    "", "x=y", "x==y", "x!=y", "x", "!x", "x in (a,b)", "x notin (a,b)", "x in ()",
    "x in (a)", "x in (a,)", "x in (,a)", "x in (a,a)", "x>5", "x<5", "x>-1", "x>a",
    "x>5,y<9", "x=y,z!=w", "z=1,a=2", "a=1,a=2", "env in (prod,qa),tier=frontend",
    "env  in  ( prod , qa )", "env in(prod)", "!env,tier", "env,!tier",
    "example.com/role=web", "a/b/c=d", "/x=y", "x/=y", "x=", "=y", "x=y,", ",x=y", "x=y,,z=w",
    " x = y ", "x = y , z = w", "x=y z", "x in (a b)", "x=a-b_c.d", "x=-a", "x=a-",
    "x=" + "a" * 63, "x=" + "a" * 64, "a" * 63 + "=y", "a" * 64 + "=y",
    "p" * 253 + "/x=y", "p" * 254 + "/x=y", "UPPER=Case", "x=é", "x in (é)",
    "x=y\n", "x!y", "x!=!y", "!!x", "x in", "x in (", "x in (a", "notin", "in", "x notin",
    "x=in", "in=x", "in in (in)", "x==", "x===y", "x=>y", "x=<y", "x>5>6", "x>99999999999999999999",
    "x>+5", "x>05", "(x)", "x in (a,b),y notin (c)", "x,y,z", "!x,!y", "x in (a,b,c,d,e,f,g)",
    "k8s.io/a=b", "kubernetes.io/metadata.name=default", "a.b.c/d=e", "x=y;z=w", "x=y&z=w",
]
FIELD = [
    "", "metadata.name=foo", "metadata.name==foo", "metadata.name!=foo", "status.phase=Running",
    "status.phase!=Running,spec.nodeName=node-1", "spec.nodeName=node-1,status.phase!=Failed",
    "a=b,", ",a=b", "a=b,,c=d", "a=", "=b", "a", "a!", "a!b", "a==", "a===b", "a=b=c",
    "a=b\\,c", "a=b\\=c", "a=b\\\\c", "a=b\\", "a=b\\x", "a\\=b=c", "a\\,b=c", "a=b,c",
    "metadata.namespace=default,metadata.name=foo", "z=1,a=2", "a=1,a=2", " a=b", "a =b", "a= b",
    "status.phase=false", "status.phase!=false", "metadata.name=", "metadata.name!=",
    "a=é", "a=b\tc", "a.b.c=d", "a=b,c!=d,e==f", "a!=b!=c", "a=b\\\\,c=d",
]

def main(out):
    rng = random.Random(1135)
    la = "xyzab01-_./=!<>(), inotn"
    fa = "ab.=!,\\ c1"
    cases = [{"kind": "label", "selector": s} for s in LABEL]
    cases += [{"kind": "field", "selector": s} for s in FIELD]
    for _ in range(300):
        cases.append({"kind": "label", "selector": "".join(rng.choice(la) for _ in range(rng.randint(1, 14)))})
    for _ in range(300):
        parts = []
        for _ in range(rng.randint(1, 4)):
            k = rng.choice(["env", "tier", "x", "count", "a/b", "e.com/k"])
            op = rng.choice(["=", "==", "!=", " in ", " notin ", ">", "<", ""])
            v = rng.choice(["prod", "qa", "5", "a,b", "web", "", "0"])
            if op in (" in ", " notin "):
                parts.append(f"{k}{op}({v})")
            elif op == "":
                parts.append(rng.choice(["", "!"]) + k)
            else:
                parts.append(f"{k}{op}{v}")
        cases.append({"kind": "label", "selector": ",".join(parts)})
    for _ in range(300):
        cases.append({"kind": "field", "selector": "".join(rng.choice(fa) for _ in range(rng.randint(1, 12)))})
    for _ in range(200):
        parts = []
        for _ in range(rng.randint(1, 3)):
            k = rng.choice(["metadata.name", "metadata.namespace", "status.phase", "spec.nodeName"])
            op = rng.choice(["=", "==", "!="])
            v = rng.choice(["foo", "default", "Running", "Failed", "node-1", "false", "", "a\\,b"])
            parts.append(f"{k}{op}{v}")
        cases.append({"kind": "field", "selector": ",".join(parts)})
    seen, uniq = set(), []
    for c in cases:
        key = (c["kind"], c["selector"])
        if key not in seen:
            seen.add(key); uniq.append(c)
    json.dump({"labelSets": LABEL_SETS, "fieldSets": FIELD_SETS, "cases": uniq}, open(out, "w"), indent=1)

main(sys.argv[1])
