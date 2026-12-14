#!/usr/bin/env python3
"""Seeded generator for cases.json (request authenticators). Usage: gen_cases.py <cases.json>"""
import json, random, sys

path = sys.argv[1]
rng = random.Random(4795)
cases = []


def rh(name=("X-Remote-User",), uid=("X-Remote-Uid",), group=("X-Remote-Group",), extra=("X-Remote-Extra-",)):
    return dict(type="requestheader", name=list(name), uid=list(uid), group=list(group), extra=list(extra))


def anon(*paths):
    return dict(type="anonymous", paths=list(paths))


def stub(result, user="stub-user", err="stub failed"):
    return dict(type="stub", result=result, user=user, err=err)


def add(cid, chain, headers=(), path="/api", fail=False, grp=False):
    cases.append(dict(id=cid, chain=chain, headers=[list(h) for h in headers], path=path,
                      failOnError=fail, addAuthenticatedGroup=grp))


STD = [("X-Remote-User", "alice"), ("X-Remote-Uid", "u1"), ("X-Remote-Group", "g1"),
       ("X-Remote-Group", "g2"), ("X-Remote-Extra-Scopes", "a"), ("X-Remote-Extra-Scopes", "b"),
       ("X-Other", "keep")]
add("rh-standard", [rh()], STD)
add("rh-no-user", [rh()], [("X-Remote-Group", "g")])
add("rh-empty-user", [rh()], [("X-Remote-User", "")])
add("rh-user-only", [rh()], [("X-Remote-User", "bob")])
add("rh-lowercase-names", [rh(name=("x-remote-user",), uid=("x-remote-uid",), group=("x-remote-group",), extra=("x-remote-extra-",))], STD)
add("rh-multiple-name-headers-first-empty", [rh(name=("X-A", "X-B"))], [("X-A", ""), ("X-B", "second")])
add("rh-multiple-name-headers-first-wins", [rh(name=("X-A", "X-B"))], [("X-A", "first"), ("X-B", "second")])
add("rh-name-header-multi-value", [rh()], [("X-Remote-User", "one"), ("X-Remote-User", "two")])
add("rh-group-empty-values-skipped", [rh()], [("X-Remote-User", "a"), ("X-Remote-Group", ""), ("X-Remote-Group", "g")])
add("rh-group-headers-order", [rh(group=("X-G2", "X-G1"))], [("X-Remote-User", "a"), ("X-G1", "1"), ("X-G2", "2"), ("X-G2", "3")])
add("rh-extra-escaped-key", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-Example.com%2Fscopes", "x")])
add("rh-extra-bad-escape", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-Bad%zz", "x")])
add("rh-extra-bad-escape-trailing", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-Bad%2", "x")])
add("rh-extra-utf8-escape", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-Caf%C3%A9", "x")])
add("rh-extra-invalid-utf8-escape", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-Bad%FF", "x")])
add("rh-extra-mixed-case-key", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-MiXeD", "x")])
add("rh-extra-empty-value", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-K", "")])
add("rh-extra-two-prefixes-order", [rh(extra=("X-P1-", "X-P2-"))],
    [("X-Remote-User", "a"), ("X-P2-K", "2"), ("X-P1-K", "1")])
add("rh-extra-prefix-overlap", [rh(extra=("X-P-", "X-P-Q-"))], [("X-Remote-User", "a"), ("X-P-Q-K", "v")])
add("rh-extra-empty-suffix", [rh()], [("X-Remote-User", "a"), ("X-Remote-Extra-", "v")])
add("rh-clears-only-configured", [rh()], STD + [("X-Remote-Extrax", "stay")])
add("rh-spoofed-lookalike", [rh()], [("X-Remote-User", "a"), ("X-Remote-Users", "stay")])
add("rh-trimmed-config", [rh(name=(" X-Remote-User ",), uid=("\tX-Remote-Uid",), group=("X-Remote-Group ",), extra=(" X-Remote-Extra- ",))], STD)
add("rh-empty-name-header-config", [rh(name=("",))], STD)
add("rh-blank-name-header-config", [rh(name=("  ",))], STD)
add("rh-empty-uid-header-config", [rh(uid=("",))], STD)
add("rh-empty-group-header-config", [rh(group=("X-G", " "))], STD)
add("rh-empty-extra-prefix-config", [rh(extra=("",))], STD)
add("rh-no-uid-config", [rh(uid=())], STD)
add("rh-no-group-config", [rh(group=())], STD)
add("rh-no-extra-config", [rh(extra=())], STD)
add("rh-no-name-config", [rh(name=())], STD)
add("rh-no-match-leaves-headers", [rh()], [("X-Other", "keep"), ("X-Remote-Extra-K", "v")])

add("anon-open", [anon()])
add("anon-path-allowed", [anon("/healthz", "/livez")], path="/livez")
add("anon-path-denied", [anon("/healthz")], path="/api")
add("anon-path-prefix-not-matched", [anon("/healthz")], path="/healthz/ping")
add("anon-path-case", [anon("/healthz")], path="/HEALTHZ")
add("anon-empty-path-condition", [anon("")], path="")
add("anon-with-group-adder", [anon()], grp=True)
add("anon-denied-with-group-adder", [anon("/x")], path="/y", grp=True)

add("union-first-wins", [stub("ok", "first"), stub("ok", "second")])
add("union-skip-notok", [stub("notok"), stub("ok", "second")])
add("union-all-notok", [stub("notok"), stub("notok")])
add("union-error-then-ok", [stub("error", err="boom"), stub("ok", "second")])
add("union-error-then-ok-failfast", [stub("error", err="boom"), stub("ok", "second")], fail=True)
add("union-ok-then-error", [stub("ok", "first"), stub("error", err="boom")])
add("union-ok-then-error-failfast", [stub("ok", "first"), stub("error", err="boom")], fail=True)
add("union-two-errors", [stub("error", err="e1"), stub("error", err="e2")])
add("union-two-same-errors", [stub("error", err="e1"), stub("error", err="e1")])
add("union-three-errors-dup", [stub("error", err="e1"), stub("error", err="e2"), stub("error", err="e1")])
add("union-two-errors-failfast", [stub("error", err="e1"), stub("error", err="e2")], fail=True)
add("union-error-notok", [stub("error", err="e1"), stub("notok")])
add("union-single-error", [stub("error", err="only")])
add("union-single-error-failfast", [stub("error", err="only")], fail=True)
add("union-single-ok", [stub("ok", "solo")])
add("union-empty", [])
add("union-empty-failfast", [], fail=True)
add("union-anon-last", [rh(), anon()])
add("union-anon-last-with-header", [rh(), anon()], STD)
add("union-anon-first-shadows", [anon(), rh()], STD)
add("union-rh-config-error-aborts", [anon(), rh(name=("",))], STD)
add("union-group-adder-ok", [stub("ok", "u")], grp=True)
add("union-group-adder-rh-groups", [rh()], STD, grp=True)
add("union-group-adder-notok", [stub("notok")], grp=True)
add("union-group-adder-error", [stub("error", err="x")], grp=True)

names = ["alice", "bob", "system:admin", "a b", "üser", "x" * 40]
for i in range(60):
    hdrs = []
    if rng.random() < .85:
        hdrs.append(("X-Remote-User" if rng.random() < .8 else "x-remote-user", rng.choice(names + [""])))
    if rng.random() < .5:
        hdrs.append(("X-Remote-Uid", rng.choice(["u", "", "uid-" + str(i)])))
    for _ in range(rng.randrange(0, 4)):
        hdrs.append(("X-Remote-Group", rng.choice(["g1", "g2", "", "system:masters"])))
    for _ in range(rng.randrange(0, 4)):
        suffix = rng.choice(["scopes", "Scopes", "A%2Fb", "k%zz", "dept", "", "Caf%C3%A9"])
        hdrs.append((rng.choice(["X-Remote-Extra-", "x-remote-extra-", "X-REMOTE-EXTRA-"]) + suffix, rng.choice(["v1", "v2", ""])))
    for _ in range(rng.randrange(0, 3)):
        hdrs.append(("X-Noise-" + str(rng.randrange(3)), "n"))
    rng.shuffle(hdrs)
    chain = [rh(extra=rng.choice([("X-Remote-Extra-",), ("X-Remote-Extra-", "X-Remote-"), ()]))]
    if rng.random() < .5:
        chain.append(rng.choice([anon(), anon("/api"), stub("error", err="late"), stub("ok", "late")]))
    if rng.random() < .3:
        chain.insert(0, rng.choice([stub("notok"), stub("error", err="early")]))
    add("rand-%d" % i, chain, hdrs, path=rng.choice(["/api", "/healthz"]),
        fail=rng.random() < .3, grp=rng.random() < .3)

json.dump(cases, open(path, "w"), indent=1)
print(len(cases), "cases")
