#!/usr/bin/env python3
"""Seeded generator for cases.json. Keys are kept from the existing file (two
fixed RSA keys: `main` verifies, `other` is for wrong-signature cases).
Usage: gen_cases.py <cases.json>"""
import itertools, json, random, sys

path = sys.argv[1]
try:
    old = json.load(open(path)); keys = old["keys"]; pubs = old["publicKeys"]
except Exception:
    sys.exit("cases.json with a keys object must exist")
ISS = "https://kubernetes.default.svc"
PAST, FUT = 946684800, 4102444800
OBJS = dict(
    serviceAccounts=[dict(namespace="default", name="app", uid="sa-uid")],
    pods=[dict(namespace="default", name="app-pod", uid="pod-uid")],
    secrets=[dict(namespace="default", name="app-secret", uid="secret-uid")],
    nodes=[dict(namespace="", name="n1", uid="node-uid")],
)


def k8s(**kw):
    d = dict(namespace="default", serviceaccount=dict(name="app", uid="sa-uid"))
    d.update(kw)
    return d


def tok(**kw):
    t = dict(signKey="main", sub="system:serviceaccount:default:app", aud=[ISS], exp=FUT, k8s=k8s())
    t.update(kw)
    return t


cases = []


def add(cid, token, issuers=(ISS,), implicit=(ISS,), requested=None, **objs):
    c = dict(id=cid, issuers=list(issuers), implicitAuds=list(implicit), requestedAuds=requested, token=token)
    o = json.loads(json.dumps(OBJS))
    for k, v in objs.items():
        o[k] = v
    c.update(o)
    cases.append(c)


add("valid", tok())
add("valid-jti", tok(jti="abc-123"))
add("valid-no-exp", tok(exp=0))
add("valid-extra-aud", tok(aud=["https://example.com", ISS]))
add("legacy-no-aud", tok(aud=[]))
add("legacy-no-aud-other-implicit", tok(aud=[]), implicit=("https://api",))
add("aud-mismatch", tok(aud=["https://other"]))
add("aud-mismatch-other-implicit", tok(aud=["https://api"]), implicit=("https://api",))
add("aud-mismatch-other-implicit-2", tok(aud=[ISS]), implicit=("https://api",))
add("requested-match", tok(aud=["a", "b"]), requested=["b", "c"])
add("requested-mismatch", tok(aud=["a"]), requested=["c"])
add("requested-empty", tok(aud=["a"]), requested=[])
add("expired", tok(exp=PAST))
add("not-yet-valid", tok(nbf=FUT))
add("issued-in-future", tok(iat=FUT))
add("wrong-key", tok(signKey="other"))
add("wrong-issuer", tok(iss="https://evil"))
add("empty-issuer", tok(iss=""))
add("two-issuers-second", tok(iss="https://b"), issuers=(ISS, "https://b"))
for i, raw in enumerate([" ", "abc", "a.b", "a.b.c", "a.b.c.d", " {\"iss\":\"x\"}", "{}", "e30.e30.e30",
                         "eyJpc3MiOiJodHRwczovL2t1YmVybmV0ZXMuZGVmYXVsdC5zdmMifQ.eyJpc3MiOiJodHRwczovL2t1YmVybmV0ZXMuZGVmYXVsdC5zdmMifQ.sig"]):
    add(f"raw-{i}", dict(raw=raw))
# payload with the right issuer but an invalid header/signature
import base64
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
hdr = b64(json.dumps({"alg": "RS256", "typ": "JWT"}).encode())
pl = b64(json.dumps({"iss": ISS, "sub": "x", "exp": FUT}).encode())
add("raw-bad-sig", dict(raw=f"{hdr}.{pl}.AAAA"))
add("raw-alg-none", dict(raw=f"{b64(json.dumps({'alg':'none'}).encode())}.{pl}."))
add("raw-hs256", dict(raw=f"{b64(json.dumps({'alg':'HS256','typ':'JWT'}).encode())}.{pl}.AAAA"))
add("raw-bad-kid", dict(raw=f"{b64(json.dumps({'alg':'RS256','kid':'nope'}).encode())}.{pl}.AAAA"))
# bound objects
add("sa-missing", tok(k8s=k8s(serviceaccount=dict(name="ghost", uid="x"))))
add("sa-uid-mismatch", tok(k8s=k8s(serviceaccount=dict(name="app", uid="other-uid"))))
add("sa-deleted", tok(), serviceAccounts=[dict(OBJS["serviceAccounts"][0], deleted=True)])
add("sa-terminating", tok(), serviceAccounts=[dict(OBJS["serviceAccounts"][0], terminating=True)])
add("secret-ok", tok(k8s=k8s(secret=dict(name="app-secret", uid="secret-uid"))))
add("secret-missing", tok(k8s=k8s(secret=dict(name="gone", uid="x"))))
add("secret-uid-mismatch", tok(k8s=k8s(secret=dict(name="app-secret", uid="nope"))))
add("secret-deleted", tok(k8s=k8s(secret=dict(name="app-secret", uid="secret-uid"))),
    secrets=[dict(OBJS["secrets"][0], deleted=True)])
add("secret-terminating", tok(k8s=k8s(secret=dict(name="app-secret", uid="secret-uid"))),
    secrets=[dict(OBJS["secrets"][0], terminating=True)])
add("pod-ok", tok(k8s=k8s(pod=dict(name="app-pod", uid="pod-uid"))))
add("pod-missing", tok(k8s=k8s(pod=dict(name="gone", uid="x"))))
add("pod-uid-mismatch", tok(k8s=k8s(pod=dict(name="app-pod", uid="nope"))))
add("pod-deleted", tok(k8s=k8s(pod=dict(name="app-pod", uid="pod-uid"))), pods=[dict(OBJS["pods"][0], deleted=True)])
add("pod-terminating", tok(k8s=k8s(pod=dict(name="app-pod", uid="pod-uid"))),
    pods=[dict(OBJS["pods"][0], terminating=True)])
add("pod-and-node", tok(k8s=k8s(pod=dict(name="app-pod", uid="pod-uid"), node=dict(name="n1", uid="node-uid"))))
add("pod-and-node-missing-node", tok(k8s=k8s(pod=dict(name="app-pod", uid="pod-uid"), node=dict(name="ghost", uid="x"))))
add("node-only", tok(k8s=k8s(node=dict(name="n1", uid="node-uid"))))
add("node-only-missing", tok(k8s=k8s(node=dict(name="ghost", uid="x"))))
add("node-only-uid-mismatch", tok(k8s=k8s(node=dict(name="n1", uid="nope"))))
add("node-only-deleted", tok(k8s=k8s(node=dict(name="n1", uid="node-uid"))), nodes=[dict(OBJS["nodes"][0], deleted=True)])
add("secret-pod-node", tok(k8s=k8s(secret=dict(name="app-secret", uid="secret-uid"),
                                   pod=dict(name="app-pod", uid="pod-uid"), node=dict(name="n1", uid="node-uid"))))
add("warnafter-past", tok(k8s=k8s(warnafter=PAST)))
add("warnafter-future", tok(k8s=k8s(warnafter=FUT)))
add("no-namespace-claim", tok(k8s=dict(serviceaccount=dict(name="app", uid="sa-uid"))))
add("no-sa-claim", tok(k8s=dict(namespace="default")))
add("sub-ignored", tok(sub="system:serviceaccount:other:thing"))
add("empty-sub", tok(sub=""))
add("expired-and-sa-missing", tok(exp=PAST, k8s=k8s(serviceaccount=dict(name="ghost", uid="x"))))
add("wrong-key-and-expired", tok(signKey="other", exp=PAST))
add("aud-mismatch-and-expired", tok(aud=["x"], exp=PAST))

# seeded cross product of the independent dimensions
rng = random.Random(4795)
dims = dict(
    signKey=["main"] * 6 + ["other"],
    iss=[None, None, None, "https://evil", ""],
    aud=[[ISS], [], ["x"], ["x", ISS]],
    exp=[FUT, FUT, PAST, 0],
    nbf=[0, 0, 0, FUT],
    iat=[0, 0, 0, FUT],
    sa=[("app", "sa-uid")] * 4 + [("ghost", "x"), ("app", "bad")],
    pod=[None, None, ("app-pod", "pod-uid"), ("gone", "x"), ("app-pod", "bad")],
    node=[None, None, ("n1", "node-uid"), ("ghost", "x")],
    secret=[None, None, ("app-secret", "secret-uid"), ("gone", "x")],
    warn=[None, None, PAST, FUT],
    requested=[None, None, ["x"], [ISS], []],
    implicit=[(ISS,), (ISS,), ("https://api",)],
)
for n in range(120):
    d = {k: rng.choice(v) for k, v in dims.items()}
    kk = dict(namespace="default", serviceaccount=dict(name=d["sa"][0], uid=d["sa"][1]))
    for f in ("pod", "node", "secret"):
        if d[f]:
            kk[f] = dict(name=d[f][0], uid=d[f][1])
    if d["warn"]:
        kk["warnafter"] = d["warn"]
    t = tok(signKey=d["signKey"], aud=d["aud"], exp=d["exp"], nbf=d["nbf"], iat=d["iat"], k8s=kk)
    if d["iss"] is not None:
        t["iss"] = d["iss"]
    add(f"rand-{n}", t, implicit=d["implicit"], requested=d["requested"])

json.dump(dict(keys=keys, publicKeys=pubs, cases=cases), open(path, "w"), indent=1, sort_keys=True)
open(path, "a").write("\n")
print(len(cases), "cases")
