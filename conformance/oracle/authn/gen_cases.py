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
# Keys added after the first version: a second RSA key (rotation) and ECDSA
# keys of the three curves go-jose / serviceaccount support. Generated once and
# then kept, so regeneration is stable.
from cryptography.hazmat.primitives import serialization as _ser
from cryptography.hazmat.primitives.asymmetric import ec as _ec, rsa as _rsa
for _n, _mk in (("main2", lambda: _rsa.generate_private_key(65537, 2048)),
                ("ec256", lambda: _ec.generate_private_key(_ec.SECP256R1())),
                ("ec384", lambda: _ec.generate_private_key(_ec.SECP384R1())),
                ("ec521", lambda: _ec.generate_private_key(_ec.SECP521R1())),
                ("ec521b", lambda: _ec.generate_private_key(_ec.SECP521R1()))):
    if _n not in keys:
        _k = _mk()
        keys[_n] = _k.private_bytes(_ser.Encoding.PEM, _ser.PrivateFormat.PKCS8, _ser.NoEncryption()).decode()
        pubs[_n] = _k.public_key().public_bytes(_ser.Encoding.PEM, _ser.PublicFormat.SubjectPublicKeyInfo).decode()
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


def add(cid, token, issuers=(ISS,), implicit=(ISS,), requested=None, verify=None, **objs):
    c = dict(id=cid, issuers=list(issuers), implicitAuds=list(implicit), requestedAuds=requested, token=token)
    if verify is not None:
        c["verifyKeys"] = list(verify)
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

# ES256/384/512 and key rotation: the verifier trusts the keys named in
# `verifyKeys` (default ["main"]). A token carries the signer's `kid`, so the
# right key is picked; `noKid` removes it so every trusted key is tried in turn.
for k in ("ec256", "ec384", "ec521"):
    add(f"{k}-trusted", tok(signKey=k), verify=("main", k))
    add(f"{k}-trusted-only", tok(signKey=k), verify=(k,))
    add(f"{k}-untrusted", tok(signKey=k))
    add(f"{k}-nokid-trusted", tok(signKey=k, noKid=True), verify=("main", k))
    add(f"{k}-nokid-untrusted", tok(signKey=k, noKid=True))
    add(f"{k}-nokid-vs-rsa-only", tok(signKey=k, noKid=True), verify=("main",))
    add(f"main-nokid-vs-{k}-only", tok(signKey="main", noKid=True), verify=(k,))
    add(f"main-kid-vs-{k}-only", tok(signKey="main"), verify=(k,))
add("ec256-nokid-vs-ec384", tok(signKey="ec256", noKid=True), verify=("ec384",))
add("ec256-nokid-vs-ec384-ec521", tok(signKey="ec256", noKid=True), verify=("ec384", "ec521"))
add("ec256-expired", tok(signKey="ec256", exp=PAST), verify=("ec256",))
add("ec256-aud-mismatch", tok(signKey="ec256", aud=["https://other"]), verify=("ec256",))
add("ec256-bound-pod", tok(signKey="ec256", k8s=k8s(pod=dict(name="app-pod", uid="pod-uid"))), verify=("ec256",))
for sk, vk, nm in (("main2", ("main", "main2"), "new-key-trusted"),
                   ("main", ("main", "main2"), "old-key-trusted"),
                   ("main", ("main2", "main"), "old-key-second"),
                   ("main2", ("main",), "new-key-not-yet-trusted"),
                   ("main", ("main2",), "old-key-retired"),
                   ("other", ("main", "main2"), "unknown-key")):
    add(f"rotate-{nm}", tok(signKey=sk), verify=vk)
    add(f"rotate-{nm}-nokid", tok(signKey=sk, noKid=True), verify=vk)
# A P-521 key that did NOT sign the token: with no `kid` every trusted key is
# tried, so the ES512 signature check itself decides (a wrong key must fail).
add("ec521-nokid-vs-ec521b-only", tok(signKey="ec521", noKid=True), verify=("ec521b",))
add("ec521b-nokid-vs-ec521-only", tok(signKey="ec521b", noKid=True), verify=("ec521",))
add("ec521-nokid-wrong-then-right", tok(signKey="ec521", noKid=True), verify=("ec521b", "ec521"))
add("ec521-nokid-right-then-wrong", tok(signKey="ec521", noKid=True), verify=("ec521", "ec521b"))
add("ec521-kid-vs-ec521b-only", tok(signKey="ec521"), verify=("ec521b",))
add("ec521-nokid-vs-ec384-ec521b", tok(signKey="ec521", noKid=True), verify=("ec384", "ec521b"))
add("ec521-expired", tok(signKey="ec521", exp=PAST), verify=("ec521",))
add("ec521-aud-mismatch", tok(signKey="ec521", aud=["https://other"]), verify=("ec521",))
add("ec521-bound-pod", tok(signKey="ec521", k8s=k8s(pod=dict(name="app-pod", uid="pod-uid"))), verify=("ec521",))
add("rotate-duplicate-key", tok(signKey="main"), verify=("main", "main"))
add("rotate-nokid-three-wrong", tok(signKey="other", noKid=True), verify=("main", "main2", "ec256"))
add("rotate-three-mixed-nokid", tok(signKey="ec384", noKid=True), verify=("main", "ec256", "ec384"))

# ES512 tokens signed by OUR signer (`sa_keys::Signer::Es512`), so upstream's
# verifier decides whether they are good (#5973). ECDSA is randomised, so they
# are kept from the existing file; `crates/api-server/tests/it/oracle_authn.rs`
# writes them with ORACLE_SIGN_ES512=1.
rust_signed = old.get("rustSigned", {})
for name, raw in sorted(rust_signed.items()):
    add(f"rust-es512-{name}", dict(raw=raw), verify=("ec521",))
    add(f"rust-es512-{name}-wrong-key", dict(raw=raw), verify=("ec521b",))

json.dump(dict(keys=keys, publicKeys=pubs, rustSigned=rust_signed, cases=cases), open(path, "w"), indent=1, sort_keys=True)
open(path, "a").write("\n")
print(len(cases), "cases")
