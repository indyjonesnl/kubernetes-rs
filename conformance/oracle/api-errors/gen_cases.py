#!/usr/bin/env python3
"""Deterministic corpus for the API error oracle (seeded)."""
import json, random, re, sys

R = random.Random(1135)
cases = []
GR = [("", "pods"), ("apps", "deployments"), ("", ""), ("", "configmaps"),
      ("rbac.authorization.k8s.io", "clusterroles"), ("example.com", "widgets"), ("apps", "")]
NAMES = ["", "x", "my-pod", "kube-root-ca.crt", 'has"quote', "unié", "a b"]
MSGS = ["", "boom", "multi word message", 'quote " inside', "line1\nline2", "100%", "über"]


def add(cid, fn, **kw):
    c = dict(id=cid, fn=fn, group="", resource="", name="", msg="", code=0,
             verb="", retry=0, unexpected=False, errs=[], causes=[])
    c.update(kw)
    cases.append(c)


for fn in ["NewNotFound", "NewAlreadyExists", "NewForbidden", "NewConflict"]:
    for g, r in GR:
        for n in NAMES[:5]:
            for m in ["boom", "", 'quote " inside']:
                if fn in ("NewNotFound", "NewAlreadyExists") and m != "boom":
                    continue
                add(f"{fn}/{g}|{r}|{n}|{m}", fn, group=g, resource=r, name=n, msg=m)
for g, r in GR[:5]:
    for retry in (0, 5):
        add(f"NewGenerateNameConflict/{g}|{r}|{retry}", "NewGenerateNameConflict", group=g, resource=r, name="x", retry=retry)
        add(f"NewServerTimeout/{g}|{r}|{retry}", "NewServerTimeout", group=g, resource=r, msg="create", retry=retry)
        add(f"NewServerTimeoutForKind/{g}|{r}|{retry}", "NewServerTimeoutForKind", group=g, resource=r or "Pod", msg="get", retry=retry)
    add(f"NewMethodNotSupported/{g}|{r}", "NewMethodNotSupported", group=g, resource=r, msg="bind")
for fn in ["NewUnauthorized", "NewGone", "NewResourceExpired", "NewBadRequest", "NewServiceUnavailable",
           "NewInternalError", "NewTooManyRequestsError", "NewRequestEntityTooLargeError"]:
    for m in MSGS:
        add(f"{fn}/{m!r}", fn, msg=m)
for fn in ["NewTooManyRequests", "NewTimeoutError"]:
    for m in MSGS[:4]:
        for retry in (0, 1, 30):
            add(f"{fn}/{m!r}|{retry}", fn, msg=m, retry=retry)
add("NewApplyConflict/none", "NewApplyConflict", msg="conflict")
add("NewApplyConflict/causes", "NewApplyConflict", msg="apply conflict", causes=[
    {"type": "FieldManagerConflict", "message": 'conflict with "kubectl": .spec.replicas', "field": ".spec.replicas"},
    {"type": "FieldManagerConflict", "message": "x", "field": ".spec.a"}])

# NewInvalid: every field error type, ordering, duplicates, empty list.
P = [["spec", "containers", 0, "name"], ["metadata", "name"], ["spec"], ["spec", "ports", 3]]
def fe(t, p, v=None, d="", mx=0, valid=None):
    return dict(type=t, path=p, value=v, detail=d, max=mx, valid=valid or [])
INV = {
    "required": [fe("Required", P[0], d="")],
    "invalid-str": [fe("Invalid", P[1], "Bad_Name", "a lowercase RFC 1123 subdomain must consist of ...")],
    "invalid-int": [fe("Invalid", P[3], 99999, "must be between 1 and 65535, inclusive")],
    "invalid-bool": [fe("Invalid", P[2], True, "x")],
    "invalid-null": [fe("Invalid", P[2], None, "x")],
    "invalid-obj": [fe("Invalid", P[2], {"a": 1}, "x")],
    "invalid-empty": [fe("Invalid", P[2], "", "")],
    "notfound": [fe("NotFound", P[1], "x")],
    "duplicate": [fe("Duplicate", P[0], "c")],
    "forbidden": [fe("Forbidden", P[2], d="not allowed")],
    "toolong": [fe("TooLong", P[1], "x" * 300, mx=253)],
    "toomany": [fe("TooMany", P[3], 30, mx=20)],
    "notsupported": [fe("NotSupported", P[2], "Bogus", valid=["A", "B"])],
    "notsupported-one": [fe("NotSupported", P[2], "Bogus", valid=["A"])],
    "notsupported-none": [fe("NotSupported", P[2], "Bogus", valid=[])],
    "two": [fe("Required", P[0]), fe("Invalid", P[1], "x", "bad")],
    "dup-msgs": [fe("Required", P[0]), fe("Required", P[0])],
    "empty": [],
}
for k, errs in INV.items():
    for g, kind in [("", "Pod"), ("apps", "Deployment"), ("", ""), ("example.com", "Widget")]:
        for n in ("x", ""):
            add(f"NewInvalid/{k}|{g}|{kind}|{n}", "NewInvalid", group=g, resource=kind, name=n, errs=errs)

# NewGenericServerResponse across codes and verbs.
for code in (0, 200, 400, 401, 403, 404, 405, 406, 409, 415, 422, 429, 500, 501, 503, 504, 599):
    for verb in ("GET", "POST", "PUT"):
        for (g, r, n) in [("", "", ""), ("", "pods", "x"), ("apps", "deployments", ""), ("", "pods", "")]:
            for sm, un in [("", False), ("unknown", False), ("server says no", True)]:
                for retry in (0, 7):
                    if retry and (g or n):
                        continue
                    add(f"Generic/{code}|{verb}|{g}|{r}|{n}|{sm}|{un}|{retry}", "NewGenericServerResponse",
                        code=code, verb=verb, group=g, resource=r, name=n, msg=sm, unexpected=un, retry=retry)

# Errors that are not already a Status, and wrapped ones.
for m in MSGS:
    add(f"plain/{m!r}", "plain", msg=m)
add("wrapped/notfound", "wrapped", group="", resource="pods", name="x")

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
open(sys.argv[1], "a").write("\n")
