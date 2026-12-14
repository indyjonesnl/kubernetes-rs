#!/usr/bin/env python3
"""Seeded generator for cases.json (SubjectAccessReview oracle).
Usage: gen_cases.py <cases.json>"""
import json, random, sys

path = sys.argv[1]
rng = random.Random(4795)
RBAC = "rbac.authorization.k8s.io"


def crole(name, rules):
    return dict(apiVersion=RBAC + "/v1", kind="ClusterRole", metadata=dict(name=name), rules=rules)


def role(ns, name, rules):
    return dict(apiVersion=RBAC + "/v1", kind="Role", metadata=dict(name=name, namespace=ns), rules=rules)


def crb(name, ref, subjects):
    return dict(apiVersion=RBAC + "/v1", kind="ClusterRoleBinding", metadata=dict(name=name),
                roleRef=dict(apiGroup=RBAC, kind="ClusterRole", name=ref), subjects=subjects)


def rb(ns, name, kind, ref, subjects):
    return dict(apiVersion=RBAC + "/v1", kind="RoleBinding", metadata=dict(name=name, namespace=ns),
                roleRef=dict(apiGroup=RBAC, kind=kind, name=ref), subjects=subjects)


def subj(kind, name, ns=None):
    s = dict(kind=kind, name=name)
    if kind in ("User", "Group"):
        s["apiGroup"] = RBAC
    if ns:
        s["namespace"] = ns
    return s


def rule(groups, resources, verbs, names=None, urls=None):
    r = dict(verbs=verbs)
    if groups is not None:
        r["apiGroups"] = groups
    if resources is not None:
        r["resources"] = resources
    if names:
        r["resourceNames"] = names
    if urls:
        r["nonResourceURLs"] = urls
    return r


SETUPS = {
    "none": {},
    "viewer": dict(
        clusterRoles=[crole("viewer", [rule([""], ["pods"], ["get", "list"])])],
        clusterRoleBindings=[crb("viewer-b", "viewer", [subj("User", "alice")])]),
    "ns-logs": dict(
        roles=[role("ns1", "logs", [rule([""], ["pods/log"], ["get"])])],
        roleBindings=[rb("ns1", "logs-b", "Role", "logs", [subj("User", "alice")])]),
    "ops-url": dict(
        clusterRoles=[crole("healthz", [rule(None, None, ["get"], urls=["/healthz", "/livez/*"])])],
        clusterRoleBindings=[crb("healthz-b", "healthz", [subj("Group", "ops")])]),
    "named": dict(
        clusterRoles=[crole("named", [rule(["apps"], ["deployments", "deployments/scale"], ["get", "update"], names=["web"])])],
        clusterRoleBindings=[crb("named-b", "named", [subj("User", "alice"), subj("Group", "devs")])]),
    "star": dict(
        clusterRoles=[crole("all", [rule(["*"], ["*"], ["*"])])],
        clusterRoleBindings=[crb("all-b", "all", [subj("User", "root")])]),
    "sa": dict(
        clusterRoles=[crole("sa-pods", [rule([""], ["pods"], ["*"])])],
        clusterRoleBindings=[crb("sa-b", "sa-pods", [subj("ServiceAccount", "app", "ns1")])]),
    "missing-role": dict(
        clusterRoleBindings=[crb("ghost-b", "ghost", [subj("User", "alice")])]),
}

cases = []


def add(cid, kind, review, setup="none", ns="", caller=None, **kw):
    c = dict(id=cid, kind=kind, review=review, pathNamespace=ns,
             caller=caller or dict(user="alice", uid="", groups=["devs"], extra={}))
    c["review"].setdefault("apiVersion", "authorization.k8s.io/v1")
    c["review"].setdefault("kind", dict(sar="SubjectAccessReview", lsar="LocalSubjectAccessReview",
                                        ssar="SelfSubjectAccessReview")[kind])
    for k in ("roles", "roleBindings", "clusterRoles", "clusterRoleBindings"):
        c[k] = SETUPS[setup].get(k, [])
    c.update(kw)
    cases.append(c)


def ra(**kw):
    return dict(resourceAttributes=kw)


def spec(user="alice", groups=None, uid=None, extra=None, **attrs):
    s = dict(attrs)
    if user is not None:
        s["user"] = user
    if groups is not None:
        s["groups"] = groups
    if uid is not None:
        s["uid"] = uid
    if extra is not None:
        s["extra"] = extra
    return s


def rev(**s):
    return dict(spec=s)


# --- SubjectAccessReview ---------------------------------------------------
V = dict(verb="get", resource="pods")
add("sar/allow-viewer", "sar", rev(**spec(**ra(**V))), "viewer")
add("sar/noop-no-binding", "sar", rev(**spec(**ra(**V))))
add("sar/deny-verb", "sar", rev(**spec(**ra(verb="delete", resource="pods"))), "viewer")
add("sar/version-ignored", "sar", rev(**spec(**ra(verb="get", resource="pods", version="v1"))), "viewer")
add("sar/namespace", "sar", rev(**spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer")
add("sar/subresource-denied", "sar", rev(**spec(**ra(verb="get", resource="pods", subresource="log", namespace="ns1"))), "viewer")
add("sar/subresource-allowed", "sar", rev(**spec(**ra(verb="get", resource="pods", subresource="log", namespace="ns1"))), "ns-logs")
add("sar/subresource-other-ns", "sar", rev(**spec(**ra(verb="get", resource="pods", subresource="log", namespace="ns2"))), "ns-logs")
add("sar/subresource-wrong", "sar", rev(**spec(**ra(verb="get", resource="pods", subresource="exec", namespace="ns1"))), "ns-logs")
add("sar/subresource-none-vs-logrule", "sar", rev(**spec(**ra(verb="get", resource="pods", namespace="ns1"))), "ns-logs")
add("sar/name-allowed", "sar", rev(**spec(**ra(verb="get", group="apps", resource="deployments", name="web"))), "named")
add("sar/name-other", "sar", rev(**spec(**ra(verb="get", group="apps", resource="deployments", name="db"))), "named")
add("sar/name-none", "sar", rev(**spec(**ra(verb="get", group="apps", resource="deployments"))), "named")
add("sar/name-scale-sub", "sar", rev(**spec(**ra(verb="update", group="apps", resource="deployments", subresource="scale", name="web"))), "named")
add("sar/group-member", "sar", rev(**spec(user="bob", groups=["devs"], **ra(verb="get", group="apps", resource="deployments", name="web"))), "named")
add("sar/group-only", "sar", rev(**spec(user=None, groups=["devs"], **ra(verb="get", group="apps", resource="deployments", name="web"))), "named")
add("sar/user-empty-groups-empty", "sar", rev(**spec(user=None, **ra(**V))), "viewer")
add("sar/user-empty-string", "sar", rev(**spec(user="", **ra(**V))), "viewer")
add("sar/uid-extra", "sar", rev(**spec(uid="u-1", extra={"a": ["b"], "c": []}, **ra(**V))), "viewer")
add("sar/nonresource-allowed", "sar", rev(**spec(user="eve", groups=["ops"], nonResourceAttributes=dict(verb="get", path="/healthz"))), "ops-url")
add("sar/nonresource-prefix", "sar", rev(**spec(user="eve", groups=["ops"], nonResourceAttributes=dict(verb="get", path="/livez/ping"))), "ops-url")
add("sar/nonresource-denied", "sar", rev(**spec(user="eve", groups=["ops"], nonResourceAttributes=dict(verb="post", path="/healthz"))), "ops-url")
add("sar/nonresource-other-path", "sar", rev(**spec(user="eve", groups=["ops"], nonResourceAttributes=dict(verb="get", path="/readyz"))), "ops-url")
add("sar/nonresource-no-path", "sar", rev(**spec(user="eve", groups=["ops"], nonResourceAttributes=dict(verb="get"))), "ops-url")
add("sar/both-attrs", "sar", rev(**spec(**ra(**V), nonResourceAttributes=dict(verb="get", path="/healthz"))), "viewer")
add("sar/neither-attrs", "sar", rev(**spec()), "viewer")
add("sar/empty-spec", "sar", rev(), "viewer")
add("sar/star-everything", "sar", rev(**spec(user="root", **ra(verb="delete", group="apps", resource="deployments", name="x", namespace="n"))), "star")
add("sar/star-nonresource", "sar", rev(**spec(user="root", nonResourceAttributes=dict(verb="get", path="/x"))), "star")
add("sar/serviceaccount", "sar", rev(**spec(user="system:serviceaccount:ns1:app", **ra(verb="list", resource="pods", namespace="ns1"))), "sa")
add("sar/serviceaccount-other-ns", "sar", rev(**spec(user="system:serviceaccount:ns2:app", **ra(verb="list", resource="pods", namespace="ns1"))), "sa")
add("sar/sa-group", "sar", rev(**spec(user=None, groups=["system:serviceaccounts:ns1"], **ra(verb="list", resource="pods"))), "sa")
add("sar/missing-role", "sar", rev(**spec(**ra(**V))), "missing-role")
add("sar/metadata-name", "sar", dict(metadata=dict(name="x"), spec=spec(**ra(**V))), "viewer")
add("sar/metadata-namespace", "sar", dict(metadata=dict(namespace="x"), spec=spec(**ra(**V))), "viewer")
add("sar/metadata-uid-wiped", "sar", dict(metadata=dict(uid="u1", creationTimestamp="2000-01-01T00:00:00Z"), spec=spec(**ra(**V))), "viewer")
add("sar/metadata-deletion-wiped", "sar", dict(metadata=dict(deletionTimestamp="2000-01-01T00:00:00Z", deletionGracePeriodSeconds=5), spec=spec(**ra(**V))), "viewer")
add("sar/metadata-resource-version", "sar", dict(metadata=dict(resourceVersion="5"), spec=spec(**ra(**V))), "viewer")
add("sar/metadata-annotations", "sar", dict(metadata=dict(annotations=dict(a="b")), spec=spec(**ra(**V))), "viewer")
add("sar/metadata-labels", "sar", dict(metadata=dict(labels=dict(a="b")), spec=spec(**ra(**V))), "viewer")
add("sar/metadata-generate-name", "sar", dict(metadata=dict(generateName="x-"), spec=spec(**ra(**V))), "viewer")
add("sar/verb-empty", "sar", rev(**spec(**ra(resource="pods"))), "viewer")
add("sar/verb-star", "sar", rev(**spec(**ra(verb="*", resource="pods"))), "viewer")
add("sar/resource-empty", "sar", rev(**spec(**ra(verb="get"))), "viewer")
add("sar/status-ignored", "sar", dict(spec=spec(**ra(**V)), status=dict(allowed=True, denied=True, reason="x", evaluationError="y")), "viewer")
add("sar/status-allowed-preset", "sar", dict(spec=spec(**ra(verb="delete", resource="pods")), status=dict(allowed=True)), "viewer")

# selectors (AuthorizeWithSelectors is GA in 1.34)
LS = lambda **k: dict(labelSelector=k)
FS = lambda **k: dict(fieldSelector=k)
for nm, extra in [
    ("label-raw-ok", LS(rawSelector="a=b,c in (d,e)")),
    ("label-raw-bad", LS(rawSelector="a==b==")),
    ("label-raw-bad-op", LS(rawSelector="a ~ b")),
    ("label-raw-empty", LS(rawSelector="")),
    ("label-req-ok", LS(requirements=[dict(key="a", operator="In", values=["b"])])),
    ("label-req-exists", LS(requirements=[dict(key="a", operator="Exists")])),
    ("label-req-bad-op", LS(requirements=[dict(key="a", operator="Nope", values=["b"])])),
    ("label-req-in-noval", LS(requirements=[dict(key="a", operator="In")])),
    ("label-req-bad-key", LS(requirements=[dict(key="!!", operator="Exists")])),
    ("label-req-mixed", LS(requirements=[dict(key="a", operator="In", values=["b"]), dict(key="c", operator="Bad")])),
    ("label-both", LS(rawSelector="a=b", requirements=[dict(key="a", operator="Exists")])),
    ("label-raw-bad-req-ok", LS(rawSelector="a==b==", requirements=[dict(key="a", operator="Exists")])),
    ("field-raw-ok", FS(rawSelector="metadata.name=x")),
    ("field-raw-bad", FS(rawSelector="metadata.name")),
    ("field-raw-neq", FS(rawSelector="a!=b,c=d")),
    ("field-req-in", FS(requirements=[dict(key="a", operator="In", values=["b"])])),
    ("field-req-notin", FS(requirements=[dict(key="a", operator="NotIn", values=["b"])])),
    ("field-req-in-two", FS(requirements=[dict(key="a", operator="In", values=["b", "c"])])),
    ("field-req-in-none", FS(requirements=[dict(key="a", operator="In")])),
    ("field-req-exists", FS(requirements=[dict(key="a", operator="Exists")])),
    ("field-req-bad-op", FS(requirements=[dict(key="a", operator="Nope", values=["b"])])),
    ("field-req-mixed", FS(requirements=[dict(key="a", operator="In", values=["b"]), dict(key="c", operator="Exists")])),
    ("field-req-empty-key", FS(requirements=[dict(key="", operator="In", values=["b"])])),
    ("both-bad", dict(labelSelector=dict(rawSelector="a==b=="), fieldSelector=dict(rawSelector="a"))),
]:
    add(f"sar/sel-{nm}", "sar", rev(**spec(**ra(verb="get", resource="pods", **extra))), "viewer")

# --- LocalSubjectAccessReview ---------------------------------------------
def lrev(md_ns, **s):
    r = dict(spec=s)
    if md_ns is not None:
        r["metadata"] = dict(namespace=md_ns)
    return r


add("lsar/ok", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns1")
add("lsar/md-ns-missing", "lsar", lrev(None, **spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns1")
add("lsar/md-ns-mismatch", "lsar", lrev("ns2", **spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns1")
add("lsar/attr-ns-mismatch", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", namespace="ns2"))), "viewer", ns="ns1")
add("lsar/attr-ns-missing", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods"))), "viewer", ns="ns1")
add("lsar/no-path-ns", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="")
add("lsar/path-ns-differs", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns2")
add("lsar/nonresource", "lsar", lrev("ns1", **spec(nonResourceAttributes=dict(verb="get", path="/healthz"))), "viewer", ns="ns1")
add("lsar/both", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", namespace="ns1"), nonResourceAttributes=dict(verb="get", path="/healthz"))), "viewer", ns="ns1")
add("lsar/neither", "lsar", lrev("ns1", **spec()), "viewer", ns="ns1")
add("lsar/subresource", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", subresource="log", namespace="ns1"))), "ns-logs", ns="ns1")
add("lsar/subresource-denied", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", subresource="exec", namespace="ns1"))), "ns-logs", ns="ns1")
add("lsar/no-user", "lsar", lrev("ns1", **spec(user=None, **ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns1")
add("lsar/md-uid-wiped", "lsar", dict(metadata=dict(namespace="ns1", uid="x"), spec=spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns1")
add("lsar/md-labels", "lsar", dict(metadata=dict(namespace="ns1", labels=dict(a="b")), spec=spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns1")
add("lsar/md-name", "lsar", dict(metadata=dict(namespace="ns1", name="x"), spec=spec(**ra(verb="get", resource="pods", namespace="ns1"))), "viewer", ns="ns1")
add("lsar/selector-bad", "lsar", lrev("ns1", **spec(**ra(verb="get", resource="pods", namespace="ns1", labelSelector=dict(rawSelector="a==b==")))), "viewer", ns="ns1")

# --- SelfSubjectAccessReview ----------------------------------------------
def srev(**s):
    return dict(spec=s)


C = lambda user, groups=(), uid="", extra=None: dict(user=user, uid=uid, groups=list(groups), extra=extra or {})
add("ssar/allow", "ssar", srev(**ra(**V)), "viewer", caller=C("alice"))
add("ssar/noop", "ssar", srev(**ra(**V)), "viewer", caller=C("bob"))
add("ssar/deny-verb", "ssar", srev(**ra(verb="delete", resource="pods")), "viewer", caller=C("alice"))
add("ssar/subresource", "ssar", srev(**ra(verb="get", resource="pods", subresource="log", namespace="ns1")), "ns-logs", caller=C("alice"))
add("ssar/subresource-denied", "ssar", srev(**ra(verb="get", resource="pods", subresource="exec", namespace="ns1")), "ns-logs", caller=C("alice"))
add("ssar/group-caller", "ssar", srev(**ra(verb="get", group="apps", resource="deployments", name="web")), "named", caller=C("bob", ["devs"]))
add("ssar/nonresource", "ssar", srev(nonResourceAttributes=dict(verb="get", path="/healthz")), "ops-url", caller=C("eve", ["ops"]))
add("ssar/nonresource-denied", "ssar", srev(nonResourceAttributes=dict(verb="get", path="/other")), "ops-url", caller=C("eve", ["ops"]))
add("ssar/both", "ssar", srev(**ra(**V), nonResourceAttributes=dict(verb="get", path="/healthz")), "viewer", caller=C("alice"))
add("ssar/neither", "ssar", srev(), "viewer", caller=C("alice"))
add("ssar/metadata-namespace-cleared", "ssar", dict(metadata=dict(namespace="x"), spec=ra(**V)), "viewer", caller=C("alice"))
add("ssar/metadata-name", "ssar", dict(metadata=dict(name="x"), spec=ra(**V)), "viewer", caller=C("alice"))
add("ssar/spec-user-ignored", "ssar", srev(**ra(**V)), "viewer", caller=C("bob"))
add("ssar/spec-user-field", "ssar", dict(spec=dict(user="alice", **ra(**V))), "viewer", caller=C("bob"))
add("ssar/sa-caller", "ssar", srev(**ra(verb="list", resource="pods", namespace="ns1")), "sa", caller=C("system:serviceaccount:ns1:app", ["system:serviceaccounts:ns1"]))
add("ssar/selector-bad", "ssar", srev(**ra(verb="get", resource="pods", labelSelector=dict(rawSelector="a==b=="))), "viewer", caller=C("alice"))
add("ssar/selector-field-bad", "ssar", srev(**ra(verb="get", resource="pods", fieldSelector=dict(rawSelector="a"))), "viewer", caller=C("alice"))
add("ssar/selector-partial", "ssar", srev(**ra(verb="get", resource="pods", fieldSelector=dict(requirements=[dict(key="a", operator="In", values=["b"]), dict(key="c", operator="Exists")]))), "viewer", caller=C("alice"))
add("ssar/missing-role", "ssar", srev(**ra(**V)), "missing-role", caller=C("alice"))

# --- seeded combinations ---------------------------------------------------
verbs = ["get", "list", "update", "delete", "*", ""]
groups = ["", "apps"]
resources = ["pods", "deployments", "deployments/scale", "pods/log", ""]
subs = ["", "log", "scale", "exec"]
names = ["", "web", "other"]
nss = ["", "ns1", "ns2"]
users = ["alice", "bob", "root", "system:serviceaccount:ns1:app", None]
for n in range(150):
    setup = rng.choice(list(SETUPS))
    a = dict(verb=rng.choice(verbs), resource=rng.choice(resources))
    for k, vals in (("group", groups), ("subresource", subs), ("name", names), ("namespace", nss)):
        v = rng.choice(vals)
        if v:
            a[k] = v
    if rng.random() < 0.15:
        a["version"] = rng.choice(["v1", "v1beta1"])
    u = rng.choice(users)
    gr = rng.choice([None, ["devs"], ["ops", "devs"], ["system:serviceaccounts:ns1"]])
    kind = rng.choice(["sar", "sar", "ssar", "lsar"])
    if kind == "sar":
        add(f"rand-{n}", "sar", rev(**spec(user=u, groups=gr, **ra(**a))), setup)
    elif kind == "ssar":
        add(f"rand-{n}", "ssar", srev(**ra(**a)), setup, caller=C(u or "alice", gr or []))
    else:
        ns = rng.choice(["ns1", "ns2"])
        a["namespace"] = rng.choice([ns, ns, "ns1", ""] ) or ns
        if rng.random() < 0.2:
            del a["namespace"]
        add(f"rand-{n}", "lsar", lrev(rng.choice([ns, ns, None, "ns2"]), **spec(user=u, groups=gr, **ra(**a))), setup, ns=ns)

json.dump(cases, open(path, "w"), indent=1, sort_keys=True)
open(path, "a").write("\n")
print(len(cases), "cases")
