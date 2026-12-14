#!/usr/bin/env python3
"""Deterministically write cases.json for the RBAC escalation oracle."""
import json, sys, random

RBAC = "rbac.authorization.k8s.io"
cases = []

def role(name, rules, ns=None):
    kind = "Role" if ns else "ClusterRole"
    md = {"name": name}
    if ns: md["namespace"] = ns
    return kind, {"apiVersion": RBAC + "/v1", "kind": kind, "metadata": md, "rules": rules}

def binding(name, subjects, ref_kind, ref_name, ns=None):
    kind = "RoleBinding" if ns else "ClusterRoleBinding"
    md = {"name": name}
    if ns: md["namespace"] = ns
    return kind, {"apiVersion": RBAC + "/v1", "kind": kind, "metadata": md, "subjects": subjects,
                  "roleRef": {"apiGroup": RBAC, "kind": ref_kind, "name": ref_name}}

SLOT = {"Role": "roles", "RoleBinding": "roleBindings", "ClusterRole": "clusterRoles", "ClusterRoleBinding": "clusterRoleBindings"}

def case(id, kind, store=(), **kw):
    c = {"id": id, "kind": kind, "roles": [], "roleBindings": [], "clusterRoles": [], "clusterRoleBindings": [],
         "user": "u", "groups": [], "namespace": ""}
    for k, obj in store:
        c[SLOT[k]].append(obj)
    c.update(kw)
    cases.append(c)

U = [{"kind": "User", "apiGroup": RBAC, "name": "u"}]
def G(n): return [{"kind": "Group", "apiGroup": RBAC, "name": n}]

def R(verbs, groups=None, resources=None, names=None, urls=None):
    r = {"verbs": verbs}
    if groups is not None: r["apiGroups"] = groups
    if resources is not None: r["resources"] = resources
    if names is not None: r["resourceNames"] = names
    if urls is not None: r["nonResourceURLs"] = urls
    return r

# --- confirm: owner holds `held`, wants to grant `want`
HELD = {
  "none": [],
  "get-pods": [R(["get"], [""], ["pods"])],
  "rw-pods": [R(["get", "list", "update"], [""], ["pods"])],
  "all": [R(["*"], ["*"], ["*"])],
  "all-core": [R(["*"], [""], ["*"])],
  "pods-names": [R(["get"], [""], ["pods"], ["a"])],
  "nru-healthz": [R(["get"], urls=["/healthz"])],
  "nru-prefix": [R(["get"], urls=["/healthz/*"])],
  "nru-star": [R(["*"], urls=["*"])],
  "sub-log": [R(["get"], [""], ["pods/log"])],
  "star-sub": [R(["get"], [""], ["*/log"])],
}
WANT = {
  "get-pods": [R(["get"], [""], ["pods"])],
  "list-pods": [R(["list"], [""], ["pods"])],
  "get-list-pods": [R(["get", "list"], [""], ["pods"])],
  "get-pods-and-secrets": [R(["get"], [""], ["pods", "secrets"])],
  "pods-star-verb": [R(["*"], [""], ["pods"])],
  "all": [R(["*"], ["*"], ["*"])],
  "apps-deploy": [R(["get"], ["apps"], ["deployments"])],
  "pods-name-a": [R(["get"], [""], ["pods"], ["a"])],
  "pods-name-b": [R(["get"], [""], ["pods"], ["b"])],
  "pods-name-ab": [R(["get"], [""], ["pods"], ["a", "b"])],
  "nru-healthz": [R(["get"], urls=["/healthz"])],
  "nru-healthz-sub": [R(["get"], urls=["/healthz/x"])],
  "nru-healthz-prefix": [R(["get"], urls=["/healthz/*"])],
  "nru-api": [R(["get"], urls=["/api", "/version"])],
  "nru-star": [R(["get"], urls=["*"])],
  "pods-log": [R(["get"], [""], ["pods/log"])],
  "pods-star-sub": [R(["get"], [""], ["pods/*"])],
  "multi-rule": [R(["get"], [""], ["pods"]), R(["get"], [""], ["secrets"])],
  "two-missing": [R(["get", "list"], ["apps", "batch"], ["deployments", "jobs"])],
  "empty": [],
  "no-groups": [R(["get"], None, ["pods"])],
  "mixed": [R(["get"], [""], ["pods"], urls=["/healthz"])],
  "escalate-verb": [R(["escalate", "bind"], [RBAC], ["clusterroles", "roles"])],
}
for hn, held in HELD.items():
    for wn, want in WANT.items():
        case(f"confirm/crb/{hn}/{wn}", "confirm",
             [role("r", held), binding("b", U, "ClusterRole", "r")],
             rules=want)
        case(f"confirm/rb/{hn}/{wn}", "confirm",
             [role("r", held, "ns1"), binding("b", U, "Role", "r", "ns1")], rules=want, namespace="ns1")
        case(f"confirm/rb-clusterrole/{hn}/{wn}", "confirm",
             [role("r", held), binding("b", U, "ClusterRole", "r", "ns1")], rules=want, namespace="ns1")

HELDC = [R(["get"], [""], ["pods"])]
S = [role("r", HELDC), binding("b", U, "ClusterRole", "r")]
case("confirm/no-user", "confirm", S, rules=HELDC, noUser=True)
case("confirm/other-user", "confirm", S, rules=HELDC, user="z")
case("confirm/groups-quoted", "confirm", S, rules=[R(["delete"], [""], ["pods"])], user="a\"b", groups=["g1", "g\"2", "sys:é"])
case("confirm/user-unicode", "confirm", S, rules=[R(["delete"], [""], ["pods"])], user="ü")
case("confirm/no-groups", "confirm", S, rules=[R(["delete"], [""], ["pods"])], groups=[])
case("confirm/group-binding", "confirm", [role("r", HELDC), binding("b", G("g1"), "ClusterRole", "r")],
     rules=[R(["delete"], [""], ["pods"])], groups=["g1"])
case("confirm/dangling-crb", "confirm", [binding("b", U, "ClusterRole", "missing")], rules=HELDC)
case("confirm/dangling-then-ok", "confirm", S + [binding("a", U, "ClusterRole", "missing")], rules=HELDC)
case("confirm/dangling-and-missing", "confirm", [binding("b", U, "ClusterRole", "missing")], rules=[R(["delete"], [""], ["pods"])])
case("confirm/two-dangling", "confirm", [binding("a", U, "ClusterRole", "m1"), binding("b", U, "ClusterRole", "m2")], rules=HELDC)
case("confirm/dangling-role", "confirm", [binding("b", U, "Role", "missing", "ns1")], rules=HELDC, namespace="ns1")
case("confirm/bad-ref-kind", "confirm", [role("r", HELDC), binding("b", U, "Thing", "r")], rules=[R(["delete"], [""], ["pods"])])
case("confirm/crb-ns-ignored-role", "confirm", [role("r", HELDC, "ns1"), binding("b", U, "Role", "r")], rules=HELDC, namespace="ns1")
case("confirm/rb-wrong-ns", "confirm", [role("r", HELDC), binding("b", U, "ClusterRole", "r", "ns2")], rules=HELDC, namespace="ns1")
case("confirm/sa", "confirm", [role("r", HELDC), binding("b", [{"kind": "ServiceAccount", "name": "sa", "namespace": "ns1"}], "ClusterRole", "r")],
     rules=[R(["delete"], [""], ["pods"])], user="system:serviceaccount:ns1:sa", groups=["system:serviceaccounts"])
case("confirm/sa-local-ns", "confirm", [role("r", HELDC), binding("b", [{"kind": "ServiceAccount", "name": "sa"}], "ClusterRole", "r", "ns1")],
     rules=[R(["delete"], [""], ["pods"])], user="system:serviceaccount:ns1:sa", namespace="ns1")
case("confirm/missing-two-compact", "confirm", S,
     rules=[R(["get"], ["apps"], ["deployments"]), R(["list"], ["apps"], ["deployments"]), R(["get"], [""], ["secrets"])])
case("confirm/missing-sorted", "confirm", [], rules=[R(["z"], [""], ["zz"]), R(["a"], [""], ["aa"]), R(["get"], urls=["/b", "/a"])])
case("confirm/sub-resource-missing", "confirm", S, rules=[R(["get"], [""], ["pods/exec", "pods/log"])])
case("confirm/names-missing", "confirm", S, rules=[R(["get"], [""], ["pods"], ["a", "b"])])
case("confirm/verb-star-missing", "confirm", S, rules=[R(["*"], ["*"], ["*"], ["x"])])
case("confirm/many-groups-resources", "confirm", [], rules=[R(["get", "list", "watch"], ["", "apps", "batch"], ["a", "b", "c"])])

# --- covers / compact over the same shapes, plus random
for hn, held in HELD.items():
    for wn, want in WANT.items():
        case(f"covers/{hn}/{wn}", "covers", owner=held, rules=want)
for wn, want in WANT.items():
    case(f"compact/{wn}", "compact", rules=want)
case("compact/dup-rules", "compact", rules=[R(["get"], [""], ["pods"]), R(["get"], [""], ["pods"])])
case("compact/same-resource-verbs", "compact", rules=[R(["get"], [""], ["pods"]), R(["list"], [""], ["pods"]), R(["get"], [""], ["services"])])
case("compact/same-verbs-resources", "compact", rules=[R(["get"], [""], ["pods"]), R(["get"], [""], ["services"])])
case("compact/names-not-simple", "compact", rules=[R(["get"], [""], ["pods"], ["a"]), R(["list"], [""], ["pods"], ["a"])])
case("compact/mixed-simple", "compact", rules=[R(["get"], [""], ["pods"]), R(["get"], urls=["/x"]), R(["list"], [""], ["pods"])])
case("compact/multi-group", "compact", rules=[R(["get"], ["a", "b"], ["x"]), R(["list"], ["a", "b"], ["x"])])
case("compact/empty", "compact", rules=[])

rnd = random.Random(11)
verbs = ["get", "list", "watch", "create", "update", "patch", "delete", "*", "bind", "escalate"]
groups = ["", "apps", "batch", "*", RBAC]
resources = ["pods", "pods/log", "deployments", "*", "*/scale", "secrets", "roles", "clusterroles"]
urls = ["/healthz", "/healthz/*", "/*", "*", "/api", "/metrics"]
def rrule():
    if rnd.random() < 0.8:
        r = R(rnd.sample(verbs, rnd.randint(1, 3)), rnd.sample(groups, rnd.randint(1, 2)), rnd.sample(resources, rnd.randint(1, 3)))
        if rnd.random() < 0.25: r["resourceNames"] = rnd.sample(["a", "b", "*"], rnd.randint(1, 2))
        return r
    return R(rnd.sample(verbs, rnd.randint(1, 2)), urls=rnd.sample(urls, rnd.randint(1, 2)))
for i in range(250):
    owner = [rrule() for _ in range(rnd.randint(0, 3))]
    want = [rrule() for _ in range(rnd.randint(1, 3))]
    case(f"covers/rand/{i}", "covers", owner=owner, rules=want)
    case(f"compact/rand/{i}", "compact", rules=want + owner)
    case(f"confirm/rand/{i}", "confirm", [role("r", owner), binding("b", U, "ClusterRole", "r")], rules=want)

# --- binding: user may bind roleRef only with an explicit bind rule
def ref(kind, name, group=RBAC): return {"apiGroup": group, "kind": kind, "name": name}
BIND = {
  "bind-cr-any": [R(["bind"], [RBAC], ["clusterroles"])],
  "bind-cr-named": [R(["bind"], [RBAC], ["clusterroles"], ["view"])],
  "bind-roles-any": [R(["bind"], [RBAC], ["roles"])],
  "bind-roles-named": [R(["bind"], [RBAC], ["roles"], ["r1"])],
  "bind-star": [R(["bind"], [RBAC], ["*"])],
  "bind-all-verbs": [R(["*"], [RBAC], ["clusterroles", "roles"])],
  "bind-wrong-group": [R(["bind"], [""], ["clusterroles"])],
  "bind-group-star": [R(["bind"], ["*"], ["clusterroles"])],
  "bind-get-only": [R(["get"], [RBAC], ["clusterroles"])],
  "bind-escalate-only": [R(["escalate"], [RBAC], ["clusterroles"])],
  "bind-nothing": [],
}
REFS = {
  "cr-view": ref("ClusterRole", "view"),
  "cr-edit": ref("ClusterRole", "edit"),
  "role-r1": ref("Role", "r1"),
  "role-r2": ref("Role", "r2"),
  "thing": ref("Thing", "view"),
  "cr-wrong-group": ref("ClusterRole", "view", ""),
  "cr-empty-name": ref("ClusterRole", ""),
}
for bn, rules in BIND.items():
    for rn, rr in REFS.items():
        for ns in ("", "ns1"):
            sc = [role("r", rules), binding("b", U, "ClusterRole", "r")] if not ns else \
                 [role("r", rules), binding("b", U, "ClusterRole", "r", ns)]
            case(f"binding/{bn}/{rn}/{ns or 'cluster'}", "binding", sc, roleRef=rr, namespace=ns)
case("binding/no-user", "binding", [role("r", BIND["bind-cr-any"]), binding("b", U, "ClusterRole", "r")], roleRef=REFS["cr-view"], noUser=True)
case("binding/ns-scoped-grant", "binding", [role("r", BIND["bind-cr-any"], "ns1"), binding("b", U, "Role", "r", "ns1")], roleRef=REFS["cr-view"], namespace="ns1")
case("binding/ns-scoped-grant-other-ns", "binding", [role("r", BIND["bind-cr-any"], "ns1"), binding("b", U, "Role", "r", "ns1")], roleRef=REFS["cr-view"], namespace="ns2")
case("binding/ns-scoped-grant-cluster", "binding", [role("r", BIND["bind-cr-any"], "ns1"), binding("b", U, "Role", "r", "ns1")], roleRef=REFS["cr-view"], namespace="")
case("binding/group", "binding", [role("r", BIND["bind-cr-any"]), binding("b", G("g1"), "ClusterRole", "r")], roleRef=REFS["cr-view"], groups=["g1"])

# --- roleesc: escalate verb on roles/clusterroles resource requests
ESC = {
  "esc-cr": [R(["escalate"], [RBAC], ["clusterroles"])],
  "esc-roles": [R(["escalate"], [RBAC], ["roles"])],
  "esc-both": [R(["escalate"], [RBAC], ["clusterroles", "roles"])],
  "esc-named": [R(["escalate"], [RBAC], ["clusterroles"], ["view"])],
  "esc-star": [R(["*"], [RBAC], ["*"])],
  "esc-wrong-group": [R(["escalate"], [""], ["clusterroles"])],
  "esc-bind-only": [R(["bind"], [RBAC], ["clusterroles"])],
  "esc-none": [],
}
REQ = {
  "cr-create": dict(apiGroup=RBAC, resource="clusterroles"),
  "cr-update-view": dict(apiGroup=RBAC, resource="clusterroles", name="view"),
  "cr-update-edit": dict(apiGroup=RBAC, resource="clusterroles", name="edit"),
  "roles-create-ns": dict(apiGroup=RBAC, resource="roles", namespace="ns1"),
  "roles-update-ns": dict(apiGroup=RBAC, resource="roles", namespace="ns1", name="r1"),
  "roles-cluster": dict(apiGroup=RBAC, resource="roles"),
  "rolebindings": dict(apiGroup=RBAC, resource="rolebindings", namespace="ns1"),
  "core-roles": dict(apiGroup="", resource="roles"),
  "core-pods": dict(apiGroup="", resource="pods"),
  "nonresource": dict(apiGroup=RBAC, resource="clusterroles", nonResource=True),
  "no-requestinfo": dict(apiGroup=RBAC, resource="clusterroles", noRequestInfo=True),
}
for en, rules in ESC.items():
    for qn, q in REQ.items():
        ns = q.get("namespace", "")
        sc = [role("r", rules), binding("b", U, "ClusterRole", "r")]
        case(f"roleesc/{en}/{qn}", "roleesc", sc, **q)
case("roleesc/no-user", "roleesc", [role("r", ESC["esc-cr"]), binding("b", U, "ClusterRole", "r")], apiGroup=RBAC, resource="clusterroles", noUser=True)

# --- superuser
for gn, groups in {"masters": ["system:masters"], "masters-among": ["a", "system:masters", "b"], "authenticated": ["system:authenticated"],
                   "none": [], "masters-case": ["System:Masters"], "masters-prefix": ["system:masters-x"]}.items():
    case(f"superuser/{gn}", "superuser", groups=groups)
case("superuser/no-user", "superuser", noUser=True, groups=["system:masters"])

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")
