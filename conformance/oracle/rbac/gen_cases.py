#!/usr/bin/env python3
"""Deterministically write cases.json for the RBAC oracle."""
import json, sys, itertools, random

RBAC = "rbac.authorization.k8s.io/v1"
cases = []

def role(name, rules, ns=None):
    kind = "Role" if ns else "ClusterRole"
    md = {"name": name}
    if ns: md["namespace"] = ns
    return kind, {"apiVersion": RBAC, "kind": kind, "metadata": md, "rules": rules}

def binding(name, subjects, ref_kind, ref_name, ns=None):
    kind = "RoleBinding" if ns else "ClusterRoleBinding"
    md = {"name": name}
    if ns: md["namespace"] = ns
    return kind, {"apiVersion": RBAC, "kind": kind, "metadata": md, "subjects": subjects,
                  "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": ref_kind, "name": ref_name}}

def attrs(**kw):
    a = {"user": "u", "uid": "", "groups": [], "extra": {}, "verb": "get", "namespace": "", "apiGroup": "",
         "apiVersion": "v1", "resource": "pods", "subresource": "", "name": "", "path": "", "resourceRequest": True}
    a.update(kw); return a

def case(id, attrs_, roles=(), bindings=()):
    c = {"id": id, "roles": [], "roleBindings": [], "clusterRoles": [], "clusterRoleBindings": [], "attrs": attrs_}
    for kind, obj in list(roles) + list(bindings):
        c[{"Role": "roles", "RoleBinding": "roleBindings", "ClusterRole": "clusterRoles", "ClusterRoleBinding": "clusterRoleBindings"}[kind]].append(obj)
    cases.append(c)

U = [{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": "u"}]

# --- rule matrix: one ClusterRole + binding to user u, many requests
RULES = {
  "verb-get": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods"]},
  "verb-star": {"verbs": ["*"], "apiGroups": [""], "resources": ["pods"]},
  "verb-multi": {"verbs": ["get", "list", "watch"], "apiGroups": [""], "resources": ["pods"]},
  "group-star": {"verbs": ["get"], "apiGroups": ["*"], "resources": ["pods"]},
  "group-apps": {"verbs": ["get"], "apiGroups": ["apps"], "resources": ["deployments"]},
  "group-missing": {"verbs": ["get"], "resources": ["pods"]},
  "group-empty-list": {"verbs": ["get"], "apiGroups": [], "resources": ["pods"]},
  "res-star": {"verbs": ["get"], "apiGroups": ["*"], "resources": ["*"]},
  "res-sub": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods/log"]},
  "res-star-sub": {"verbs": ["get"], "apiGroups": [""], "resources": ["*/log"]},
  "res-sub-star": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods/*"]},
  "res-bare-only": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods"]},
  "res-missing": {"verbs": ["get"], "apiGroups": [""]},
  "res-empty-list": {"verbs": ["get"], "apiGroups": [""], "resources": []},
  "names": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods"], "resourceNames": ["a", "b"]},
  "names-star": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods"], "resourceNames": ["*"]},
  "names-empty-list": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods"], "resourceNames": []},
  "nru-exact": {"verbs": ["get"], "nonResourceURLs": ["/healthz"]},
  "nru-prefix-star": {"verbs": ["get"], "nonResourceURLs": ["/healthz/*"]},
  "nru-star": {"verbs": ["get"], "nonResourceURLs": ["*"]},
  "nru-slash-star": {"verbs": ["get"], "nonResourceURLs": ["/*"]},
  "nru-prefix-nostar": {"verbs": ["get"], "nonResourceURLs": ["/health"]},
  "nru-mid-star": {"verbs": ["get"], "nonResourceURLs": ["/a*/b"]},
  "nru-and-resources": {"verbs": ["get"], "apiGroups": [""], "resources": ["pods"], "nonResourceURLs": ["/healthz"]},
  "nru-verb-star": {"verbs": ["*"], "nonResourceURLs": ["/metrics"]},
  "verb-case": {"verbs": ["GET"], "apiGroups": [""], "resources": ["pods"]},
  "res-case": {"verbs": ["get"], "apiGroups": [""], "resources": ["Pods"]},
  "empty-verbs": {"verbs": [], "apiGroups": [""], "resources": ["pods"]},
}
REQS = {
  "get-pods": attrs(),
  "list-pods": attrs(verb="list"),
  "get-pod-a": attrs(name="a"),
  "get-pod-c": attrs(name="c"),
  "get-pods-ns": attrs(namespace="ns1"),
  "get-pods-log": attrs(subresource="log", name="a"),
  "get-pods-exec": attrs(subresource="exec", name="a"),
  "get-deployments": attrs(apiGroup="apps", resource="deployments", apiVersion="v1"),
  "get-services": attrs(resource="services"),
  "create-pods": attrs(verb="create"),
  "get-Pods": attrs(resource="Pods"),
  "verb-GET": attrs(verb="GET"),
  "get-dep-scale": attrs(apiGroup="apps", resource="deployments", subresource="scale"),
  "nr-healthz": attrs(resourceRequest=False, path="/healthz", resource="", apiVersion=""),
  "nr-healthz-sub": attrs(resourceRequest=False, path="/healthz/ping", resource="", apiVersion=""),
  "nr-health": attrs(resourceRequest=False, path="/health", resource="", apiVersion=""),
  "nr-healthzz": attrs(resourceRequest=False, path="/healthzz", resource="", apiVersion=""),
  "nr-metrics": attrs(resourceRequest=False, path="/metrics", resource="", apiVersion=""),
  "nr-a-x-b": attrs(resourceRequest=False, path="/ax/b", resource="", apiVersion=""),
  "nr-root": attrs(resourceRequest=False, path="/", resource="", apiVersion=""),
  "nr-empty": attrs(resourceRequest=False, path="", resource="", apiVersion=""),
  "nr-post-healthz": attrs(resourceRequest=False, path="/healthz", verb="post", resource="", apiVersion=""),
  "other-user": attrs(user="other"),
}
for rn, rule in RULES.items():
    for qn, q in REQS.items():
        case(f"rule/{rn}/{qn}", q, roles=[role("r", [rule])], bindings=[binding("b", U, "ClusterRole", "r")])

# --- binding / subject / scope scenarios
OKRULE = [{"verbs": ["get"], "apiGroups": [""], "resources": ["pods"]}]
def scenario(id, a, roles=(), bindings=()): case("scn/" + id, a, roles, bindings)
CR = role("r", OKRULE)
for id, subj in {
  "user": U,
  "other-user": [{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": "z"}],
  "user-bad-apigroup": [{"kind": "User", "apiGroup": "x", "name": "u"}],
  "user-no-apigroup": [{"kind": "User", "name": "u"}],
  "group": [{"kind": "Group", "apiGroup": "rbac.authorization.k8s.io", "name": "g1"}],
  "group-other": [{"kind": "Group", "apiGroup": "rbac.authorization.k8s.io", "name": "g9"}],
  "group-no-apigroup": [{"kind": "Group", "name": "g1"}],
  "sa": [{"kind": "ServiceAccount", "name": "sa", "namespace": "ns1"}],
  "sa-no-ns": [{"kind": "ServiceAccount", "name": "sa"}],
  "sa-wrong-ns": [{"kind": "ServiceAccount", "name": "sa", "namespace": "ns2"}],
  "sa-apigroup": [{"kind": "ServiceAccount", "apiGroup": "", "name": "sa", "namespace": "ns1"}],
  "unknown-kind": [{"kind": "Thing", "name": "u"}],
  "empty-subjects": [],
  "multi-first-miss": [{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": "z"}, {"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": "u"}],
}.items():
    for who, ua in {"user": attrs(user="u", groups=["g1"]),
                    "sa": attrs(user="system:serviceaccount:ns1:sa", groups=["system:serviceaccounts", "system:serviceaccounts:ns1", "system:authenticated"]),
                    "anon": attrs(user="system:anonymous", groups=["system:unauthenticated"])}.items():
        scenario(f"crb/{id}/{who}", ua, [CR], [binding("b", subj, "ClusterRole", "r")])
        scenario(f"rb-role/{id}/{who}", dict(ua, namespace="ns1"), [role("r", OKRULE, "ns1")], [binding("b", subj, "Role", "r", "ns1")])
        scenario(f"rb-clusterrole/{id}/{who}", dict(ua, namespace="ns1"), [CR], [binding("b", subj, "ClusterRole", "r", "ns1")])
scenario("rb-other-ns", attrs(namespace="ns2"), [CR], [binding("b", U, "ClusterRole", "r", "ns1")])
scenario("rb-clusterwide-request", attrs(namespace=""), [CR], [binding("b", U, "ClusterRole", "r", "ns1")])
scenario("crb-namespaced-request", attrs(namespace="ns1"), [CR], [binding("b", U, "ClusterRole", "r")])
scenario("dangling-clusterrole", attrs(), [], [binding("b", U, "ClusterRole", "missing")])
scenario("dangling-role", attrs(namespace="ns1"), [], [binding("b", U, "Role", "missing", "ns1")])
scenario("dangling-then-ok", attrs(), [CR], [binding("a", U, "ClusterRole", "missing"), binding("b", U, "ClusterRole", "r")])
scenario("two-dangling", attrs(), [], [binding("a", U, "ClusterRole", "m1"), binding("b", U, "ClusterRole", "m2")])
scenario("bad-ref-kind", attrs(), [CR], [binding("b", U, "Thing", "r")])
scenario("role-ref-clusterrole-kind-in-crb-role", attrs(), [role("r", OKRULE, "ns1")], [binding("b", U, "Role", "r")])
scenario("rb-ref-role-wrong-ns", attrs(namespace="ns1"), [role("r", OKRULE, "ns2")], [binding("b", U, "Role", "r", "ns1")])
scenario("no-bindings", attrs(), [CR], [])
scenario("deny-reason-empty", attrs(verb="delete"), [CR], [binding("b", U, "ClusterRole", "r")])
scenario("second-rule-allows", attrs(resource="services"), [role("r", OKRULE + [{"verbs": ["get"], "apiGroups": [""], "resources": ["services"]}])], [binding("b", U, "ClusterRole", "r")])
scenario("rb-and-crb-both", attrs(namespace="ns1"), [CR, role("r2", [{"verbs": ["*"], "apiGroups": ["*"], "resources": ["*"]}], "ns1")],
         [binding("b1", U, "ClusterRole", "r"), binding("b2", U, "Role", "r2", "ns1")])
scenario("crb-checked-before-rb", attrs(namespace="ns1"), [CR, role("r2", OKRULE, "ns1")],
         [binding("b1", U, "ClusterRole", "r"), binding("b2", U, "Role", "r2", "ns1")])
scenario("quote-escape-name", attrs(), [role("r\"q", OKRULE)], [binding("b\"q", [{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": "u"}], "ClusterRole", "r\"q")])
scenario("unicode-names", attrs(user="ü"), [role("rü", OKRULE)], [binding("bü", [{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": "ü"}], "ClusterRole", "rü")])
scenario("sa-subject-reason", attrs(user="system:serviceaccount:ns1:sa", groups=["system:serviceaccounts"]), [CR], [binding("b", [{"kind": "ServiceAccount", "name": "sa", "namespace": "ns1"}], "ClusterRole", "r")])
scenario("group-subject-reason", attrs(groups=["g1"]), [CR], [binding("b", [{"kind": "Group", "apiGroup": "rbac.authorization.k8s.io", "name": "g1"}], "ClusterRole", "r")])
scenario("rb-reason-ns", attrs(namespace="ns1"), [CR], [binding("b", U, "ClusterRole", "r", "ns1")])
scenario("user-with-groups-none", attrs(groups=[]), [CR], [binding("b", [{"kind": "Group", "apiGroup": "rbac.authorization.k8s.io", "name": ""}], "ClusterRole", "r")])
scenario("sa-name-with-colons", attrs(user="system:serviceaccount:ns1:a:b"), [CR], [binding("b", [{"kind": "ServiceAccount", "name": "a:b", "namespace": "ns1"}], "ClusterRole", "r")])

# --- seeded random single-rule matrix
rnd = random.Random(7)
verbs = ["get", "list", "watch", "create", "update", "patch", "delete", "*", "proxy"]
groups = ["", "apps", "batch", "*", "rbac.authorization.k8s.io"]
resources = ["pods", "pods/log", "pods/exec", "deployments", "deployments/scale", "*", "*/scale", "secrets", "nodes", "nodes/proxy"]
urls = ["/healthz", "/healthz/*", "/*", "*", "/api", "/api/*", "/metrics", "/version"]
for i in range(150):
    rule = {"verbs": rnd.sample(verbs, rnd.randint(1, 3))}
    if rnd.random() < 0.75:
        rule["apiGroups"] = rnd.sample(groups, rnd.randint(1, 2))
        rule["resources"] = rnd.sample(resources, rnd.randint(1, 3))
        if rnd.random() < 0.3: rule["resourceNames"] = rnd.sample(["a", "b", "*"], rnd.randint(1, 2))
    else:
        rule["nonResourceURLs"] = rnd.sample(urls, rnd.randint(1, 2))
    if rnd.random() < 0.5:
        res = rnd.choice(resources)
        r, _, s = res.partition("/")
        a = attrs(verb=rnd.choice(verbs[:-2]), apiGroup=rnd.choice(groups[:3]), resource=r if r != "*" else "pods",
                  subresource=s if s != "*" else "log", name=rnd.choice(["", "a", "c"]), namespace=rnd.choice(["", "ns1"]))
    else:
        a = attrs(resourceRequest=False, resource="", apiVersion="", verb=rnd.choice(["get", "post"]), path=rnd.choice(["/healthz", "/healthz/x", "/api", "/api/v1", "/metrics", "/", "/version"]))
    case(f"rand/{i}", a, roles=[role("r", [rule])], bindings=[binding("b", U, "ClusterRole", "r")])

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")
