#!/usr/bin/env python3
"""Write cases.json for the admission oracle. Deterministic (seeded).

Hand-written cases follow the upstream *_test.go of each plugin; the `rules`
matrix is a seeded sample of the Matcher input space.
"""
import itertools, json, random, sys

rng = random.Random(20260514)
cases = []


def add(plugin, name, **kw):
    cases.append({"id": f"{plugin}/{name}", "plugin": plugin, **kw})


# ---------------------------------------------------------------- rules.Matcher
# rules_test.go: TestGroup, TestVersion, TestOperation, TestResource, TestScope.
OPS = ["CREATE", "UPDATE", "DELETE", "CONNECT"]


def rule(ops=("*",), groups=("*",), versions=("*",), resources=("*",), scope=None):
    r = {"operations": list(ops), "apiGroups": list(groups), "apiVersions": list(versions),
         "resources": list(resources)}
    if scope is not None:
        r["scope"] = scope
    return r


def attr_kw(group="", version="v1", resource="pods", subresource="", namespace="ns", operation="CREATE"):
    return {"group": group, "version": version, "resource": resource, "subresource": subresource,
            "namespace": namespace, "operation": operation}


n = 0
def radd(r, **a):
    global n
    add("rules", f"{n:04d}", rule=r, **attr_kw(**a))
    n += 1

# TestGroup / TestVersion
for groups, g in [(["*"], "g1"), (["g1", "g2"], "g1"), (["g1", "g2"], "g2"), (["g1", "g2"], "g3"), ([], "g1"), ([""], "")]:
    radd(rule(groups=groups), group=g)
for versions, v in [(["*"], "v1"), (["v1", "v2"], "v1"), (["v1", "v2"], "v3"), ([], "v1")]:
    radd(rule(versions=versions), version=v)
# TestOperation
for ops in (["*"], ["CREATE"], ["CREATE", "UPDATE"], ["DELETE"], ["CONNECT"], [], ["*", "CREATE"]):
    for o in OPS:
        radd(rule(ops=ops), operation=o)
# TestResource
for resources in (["*"], ["r"], ["r/*"], ["r/*", "r2"], ["*/proxy", "*/exec"], ["*/*"], ["r/sub"], ["*/status"], [], ["r2", "*"]):
    for res, sub in [("r", ""), ("r", "sub"), ("r2", ""), ("r2", "exec"), ("r", "proxy"), ("r", "status"), ("x", "exec")]:
        radd(rule(resources=resources), resource=res, subresource=sub)
# TestScope, including the namespaces resource being cluster-scoped.
for scope in (None, "*", "Namespaced", "Cluster", "Bogus", "", "namespaced"):
    for res, ns in [("pods", "ns"), ("pods", ""), ("namespaces", "ns"), ("namespaces", ""), ("nodes", "")]:
        radd(rule(scope=scope), resource=res, namespace=ns)
# `namespaces` in a non-core group or version is a different resource.
for scope in ("Namespaced", "Cluster"):
    radd(rule(scope=scope), resource="namespaces", group="example.com", namespace="ns")
    radd(rule(scope=scope), resource="namespaces", version="v2", namespace="ns")
    radd(rule(scope=scope), resource="namespaces", subresource="status", namespace="ns")

GROUPS = ["*", "", "apps", "g1"]
VERSIONS = ["*", "v1", "v2", "v1beta1"]
RESOURCES = ["*", "pods", "pods/*", "*/status", "*/*", "pods/status", "namespaces", "deployments/scale", "*/exec", "nodes"]
SCOPES = [None, None, "*", "Namespaced", "Cluster", "Bogus"]
for _ in range(700):
    r = rule(
        ops=rng.sample(OPS + ["*"], rng.randint(1, 3)),
        groups=rng.sample(GROUPS, rng.randint(1, 2)),
        versions=rng.sample(VERSIONS, rng.randint(1, 2)),
        resources=rng.sample(RESOURCES, rng.randint(1, 3)),
        scope=rng.choice(SCOPES),
    )
    radd(r, group=rng.choice(["", "apps", "g1"]), version=rng.choice(["v1", "v2", "v1beta1"]),
         resource=rng.choice(["pods", "namespaces", "deployments", "nodes"]),
         subresource=rng.choice(["", "", "status", "exec", "scale"]),
         namespace=rng.choice(["", "ns1"]), operation=rng.choice(OPS))

# ------------------------------------------------- object.MatchObjectSelector
# object/matcher_test.go TestMatchObjectSelector, plus selector forms it omits.
def obj(labels=None):
    m = {"name": "p"}
    if labels is not None:
        m["labels"] = labels
    return {"apiVersion": "v1", "kind": "Pod", "metadata": m}

def me(key, op, values=None):
    e = {"key": key, "operator": op}
    if values is not None:
        e["values"] = values
    return e

# A nil selector is not generated: `LabelSelectorAsSelector(nil)` is
# `labels.Nothing()`, but a webhook configuration never reaches the matcher with
# one (`SetDefaults_*Webhook` in admissionregistration/v1/defaults.go turns a
# nil objectSelector into `{}`), and the Rust matcher takes `None` as that
# already-defaulted empty selector.
SELS = {
    "empty": {},
    "labels_ab": {"matchLabels": {"a": "b"}},
    "labels_two": {"matchLabels": {"a": "b", "c": "d"}},
    "in": {"matchExpressions": [me("a", "In", ["b", "x"])]},
    "notin": {"matchExpressions": [me("a", "NotIn", ["b"])]},
    "exists": {"matchExpressions": [me("a", "Exists")]},
    "dnotexist": {"matchExpressions": [me("a", "DoesNotExist")]},
    "mixed": {"matchLabels": {"a": "b"}, "matchExpressions": [me("c", "Exists")]},
    "empty_exprs": {"matchExpressions": []},
    "bad_op": {"matchExpressions": [me("a", "Gt", ["1"])]},
    "bad_op2": {"matchExpressions": [me("a", "Bogus", ["1"])]},
    "in_no_values": {"matchExpressions": [me("a", "In", [])]},
    "exists_with_values": {"matchExpressions": [me("a", "Exists", ["b"])]},
    "bad_key": {"matchExpressions": [me("a b", "Exists")]},
    "bad_label_key": {"matchLabels": {"-a": "b"}},
    "bad_label_value": {"matchLabels": {"a": "b c"}},
    "empty_value": {"matchLabels": {"a": ""}},
}
OBJS = {
    "ab": obj({"a": "b"}),
    "abcd": obj({"a": "b", "c": "d"}),
    "ax": obj({"a": "x"}),
    "other": obj({"z": "1"}),
    "nolabels": obj(),
    "emptylabels": obj({}),
    "null": None,
}
for (sn, sel), (on, o), (pn, old) in itertools.product(SELS.items(), OBJS.items(), [("", None), ("old_ab", OBJS["ab"]), ("old_other", OBJS["other"])]):
    # Old objects only exist on UPDATE/DELETE; keep the matrix to a useful size.
    if pn and on not in ("other", "null", "nolabels"):
        continue
    add("objectselector", f"{sn}/{on}/{pn or 'noold'}", selector=sel, object=o, oldObject=old,
        operation="UPDATE" if pn else "CREATE", resource="pods", kind="Pod", namespace="ns")

# ---------------------------------------------------- DefaultTolerationSeconds
def tol(key=None, op=None, value=None, effect=None, secs=None):
    t = {}
    if key is not None: t["key"] = key
    if op is not None: t["operator"] = op
    if value is not None: t["value"] = value
    if effect is not None: t["effect"] = effect
    if secs is not None: t["tolerationSeconds"] = secs
    return t

def pod(tolerations=None, **spec):
    s = {"containers": [{"name": "c", "image": "busybox"}], **spec}
    if tolerations is not None:
        s["tolerations"] = tolerations
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "ns"}, "spec": s}

NR, UR = "node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"
DTS = {
    "none": None,
    "empty": [],
    "unrelated": [tol("foo", "Exists", effect="NoSchedule")],
    "not_ready_noexecute": [tol(NR, "Exists", effect="NoExecute", secs=60)],
    "unreachable_noexecute": [tol(UR, "Exists", effect="NoExecute", secs=60)],
    "both": [tol(NR, "Exists", effect="NoExecute"), tol(UR, "Exists", effect="NoExecute")],
    "not_ready_noschedule": [tol(NR, "Exists", effect="NoSchedule")],
    "not_ready_no_effect": [tol(NR, "Exists")],
    "empty_key_exists": [tol("", "Exists")],
    "empty_key_noexecute": [tol("", "Exists", effect="NoExecute")],
    "empty_key_noschedule": [tol("", "Exists", effect="NoSchedule")],
    "equal_op_value": [tol(NR, "Equal", "x", "NoExecute")],
    "equal_key_other_effect": [tol(NR, "Equal", "x", "PreferNoSchedule")],
    "wildcard_effect_unrelated_key": [tol("foo", "Exists")],
    "unreachable_noschedule": [tol(UR, "Exists", effect="NoSchedule")],
    "not_ready_noexecute_plus_unrelated": [tol(NR, "Exists", effect="NoExecute"), tol("foo", "Exists", effect="NoSchedule")],
    "many": [tol("a", "Exists", effect="NoSchedule"), tol("b", "Equal", "v", "NoExecute"), tol(UR, "Exists", effect="NoExecute", secs=5)],
}
for name, ts in DTS.items():
    add("defaulttolerationseconds", name, object=pod(ts), resource="pods", kind="Pod", namespace="ns", operation="CREATE")
add("defaulttolerationseconds", "update", object=pod(None), resource="pods", kind="Pod", namespace="ns", operation="UPDATE")

# ------------------------------------------------------ TaintNodesByCondition
def node(taints=None, **spec):
    s = dict(spec)
    if taints is not None:
        s["taints"] = taints
    return {"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"}, "spec": s}

def taint(key, effect, value=None):
    t = {"key": key, "effect": effect}
    if value is not None: t["value"] = value
    return t

NT = {
    "none": None,
    "empty": [],
    "not_ready_noschedule": [taint(NR, "NoSchedule")],
    "not_ready_noschedule_value": [taint(NR, "NoSchedule", "x")],
    "not_ready_noexecute": [taint(NR, "NoExecute")],
    "unreachable_noschedule": [taint(UR, "NoSchedule")],
    "unrelated": [taint("foo", "NoSchedule", "bar")],
    "both_effects": [taint(NR, "NoExecute"), taint(NR, "NoSchedule")],
    "other_then_not_ready": [taint("foo", "NoSchedule"), taint(NR, "NoSchedule")],
}
for name, ts in NT.items():
    add("nodetaint", name, object=node(ts), resource="nodes", kind="Node", namespace="", operation="CREATE")
add("nodetaint", "with_unschedulable", object=node(None, unschedulable=True, podCIDR="10.0.0.0/24"), resource="nodes", kind="Node", operation="CREATE")

# -------------------------------------------------------------- AlwaysPullImages
def apod(init=(), cont=(), eph=(), vols=()):
    def ctr(i, spec):
        name, image, pol = spec
        c = {"name": f"{name}{i}", "image": image}
        if pol is not None: c["imagePullPolicy"] = pol
        return c
    s = {"containers": [ctr(i, x) for i, x in enumerate(cont)]}
    if init: s["initContainers"] = [ctr(i, x) for i, x in enumerate(init)]
    if eph: s["ephemeralContainers"] = [ctr(i, x) for i, x in enumerate(eph)]
    if vols:
        s["volumes"] = [{"name": f"v{i}", "image": ({"reference": ref, **({"pullPolicy": p} if p else {})})}
                        if ref else {"name": f"v{i}", "emptyDir": {}} for i, (ref, p) in enumerate(vols)]
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "ns"}, "spec": s}

A, N, I = "Always", "Never", "IfNotPresent"
AP = {
    "always": apod(cont=[("c", "a", A)]),
    "never": apod(cont=[("c", "a", N)]),
    "ifnotpresent": apod(cont=[("c", "a", I)]),
    "unset": apod(cont=[("c", "a", None)]),
    "mixed_containers": apod(cont=[("c", "a", N), ("c", "b", A), ("c", "d", I)]),
    "init_bad": apod(init=[("i", "a", N)], cont=[("c", "a", A)]),
    "init_and_regular_bad": apod(init=[("i", "a", I), ("i", "b", None)], cont=[("c", "a", N)]),
    "ephemeral_bad": apod(cont=[("c", "a", A)], eph=[("e", "x", I)]),
    "all_three_bad": apod(init=[("i", "a", N)], cont=[("c", "a", N)], eph=[("e", "x", N)]),
    "volume_image_bad": apod(cont=[("c", "a", A)], vols=[("img:1", I)]),
    "volume_image_unset": apod(cont=[("c", "a", A)], vols=[("img:1", None)]),
    "volume_image_ok": apod(cont=[("c", "a", A)], vols=[("img:1", A)]),
    "volume_mixed": apod(cont=[("c", "a", A)], vols=[(None, None), ("img:1", N), ("img:2", A)]),
    "everything_bad": apod(init=[("i", "a", N)], cont=[("c", "a", I)], eph=[("e", "x", None)], vols=[("img", N)]),
    "duplicate_messages": apod(cont=[("c", "a", N), ("c", "a", N)]),
}
for name, p in AP.items():
    add("alwayspullimages", f"create/{name}", object=p, resource="pods", kind="Pod", namespace="ns", operation="CREATE")
# TestUpdatePod: an update that adds no new image is ignored, one that does is not.
base = apod(cont=[("c", "a", N)], init=[("i", "b", I)])
add("alwayspullimages", "update/same_images", object=base, oldObject=base, resource="pods", kind="Pod", namespace="ns", operation="UPDATE")
add("alwayspullimages", "update/new_image", object=apod(cont=[("c", "a2", N)], init=[("i", "b", I)]), oldObject=base, resource="pods", kind="Pod", namespace="ns", operation="UPDATE")
add("alwayspullimages", "update/fewer_images", object=apod(cont=[("c", "a", N)]), oldObject=base, resource="pods", kind="Pod", namespace="ns", operation="UPDATE")
add("alwayspullimages", "update/new_ephemeral_image", object=apod(cont=[("c", "a", N)], init=[("i", "b", I)], eph=[("e", "dbg", N)]), oldObject=base, resource="pods", kind="Pod", namespace="ns", operation="UPDATE")
add("alwayspullimages", "update/no_old_object", object=base, resource="pods", kind="Pod", namespace="ns", operation="UPDATE")
add("alwayspullimages", "update/volume_image_not_counted", object=apod(cont=[("c", "a", N)], init=[("i", "b", I)], vols=[("new:img", N)]), oldObject=base, resource="pods", kind="Pod", namespace="ns", operation="UPDATE")

# ---------------------------------------- LimitPodHardAntiAffinityTopology
def aff(required=None, preferred=None):
    a = {}
    if required is not None: a["requiredDuringSchedulingIgnoredDuringExecution"] = required
    if preferred is not None: a["preferredDuringSchedulingIgnoredDuringExecution"] = preferred
    return a

def term(key):
    return {"labelSelector": {"matchLabels": {"app": "x"}}, "topologyKey": key}

def apod2(anti=None, pod_aff=None, name="p"):
    affinity = {}
    if anti is not None: affinity["podAntiAffinity"] = anti
    if pod_aff is not None: affinity["podAffinity"] = pod_aff
    spec = {"containers": [{"name": "c", "image": "i"}]}
    if affinity: spec["affinity"] = affinity
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "ns"}, "spec": spec}

H, Z = "kubernetes.io/hostname", "topology.kubernetes.io/zone"
AA = {
    "no_affinity": apod2(),
    "hostname": apod2(aff([term(H)])),
    "zone": apod2(aff([term(Z)])),
    "empty_key": apod2(aff([term("")])),
    "second_term_bad": apod2(aff([term(H), term(Z)])),
    "first_bad_second_other": apod2(aff([term(Z), term("x")])),
    "preferred_zone_ok": apod2(aff(None, [{"weight": 1, "podAffinityTerm": term(Z)}])),
    "required_empty": apod2(aff([])),
    "pod_affinity_zone_ok": apod2(None, aff([term(Z)])),
    "anti_empty": apod2({}),
    "generate_name_only": {**apod2(aff([term(Z)])), "metadata": {"generateName": "gen-", "namespace": "ns"}},
}
for name, p in AA.items():
    add("antiaffinity", name, object=p, resource="pods", kind="Pod", namespace="ns", operation="CREATE")
add("antiaffinity", "update_zone", object=AA["zone"], oldObject=AA["hostname"], resource="pods", kind="Pod", namespace="ns", operation="UPDATE")

# ------------------------------------------------------- DenyServiceExternalIPs
def svc(ips=None, name="s"):
    s = {"ports": [{"port": 80}]}
    if ips is not None: s["externalIPs"] = ips
    return {"apiVersion": "v1", "kind": "Service", "metadata": {"name": name, "namespace": "ns"}, "spec": s}

EI = [
    ("create_none", "CREATE", svc(), None),
    ("create_empty", "CREATE", svc([]), None),
    ("create_ip", "CREATE", svc(["1.2.3.4"]), None),
    ("update_same", "UPDATE", svc(["1.2.3.4"]), svc(["1.2.3.4"])),
    ("update_subset", "UPDATE", svc(["1.2.3.4"]), svc(["1.2.3.4", "5.6.7.8"])),
    ("update_reordered", "UPDATE", svc(["5.6.7.8", "1.2.3.4"]), svc(["1.2.3.4", "5.6.7.8"])),
    ("update_added", "UPDATE", svc(["1.2.3.4", "9.9.9.9"]), svc(["1.2.3.4"])),
    ("update_none_to_ip", "UPDATE", svc(["1.2.3.4"]), svc()),
    ("update_ip_to_none", "UPDATE", svc(), svc(["1.2.3.4"])),
    ("update_duplicate_ip", "UPDATE", svc(["1.2.3.4", "1.2.3.4"]), svc(["1.2.3.4"])),
    ("update_no_old", "UPDATE", svc(["1.2.3.4"]), None),
    ("generate_name_only", "CREATE", {**svc(["1.2.3.4"]), "metadata": {"generateName": "g-", "namespace": "ns"}}, None),
    ("nameless", "CREATE", {**svc(["1.2.3.4"]), "metadata": {"namespace": "ns"}}, None),
]
for name, o, new, old in EI:
    add("denyserviceexternalips", name, object=new, oldObject=old, resource="services", kind="Service", namespace="ns", operation=o)

# ------------------------------------------------------------------ LimitRanger
def lr(*items):
    return {"apiVersion": "v1", "kind": "LimitRange", "metadata": {"name": "lr", "namespace": "ns"}, "spec": {"limits": list(items)}}

def item(t, **kw):
    return {"type": t, **kw}

def rl(**kw):
    return {k.replace("_", "-") if k.startswith("ephemeral") else k: v for k, v in kw.items()}

def lpod(containers, init=()):
    def c(i, kind, res):
        r = {"name": f"{kind}{i}", "image": "i"}
        if res is not None: r["resources"] = res
        return r
    s = {"containers": [c(i, "c", r) for i, r in enumerate(containers)]}
    if init: s["initContainers"] = [c(i, "i", r) for i, r in enumerate(init)]
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "ns"}, "spec": s}

R = lambda req=None, lim=None: {k: v for k, v in (("requests", req), ("limits", lim)) if v is not None}
LP = {
    # default/defaultRequest (TestLimitRangerAdmitPod + admission_test.go helpers)
    "defaults_empty": (lr(item("Container", default={"cpu": "500m", "memory": "100Mi"}, defaultRequest={"cpu": "100m", "memory": "50Mi"})), lpod([R()])),
    "defaults_no_resources": (lr(item("Container", default={"cpu": "500m"}, defaultRequest={"cpu": "100m"})), lpod([None])),
    "defaults_keep_set": (lr(item("Container", default={"cpu": "500m", "memory": "100Mi"}, defaultRequest={"cpu": "100m", "memory": "50Mi"})), lpod([R({"cpu": "200m"}, {"memory": "1Gi"})])),
    "default_only_request_follows": (lr(item("Container", default={"cpu": "500m"})), lpod([R()])),
    "default_request_only": (lr(item("Container", defaultRequest={"cpu": "100m"})), lpod([R()])),
    "two_containers": (lr(item("Container", default={"cpu": "1"}, defaultRequest={"cpu": "100m"})), lpod([R(), R({"cpu": "50m"})])),
    "init_container_defaults": (lr(item("Container", default={"cpu": "1"}, defaultRequest={"cpu": "100m"})), lpod([R()], init=[R()])),
    "pod_type_defaults_ignored": (lr(item("Pod", default={"cpu": "1"}, defaultRequest={"cpu": "100m"})), lpod([R()])),
    # min / max / ratio, container
    "min_ok": (lr(item("Container", min={"cpu": "100m"})), lpod([R({"cpu": "200m"}, {"cpu": "400m"})])),
    "min_request_below": (lr(item("Container", min={"cpu": "100m"})), lpod([R({"cpu": "50m"}, {"cpu": "400m"})])),
    "min_limit_below": (lr(item("Container", min={"cpu": "100m"})), lpod([R({"cpu": "200m"}, {"cpu": "50m"})])),
    "min_no_request": (lr(item("Container", min={"cpu": "100m"})), lpod([R(None, {"cpu": "200m"})])),
    "min_no_limit": (lr(item("Container", min={"cpu": "100m"})), lpod([R({"cpu": "200m"})])),
    "min_nothing": (lr(item("Container", min={"cpu": "100m"})), lpod([R()])),
    "max_ok": (lr(item("Container", max={"memory": "1Gi"})), lpod([R({"memory": "512Mi"}, {"memory": "1Gi"})])),
    "max_limit_above": (lr(item("Container", max={"memory": "1Gi"})), lpod([R({"memory": "512Mi"}, {"memory": "2Gi"})])),
    "max_request_above": (lr(item("Container", max={"memory": "1Gi"})), lpod([R({"memory": "2Gi"}, {"memory": "2Gi"})])),
    "max_no_limit": (lr(item("Container", max={"memory": "1Gi"})), lpod([R({"memory": "512Mi"})])),
    "max_no_request_has_limit": (lr(item("Container", max={"memory": "1Gi"})), lpod([R(None, {"memory": "512Mi"})])),
    "max_nothing": (lr(item("Container", max={"memory": "1Gi"})), lpod([R()])),
    "max_defaulted_then_checked": (lr(item("Container", max={"cpu": "500m"}, default={"cpu": "1"}, defaultRequest={"cpu": "100m"})), lpod([R()])),
    "ratio_ok": (lr(item("Container", maxLimitRequestRatio={"cpu": "4"})), lpod([R({"cpu": "100m"}, {"cpu": "400m"})])),
    "ratio_exceeded": (lr(item("Container", maxLimitRequestRatio={"cpu": "2"})), lpod([R({"cpu": "100m"}, {"cpu": "400m"})])),
    "ratio_no_request": (lr(item("Container", maxLimitRequestRatio={"cpu": "2"})), lpod([R(None, {"cpu": "400m"})])),
    "ratio_no_limit": (lr(item("Container", maxLimitRequestRatio={"cpu": "2"})), lpod([R({"cpu": "100m"})])),
    "ratio_zero_request": (lr(item("Container", maxLimitRequestRatio={"cpu": "2"})), lpod([R({"cpu": "0"}, {"cpu": "400m"})])),
    "init_container_min": (lr(item("Container", min={"cpu": "100m"})), lpod([R({"cpu": "200m"}, {"cpu": "200m"})], init=[R({"cpu": "10m"}, {"cpu": "200m"})])),
    "init_container_max": (lr(item("Container", max={"cpu": "100m"})), lpod([R({"cpu": "10m"}, {"cpu": "10m"})], init=[R({"cpu": "10m"}, {"cpu": "200m"})])),
    "two_containers_one_bad": (lr(item("Container", max={"cpu": "100m"})), lpod([R({"cpu": "10m"}, {"cpu": "10m"}), R({"cpu": "10m"}, {"cpu": "500m"})])),
    # Pod type: sums over containers, init containers take the max
    "pod_max_ok": (lr(item("Pod", max={"cpu": "1"})), lpod([R({"cpu": "300m"}, {"cpu": "400m"}), R({"cpu": "300m"}, {"cpu": "400m"})])),
    "pod_max_sum_exceeded": (lr(item("Pod", max={"cpu": "1"})), lpod([R({"cpu": "600m"}, {"cpu": "600m"}), R({"cpu": "600m"}, {"cpu": "600m"})])),
    "pod_max_limits_exceeded": (lr(item("Pod", max={"cpu": "1"})), lpod([R({"cpu": "100m"}, {"cpu": "600m"}), R({"cpu": "100m"}, {"cpu": "600m"})])),
    "pod_min_ok": (lr(item("Pod", min={"cpu": "100m"})), lpod([R({"cpu": "60m"}, {"cpu": "60m"}), R({"cpu": "60m"}, {"cpu": "60m"})])),
    "pod_min_below": (lr(item("Pod", min={"cpu": "500m"})), lpod([R({"cpu": "60m"}, {"cpu": "60m"}), R({"cpu": "60m"}, {"cpu": "60m"})])),
    "pod_init_dominates_max": (lr(item("Pod", max={"cpu": "1"})), lpod([R({"cpu": "100m"}, {"cpu": "100m"})], init=[R({"cpu": "2"}, {"cpu": "2"})])),
    "pod_ratio": (lr(item("Pod", maxLimitRequestRatio={"cpu": "2"})), lpod([R({"cpu": "100m"}, {"cpu": "500m"})])),
    "pod_memory_max": (lr(item("Pod", max={"memory": "1Gi"})), lpod([R({"memory": "600Mi"}, {"memory": "600Mi"}), R({"memory": "600Mi"}, {"memory": "600Mi"})])),
    # Several violations at once; messages are compared sorted.
    "container_two_violations": (lr(item("Container", min={"cpu": "100m"}, max={"cpu": "200m"})), lpod([R({"cpu": "50m"}, {"cpu": "500m"})])),
    "pvc_item_ignored_for_pods": (lr(item("PersistentVolumeClaim", min={"storage": "1Gi"})), lpod([R()])),
    "extended_resource_max": (lr(item("Container", max={"example.com/foo": "2"})), lpod([R({"example.com/foo": "3"}, {"example.com/foo": "3"})])),
    "storage_min": (lr(item("Container", min={"ephemeral-storage": "1Gi"})), lpod([R({"ephemeral-storage": "500Mi"}, {"ephemeral-storage": "2Gi"})])),
    "fractional_cpu_vs_memory_units": (lr(item("Container", max={"memory": "1G"})), lpod([R({"memory": "1000M"}, {"memory": "1G"})])),
}
for name, (l, p) in LP.items():
    add("limitranger.pod", name, limitRange=l, object=p, resource="pods", kind="Pod", namespace="ns", operation="CREATE")

def pvc(storage=None, extra=None):
    req = {}
    if storage is not None: req["storage"] = storage
    if extra: req.update(extra)
    return {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "c", "namespace": "ns"},
            "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": req}}}

PV = {
    "within": (lr(item("PersistentVolumeClaim", min={"storage": "1Gi"}, max={"storage": "10Gi"})), pvc("5Gi")),
    "below_min": (lr(item("PersistentVolumeClaim", min={"storage": "1Gi"})), pvc("500Mi")),
    "above_max": (lr(item("PersistentVolumeClaim", max={"storage": "10Gi"})), pvc("20Gi")),
    "equal_min_max": (lr(item("PersistentVolumeClaim", min={"storage": "1Gi"}, max={"storage": "1Gi"})), pvc("1Gi")),
    "no_request_min": (lr(item("PersistentVolumeClaim", min={"storage": "1Gi"})), pvc()),
    "no_request_max": (lr(item("PersistentVolumeClaim", max={"storage": "1Gi"})), pvc()),
    "both_violated": (lr(item("PersistentVolumeClaim", min={"storage": "1Gi"}, max={"storage": "2Gi"})), pvc("500Mi")),
    "two_items": (lr(item("PersistentVolumeClaim", min={"storage": "1Gi"}), item("PersistentVolumeClaim", max={"storage": "2Gi"})), pvc("5Gi")),
    "container_item_ignored": (lr(item("Container", max={"storage": "1Gi"})), pvc("5Gi")),
    "pod_item_ignored": (lr(item("Pod", min={"storage": "10Gi"})), pvc("1Gi")),
    "other_resource_missing": (lr(item("PersistentVolumeClaim", min={"example.com/x": "1"})), pvc("1Gi")),
    "decimal_si": (lr(item("PersistentVolumeClaim", max={"storage": "1G"})), pvc("1Gi")),
    "milli": (lr(item("PersistentVolumeClaim", min={"storage": "1500m"})), pvc("1")),
}
for name, (l, c) in PV.items():
    add("limitranger.pvc", name, limitRange=l, object=c, resource="persistentvolumeclaims", kind="PersistentVolumeClaim", namespace="ns", operation="CREATE")

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
open(sys.argv[1], "a").write("\n")
