#!/usr/bin/env python3
"""Deterministic corpus for the aggregator oracle: python3 gen_cases.py cases.json

Kinds (see oracle.go): strategy, available, resolve, sorted, autoreg.
Hand-written edge cases come from the upstream tests (remote_available_controller_test.go
TestSync, proxy_test.go TestResolve, autoregister_controller_test.go) and from
reading validation.go; seeded ones combine the validated fields.
"""
import base64, itertools, json, random, sys

AR = "apiregistration.k8s.io/v1"
cases = []


def apisvc(name, group=None, version=None, gpm=1000, vp=10, svc="default", ca=None,
           insecure=None, labels=None, status=None, uid=None, extra_meta=None):
    g, v = (group, version)
    if g is None or v is None:
        v, _, g = name.partition(".")
    spec = {"group": g, "version": v, "groupPriorityMinimum": gpm, "versionPriority": vp}
    if svc == "default":
        svc = {"namespace": "foo", "name": "bar", "port": 1234}
    if svc is not None:
        spec["service"] = svc
    if ca is not None:
        spec["caBundle"] = ca
    if insecure is not None:
        spec["insecureSkipTLSVerify"] = insecure
    meta = {"name": name}
    if labels:
        meta["labels"] = labels
    if uid:
        meta["uid"] = uid
    if extra_meta:
        meta.update(extra_meta)
    o = {"apiVersion": AR, "kind": "APIService", "metadata": meta, "spec": spec}
    if status is not None:
        o["status"] = status
    return o


def b64(s):
    return base64.b64encode(s.encode()).decode()


# ------------------------------------------------------------------ strategy
n = 0


def strat(op, obj, old=None, tag=""):
    global n
    n += 1
    c = {"id": f"strategy/{op}/{n:03d}{tag}", "kind": "strategy", "op": op, "object": obj}
    if old is not None:
        c["old"] = old
    cases.append(c)


good = apisvc("v1.g")
strat("create", good, tag="-valid-remote")
strat("create", apisvc("v1.g", svc=None), tag="-valid-local")
strat("create", apisvc("v1.", group="", version="v1", svc=None), tag="-legacy-v1")
strat("create", apisvc("v2.", group="", version="v2", svc=None), tag="-empty-group-not-v1")
strat("create", apisvc("v1.g", svc={"namespace": "n", "name": "s"}), tag="-port-defaults-443")
strat("create", apisvc("v1.g", svc={"namespace": "n", "name": "s", "port": 0}), tag="-port-zero-defaults")
strat("create", apisvc("v1.g", svc={"namespace": "n", "name": "s", "port": 65536}), tag="-port-high")
strat("create", apisvc("v1.g", svc={"namespace": "n", "name": "s", "port": -1}), tag="-port-negative")
strat("create", apisvc("v1.g", svc={"namespace": "", "name": ""}), tag="-service-empty")
strat("create", apisvc("v1.g", svc={"name": "s"}), tag="-service-no-namespace")
strat("create", apisvc("wrong.name", group="g", version="v1"), tag="-name-mismatch")
strat("create", apisvc("v1.g", group="g", version="v1", extra_meta={"generateName": "v1.g"}), tag="-generatename-match")
strat("create", {"apiVersion": AR, "kind": "APIService", "metadata": {"generateName": "x-"},
                 "spec": apisvc("v1.g")["spec"]}, tag="-generatename-mismatch")
strat("create", {"apiVersion": AR, "kind": "APIService", "metadata": {},
                 "spec": apisvc("v1.g")["spec"]}, tag="-no-name")
strat("create", apisvc("v1.g", gpm=0), tag="-gpm-zero")
strat("create", apisvc("v1.g", gpm=20000), tag="-gpm-max")
strat("create", apisvc("v1.g", gpm=20001), tag="-gpm-over")
strat("create", apisvc("v1.g", gpm=-5), tag="-gpm-negative")
strat("create", apisvc("v1.g", vp=0), tag="-vp-zero")
strat("create", apisvc("v1.g", vp=1000), tag="-vp-max")
strat("create", apisvc("v1.g", vp=1001), tag="-vp-over")
strat("create", apisvc("v1.g", ca=b64("pem")), tag="-cabundle-remote")
strat("create", apisvc("v1.g", svc=None, ca=b64("pem")), tag="-cabundle-local")
strat("create", apisvc("v1.g", svc=None, insecure=True), tag="-insecure-local")
strat("create", apisvc("v1.g", insecure=True), tag="-insecure-remote")
strat("create", apisvc("v1.g", insecure=True, ca=b64("pem")), tag="-insecure-and-cabundle")
strat("create", apisvc("v1.g", insecure=True, ca=""), tag="-insecure-empty-cabundle")
strat("create", apisvc("v1.g", ca="!!not base64!!"), tag="-cabundle-not-base64")
strat("create", apisvc("V1.G", group="G", version="V1"), tag="-uppercase")
strat("create", apisvc("v1.g", group="g_h", version="v1"), tag="-group-underscore")
strat("create", apisvc("1v.g", group="g", version="1v"), tag="-version-digit-first")
strat("create", apisvc("v1alpha1.example.com"), tag="-alpha-version")
strat("create", apisvc("v1.a/b", group="a/b", version="v1"), tag="-name-slash")
strat("create", apisvc("v1.g", group="g", version="v1", labels={"-bad": "x"}), tag="-bad-label")
strat("create", apisvc("v1.g", status={"conditions": [{"type": "Available", "status": "True"}]}),
      tag="-status-cleared")
strat("create", apisvc("v1.g", svc=None, status={"conditions": [{"type": "Available", "status": "False"}]}),
      tag="-local-available-condition")
strat("create", apisvc("v1.g", group="g", version="v1", extra_meta={"namespace": "ns"}), tag="-namespace-set")
strat("create", apisvc("v1.g", group="g", version="v1", extra_meta={"finalizers": ["bad finalizer"]}),
      tag="-bad-finalizer")

# updates
old = apisvc("v1.g", uid="u1", status={"conditions": [{"type": "Available", "status": "True",
                                                        "reason": "Passed", "message": "all checks passed"}]})
strat("update", apisvc("v1.g", gpm=2000), old, tag="-spec-change")
strat("update", apisvc("v1.g", status={"conditions": [{"type": "Available", "status": "False"}]}), old,
      tag="-status-reset")
strat("update", apisvc("v1.g", group="g", version="v2"), old, tag="-version-change")
strat("update", apisvc("v1.g", svc=None), old, tag="-remote-to-local")
strat("update", apisvc("v1.g", ca=b64("pem"), insecure=True), old, tag="-insecure-with-cabundle")
strat("update", apisvc("v1.g", group="g", version="v1", extra_meta={"uid": "other"}), old, tag="-uid-change")
strat("update", apisvc("v1.g", labels={"a": "b"}), old, tag="-add-label")
strat("update", apisvc("v1.g", gpm=0), old, tag="-invalid-gpm")

# status updates: spec/labels/annotations/finalizers/ownerRefs come from the old object
st_new = apisvc("v1.g", gpm=5, labels={"x": "y"},
                status={"conditions": [{"type": "Available", "status": "False", "reason": "R", "message": "m"}]})
strat("status_update", st_new, old, tag="-spec-and-labels-ignored")
strat("status_update", apisvc("v1.g", status={"conditions": [{"type": "Available", "status": "Maybe"}]}), old,
      tag="-bad-condition-status")
strat("status_update", apisvc("v1.g", status={"conditions": [
    {"type": "Available", "status": "True"}, {"type": "X", "status": "nope"}, {"type": "Y", "status": ""}]}),
      old, tag="-two-bad-conditions")
strat("status_update", apisvc("v1.g", gpm=0, status={"conditions": []}), old, tag="-invalid-spec-ignored")
strat("status_update", apisvc("v1.g", extra_meta={"annotations": {"a": "b"}, "finalizers": ["x/y"],
                                                  "ownerReferences": [{"apiVersion": "v1", "kind": "K", "name": "n", "uid": "u"}]}),
      old, tag="-meta-fields-ignored")

# seeded combinations over the validated fields
rng = random.Random(4979)
names = ["v1.g", "v1alpha1.example.com", "v1.", "v2.", "bad.name", "v1.G", "v1.a.b.c"]
ports = [None, 0, 1, 443, 65535, 65536, -1]
cabs = [None, "", b64("pem")]
gpms = [-1, 0, 1, 20000, 20001]
vps = [-1, 0, 1, 1000, 1001]
for i in range(120):
    nm = rng.choice(names)
    v, _, g = nm.partition(".")
    if rng.random() < 0.15:
        g = rng.choice(["", "g", "G", "a_b", "x" * 64, "a" * 253 + ".b"])
    if rng.random() < 0.15:
        v = rng.choice(["v1", "V1", "1", "", "v" * 64])
    local = rng.random() < 0.25
    svc = None
    if not local:
        svc = {"namespace": rng.choice(["", "ns"]), "name": rng.choice(["", "s"])}
        p = rng.choice(ports)
        if p is not None:
            svc["port"] = p
    o = apisvc(rng.choice([nm, f"{v}.{g}"]), group=g, version=v, gpm=rng.choice(gpms), vp=rng.choice(vps),
               svc=svc, ca=rng.choice(cabs), insecure=rng.choice([None, True, False]))
    strat("create", o, tag="-seeded")

# ----------------------------------------------------------------- available
n = 0


def svc_obj(ns, name, port=1234, port_name="testPort", typ="ClusterIP", **extra):
    spec = {"type": typ, "ports": [{"port": port, "name": port_name}]} if port is not None else {"type": typ}
    spec.update(extra)
    return {"apiVersion": "v1", "kind": "Service", "metadata": {"namespace": ns, "name": name}, "spec": spec}


def slice_obj(ns, svc, port=1234, port_name="testPort", ready="nil", suffix="xxx", endpoints=True, name_port=True):
    ep = {"addresses": ["val"]}
    if ready != "nil":
        ep["conditions"] = {"ready": ready}
    s = {"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
         "metadata": {"namespace": ns, "name": f"{svc}-{suffix}", "labels": {"kubernetes.io/service-name": svc}},
         "addressType": "IPv4", "endpoints": [ep] if endpoints else []}
    if name_port:
        s["ports"] = [{"name": port_name, "port": port}]
    return s


def avail(tag, apisvc_obj, services=(), slices=(), backend="none"):
    global n
    n += 1
    cases.append({"id": f"available/{n:03d}-{tag}", "kind": "available", "apiservice": apisvc_obj,
                  "services": list(services), "endpointslices": list(slices), "backend": backend})


remote = apisvc("v1.remote.group", group="remote.group", version="v1")
remote_nodefault_port = apisvc("v1.remote.group", group="remote.group", version="v1",
                               svc={"namespace": "foo", "name": "bar"})
foo_svc = svc_obj("foo", "bar")
good_slice = slice_obj("foo", "bar")
avail("no-service", remote, [svc_obj("foo", "not-bar")], [good_slice])
avail("no-service-at-all", remote, [], [])
avail("service-bad-port", remote, [svc_obj("foo", "bar", port=6443)], [good_slice])
avail("no-endpoints", remote, [foo_svc], [])
avail("endpoints-other-service", remote, [foo_svc], [slice_obj("foo", "other")])
avail("endpoints-other-namespace", remote, [foo_svc], [slice_obj("other", "bar")])
avail("slice-without-endpoints", remote, [foo_svc], [slice_obj("foo", "bar", endpoints=False)])
avail("unready-endpoints", remote, [foo_svc], [slice_obj("foo", "bar", ready=False)])
avail("ready-true", remote, [foo_svc], [slice_obj("foo", "bar", ready=True)])
avail("wrong-port-name", remote, [foo_svc], [slice_obj("foo", "bar", port_name="other")])
avail("slice-without-ports", remote, [foo_svc], [slice_obj("foo", "bar", name_port=False)])
avail("slice-ready-but-second-unready", remote, [foo_svc],
      [slice_obj("foo", "bar", ready=False, suffix="a"), slice_obj("foo", "bar", ready=True, suffix="b")])
avail("all-slices-unready", remote, [foo_svc],
      [slice_obj("foo", "bar", ready=False, suffix="a"), slice_obj("foo", "bar", ready=False, suffix="b")])
avail("unnamed-service-port", remote, [svc_obj("foo", "bar", port_name="")],
      [slice_obj("foo", "bar", port_name="")])
avail("empty-service-type-defaults-clusterip", remote,
      [{"apiVersion": "v1", "kind": "Service", "metadata": {"namespace": "foo", "name": "bar"},
        "spec": {"ports": [{"port": 1234, "name": "testPort"}]}}], [])
avail("port-defaults-443", remote_nodefault_port, [svc_obj("foo", "bar", port=443)], [slice_obj("foo", "bar", port=443)])
avail("port-defaults-443-service-on-1234", remote_nodefault_port, [foo_svc], [good_slice])
avail("externalname-skips-endpoint-checks", remote,
      [{"apiVersion": "v1", "kind": "Service", "metadata": {"namespace": "foo", "name": "bar"},
        "spec": {"type": "ExternalName", "externalName": "example.com"}}], [])
avail("nodeport-skips-endpoint-checks", remote, [svc_obj("foo", "bar", port=1, typ="NodePort")], [])
avail("loadbalancer-skips-endpoint-checks", remote, [svc_obj("foo", "bar", port=1, typ="LoadBalancer")], [])
avail("passed-no-resolver", remote, [foo_svc], [good_slice])
avail("passed-discovery-ok", remote, [foo_svc], [good_slice], backend="ok")
avail("discovery-503", remote, [foo_svc], [good_slice], backend="status_503")
avail("discovery-500", remote, [foo_svc], [good_slice], backend="status_500")
avail("discovery-404", remote, [foo_svc], [good_slice], backend="status_404")
avail("discovery-redirect-302", remote, [foo_svc], [good_slice], backend="status_302")
avail("discovery-204", remote, [foo_svc], [good_slice], backend="status_204")
avail("discovery-refused", remote, [foo_svc], [good_slice], backend="refused")
avail("legacy-v1-discovery-ok",
      apisvc("v1.", group="", version="v1", svc={"namespace": "foo", "name": "bar", "port": 1234}),
      [foo_svc], [good_slice], backend="ok")
avail("legacy-v1-discovery-503",
      apisvc("v1.", group="", version="v1", svc={"namespace": "foo", "name": "bar", "port": 1234}),
      [foo_svc], [good_slice], backend="status_503")
avail("service-checks-before-discovery", remote, [svc_obj("foo", "bar", port=6443)], [good_slice], backend="status_503")
avail("externalname-discovery-503", remote,
      [{"apiVersion": "v1", "kind": "Service", "metadata": {"namespace": "foo", "name": "bar"},
        "spec": {"type": "ExternalName", "externalName": "example.com"}}], [], backend="status_503")

# ------------------------------------------------------------------- resolve
n = 0


def resolve(tag, resolver, services, slices, ns="one", name="alfa", port=443, loop=""):
    global n
    n += 1
    c = {"id": f"resolve/{n:03d}-{resolver}-{tag}", "kind": "resolve", "resolver": resolver,
         "services": services, "endpointslices": slices, "namespace": ns, "name": name, "port": port}
    if loop:
        c["loopback_host"] = loop
    cases.append(c)


def rsvc(typ="ClusterIP", ports=None, cluster_ip="10.0.0.1", families=None, external=None):
    spec = {"type": typ, "clusterIP": cluster_ip,
            "ports": ports if ports is not None else [{"name": "https", "port": 443}]}
    if families:
        spec["ipFamilies"] = families
    if external:
        spec["externalName"] = external
    return {"apiVersion": "v1", "kind": "Service", "metadata": {"namespace": "one", "name": "alfa"}, "spec": spec}


def rslice(suffix="a", af="IPv4", addrs=("10.1.0.1",), ready="nil", port=("https", 8443), name="alfa", ns="one"):
    eps = []
    for a in addrs:
        e = {"addresses": [a]}
        if ready != "nil":
            e["conditions"] = {"ready": ready}
        eps.append(e)
    ports = []
    if port is not None:
        ports = [{"port": port[1]} if port[0] is None else {"name": port[0], "port": port[1]}]
    return {"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
            "metadata": {"namespace": ns, "name": f"{name}-{suffix}", "labels": {"kubernetes.io/service-name": name}},
            "addressType": af, "endpoints": eps, "ports": ports}


for res in ("endpoint", "cluster"):
    resolve("service-not-found", res, [], [])
    resolve("wrong-namespace", res, [rsvc()], [rslice()], ns="two")
    resolve("clusterip", res, [rsvc()], [rslice()])
    resolve("loadbalancer", res, [rsvc("LoadBalancer")], [rslice()])
    resolve("nodeport", res, [rsvc("NodePort")], [rslice()])
    resolve("externalname", res, [rsvc("ExternalName", external="example.com")], [rslice()])
    resolve("unsupported-type", res, [rsvc("Bogus")], [rslice()])
    resolve("no-such-port", res, [rsvc()], [rslice()], port=444)
    resolve("headless", res, [rsvc(cluster_ip="None")], [rslice()])
    resolve("ipv6-clusterip", res, [rsvc(cluster_ip="fd00::1", families=["IPv6"])],
            [rslice(af="IPv6", addrs=("fd00::2",))])
    resolve("two-ports", res, [rsvc(ports=[{"name": "http", "port": 80}, {"name": "https", "port": 443}])],
            [rslice(port=("https", 9443))], port=443)
    resolve("service-port-ne-target", res, [rsvc(ports=[{"name": "https", "port": 8443}])],
            [rslice()], port=8443)
resolve("no-slices", "endpoint", [rsvc()], [])
resolve("slice-wrong-port-name", "endpoint", [rsvc()], [rslice(port=("other", 8443))])
resolve("slice-unnamed-port", "endpoint", [rsvc()], [rslice(port=(None, 8443))])
resolve("slice-without-ports", "endpoint", [rsvc()], [rslice(port=None)])
resolve("slice-without-endpoints", "endpoint", [rsvc()], [rslice(addrs=())])
resolve("all-unready", "endpoint", [rsvc()], [rslice(ready=False)])
resolve("one-ready-of-three", "endpoint", [rsvc()],
        [dict(rslice(addrs=("10.1.0.1", "10.1.0.2", "10.1.0.3")),
              endpoints=[{"addresses": ["10.1.0.1"], "conditions": {"ready": False}},
                         {"addresses": ["10.1.0.2"], "conditions": {"ready": True}},
                         {"addresses": ["10.1.0.3"], "conditions": {"ready": False}}])])
resolve("ready-nil-is-ready", "endpoint", [rsvc()], [rslice(addrs=("10.1.0.1", "10.1.0.2"))])
resolve("two-slices-same-family", "endpoint", [rsvc(families=["IPv4"])],
        [rslice("a", addrs=("10.1.0.1",)), rslice("b", addrs=("10.1.0.2",))])
resolve("dual-stack-prefers-primary-v4", "endpoint", [rsvc(families=["IPv4", "IPv6"])],
        [rslice("a", af="IPv6", addrs=("fd00::2",)), rslice("b", af="IPv4", addrs=("10.1.0.2",))])
resolve("dual-stack-prefers-primary-v6", "endpoint", [rsvc(families=["IPv6", "IPv4"])],
        [rslice("a", af="IPv6", addrs=("fd00::2",)), rslice("b", af="IPv4", addrs=("10.1.0.2",))])
resolve("dual-stack-primary-unready-falls-back", "endpoint", [rsvc(families=["IPv4", "IPv6"])],
        [rslice("a", af="IPv6", addrs=("fd00::2",)), rslice("b", af="IPv4", ready=False, addrs=("10.1.0.2",))])
resolve("slice-first-has-no-ready", "endpoint", [rsvc(families=["IPv4"])],
        [rslice("a", ready=False, addrs=("10.1.0.1",)), rslice("b", addrs=("10.1.0.2",))])
resolve("slice-of-other-service", "endpoint", [rsvc()], [rslice(name="other")])
for ns, name, port, tag in [("default", "kubernetes", 443, "hit"), ("default", "kubernetes", 6443, "other-port"),
                            ("kube-system", "kubernetes", 443, "other-namespace"),
                            ("default", "other", 443, "other-name")]:
    resolve("loopback-" + tag, "loopback", [], [], ns=ns, name=name, port=port, loop="https://127.0.0.1:6443")
resolve("loopback-delegates", "loopback", [rsvc()], [rslice()], loop="https://127.0.0.1:6443")

# -------------------------------------------------------------------- sorted
n = 0


def sorted_case(tag, objs):
    global n
    n += 1
    cases.append({"id": f"sorted/{n:03d}-{tag}", "kind": "sorted", "apiservices": objs})


def sa(v, g, gpm, vp):
    return apisvc(f"{v}.{g}", group=g, version=v, gpm=gpm, vp=vp, svc=None)


sorted_case("single", [sa("v1", "a", 1000, 15)])
sorted_case("by-group-priority", [sa("v1", "a", 1000, 15), sa("v1", "b", 2000, 15), sa("v1", "c", 1500, 15)])
sorted_case("equal-group-priority-by-name", [sa("v1", "b", 1000, 15), sa("v1", "a", 1000, 15), sa("v1", "c", 1000, 15)])
sorted_case("by-version-priority", [sa("v1", "a", 1000, 10), sa("v2", "a", 1000, 20), sa("v3", "a", 1000, 15)])
sorted_case("equal-version-priority-kube-aware", [sa("v1", "a", 1000, 10), sa("v1beta1", "a", 1000, 10),
                                                  sa("v1alpha1", "a", 1000, 10), sa("v2", "a", 1000, 10),
                                                  sa("v10", "a", 1000, 10), sa("v2beta3", "a", 1000, 10)])
sorted_case("non-kube-versions-by-name", [sa("foo", "a", 1000, 10), sa("bar", "a", 1000, 10), sa("v1", "a", 1000, 10)])
sorted_case("mixed", [sa("v1", "a", 1000, 15), sa("v1beta1", "a", 1000, 9), sa("v1", "z", 9000, 15),
                      sa("v2", "m", 1000, 15), sa("v1", "m", 1000, 15), sa("v1alpha1", "a", 1000, 1)])
sorted_case("group-priority-differs-within-group", [sa("v1", "a", 1000, 15), sa("v2", "a", 3000, 15),
                                                    sa("v1", "b", 2000, 15)])
sorted_case("legacy-group", [sa("v1", "", 18000, 1), sa("v1", "a", 1000, 15)])
sorted_case("empty", [])
rng = random.Random(4980)
vers = ["v1", "v2", "v1beta1", "v1beta2", "v1alpha1", "v3alpha1", "v10", "foo", "v2beta1"]
for i in range(25):
    objs, seen = [], set()
    for _ in range(rng.randint(2, 9)):
        g, v = rng.choice(["a", "b", "c"]), rng.choice(vers)
        if (g, v) in seen:
            continue
        seen.add((g, v))
        objs.append(sa(v, g, rng.choice([500, 1000, 1000, 2000]), rng.choice([1, 10, 10, 15, 20])))
    sorted_case("seeded", objs)

# ------------------------------------------------------------------- autoreg
n = 0


def ar(tag, current, desired, passes=()):
    global n
    n += 1
    cases.append({"id": f"autoreg/{n:03d}-{tag}", "kind": "autoreg", "current": current,
                  "desired": [{"object": o, "on_start": s} for o, s in desired], "passes": list(passes)})


def lbl(v):
    return {"kube-aggregator.kubernetes.io/automanaged": v}


def local(name, gpm=1000, labels=None, uid="uid-1"):
    return apisvc(name, svc=None, gpm=gpm, labels=labels, uid=uid)


names2 = lambda *a: [list(a)]
# desired entry A/B/C (not found / onstart / always) x current 1..6
ar("2A-absent-not-wanted", [], [])
ar("2B-create-onstart", [], [(local("v1.a"), True)])
ar("2C-create-always", [], [(local("v1.a"), False)])
ar("3-current-unmanaged-desired-always", [local("v1.a", gpm=5)], [(local("v1.a"), False)])
ar("3-current-unmanaged-desired-onstart", [local("v1.a", gpm=5)], [(local("v1.a"), True)])
ar("3-current-unmanaged-not-wanted", [local("v1.a", gpm=5)], [])
ar("5A-onstart-present-delete-once", [local("v1.a", labels=lbl("onstart"))], [])
ar("5B-onstart-present-update-once", [local("v1.a", gpm=5, labels=lbl("onstart"))], [(local("v1.a"), True)])
ar("5C-onstart-present-desired-always-update", [local("v1.a", gpm=5, labels=lbl("onstart"))], [(local("v1.a"), False)])
ar("6A-always-delete", [local("v1.a", labels=lbl("true"))], [])
ar("6B-always-desired-onstart-update", [local("v1.a", gpm=5, labels=lbl("true"))], [(local("v1.a"), True)])
ar("6C-always-desired-always-update", [local("v1.a", gpm=5, labels=lbl("true"))], [(local("v1.a"), False)])
ar("6C-always-specs-equal-noop", [local("v1.a", labels=lbl("true"))], [(local("v1.a"), False)])
ar("5B-specs-equal-noop", [local("v1.a", labels=lbl("onstart"))], [(local("v1.a"), True)])
ar("unknown-label-value-is-unmanaged", [local("v1.a", gpm=5, labels=lbl("false"))], [(local("v1.a"), False)])
ar("multiple", [local("v1.a", gpm=5, labels=lbl("true")), local("v1.b", labels=lbl("true")),
                local("v1.c", labels=lbl("onstart")), local("v1.d", gpm=7)],
   [(local("v1.a"), False), (local("v1.d"), False), (local("v1.e"), True)])
# second pass: re-add the desired entries (queue.Add) after the first pass
ar("once-onstart-create-then-readd", [], [(local("v1.a"), True)], passes=names2("v1.a"))
ar("once-onstart-update-then-readd", [local("v1.a", gpm=5, labels=lbl("onstart"))], [(local("v1.a"), True)],
   passes=names2("v1.a"))
ar("once-always-update-then-readd", [local("v1.a", gpm=5, labels=lbl("true"))], [(local("v1.a"), False)],
   passes=names2("v1.a"))
ar("once-onstart-delete-then-readd", [local("v1.a", labels=lbl("onstart"))], [], passes=names2("v1.a"))
ar("remote-spec-compared", [apisvc("v1.a", labels=lbl("true"), uid="u")], [(apisvc("v1.a"), False)])
ar("remote-spec-differs", [apisvc("v1.a", labels=lbl("true"), uid="u", svc={"namespace": "x", "name": "y", "port": 443})],
   [(apisvc("v1.a"), False)])
ar("delete-carries-uid", [local("v1.a", labels=lbl("true"), uid="the-uid")], [])
ar("update-keeps-metadata-labels", [local("v1.a", gpm=5, labels={"keep": "me", **lbl("true")})],
   [(local("v1.a"), False)])

json.dump(cases, open(sys.argv[1], "w"), indent=1)
print(f"{len(cases)} cases")
