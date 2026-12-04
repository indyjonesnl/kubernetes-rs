#!/usr/bin/env python3
"""Deterministically write cases.json: patches against versioned objects."""
import json, random, sys

POD = {"apiVersion": "v1", "kind": "Pod",
  "metadata": {"name": "p", "namespace": "default", "labels": {"a": "b", "c": "d"},
    "annotations": {"x": "y"}, "finalizers": ["f1", "f2"],
    "ownerReferences": [{"apiVersion": "v1", "kind": "Node", "name": "n", "uid": "u1"}]},
  "spec": {"containers": [
      {"name": "c1", "image": "busybox", "ports": [{"containerPort": 80, "protocol": "TCP"}, {"containerPort": 443, "protocol": "TCP"}],
       "env": [{"name": "A", "value": "1"}, {"name": "B", "value": "2"}], "args": ["x", "y", "z"],
       "volumeMounts": [{"name": "v1", "mountPath": "/a"}]},
      {"name": "c2", "image": "nginx"}],
    "initContainers": [{"name": "i1", "image": "busybox"}],
    "volumes": [{"name": "v1", "emptyDir": {}}, {"name": "v2", "configMap": {"name": "cm"}}],
    "tolerations": [{"key": "k", "operator": "Exists"}],
    "nodeSelector": {"disk": "ssd"}, "restartPolicy": "Always"},
  "status": {"conditions": [{"type": "Ready", "status": "True"}, {"type": "Initialized", "status": "True"}], "phase": "Running"}}
DEP = {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "d", "namespace": "default", "labels": {"a": "b"}},
  "spec": {"replicas": 3, "selector": {"matchLabels": {"a": "b"}},
    "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 0}},
    "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c1", "image": "nginx"}, {"name": "c2", "image": "busybox"}]}}},
  "status": {"conditions": [{"type": "Available", "status": "True"}]}}
SVC = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "s", "namespace": "default"},
  "spec": {"ports": [{"port": 80, "protocol": "TCP", "targetPort": 8080, "name": "http"}, {"port": 443, "protocol": "TCP", "name": "https"}],
    "selector": {"a": "b"}, "clusterIP": "10.0.0.1", "type": "ClusterIP"}}
NODE = {"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n"},
  "spec": {"taints": [{"key": "k", "effect": "NoSchedule"}], "podCIDR": "10.0.0.0/24", "podCIDRs": ["10.0.0.0/24"]},
  "status": {"conditions": [{"type": "Ready", "status": "True"}], "addresses": [{"type": "InternalIP", "address": "1.1.1.1"}], "capacity": {"cpu": "4"}}}
CM = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cm", "namespace": "default"}, "data": {"a": "1", "b": "2"}}
BASES = {
  "Pod": ("", "v1", "Pod", POD), "Deployment": ("apps", "v1", "Deployment", DEP),
  "Service": ("", "v1", "Service", SVC), "Node": ("", "v1", "Node", NODE),
  "ConfigMap": ("", "v1", "ConfigMap", CM)}

cases = []
def add(id, typ, base, patch, **kw):
    g, v, k, o = BASES[base]
    if not isinstance(patch, str):
        patch = json.dumps(patch)
    c = {"id": f"{typ}/{base}/{id}", "type": typ, "group": g, "version": v, "kind": k,
         "original": o, "patch": patch}
    c.update(kw)
    cases.append(c)

# ---- JSON patch (RFC 6902)
def jp(id, ops, base="Pod", **kw): add(id, "json", base, ops, **kw)
jp("add-label", [{"op": "add", "path": "/metadata/labels/new", "value": "v"}])
jp("add-replace-existing", [{"op": "add", "path": "/metadata/labels/a", "value": "z"}])
jp("add-missing-parent", [{"op": "add", "path": "/spec/nodeName2/x", "value": 1}])
jp("add-array-index", [{"op": "add", "path": "/spec/containers/1", "value": {"name": "c3", "image": "x"}}])
jp("add-array-end", [{"op": "add", "path": "/spec/containers/-", "value": {"name": "c3", "image": "x"}}])
jp("add-array-past-end", [{"op": "add", "path": "/spec/containers/5", "value": {"name": "c3"}}])
jp("add-array-neg", [{"op": "add", "path": "/spec/containers/-1", "value": {"name": "c3"}}])
jp("add-array-nonnumeric", [{"op": "add", "path": "/spec/containers/x", "value": {"name": "c3"}}])
jp("add-root", [{"op": "add", "path": "", "value": {"a": 1}}])
jp("add-escaped-slash", [{"op": "add", "path": "/metadata/annotations/a~1b", "value": "v"}])
jp("add-escaped-tilde", [{"op": "add", "path": "/metadata/annotations/a~0b", "value": "v"}])
jp("add-bad-escape", [{"op": "add", "path": "/metadata/annotations/a~2b", "value": "v"}])
jp("add-no-value", [{"op": "add", "path": "/metadata/labels/x"}])
jp("add-null-value", [{"op": "add", "path": "/metadata/labels/x", "value": None}])
jp("add-no-leading-slash", [{"op": "add", "path": "metadata/labels/x", "value": "v"}])
jp("remove-label", [{"op": "remove", "path": "/metadata/labels/a"}])
jp("remove-missing", [{"op": "remove", "path": "/metadata/labels/zzz"}])
jp("remove-missing-parent", [{"op": "remove", "path": "/spec/zzz/y"}])
jp("remove-array-elem", [{"op": "remove", "path": "/spec/containers/0"}])
jp("remove-array-oob", [{"op": "remove", "path": "/spec/containers/9"}])
jp("remove-array-dash", [{"op": "remove", "path": "/spec/containers/-"}])
jp("remove-root", [{"op": "remove", "path": ""}])
jp("replace-value", [{"op": "replace", "path": "/spec/restartPolicy", "value": "Never"}])
jp("replace-missing", [{"op": "replace", "path": "/spec/zzz", "value": 1}])
jp("replace-array-oob", [{"op": "replace", "path": "/spec/containers/7", "value": {}}])
jp("replace-root", [{"op": "replace", "path": "", "value": {"a": 1}}])
jp("replace-no-value", [{"op": "replace", "path": "/spec/restartPolicy"}])
jp("move-label", [{"op": "move", "from": "/metadata/labels/a", "path": "/metadata/annotations/a"}])
jp("move-missing-from", [{"op": "move", "from": "/metadata/labels/zz", "path": "/metadata/annotations/a"}])
jp("move-into-self", [{"op": "move", "from": "/spec", "path": "/spec/containers/0/x"}])
jp("move-array", [{"op": "move", "from": "/spec/containers/0", "path": "/spec/containers/1"}])
jp("move-no-from", [{"op": "move", "path": "/x"}])
jp("copy-label", [{"op": "copy", "from": "/metadata/labels/a", "path": "/metadata/annotations/a"}])
jp("copy-missing-from", [{"op": "copy", "from": "/metadata/labels/zz", "path": "/metadata/annotations/a"}])
jp("copy-subtree", [{"op": "copy", "from": "/spec/containers/0", "path": "/spec/containers/-"}])
jp("test-pass", [{"op": "test", "path": "/spec/restartPolicy", "value": "Always"}, {"op": "replace", "path": "/spec/restartPolicy", "value": "Never"}])
jp("test-fail", [{"op": "test", "path": "/spec/restartPolicy", "value": "Never"}])
jp("test-missing-path", [{"op": "test", "path": "/spec/zzz", "value": 1}])
jp("test-missing-path-null", [{"op": "test", "path": "/spec/zzz", "value": None}])
jp("test-object", [{"op": "test", "path": "/metadata/labels", "value": {"c": "d", "a": "b"}}])
jp("test-number-types", [{"op": "test", "path": "/spec/containers/0/ports/0/containerPort", "value": 80.0}])
# Raw-bytes scalar equality (json-patch.v4 lazyNode.equal): the patch text is
# kept verbatim, so an escaped string or another number spelling is not equal.
jp("test-raw-escaped-string", '[{"op":"test","path":"/spec/restartPolicy","value":"\\u0041lways"}]')
jp("test-raw-plain-string", '[{"op":"test","path":"/spec/restartPolicy","value":"Always"}]')
jp("test-raw-int", '[{"op":"test","path":"/spec/containers/0/ports/0/containerPort","value":80}]')
jp("test-raw-exp-number", '[{"op":"test","path":"/spec/containers/0/ports/0/containerPort","value":8e1}]')
jp("test-raw-float-number", '[{"op":"test","path":"/spec/containers/0/ports/0/containerPort","value":80.0}]')
jp("test-raw-nested-object", '[{"op":"test","path":"/metadata/labels","value":{ "a" : "\\u0062", "c": "d" }}]')
jp("test-raw-nested-object-ok", '[{"op":"test","path":"/metadata/labels","value":{ "a" : "b", "c": "d" }}]')
jp("test-raw-array", '[{"op":"test","path":"/spec/containers/0/args","value":["x","\\u0079","z"]}]')
jp("test-raw-array-args-ok", '[{"op":"test","path":"/spec/containers/0/args","value":["x", "y","z"]}]')
jp("test-raw-array-ok", '[ {"op":"test","path":"/metadata/finalizers","value":[ "f1" , "f2" ]} ]')
jp("test-raw-whitespace-ok", '[ { "op" : "test" , "path" : "/spec/restartPolicy" , "value" : "Always" } ]')
# A value an earlier op inserted keeps its raw text for a later test (lazyNode).
LB = "/metadata/labels/"
def seq(id, ins, tst):
    jp("test-seq-" + id, '[' + ins + ',{"op":"test","path":"' + LB + 'n","value":' + tst + '}]')
seq("add-escaped-same", '{"op":"add","path":"' + LB + 'n","value":"\\u0041"}', '"\\u0041"')
seq("add-escaped-vs-plain", '{"op":"add","path":"' + LB + 'n","value":"\\u0041"}', '"A"')
seq("add-plain-vs-escaped", '{"op":"add","path":"' + LB + 'n","value":"A"}', '"\\u0041"')
seq("add-exp-same", '{"op":"add","path":"' + LB + 'n","value":8e1}', '8e1')
seq("add-exp-vs-int", '{"op":"add","path":"' + LB + 'n","value":8e1}', '80')
jp("test-seq-replace-escaped-vs-plain", '[{"op":"replace","path":"' + LB + 'a","value":"\\u0062"},{"op":"test","path":"' + LB + 'a","value":"b"}]')
jp("test-seq-replace-escaped-same", '[{"op":"replace","path":"' + LB + 'a","value":"\\u0062"},{"op":"test","path":"' + LB + 'a","value":"\\u0062"}]')
seq("add-object-same", '{"op":"add","path":"' + LB + 'n","value":{"k":"\\u0041"}}', '{ "k" : "\\u0041" }')
seq("add-object-vs-plain", '{"op":"add","path":"' + LB + 'n","value":{"k":"\\u0041"}}', '{"k":"A"}')
seq("add-array-same", '{"op":"add","path":"' + LB + 'n","value":["\\u0041",8e1]}', '["\\u0041",8e1]')
seq("add-array-vs-plain", '{"op":"add","path":"' + LB + 'n","value":["\\u0041",8e1]}', '["A",80]')
jp("test-seq-copy-escaped", '[{"op":"add","path":"' + LB + 'x","value":"\\u0041"},{"op":"copy","from":"' + LB + 'x","path":"' + LB + 'n"},{"op":"test","path":"' + LB + 'n","value":"\\u0041"}]')
jp("test-seq-copy-escaped-vs-plain", '[{"op":"add","path":"' + LB + 'x","value":"\\u0041"},{"op":"copy","from":"' + LB + 'x","path":"' + LB + 'n"},{"op":"test","path":"' + LB + 'n","value":"A"}]')
jp("test-seq-move-escaped", '[{"op":"add","path":"' + LB + 'x","value":"\\u0041"},{"op":"move","from":"' + LB + 'x","path":"' + LB + 'n"},{"op":"test","path":"' + LB + 'n","value":"\\u0041"}]')
jp("test-seq-into-scalar", '[{"op":"add","path":"' + LB + 'x","value":"v"},{"op":"add","path":"' + LB + 'x/y","value":"w"}]')
jp("test-no-value", [{"op": "test", "path": "/spec/restartPolicy"}])
jp("unknown-op", [{"op": "frob", "path": "/x", "value": 1}])
jp("empty-op", [{"path": "/x", "value": 1}])
jp("empty-patch", [])
jp("patch-not-array", {"op": "add", "path": "/x", "value": 1})
jp("patch-null", "null")
jp("patch-garbage", "not json")
jp("patch-empty-string", "")
jp("patch-array-of-scalars", "[1,2]")
jp("op-not-string", [{"op": 1, "path": "/x"}])
jp("path-not-string", [{"op": "add", "path": 1, "value": 1}])
jp("multi-sequence", [
  {"op": "add", "path": "/metadata/labels/n1", "value": "1"},
  {"op": "remove", "path": "/metadata/labels/a"},
  {"op": "replace", "path": "/spec/containers/0/image", "value": "alpine"},
  {"op": "add", "path": "/spec/containers/0/args/1", "value": "inserted"}])
jp("partial-failure", [{"op": "add", "path": "/metadata/labels/n1", "value": "1"}, {"op": "remove", "path": "/zzz"}])
jp("unicode-key", [{"op": "add", "path": "/metadata/labels/é", "value": "ü"}])
jp("big-int", [{"op": "add", "path": "/spec/x", "value": 9007199254740993}])
jp("float", [{"op": "add", "path": "/spec/x", "value": 1.5e3}])
jp("nested-add", [{"op": "add", "path": "/spec/affinity", "value": {"nodeAffinity": {"a": [1, 2, {"b": None}]}}}])
OP = '{"op":"test","path":"/spec/restartPolicy","value":"Always"}'
jp("op-count-limit-ok", OP, repeat=10000)
jp("op-count-limit-over", OP, repeat=10001)
jp("cm-add", [{"op": "add", "path": "/data/c", "value": "3"}], base="ConfigMap")
jp("cm-remove-data", [{"op": "remove", "path": "/data"}], base="ConfigMap")
jp("svc-port", [{"op": "replace", "path": "/spec/ports/0/port", "value": 81}], base="Service")
jp("node-taint", [{"op": "add", "path": "/spec/taints/-", "value": {"key": "x", "effect": "NoExecute"}}], base="Node")

# ---- JSON merge patch (RFC 7386)
def mp(id, patch, base="Pod"): add(id, "merge", base, patch)
mp("set-label", {"metadata": {"labels": {"new": "v"}}})
mp("delete-label", {"metadata": {"labels": {"a": None}}})
mp("delete-missing", {"metadata": {"labels": {"zz": None}}})
mp("replace-array", {"spec": {"containers": [{"name": "only", "image": "x"}]}})
mp("array-null-element", {"spec": {"containers": [None]}})
mp("object-over-scalar", {"spec": {"restartPolicy": {"a": 1}}})
mp("scalar-over-object", {"spec": "gone"})
mp("null-root-key", {"spec": None})
mp("empty-object", {})
mp("nested-null-new", {"metadata": {"labels": {"x": {"y": None}}}})
mp("add-new-nested", {"spec": {"newthing": {"a": {"b": 1}}}})
mp("number-types", {"spec": {"x": 1, "y": 1.5, "z": 12345678901234567890}})
mp("empty-string-key", {"": 1})
mp("unicode", {"metadata": {"annotations": {"é": "ü"}}})
mp("patch-scalar", "5")
mp("patch-string", '"x"')
mp("patch-null", "null")
mp("patch-array", "[1,2]")
mp("patch-array-of-objects", '[{"a":1}]')
mp("patch-true", "true")
mp("patch-garbage", "{bad")
mp("patch-empty", "")
mp("patch-trailing", '{"a":1} x')
mp("duplicate-keys", '{"a":1,"a":2}')
mp("deep", {"a": {"b": {"c": {"d": {"e": 1}}}}})
mp("replace-status", {"status": {"conditions": [{"type": "Ready", "status": "False"}]}})
mp("cm-delete-data-key", {"data": {"a": None, "c": "3"}}, base="ConfigMap")
mp("svc-null-ports", {"spec": {"ports": None}}, base="Service")
mp("dep-strategy", {"spec": {"strategy": {"rollingUpdate": None, "type": "Recreate"}}}, base="Deployment")

# ---- strategic merge patch
def sp(id, patch, base="Pod"): add(id, "strategic", base, patch)
sp("merge-containers-by-name", {"spec": {"containers": [{"name": "c1", "image": "alpine"}]}})
sp("add-container", {"spec": {"containers": [{"name": "c3", "image": "x"}]}})
sp("delete-container", {"spec": {"containers": [{"name": "c2", "$patch": "delete"}]}})
sp("delete-container-missing", {"spec": {"containers": [{"name": "zz", "$patch": "delete"}]}})
sp("replace-containers", {"spec": {"containers": [{"$patch": "replace"}, {"name": "n", "image": "x"}]}})
sp("replace-containers-empty", {"spec": {"containers": [{"$patch": "replace"}]}})
sp("merge-directive-explicit", {"spec": {"containers": [{"name": "c1", "$patch": "merge", "image": "q"}]}})
sp("bad-directive", {"spec": {"containers": [{"name": "c1", "$patch": "frob"}]}})
sp("directive-on-map-delete", {"spec": {"nodeSelector": {"$patch": "delete"}}})
sp("directive-on-map-replace", {"spec": {"nodeSelector": {"$patch": "replace", "x": "y"}}})
sp("env-merge", {"spec": {"containers": [{"name": "c1", "env": [{"name": "A", "value": "9"}, {"name": "C", "value": "3"}]}]}})
sp("env-delete", {"spec": {"containers": [{"name": "c1", "env": [{"name": "A", "$patch": "delete"}]}]}})
sp("ports-merge-key", {"spec": {"containers": [{"name": "c1", "ports": [{"containerPort": 80, "protocol": "UDP"}]}]}})
sp("ports-new", {"spec": {"containers": [{"name": "c1", "ports": [{"containerPort": 8080}]}]}})
sp("ports-delete", {"spec": {"containers": [{"name": "c1", "ports": [{"containerPort": 80, "$patch": "delete"}]}]}})
sp("volumes-merge", {"spec": {"volumes": [{"name": "v1", "emptyDir": {"medium": "Memory"}}, {"name": "v3", "emptyDir": {}}]}})
sp("volumes-delete", {"spec": {"volumes": [{"name": "v2", "$patch": "delete"}]}})
sp("volume-mounts-merge-key", {"spec": {"containers": [{"name": "c1", "volumeMounts": [{"mountPath": "/a", "name": "v9"}]}]}})
sp("tolerations-replace", {"spec": {"tolerations": [{"key": "z", "operator": "Exists"}]}})
sp("finalizers-set", {"metadata": {"finalizers": ["f3"]}})
sp("finalizers-delete-from-list", {"metadata": {"$deleteFromPrimitiveList/finalizers": ["f1"]}})
sp("delete-from-list-missing", {"metadata": {"$deleteFromPrimitiveList/finalizers": ["zz"]}})
sp("delete-from-list-bad-type", {"metadata": {"$deleteFromPrimitiveList/finalizers": "f1"}})
sp("delete-from-list-on-nonlist", {"metadata": {"$deleteFromPrimitiveList/labels": ["a"]}})
sp("set-element-order", {"spec": {"$setElementOrder/containers": [{"name": "c2"}, {"name": "c1"}]}})
sp("set-element-order-extra", {"spec": {"$setElementOrder/containers": [{"name": "c2"}, {"name": "c1"}, {"name": "c9"}], "containers": [{"name": "c9", "image": "z"}]}})
sp("set-element-order-bad", {"spec": {"$setElementOrder/containers": "x"}})
sp("set-element-order-primitive", {"metadata": {"$setElementOrder/finalizers": ["f2", "f1"]}})
sp("retain-keys", {"spec": {"strategy": {"$retainKeys": ["type"], "type": "Recreate"}}}, base="Deployment")
sp("retain-keys-extra", {"spec": {"strategy": {"$retainKeys": ["type"], "type": "Recreate", "rollingUpdate": {"maxSurge": 2}}}}, base="Deployment")
sp("retain-keys-bad-format", {"spec": {"strategy": {"$retainKeys": "type", "type": "Recreate"}}}, base="Deployment")
sp("retain-keys-missing-field", {"spec": {"strategy": {"$retainKeys": ["rollingUpdate"], "type": "Recreate"}}}, base="Deployment")
sp("conditions-merge", {"status": {"conditions": [{"type": "Ready", "status": "False"}]}})
sp("conditions-add", {"status": {"conditions": [{"type": "Scheduled", "status": "True"}]}})
sp("conditions-delete", {"status": {"conditions": [{"type": "Ready", "$patch": "delete"}]}})
sp("null-removes-field", {"spec": {"restartPolicy": None}})
sp("null-removes-map-key", {"metadata": {"labels": {"a": None}}})
sp("null-in-list-item", {"spec": {"containers": [{"name": "c1", "image": None}]}})
sp("missing-merge-key", {"spec": {"containers": [{"image": "x"}]}})
sp("merge-key-null", {"spec": {"containers": [{"name": None, "image": "x"}]}})
sp("list-of-lists", {"spec": {"containers": [[{"name": "x"}]]}})
sp("wrong-type-list", {"spec": {"containers": "x"}})
sp("wrong-type-map", {"spec": "x"})
sp("wrong-type-item", {"spec": {"containers": ["x"]}})
sp("primitive-list-replace", {"spec": {"containers": [{"name": "c1", "args": ["only"]}]}})
sp("primitive-list-null", {"spec": {"containers": [{"name": "c1", "args": None}]}})
sp("init-containers", {"spec": {"initContainers": [{"name": "i2", "image": "y"}]}})
sp("unknown-field-passthrough", {"spec": {"bogus": {"a": 1}}})
sp("unknown-nested-list", {"spec": {"bogusList": [{"name": "a"}]}})
sp("owner-refs-merge-uid", {"metadata": {"ownerReferences": [{"uid": "u1", "name": "renamed", "apiVersion": "v1", "kind": "Node"}]}})
sp("owner-refs-add", {"metadata": {"ownerReferences": [{"uid": "u2", "name": "n2", "apiVersion": "v1", "kind": "Node"}]}})
sp("empty-patch", {})
sp("patch-garbage", "{bad")
sp("patch-not-object", "[1]")
sp("patch-scalar", "1")
sp("patch-null", "null")
sp("big-int", {"spec": {"containers": [{"name": "c1", "ports": [{"containerPort": 9007199254740993}]}]}})
sp("float-in-int-field", {"spec": {"containers": [{"name": "c1", "ports": [{"containerPort": 80.5}]}]}})
sp("dep-containers", {"spec": {"template": {"spec": {"containers": [{"name": "c1", "image": "new"}]}}}}, base="Deployment")
sp("dep-delete-template-container", {"spec": {"template": {"spec": {"containers": [{"name": "c2", "$patch": "delete"}]}}}}, base="Deployment")
sp("dep-replicas", {"spec": {"replicas": 5}}, base="Deployment")
sp("dep-conditions", {"status": {"conditions": [{"type": "Progressing", "status": "True"}]}}, base="Deployment")
sp("svc-ports-merge", {"spec": {"ports": [{"port": 80, "targetPort": 9090, "protocol": "TCP"}]}}, base="Service")
sp("svc-ports-new", {"spec": {"ports": [{"port": 8443, "name": "alt"}]}}, base="Service")
sp("svc-ports-same-port-diff-proto", {"spec": {"ports": [{"port": 80, "protocol": "UDP", "name": "dns"}]}}, base="Service")
sp("svc-ports-delete", {"spec": {"ports": [{"port": 443, "$patch": "delete"}]}}, base="Service")
sp("node-taints-merge-key", {"spec": {"taints": [{"key": "k", "effect": "NoExecute"}]}}, base="Node")
sp("node-taints-add", {"spec": {"taints": [{"key": "k2", "effect": "NoSchedule"}]}}, base="Node")
sp("node-addresses", {"status": {"addresses": [{"type": "InternalIP", "address": "2.2.2.2"}]}}, base="Node")
sp("node-podcidrs-primitive", {"spec": {"podCIDRs": ["10.0.1.0/24"]}}, base="Node")
sp("node-capacity-merge", {"status": {"capacity": {"memory": "1Gi"}}}, base="Node")
sp("cm-data", {"data": {"c": "3", "a": None}}, base="ConfigMap")

# ---- seeded random JSON patches and merge patches over the Pod
rnd = random.Random(20260702)
paths = ["/metadata/labels", "/metadata/labels/a", "/metadata/annotations/x", "/spec/containers", "/spec/containers/0",
  "/spec/containers/1/image", "/spec/containers/-", "/spec/volumes/0", "/spec/nodeSelector/disk", "/spec/restartPolicy",
  "/status/phase", "/status/conditions/0/status", "/spec/zzz", "/spec/zzz/yyy", "/metadata/finalizers/0", "/metadata/finalizers/-", ""]
vals = [None, 1, "s", True, {"k": "v"}, [1, 2], [], {}, 1.5]
for i in range(60):
    ops = []
    for _ in range(rnd.randint(1, 4)):
        op = rnd.choice(["add", "remove", "replace", "move", "copy", "test"])
        d = {"op": op, "path": rnd.choice(paths)}
        if op in ("add", "replace", "test"): d["value"] = rnd.choice(vals)
        if op in ("move", "copy"): d["from"] = rnd.choice(paths)
        ops.append(d)
    add(f"rand-{i}", "json", "Pod", ops)
keys = ["metadata", "spec", "status", "labels", "containers", "a", "image", "name"]
def rand_val(depth=0):
    r = rnd.random()
    if depth > 2 or r < 0.35: return rnd.choice(vals)
    return {rnd.choice(keys): rand_val(depth + 1) for _ in range(rnd.randint(0, 3))}
for i in range(40):
    add(f"rand-{i}", "merge", "Pod", {rnd.choice(keys): rand_val() for _ in range(rnd.randint(1, 3))})

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")
