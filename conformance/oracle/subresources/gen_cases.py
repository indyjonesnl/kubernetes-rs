#!/usr/bin/env python3
"""Cases for the subresources that validate without a registry strategy:
`pods/binding`, `*/scale` and `serviceaccounts/token`.

No case carries two bad annotations or labels: Go iterates the map in random
order.
"""
import json
import sys

NS = "default"
cases = []


def add(cid, api, kind, meta, **rest):
    obj = {"apiVersion": api, "kind": kind, "metadata": meta, **rest}
    cases.append({"id": cid, "apiVersion": api, "kind": kind, "object": obj})


def binding(label, meta=None, target={"kind": "Node", "name": "n1"}):
    fields = {} if target is None else {"target": target}
    add(f"binding/{label}", "v1", "Binding", {"name": "p", "namespace": NS, **(meta or {})}, **fields)


binding("ok")
binding("ok-empty-kind", target={"name": "n1"})
binding("kind-pod", target={"kind": "Pod", "name": "n1"})
binding("no-name", target={"kind": "Node"})
binding("no-target", target=None)
binding("kind-and-no-name", target={"kind": "Pod"})
binding("annotations-ok", meta={"annotations": {"example.com/a": "any value at all"}})
binding("annotation-key-bad", meta={"annotations": {"a b": "v"}})
binding("annotation-key-upper-prefix", meta={"annotations": {"Example.Com/a": "v"}})
binding("annotations-too-long", meta={"annotations": {"a": "x" * (256 * 1024)}})
binding("labels-ok", meta={"labels": {"a": "b"}})
binding("label-key-bad", meta={"labels": {"a b": "v"}})
binding("label-value-bad", meta={"labels": {"a": "v v"}})
binding("label-value-long", meta={"labels": {"a": "x" * 64}})
binding("all-bad", meta={"annotations": {"a b": "v"}, "labels": {"c": "v v"}},
        target={"kind": "Pod"})


def scale(label, meta=None, spec={"replicas": 1}):
    fields = {} if spec is None else {"spec": spec}
    add(f"scale/{label}", "autoscaling/v1", "Scale",
        {"name": "web", "namespace": NS, **(meta or {})}, **fields)


scale("ok")
scale("zero", spec={"replicas": 0})
scale("no-spec", spec=None)
scale("negative", spec={"replicas": -1})
scale("name-bad", meta={"name": "Bad_Name"})
scale("name-missing", meta={"name": ""})
scale("generate-name", meta={"generateName": "Bad_"})
scale("namespace-missing", meta={"namespace": ""})
scale("namespace-bad", meta={"namespace": "a.b"})
scale("generation-negative", meta={"generation": -1})
scale("label-value-bad", meta={"labels": {"a": "v v"}})
scale("annotation-key-bad", meta={"annotations": {"a b": "v"}})
scale("finalizer-bad", meta={"finalizers": ["a b"]})
scale("ownerref-empty", meta={"ownerReferences": [{"apiVersion": "", "kind": "", "name": "", "uid": ""}]})
scale("negative-and-bad-name", meta={"name": "Bad_Name"}, spec={"replicas": -1})


def token(label, spec):
    fields = {} if spec is None else {"spec": spec}
    add(f"token/{label}", "authentication.k8s.io/v1", "TokenRequest", {}, **fields)


token("no-spec", None)
token("defaulted", {"audiences": ["a"]})
for seconds in [-1, 0, 599, 600, 3600, 1 << 32, (1 << 32) + 1]:
    token(f"expiration-{seconds}", {"audiences": ["a"], "expirationSeconds": seconds})

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
open(sys.argv[1], "a").write("\n")
