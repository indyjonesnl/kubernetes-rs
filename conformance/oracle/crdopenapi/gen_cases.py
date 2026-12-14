#!/usr/bin/env python3
"""Write cases.json: CRDs for the OpenAPI publishing oracle.

Deterministic (seed 4796). Usage: gen_cases.py <out.json>

Each case is a CRD plus the version to publish. `paths: true` cases also
compare the generated paths; the many schema cases compare only the kind and
list schemas (and the set of definition names).

Never put two nullable properties under one object: upstream's
ToStructuralOpenAPIV2 filters `required` inside a Go map range, so the result
depends on iteration order.
"""
import copy, json, random, sys

rnd = random.Random(4796)
cases = []

STR, INT, NUM, BOOL = {"type": "string"}, {"type": "integer"}, {"type": "number"}, {"type": "boolean"}


def crd(schema=None, group="stable.example.com", kind="CronTab", plural="crontabs", scope="Namespaced",
        version="v1", subresources=None, extra_versions=(), preserve=False, selectable=None,
        list_kind=None, singular=None):
    v = {"name": version, "served": True, "storage": True}
    if schema is not None:
        v["schema"] = {"openAPIV3Schema": schema}
    if subresources:
        v["subresources"] = subresources
    if selectable:
        v["selectableFields"] = [{"jsonPath": p} for p in selectable]
    versions = [v] + list(extra_versions)
    spec = {
        "group": group,
        "names": {"kind": kind, "plural": plural, "listKind": list_kind or kind + "List",
                  "singular": singular or kind.lower()},
        "scope": scope,
        "versions": versions,
    }
    if preserve:
        spec["preserveUnknownFields"] = True
    return {"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
            "metadata": {"name": plural + "." + group}, "spec": spec}


def add(cid, c, version=None, paths=False):
    cases.append({"id": cid, "crd": c, "version": version or c["spec"]["versions"][0]["name"], "paths": paths})


def obj(props, **kw):
    s = {"type": "object", "properties": props}
    s.update(kw)
    return s


def root(spec_props=None, **kw):
    return obj({"spec": obj(spec_props or {"replicas": INT}), **kw.pop("extra", {})}, **kw)


# ---- schema shapes -------------------------------------------------------
shapes = {
    "basic": root({"cronSpec": STR, "image": STR, "replicas": INT, "ok": BOOL, "ratio": NUM}),
    "required": obj({"spec": obj({"a": STR, "b": INT}, required=["a"])}, required=["spec"]),
    "validations": root({
        "s": {"type": "string", "minLength": 1, "maxLength": 9, "pattern": "^[a-z]+$", "format": "uri"},
        "n": {"type": "integer", "minimum": 0, "maximum": 10, "exclusiveMinimum": True, "multipleOf": 2},
        "f": {"type": "number", "minimum": 0.5, "maximum": 9.5, "exclusiveMaximum": True},
        "a": {"type": "array", "items": STR, "minItems": 1, "maxItems": 4, "uniqueItems": True},
        "m": {"type": "object", "additionalProperties": STR, "minProperties": 1, "maxProperties": 3},
        "e": {"type": "string", "enum": ["x", "y"]},
    }),
    "meta": root({"t": {"type": "string", "title": "A title", "description": "A description", "default": "d"},
                  "d": {"type": "integer", "default": 3}, "o": obj({"x": STR}, default={"x": "y"})}),
    "intorstring": root({"p": {"x-kubernetes-int-or-string": True},
                         "q": {"x-kubernetes-int-or-string": True, "anyOf": [{"type": "integer"}, {"type": "string"}]},
                         "r": {"x-kubernetes-int-or-string": True, "pattern": "^[0-9]+$"},
                         "s": {"x-kubernetes-int-or-string": True,
                               "allOf": [{"anyOf": [{"type": "integer"}, {"type": "string"}]}, {"minimum": 1}]}}),
    "intorstring-nested": root({"l": {"type": "array", "items": {"x-kubernetes-int-or-string": True}},
                                "m": {"type": "object", "additionalProperties": {"x-kubernetes-int-or-string": True}}}),
    "nullable-prop": root({"a": {"type": "string", "nullable": True}, "b": INT}),
    "nullable-required": obj({"spec": obj({"a": {"type": "string", "nullable": True}, "b": INT}, required=["a", "b"])}),
    "nullable-object": root({"o": {"type": "object", "nullable": True, "properties": {"x": STR}, "required": ["x"]}}),
    "nullable-array": root({"l": {"type": "array", "nullable": True, "items": STR}}),
    "nullable-items": root({"l": {"type": "array", "items": {"type": "string", "nullable": True}}}),
    "nullable-addl": root({"m": {"type": "object", "additionalProperties": {"type": "string", "nullable": True}}}),
    "nullable-addl-required": obj({"spec": obj({"m": {"type": "object", "additionalProperties": {"type": "string", "nullable": True},
                                                     "required": ["z"]}})}),
    "nullable-root-prop-unrequired": obj({"spec": obj({"a": {"type": "string", "nullable": True}}, required=["zz"])}),
    "nullable-nested-chain": root({"o": {"type": "object", "nullable": True,
                                         "properties": {"i": {"type": "object", "properties": {"n": {"type": "string", "nullable": True}}}}}}),
    "preserve-root": obj({"spec": obj({"a": STR})}, **{"x-kubernetes-preserve-unknown-fields": True}),
    "preserve-nested": root({"free": {"type": "object", "x-kubernetes-preserve-unknown-fields": True},
                             "typed": obj({"a": STR})}),
    "preserve-with-props": root({"free": {"type": "object", "x-kubernetes-preserve-unknown-fields": True,
                                          "properties": {"a": STR}}}),
    "preserve-array": root({"l": {"type": "array", "x-kubernetes-preserve-unknown-fields": True, "items": STR}}),
    "preserve-untyped": root({"u": {"x-kubernetes-preserve-unknown-fields": True}}),
    "array-no-items-preserve": root({"l": {"type": "array", "x-kubernetes-preserve-unknown-fields": True}}),
    "embedded": root({"tmpl": {"type": "object", "x-kubernetes-embedded-resource": True,
                               "properties": {"spec": {"type": "object", "x-kubernetes-preserve-unknown-fields": True}}}}),
    "embedded-nested": root({"l": {"type": "array", "items": {"type": "object", "x-kubernetes-embedded-resource": True,
                                                           "x-kubernetes-preserve-unknown-fields": True}}}),
    "embedded-required": root({"e": {"type": "object", "x-kubernetes-embedded-resource": True,
                                     "required": ["kind"], "properties": {"x": STR}}}),
    "embedded-preserve-only": root({"e": {"type": "object", "x-kubernetes-embedded-resource": True,
                                          "x-kubernetes-preserve-unknown-fields": True}}),
    "listtypes": root({"a": {"type": "array", "items": STR, "x-kubernetes-list-type": "set"},
                       "b": {"type": "array", "items": obj({"k": STR, "v": INT}, required=["k"]),
                             "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k"]},
                       "c": {"type": "array", "items": STR, "x-kubernetes-list-type": "atomic"},
                       "d": {"type": "object", "additionalProperties": STR, "x-kubernetes-map-type": "atomic"},
                       "e": {"type": "object", "properties": {"x": STR}, "x-kubernetes-map-type": "granular"}}),
    "addl-bool": root({"t": {"type": "object", "additionalProperties": True}, "f": {"type": "object", "additionalProperties": False}}),
    "addl-schema": root({"m": {"type": "object", "additionalProperties": obj({"a": INT})}}),
    "combinators": root({"x": {"type": "integer",
                               "allOf": [{"minimum": 1}, {"maximum": 5}],
                               "anyOf": [{"multipleOf": 2}, {"multipleOf": 3}],
                               "oneOf": [{"enum": [2]}, {"enum": [3]}],
                               "not": {"enum": [4]}}}),
    "combinators-nested": root({"x": {"type": "object", "properties": {"a": STR, "b": STR},
                                      "anyOf": [{"required": ["a"]}, {"required": ["b"]}]}}),
    "cel": root({"x": {"type": "integer", "x-kubernetes-validations": [{"rule": "self > 0", "message": "pos"}]}},
                **{"x-kubernetes-validations": [{"rule": "has(self.spec)", "messageExpression": "'m'"}]}),
    "cel-nested": root({"l": {"type": "array", "items": {"type": "string",
                                                          "x-kubernetes-validations": [{"rule": "self != ''", "reason": "FieldValueInvalid", "fieldPath": ".x"}]}}}),
    "enum-types": root({"a": {"type": "string", "enum": ["a", "b"]}, "b": {"type": "integer", "enum": [1, 2]},
                        "c": {"type": "object", "enum": [{"x": 1}]}}),
    "formats": root({k: {"type": "string", "format": k} for k in ["date", "date-time", "byte", "uuid", "int-or-string", "duration", "email"]}),
    "int-formats": root({"a": {"type": "integer", "format": "int32"}, "b": {"type": "integer", "format": "int64"},
                         "c": {"type": "number", "format": "float"}, "d": {"type": "number", "format": "double"}}),
    "defaults-nested": root({"o": obj({"a": {"type": "string", "default": "x"}, "n": {"type": "integer", "default": 0}},
                                       default={}),
                             "l": {"type": "array", "items": STR, "default": ["a"]},
                             "b": {"type": "boolean", "default": False}}),
    "deep": root({"a": obj({"b": obj({"c": obj({"d": STR})})})}),
    "metadata-prop": obj({"metadata": obj({"name": {"type": "string", "maxLength": 10}}), "spec": obj({"a": STR})}),
    "kind-props": obj({"apiVersion": STR, "kind": STR, "spec": obj({"a": STR})}),
    "empty-object": {"type": "object"},
    "no-type": {},
    "scalar-root": {"type": "string"},
    "x-unicode": root({"é": STR, "日本": {"type": "string", "description": "ünï <b>&</b>"}}),
    # non-structural / invalid: upstream publishes the bare object
    "nonstructural-no-type": obj({"spec": {"properties": {"a": STR}}}),
    "nonstructural-invalid-type": root({"a": {"type": "foo"}}),
    "nonstructural-items-array": root({"a": {"type": "array", "items": [STR, INT]}}) if False else root({"a": {"type": "array", "items": STR, "properties": {"x": STR}}}),
    "nonstructural-addl-and-props": root({"a": {"type": "object", "properties": {"x": STR}, "additionalProperties": STR}}),
}

for name, schema in shapes.items():
    add("shape-" + name, crd(schema))
    add("shape-" + name + "-cluster", crd(schema, scope="Cluster", plural="crontabs"))

# CRD without a schema; with preserveUnknownFields at the CRD level
add("no-schema", crd(None))
add("crd-preserve-with-schema", crd(shapes["basic"], preserve=True))
add("crd-preserve-no-schema", crd(None, preserve=True))
add("crd-preserve-nullable", crd(shapes["nullable-prop"], preserve=True))

# Selectable fields
add("selectable-one", crd(shapes["basic"], selectable=[".spec.image"]))
add("selectable-two", crd(shapes["basic"], selectable=[".spec.image", "spec.replicas"]))
add("selectable-none-schema", crd(None, selectable=[".metadata.name"]))
add("selectable-preserve", crd(shapes["basic"], selectable=[".spec.image"], preserve=True))
add("selectable-cluster", crd(shapes["basic"], scope="Cluster", selectable=[".spec.image"]))

# Names and groups
for g, k, p in [("a.b.c.d", "Thing", "things"), ("example.io", "Foo", "foos"), ("x", "X", "xs"),
                ("my-group.k8s.io", "MyKind", "mykinds"), ("a.b", "Policy", "policies")]:
    add(f"names-{g}-{k}", crd(shapes["basic"], group=g, kind=k, plural=p))
add("names-listkind", crd(shapes["basic"], kind="Thing", plural="things", list_kind="ThingCollection"))
add("names-singular", crd(shapes["basic"], kind="Cat", plural="cats", singular="kitty"))

# Versions
v2 = {"name": "v2", "served": True, "storage": False, "schema": {"openAPIV3Schema": shapes["required"]}}
v3 = {"name": "v1beta1", "served": True, "storage": False}
c = crd(shapes["basic"], extra_versions=[v2, v3])
add("versions-first", c, "v1")
add("versions-second", c, "v2")
add("versions-schemaless", c, "v1beta1")
add("versions-unknown", c, "v9")
add("versions-v1alpha1", crd(shapes["basic"], version="v1alpha1"))

# Paths: namespaced/cluster x subresources
subs = {"none": None, "status": {"status": {}}, "scale": {"scale": {"specReplicasPath": ".spec.replicas", "statusReplicasPath": ".status.replicas"}},
        "both": {"status": {}, "scale": {"specReplicasPath": ".spec.replicas", "statusReplicasPath": ".status.replicas",
                                         "labelSelectorPath": ".status.selector"}}}
for scope in ["Namespaced", "Cluster"]:
    for sname, sub in subs.items():
        add(f"paths-{scope}-{sname}", crd(shapes["basic"], scope=scope, subresources=sub), paths=True)
add("paths-kind-articles-vowel", crd(shapes["basic"], kind="Ingress", plural="ingresses", subresources=subs["both"]), paths=True)
add("paths-kind-articles-consonant", crd(shapes["basic"], kind="Foo", plural="foos", subresources=subs["both"], group="a.b"), paths=True)
add("paths-selectable", crd(shapes["basic"], selectable=[".spec.image"], subresources=subs["status"]), paths=True)
add("paths-noschema", crd(None, subresources=subs["scale"]), paths=True)
add("paths-preserve", crd(shapes["basic"], preserve=True), paths=True)
add("paths-v1beta1", crd(shapes["basic"], version="v1beta1", group="x.y.z"), paths=True)
add("paths-embedded", crd(shapes["embedded"], subresources=subs["status"]), paths=True)
add("paths-versions-second", c, "v2", paths=True)


# ---- seeded random structural schemas -----------------------------------
def rand_leaf():
    t = rnd.choice(["string", "integer", "number", "boolean"])
    s = {"type": t}
    if rnd.random() < 0.4:
        if t == "string":
            s.update(rnd.choice([{"maxLength": rnd.randint(1, 9)}, {"pattern": "^a"}, {"format": "date-time"}, {"enum": ["a", "b"]}]))
        elif t == "integer":
            s.update(rnd.choice([{"minimum": 0}, {"maximum": 9, "exclusiveMaximum": True}, {"multipleOf": 3}, {"format": "int32"}]))
        elif t == "number":
            s.update(rnd.choice([{"minimum": 0.5}, {"format": "float"}]))
    if rnd.random() < 0.25:
        s["description"] = rnd.choice(["d", "A longer desc.", "x & y"])
    if rnd.random() < 0.15:
        s["default"] = {"string": "s", "integer": 1, "number": 1.5, "boolean": True}[t]
    return s


def rand_schema(depth, allow_nullable=True):
    r = rnd.random()
    if depth <= 0 or r < 0.3:
        return rand_leaf()
    if r < 0.55:
        props = {}
        nullable_used = False
        for i in range(rnd.randint(1, 3)):
            ch = rand_schema(depth - 1)
            # at most one nullable property per object (see module docstring)
            if ch.get("nullable"):
                if nullable_used:
                    ch.pop("nullable")
                nullable_used = True
            props["p%d" % i] = ch
        s = {"type": "object", "properties": props}
        if rnd.random() < 0.4:
            s["required"] = sorted(rnd.sample(list(props), rnd.randint(1, len(props))))
        if rnd.random() < 0.15:
            s["x-kubernetes-preserve-unknown-fields"] = True
        if rnd.random() < 0.1:
            s["x-kubernetes-map-type"] = "atomic"
        return finish(s, allow_nullable)
    if r < 0.75:
        s = {"type": "array", "items": rand_schema(depth - 1, allow_nullable)}
        if s["items"].get("nullable") and False:
            pass
        if rnd.random() < 0.3:
            s["x-kubernetes-list-type"] = "atomic"
        if rnd.random() < 0.3:
            s["minItems"] = rnd.randint(0, 3)
        return finish(s, allow_nullable)
    if r < 0.88:
        s = {"type": "object", "additionalProperties": rand_schema(depth - 1, False)}
        return finish(s, allow_nullable)
    if r < 0.94:
        return {"x-kubernetes-int-or-string": True}
    return {"type": "object", "x-kubernetes-embedded-resource": True, "x-kubernetes-preserve-unknown-fields": True}


def finish(s, allow_nullable):
    if allow_nullable and rnd.random() < 0.12:
        s["nullable"] = True
    if rnd.random() < 0.15:
        s["x-kubernetes-validations"] = [{"rule": "true"}]
    return s


for i in range(60):
    root_props = {"spec": rand_schema(3, True)}
    if rnd.random() < 0.3:
        root_props["status"] = rand_schema(2, True)
    s = {"type": "object", "properties": root_props}
    scope = rnd.choice(["Namespaced", "Cluster"])
    add(f"rand-{i}", crd(s, scope=scope, preserve=rnd.random() < 0.1,
                         selectable=[".spec.p0"] if rnd.random() < 0.2 else None))

json.dump({"cases": cases}, open(sys.argv[1], "w"), indent=1, sort_keys=True)
open(sys.argv[1], "a").write("\n")
print(len(cases), "cases", file=sys.stderr)
