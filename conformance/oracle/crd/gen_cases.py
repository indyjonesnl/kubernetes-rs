#!/usr/bin/env python3
"""Write cases.json: hand-written structural schemas x seeded object mutations."""
import copy, json, random, sys

S = {}
S["basic"] = {"type": "object", "properties": {
    "spec": {"type": "object", "required": ["name"], "properties": {
        "name": {"type": "string", "minLength": 2, "maxLength": 8, "pattern": "^[a-z]+$"},
        "replicas": {"type": "integer", "minimum": 0, "maximum": 10, "default": 1},
        "ratio": {"type": "number", "multipleOf": 0.5},
        "mode": {"type": "string", "enum": ["a", "b"], "default": "a"},
        "flag": {"type": "boolean"},
        "tags": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 3, "uniqueItems": True},
        "opt": {"type": "string", "nullable": True},
        "labels": {"type": "object", "additionalProperties": {"type": "string"}},
    }},
    "status": {"type": "object", "properties": {"phase": {"type": "string"}}},
}}
S["preserve"] = {"type": "object", "x-kubernetes-preserve-unknown-fields": True, "properties": {
    "known": {"type": "string"},
    "inner": {"type": "object", "properties": {"x": {"type": "integer"}}},
    "free": {"type": "object", "x-kubernetes-preserve-unknown-fields": True},
}}
S["embedded"] = {"type": "object", "properties": {"spec": {"type": "object", "properties": {
    "tmpl": {"type": "object", "x-kubernetes-embedded-resource": True, "properties": {"spec": {"type": "object", "properties": {"a": {"type": "string"}}}}},
    "any": {"x-kubernetes-int-or-string": True},
    "raw": {"x-kubernetes-preserve-unknown-fields": True},
}}}}
S["listmap"] = {"type": "object", "properties": {"spec": {"type": "object", "properties": {
    "items": {"type": "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k"],
              "items": {"type": "object", "required": ["k"], "properties": {"k": {"type": "string"}, "v": {"type": "integer", "default": 5}}}},
    "set": {"type": "array", "x-kubernetes-list-type": "set", "items": {"type": "string"}},
    "atomic": {"type": "array", "x-kubernetes-list-type": "atomic", "items": {"type": "integer"}},
}}}}
S["defaults"] = {"type": "object", "properties": {"spec": {"type": "object", "default": {}, "properties": {
    "a": {"type": "string", "default": "x"},
    "n": {"type": "object", "default": {"q": 1}, "properties": {"q": {"type": "integer"}, "r": {"type": "integer", "default": 2}}},
    "arr": {"type": "array", "items": {"type": "object", "properties": {"d": {"type": "string", "default": "dd"}}}},
    "nn": {"type": "string", "default": "z"},
    "nul": {"type": "string", "nullable": True, "default": "z"},
}}}}
S["combinators"] = {"type": "object", "properties": {"spec": {"type": "object", "properties": {
    "v": {"anyOf": [{"type": "integer"}, {"type": "string"}], "x-kubernetes-int-or-string": True},
    "o": {"oneOf": [{"required": ["a"]}, {"required": ["b"]}], "properties": {"a": {"type": "string"}, "b": {"type": "string"}}},
    "n": {"not": {"enum": ["bad"]}, "type": "string"},
    "all": {"allOf": [{"minLength": 2}, {"maxLength": 4}], "type": "string"},
    "fmt": {"type": "string", "format": "date-time"},
    "ip": {"type": "string", "format": "ipv4"},
    "email": {"type": "string", "format": "email"},
}}}}
S["bad-nonstructural"] = {"type": "object", "properties": {"a": {}}, "additionalProperties": {"type": "string"}}
S["bad-ref"] = {"type": "object", "properties": {"a": {"$ref": "#/definitions/x"}}}
S["props-addl"] = {"type": "object", "properties": {"m": {"type": "object", "additionalProperties": {"type": "object", "properties": {"x": {"type": "string", "default": "d"}}}}, "n": {"type": "object", "additionalProperties": True}}}

VALS = [None, True, False, 0, 1, -1, 3, 11, 2.5, 0.3, "", "a", "ab", "abc", "abcdefghij", "A1", "bad", "2020-01-01T00:00:00Z", "1.2.3.4", "x@y.z", [], {}, ["a"], ["a", "a"], ["a", "b", "c", "d"], [1], {"k": "v"}]
KEYS = ["name", "replicas", "ratio", "mode", "flag", "tags", "opt", "labels", "phase", "known", "inner", "free", "x", "extra", "unknown", "k", "v", "set", "atomic", "items", "a", "b", "n", "q", "r", "d", "arr", "nn", "nul", "m", "tmpl", "any", "raw", "apiVersion", "kind", "metadata", "spec", "status"]

def mutate(rng, schema, depth=0):
    """Random object guided loosely by the schema, then perturbed."""
    t = schema.get("type")
    if depth > 3 or rng.random() < 0.15:
        return rng.choice(VALS)
    props = schema.get("properties")
    if t == "object" or props:
        o = {}
        for k, sub in (props or {}).items():
            if rng.random() < 0.7:
                o[k] = mutate(rng, sub, depth + 1)
        for _ in range(rng.randint(0, 2)):
            o[rng.choice(KEYS)] = rng.choice(VALS) if rng.random() < .6 else mutate(rng, {"type": "object"}, depth + 2)
        ap = schema.get("additionalProperties")
        if isinstance(ap, dict) and rng.random() < .7:
            o[rng.choice(["p", "q", "r"])] = mutate(rng, ap, depth + 1)
        return o
    if t == "array":
        it = schema.get("items", {})
        return [mutate(rng, it, depth + 1) for _ in range(rng.randint(0, 3))]
    return rng.choice(VALS)

HAND = {
    "basic": [{}, {"spec": {"name": "ab"}}, {"spec": {}}, {"spec": {"name": "x"}}, {"spec": {"name": "abc", "tags": ["a", "a"]}},
              {"spec": {"name": "abc", "opt": None, "flag": None}}, {"spec": {"name": "abc", "ratio": 1.25}}, {"spec": {"name": "abc", "extra": 1}, "zzz": {}}],
    "preserve": [{"known": "a", "u": 1, "inner": {"x": 1, "y": 2}, "free": {"a": {"b": 1}}}],
    "embedded": [{"spec": {"tmpl": {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "n", "junk": 1}, "spec": {"a": "b", "c": "d"}, "other": 1}, "any": 1, "raw": {"a": [1, {"b": 2}]}}, "apiVersion": "a/v1", "kind": "K", "metadata": {"name": "n"}}],
    "listmap": [{"spec": {"items": [{"k": "a"}, {"k": "a"}], "set": ["x", "x"], "atomic": [1, 1]}},
                {"spec": {"items": [{"k": "a"}, {"v": 1}, {"k": 1}], "set": [1, {"a": 1}]}},
                {"spec": {"items": [{"k": "a", "v": None}]}}],
    "defaults": [{}, {"spec": None}, {"spec": {"n": None, "nn": None, "nul": None, "arr": [{}, {"d": None}]}}, {"spec": {"n": {}}}],
    "props-addl": [{"m": {"a": {}, "b": {"x": None}}, "n": {"z": 1}}],
}

def main():
    rng = random.Random(4796)
    cases = []
    for name, schema in S.items():
        objs = list(HAND.get(name, []))
        for _ in range(0 if name.startswith("bad") else 25):
            objs.append(mutate(rng, schema))
        if name.startswith("bad"):
            objs = [{}]
        for i, o in enumerate(objs):
            cases.append({"id": f"{name}-{i}", "schema": schema, "object": o, "root": i % 2 == 0})
    json.dump({"cases": cases}, open(sys.argv[1], "w"), indent=1, sort_keys=True)
    open(sys.argv[1], "a").write("\n")
main()
