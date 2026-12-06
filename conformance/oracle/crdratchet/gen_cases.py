#!/usr/bin/env python3
"""Write cases.json: (schema, old, new) triples for CRD update validation with
ratcheting (apiextensions customResourceStrategy.ValidateUpdate).

Deterministic (seed 4829). Usage: gen_cases.py <out.json>
"""
import copy, json, random, sys

rnd = random.Random(4829)
cases = []


def add(cid, schema, old, new):
    cases.append({"id": cid, "schema": schema, "old": old, "new": new})


def obj(props, **kw):
    s = {"type": "object", "properties": props}
    s.update(kw)
    return s


STR, INT = {"type": "string"}, {"type": "integer"}


def pairs(name, schema, values):
    """Every (old, new) pair over a pool: same-invalid, changed, valid->invalid..."""
    for i, o in enumerate(values):
        for j, n in enumerate(values):
            add(f"{name}-{i}-{j}", schema, o, n)


# --- scalars: ratchet only when the value is unchanged
pairs("minlen", {"type": "string", "minLength": 3}, ["", "ab", "abc", "abcd", None])
pairs("maxint", {"type": "integer", "maximum": 5}, [0, 5, 6, 7, None])
pairs("enum", {"type": "string", "enum": ["a", "b"]}, ["a", "c", "d", None])
pairs("pattern", {"type": "string", "pattern": "^a+$"}, ["a", "b", "ab", "aaa"])
pairs("type-int", {"type": "integer"}, [1, "x", 1.5, True, None])
pairs("multipleof", {"type": "integer", "multipleOf": 3}, [3, 4, 5, 9])

# --- objects: per-field ratcheting, required, additional
S = obj({"a": {"type": "string", "minLength": 3}, "b": {"type": "integer", "maximum": 5},
         "c": obj({"d": {"type": "string", "enum": ["x", "y"]}})}, required=["a"])
objs = [
    {"a": "abc", "b": 1}, {"a": "ab", "b": 1}, {"a": "ab", "b": 9}, {"a": "abc", "b": 9},
    {"b": 1}, {"a": "abc", "c": {"d": "x"}}, {"a": "abc", "c": {"d": "z"}},
    {"a": "ab", "c": {"d": "z"}}, {"a": "abc", "c": {}}, {"a": "abc", "c": None},
    {"a": "abc", "extra": 1},
]
pairs("object", S, objs)
pairs("object-root-meta", obj({"kind": STR, "apiVersion": STR, "spec": {"type": "string", "minLength": 3}}),
      [{"kind": "A", "apiVersion": "v1", "spec": "ab"}, {"kind": "A", "apiVersion": "v1", "spec": "abcd"},
       {"kind": "B", "apiVersion": "v1", "spec": "ab"}])
pairs("root-kind-enum", obj({"kind": {"type": "string", "enum": ["A"]}, "apiVersion": {"type": "string", "enum": ["v1"]}}),
      [{"kind": "A", "apiVersion": "v1"}, {"kind": "B", "apiVersion": "v1"}, {"kind": "A", "apiVersion": "v2"}])
# kind/apiVersion on the root are never ratcheted, however unchanged: only the
# other field changes, so the root itself is not equal.
pairs("root-kind-enum-spec", obj({"kind": {"type": "string", "enum": ["A"]}, "apiVersion": {"type": "string", "enum": ["v1"]},
                                  "spec": STR}),
      [{"kind": "B", "apiVersion": "v1", "spec": "x"}, {"kind": "B", "apiVersion": "v1", "spec": "y"},
       {"kind": "A", "apiVersion": "v2", "spec": "x"}, {"kind": "A", "apiVersion": "v2", "spec": "y"}])
pairs("minprops", obj({"a": STR}, minProperties=2), [{"a": "x"}, {"a": "x", "b": 1}, {"a": "y"}])
pairs("maxprops", {"type": "object", "maxProperties": 1}, [{"a": 1}, {"a": 1, "b": 2}, {"a": 2, "b": 2}])

# --- additionalProperties (Key correlates through additionalProperties; patternProperties
# is rejected by structural schemas, so CRDs cannot carry it)
pairs("addl-schema", {"type": "object", "additionalProperties": {"type": "string", "minLength": 2}},
      [{"a": "x"}, {"a": "xy"}, {"a": "x", "b": "y"}, {"b": "y"}, {}])
pairs("addl-false", obj({"a": STR}, additionalProperties=False), [{"a": "x"}, {"a": "x", "z": 1}, {"z": 1}])
# properties not in the schema: Key() cannot correlate them, so the object never ratchets
pairs("unknown-field", obj({"a": {"type": "string", "minLength": 3}}),
      [{"a": "ab"}, {"a": "ab", "u": 1}, {"a": "ab", "u": 2}])
pairs("preserve-unknown", obj({"a": {"type": "string", "minLength": 3}}, **{"x-kubernetes-preserve-unknown-fields": True}),
      [{"a": "ab"}, {"a": "ab", "u": 1}, {"a": "abc", "u": 1}])

# --- arrays: atomic (default), set, map; unchanged / reordered / added / removed
item = obj({"k": {"type": "string"}, "v": {"type": "integer", "maximum": 5}}, required=["k"])
for lt, extra in [("atomic", {"x-kubernetes-list-type": "atomic"}), ("default", {}),
                  ("set", {"x-kubernetes-list-type": "set"}),
                  ("map1", {"x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k"]}),
                  ("map2", {"x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k", "v"]})]:
    sch = {"type": "array", "items": item, **extra}
    lists = [
        [], [{"k": "a", "v": 1}], [{"k": "a", "v": 9}], [{"k": "a", "v": 9}, {"k": "b", "v": 1}],
        [{"k": "b", "v": 1}, {"k": "a", "v": 9}], [{"k": "a", "v": 9}, {"k": "b", "v": 9}],
        [{"k": "a", "v": 9}, {"k": "a", "v": 9}], [{"k": "b", "v": 1}], [{"v": 1}],
        [{"k": "a", "v": 1}, {"k": "b", "v": 1}], [{"k": "a", "v": 2}, {"k": "b", "v": 1}],
    ]
    pairs(f"list-{lt}", sch, lists)
    pairs(f"list-{lt}-wrapped", obj({"items": sch}), [{"items": l} for l in lists[:7]])
# list-level errors ratchet only when the whole list is equal, which for a
# map list is order-insensitive (every item correlates by key and is equal).
mk = {"type": "array", "items": item, "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k"]}
mlists = [[{"k": "a", "v": 1}, {"k": "b", "v": 1}], [{"k": "b", "v": 1}, {"k": "a", "v": 1}],
          [{"k": "a", "v": 1}, {"k": "c", "v": 1}], [{"k": "a", "v": 2}, {"k": "b", "v": 1}],
          [{"k": "b", "v": 9}, {"k": "a", "v": 1}], [{"k": "a", "v": 1}, {"k": "b", "v": 9}]]
pairs("list-map-maxitems", {**mk, "maxItems": 1}, mlists)
pairs("list-map-minitems", {**mk, "minItems": 3}, mlists)
pairs("list-map-wrapped-maxitems", obj({"l": {**mk, "maxItems": 1}}), [{"l": l} for l in mlists])
for lt in ("atomic", "set"):
    sch = {"type": "array", "items": STR, "x-kubernetes-list-type": lt, "maxItems": 1}
    pairs(f"list-{lt}-maxitems", sch, [["a", "b"], ["b", "a"], ["a", "c"]])
pairs("list-scalar-set", {"type": "array", "items": {"type": "integer", "maximum": 5}, "x-kubernetes-list-type": "set"},
      [[1, 2], [2, 1], [1, 9], [9, 1], [9, 9]])
pairs("list-unique", {"type": "array", "items": INT, "uniqueItems": True}, [[1, 2], [1, 1], [2, 2], [1, 1, 2]])
pairs("list-minitems", {"type": "array", "items": STR, "minItems": 2}, [[], ["a"], ["a", "b"], ["b"]])
pairs("list-maxitems", {"type": "array", "items": STR, "maxItems": 1}, [["a"], ["a", "b"], ["a", "c"]])
pairs("list-null-items", {"type": "array", "items": {"type": "string", "nullable": True}}, [[None], ["a", None], [1]])

# --- composition: allOf / anyOf / oneOf / not under ratcheting
pairs("allof", obj({"a": {"allOf": [{"type": "string"}, {"minLength": 3}]}}),
      [{"a": "ab"}, {"a": "abc"}, {"a": 1}])
pairs("anyof", obj({"a": {"anyOf": [{"type": "integer", "minimum": 10}, {"type": "string", "minLength": 3}]}}),
      [{"a": "ab"}, {"a": 3}, {"a": 11}, {"a": "abc"}])
pairs("oneof", obj({"a": {"oneOf": [{"type": "integer"}, {"type": "number", "minimum": 2}]}}),
      [{"a": 1}, {"a": 3}, {"a": 1.5}, {"a": "s"}])
pairs("not", obj({"a": {"not": {"type": "string"}}}), [{"a": "s"}, {"a": 1}, {"a": "t"}])
pairs("toplevel-anyof-required", obj({"a": STR, "b": STR}, anyOf=[{"required": ["a"]}, {"required": ["b"]}]),
      [{}, {"a": "x"}, {"b": "y"}, {"c": 1}])

# --- match counts: branches with and without a type contribute different
# MatchCounts, which picks the "best" failing branch (anyOf/oneOf).
for name, sch in [
    ("mc-anyof", {"anyOf": [{"minimum": 5}, {"type": "integer", "minimum": 10}]}),
    ("mc-anyof2", {"anyOf": [{"type": "integer", "minimum": 10}, {"minimum": 5}]}),
    ("mc-anyof-str", {"anyOf": [{"minLength": 5}, {"type": "string", "pattern": "^z"}]}),
    ("mc-oneof", {"oneOf": [{"minimum": 50}, {"type": "integer", "minimum": 10}]}),
    ("mc-oneof2", {"oneOf": [{"type": "integer", "minimum": 10}, {"minimum": 50}]}),
    ("mc-anyof-nested", obj({"a": {"anyOf": [{"minimum": 5}, {"type": "integer", "minimum": 10}]}})),
]:
    vals = [1, 3, 7, 12, 60, "ab", "zzzzzz", {"a": 1}, {"a": 7}, {"a": 12}]
    pairs(name, sch, vals)

# --- nulls and type changes across the update
pairs("null-nullable", obj({"a": {"type": "string", "nullable": True}}), [{"a": None}, {"a": "x"}, {"a": 1}, {}])
pairs("null-not-nullable", obj({"a": STR}), [{"a": None}, {"a": "x"}, {}])
pairs("intorstring", {"x-kubernetes-int-or-string": True}, [1, "a", 1.5, True, None])
pairs("type-change", obj({"a": {"type": "integer", "maximum": 3}}), [{"a": 9}, {"a": "9"}, {"a": 9.5}, {"a": [9]}, {"a": {"x": 9}}])

# --- numbers: int vs float representations
pairs("num-repr", obj({"a": {"type": "number", "maximum": 1}}), [{"a": 2}, {"a": 2.0}, {"a": 2.5}, {"a": 1}])

# --- random schemas: old random, new = old mutated (so equal parts exist)


def rand_schema(depth=0):
    r = rnd.random()
    if depth >= 2 or r < 0.4:
        t = rnd.choice(["string", "integer", "number", "boolean"])
        s = {"type": t}
        if t == "string":
            if rnd.random() < .5: s["minLength"] = rnd.randint(0, 3)
            if rnd.random() < .5: s["maxLength"] = rnd.randint(0, 4)
            if rnd.random() < .3: s["pattern"] = rnd.choice(["^a", "b$", "^[a-c]+$"])
            if rnd.random() < .3: s["enum"] = rnd.sample(["a", "b", "ab", "abc"], 2)
        elif t in ("integer", "number"):
            if rnd.random() < .5: s["minimum"] = rnd.choice([0, 1, 2.5])
            if rnd.random() < .5: s["maximum"] = rnd.choice([5, 10, 7.5])
            if rnd.random() < .3: s["multipleOf"] = rnd.choice([2, 3, 0.5, 1])
        if rnd.random() < .2: s["nullable"] = True
        return s
    if r < 0.6:
        s = {"type": "array", "items": rand_schema(depth + 1)}
        lt = rnd.choice([None, "atomic", "set"])
        if lt: s["x-kubernetes-list-type"] = lt
        if rnd.random() < .4: s["minItems"] = rnd.randint(0, 2)
        if rnd.random() < .4: s["maxItems"] = rnd.randint(1, 3)
        if rnd.random() < .3: s["uniqueItems"] = True
        return s
    props = {k: rand_schema(depth + 1) for k in rnd.sample(["a", "b", "c", "d"], rnd.randint(1, 3))}
    s = {"type": "object", "properties": props}
    if rnd.random() < .5: s["required"] = rnd.sample(list(props), rnd.randint(1, len(props)))
    if rnd.random() < .3: s["additionalProperties"] = rnd.choice([False, STR, INT])
    if rnd.random() < .2: s["minProperties"] = rnd.randint(1, 3)
    if rnd.random() < .15: s["anyOf"] = [{"required": [k]} for k in list(props)[:2]]
    return s


def rand_value(depth=0):
    r = rnd.random()
    if depth >= 2 or r < 0.5:
        return rnd.choice([None, True, 0, 1, 2, 5, 11, -1, 1.5, 2.5, 7.5, "", "a", "ab", "abc", "abcd", "b", "xyz"])
    if r < 0.75:
        return [rand_value(depth + 1) for _ in range(rnd.randint(0, 4))]
    return {k: rand_value(depth + 1) for k in rnd.sample(["a", "b", "c", "d", "e"], rnd.randint(0, 4))}


def mutate(v):
    if isinstance(v, dict) and v:
        v = copy.deepcopy(v)
        k = rnd.choice(list(v))
        r = rnd.random()
        if r < .3: del v[k]
        elif r < .6: v[k] = mutate(v[k])
        else: v[rnd.choice(["a", "b", "c", "z"])] = rand_value(2)
        return v
    if isinstance(v, list):
        v = copy.deepcopy(v)
        r = rnd.random()
        if v and r < .3: v.pop(rnd.randrange(len(v)))
        elif v and r < .5: v.reverse()
        elif v and r < .8:
            i = rnd.randrange(len(v)); v[i] = mutate(v[i])
        else: v.append(rand_value(2))
        return v
    return rand_value(2) if rnd.random() < .6 else v


for i in range(500):
    sch = rand_schema()
    old = rand_value()
    for j in range(4):
        new = old if j == 0 else mutate(old)
        add(f"rand-{i}-{j}", sch, old, new)

out = sys.argv[1] if len(sys.argv) > 1 else "cases.json"
with open(out, "w") as f:
    json.dump({"cases": cases}, f, indent=1, sort_keys=True)
    f.write("\n")
print(f"{len(cases)} cases")
