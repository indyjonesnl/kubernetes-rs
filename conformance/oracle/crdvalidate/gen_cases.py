#!/usr/bin/env python3
"""Write cases.json: schemas x values for the CRD schema validator error lists.

Deterministic (seed 4796). Usage: gen_cases.py <out.json>
"""
import json, random, sys

rnd = random.Random(4796)
cases = []


def add(cid, schema, obj):
    cases.append({"id": cid, "schema": schema, "object": obj})


def obj(props, **kw):
    s = {"type": "object", "properties": props}
    s.update(kw)
    return s


STR, INT, NUM, BOOL = {"type": "string"}, {"type": "integer"}, {"type": "number"}, {"type": "boolean"}

# Values every scalar-ish schema is tried against.
POOL = [None, True, False, 0, 1, -1, 2, 3, 7, 10, 100, 101, -100, 1.0, 1.5, 2.5, 0.25, 0.1, 1e21,
        9007199254740993, "", "a", "ab", "abc", "abcdefgh", "abcdefghi", "xyz", "A", "1", "2",
        [], [1], [1, 1], [1, 2, 3], ["a", "a"], ["a", "b"], [None], [[1], [1]],
        {}, {"a": 1}, {"a": 1, "b": 2}, {"a": "x"}, {"k": None}]


def scalar_cases(name, schema, extra=()):
    vals = list(POOL) + list(extra)
    for i, v in enumerate(vals):
        add(f"{name}-{i}", schema, v)


# --- types and nullable
for t in ["string", "integer", "number", "boolean", "array", "object"]:
    scalar_cases(f"type-{t}", {"type": t})
    scalar_cases(f"type-{t}-nullable", {"type": t, "nullable": True})
scalar_cases("intorstring", {"x-kubernetes-int-or-string": True})
scalar_cases("intorstring-anyof", {"x-kubernetes-int-or-string": True, "anyOf": [{"type": "integer"}, {"type": "string"}]})
scalar_cases("untyped", {})

# --- strings
scalar_cases("minlen", {"type": "string", "minLength": 2})
scalar_cases("maxlen", {"type": "string", "maxLength": 3})
scalar_cases("maxlen1", {"type": "string", "maxLength": 1})
scalar_cases("len-both", {"type": "string", "minLength": 2, "maxLength": 3}, ["héé", "日本語日", "日本"])
scalar_cases("pattern", {"type": "string", "pattern": "^a+$"})
scalar_cases("pattern-unanchored", {"type": "string", "pattern": "b"})
scalar_cases("pattern-bad", {"type": "string", "pattern": "(unclosed"})
scalar_cases("pattern-bad2", {"type": "string", "pattern": "a**"})
scalar_cases("pattern-all", {"type": "string", "pattern": "^a+$", "minLength": 5, "maxLength": 2})

# --- MatchCount decides the "best" failing branch of anyOf/oneOf: a branch with a
# type contributes one more count than a type-less one. Equal counts keep the
# first branch, so these cases pin the count arithmetic.
scalar_cases("mc-anyof", {"anyOf": [{"minimum": 5}, {"type": "integer", "minimum": 10}]})
scalar_cases("mc-anyof-rev", {"anyOf": [{"type": "integer", "minimum": 10}, {"minimum": 5}]})
scalar_cases("mc-anyof-str", {"anyOf": [{"minLength": 5}, {"type": "string", "pattern": "^z"}]})
scalar_cases("mc-oneof", {"oneOf": [{"minimum": 50}, {"type": "integer", "minimum": 10}]})
scalar_cases("mc-oneof-rev", {"oneOf": [{"type": "integer", "minimum": 10}, {"minimum": 50}]})
scalar_cases("mc-anyof-three", {"anyOf": [{"maxLength": 0}, {"type": "string", "maxLength": 1}, {"type": "string", "format": "date", "maxLength": 2}]})

# --- enum
scalar_cases("enum-str", {"type": "string", "enum": ["a", "b", "abc"]}, ["b"])
scalar_cases("enum-int", {"type": "integer", "enum": [1, 2, 3]})
scalar_cases("enum-mixed", {"enum": ["a", 1, True, None, 1.5, [1], {"a": 1}]})
scalar_cases("enum-untyped-num", {"enum": [1, 2.5, "A"]}, [65])
scalar_cases("enum-nullable", {"type": "string", "nullable": True, "enum": ["a", None]})
scalar_cases("enum-quote", {"type": "string", "enum": ['q"uote', "back\\slash", "tab\t", "<amp&>"]})

# --- numbers
scalar_cases("min", {"type": "integer", "minimum": 2})
scalar_cases("min-excl", {"type": "integer", "minimum": 2, "exclusiveMinimum": True})
scalar_cases("max", {"type": "integer", "maximum": 10})
scalar_cases("max-excl", {"type": "integer", "maximum": 10, "exclusiveMaximum": True})
scalar_cases("min-frac", {"type": "number", "minimum": 0.5})
scalar_cases("max-frac", {"type": "number", "maximum": 2.5, "exclusiveMaximum": True})
scalar_cases("max-big", {"type": "number", "maximum": 1e6})
scalar_cases("min-neg", {"type": "number", "minimum": -1e-7})
scalar_cases("mult-2", {"type": "integer", "multipleOf": 2})
scalar_cases("mult-3", {"type": "number", "multipleOf": 3})
scalar_cases("mult-half", {"type": "number", "multipleOf": 0.5})
scalar_cases("mult-half-int", {"type": "integer", "multipleOf": 0.5})
scalar_cases("mult-tenth", {"type": "number", "multipleOf": 0.1})
scalar_cases("mult-zero", {"type": "number", "multipleOf": 0})
scalar_cases("mult-neg", {"type": "integer", "multipleOf": -2})
scalar_cases("mult-neg-num", {"type": "number", "multipleOf": -2.5})
scalar_cases("mult-int-with-frac-factor", {"type": "integer", "multipleOf": 2.5})
scalar_cases("range-all", {"type": "integer", "minimum": 5, "maximum": 3, "multipleOf": 4})
scalar_cases("number-no-type-min", {"minimum": 1})

# --- formats
FORMATS = {
    "uri": ["http://a.b/c", "/path", "a:b", "", "http://[::1", "ht tp://x", "mailto:x@y", "//host/x", "x"],
    "email": ["a@b.co", "a@b", "Name <a@b.co>", "a b@c", "", "@b", "a@", "\"q\"@x.org"],
    "hostname": ["example.com", "a", "-a", "a-", "a..b", "a.b.", "ex ample.com", "x" * 64, "a.b-c.d", "日本.jp", ""],
    "ipv4": ["1.2.3.4", "01.2.3.4", "1.2.3", "256.1.1.1", "::1", "::ffff:1.2.3.4", "", "1.2.3.4.5"],
    "ipv6": ["::1", "1.2.3.4", "fe80::1%eth0", "2001:db8::", "::ffff:1.2.3.4", "g::1", ""],
    "cidr": ["10.0.0.0/8", "10.0.0.0/33", "::/0", "1.2.3.4", "1.2.3.4/", "01.2.3.4/8", "::1/129", ""],
    "mac": ["00:00:5e:00:53:01", "00-00-5e-00-53-01", "0000.5e00.5301", "00:00:5e:00:53", "zz:00:5e:00:53:01", "", "02:00:5e:10:00:00:00:01"],
    "uuid": ["123e4567-e89b-12d3-a456-426614174000", "123E4567E89B12D3A456426614174000", "nope", "", "123e4567-e89b-12d3-a456-42661417400"],
    "uuid3": ["123e4567-e89b-32d3-a456-426614174000", "123e4567-e89b-12d3-a456-426614174000"],
    "uuid4": ["123e4567-e89b-42d3-a456-426614174000", "123e4567-e89b-42d3-c456-426614174000"],
    "uuid5": ["123e4567-e89b-52d3-a456-426614174000", "123e4567-e89b-52d3-1456-426614174000"],
    "isbn": ["0321751043", "978-0321751041", "0-321-75104-3", "0321751044", "x", ""],
    "isbn10": ["0321751043", "032175104X", "0321751044", "978-0321751041"],
    "isbn13": ["978-0321751041", "9780321751042", "0321751043", ""],
    "creditcard": ["4111111111111111", "4111 1111 1111 1111", "4111111111111112", "5500000000000004", "", "abc"],
    "ssn": ["123-45-6789", "123456789", "123 45 6789", "123-45-678", "12345678901", ""],
    "hexcolor": ["#FFFFFF", "fff", "#ggg", "#12345", "#1234567", ""],
    "rgbcolor": ["rgb(255,255,255)", "rgb( 1 , 2 , 3 )", "rgb(256,0,0)", "rgb(1,2)", "RGB(1,2,3)", ""],
    "byte": ["aGVsbG8=", "aGVsbG8", "aGVs", "", "a", "!!!!", "aGVsbG8==", "aGV sbG8="],
    "password": ["anything", "", "p@ss"],
    "date": ["2024-02-29", "2023-02-29", "2024-13-01", "2024-1-1", "20240101", "2024-01-01 ", "", "0000-01-01", "2024-04-31"],
    "date-time": ["2024-02-29T12:00:00Z", "2024-02-29t12:00:00z", "2024-02-29T25:00:00Z", "2024-02-29T12:00:00.123+01:00",
                  "2024-02-29T12:00:00", "2024-02-29 12:00:00Z", "2024-02-30T12:00:00Z", "", "abc", "2024-02-29T12:00:60Z"],
    "duration": ["1h", "1h30m", "5 minutes", "-1.5s", "0", "1", "abc", "", "1d", "2 weeks", "1.5h2", "9999999999999h", "1x"],
    "bsonobjectid": ["507f1f77bcf86cd799439011", "507F1F77BCF86CD799439011", "507f1f77bcf86cd79943901", "zzzzzzzzzzzzzzzzzzzzzzzz", ""],
    "k8s-short-name": ["a", "a-b", "-a", "a-", "A", "a.b", "a" * 63, "a" * 64, ""],
    "k8s-long-name": ["a.b", "a-b.c", "a..b", ".a", "a.", "A.b", "a" * 253, ("a" * 63 + ".") * 4 + "a", ""],
    "no-such-format": ["x", ""],
}
for fmt, vals in FORMATS.items():
    for i, v in enumerate(vals):
        add(f"fmt-{fmt}-{i}", {"type": "string", "format": fmt}, v)
    # also a non-string value against a formatted schema
    for j, v in enumerate([1, 1.5, True, None, [], {}]):
        add(f"fmt-{fmt}-nonstr-{j}", {"type": "string", "format": fmt}, v)
add("fmt-int32", {"type": "integer", "format": "int32"}, 1)
add("fmt-int32-big", {"type": "integer", "format": "int32"}, 5000000000)
add("fmt-int64", {"type": "integer", "format": "int64"}, 1.5)
add("fmt-double", {"type": "number", "format": "double"}, 1)
add("fmt-float", {"type": "number", "format": "float"}, "x")
add("fmt-fmtonly-string", {"format": "date"}, "2024-01-01")
add("fmt-fmtonly-int", {"format": "int32"}, "x")

# --- arrays
ITEMS_INT = {"type": "array", "items": INT}
for name, sch in {
    "arr-items": ITEMS_INT,
    "arr-min": {"type": "array", "minItems": 2},
    "arr-max": {"type": "array", "maxItems": 2},
    "arr-max1": {"type": "array", "maxItems": 1},
    "arr-unique": {"type": "array", "uniqueItems": True},
    "arr-all": {"type": "array", "minItems": 2, "maxItems": 1, "uniqueItems": True, "items": STR},
    "arr-tuple": {"type": "array", "items": [INT, STR]},
    "arr-tuple-addl-false": {"type": "array", "items": [INT, STR], "additionalItems": False},
    "arr-tuple-addl-true": {"type": "array", "items": [INT, STR], "additionalItems": True},
    "arr-tuple-addl-schema": {"type": "array", "items": [INT, STR], "additionalItems": BOOL},
    "arr-addl-only": {"type": "array", "additionalItems": INT},
    "arr-nested": {"type": "array", "items": {"type": "array", "items": INT, "minItems": 1}},
    "arr-objects": {"type": "array", "items": obj({"n": INT}, required=["n"])},
}.items():
    scalar_cases(name, sch, [[1, "a"], [1, "a", True], [1, "a", True, False, 5], [1, 2], ["a"], [[1], []],
                              [{"n": 1}, {"n": "x"}, {}], [1.0, 1], [1, 1.0]])

# --- objects
OB = {"a": INT, "b": STR}
for name, sch in {
    "obj-props": obj(OB),
    "obj-required": obj(OB, required=["a", "b"]),
    "obj-required-extra": obj(OB, required=["z", "a"]),
    "obj-minprops": {"type": "object", "minProperties": 2},
    "obj-maxprops": {"type": "object", "maxProperties": 1},
    "obj-maxprops0": {"type": "object", "maxProperties": 0},
    "obj-addl-false": obj(OB, additionalProperties=False),
    "obj-addl-true": obj(OB, additionalProperties=True),
    "obj-addl-schema": obj(OB, additionalProperties=INT),
    "obj-addl-only-schema": {"type": "object", "additionalProperties": STR},
    "obj-pattern": {"type": "object", "patternProperties": {"^a": INT, "b$": STR}},
    "obj-pattern-addl-false": {"type": "object", "patternProperties": {"^a": INT}, "additionalProperties": False},
    "obj-pattern-addl-schema": obj(OB, patternProperties={"^x": INT}, additionalProperties=BOOL),
    "obj-deps-prop": {"type": "object", "dependencies": {"a": ["b"], "b": ["a", "c"]}},
    "obj-deps-schema": {"type": "object", "dependencies": {"a": {"required": ["z"]}}},
    "obj-nested": obj({"spec": obj({"n": INT, "list": {"type": "array", "items": obj({"v": STR}, required=["v"])}}, required=["n"])}, required=["spec"]),
    "obj-map": {"type": "object", "additionalProperties": {"type": "object", "properties": {"x": INT}, "required": ["x"]}},
    "obj-dotted-keys": {"type": "object", "additionalProperties": INT},
}.items():
    scalar_cases(name, sch, [
        {"a": 1, "b": "x"}, {"a": "x", "b": 1}, {"a": 1}, {"b": "x"}, {"a": 1, "b": "x", "c": True},
        {"abc": 1, "xb": "s"}, {"abc": "no", "xb": 5}, {"a": None}, {"b": None},
        {"spec": {"n": 1, "list": [{"v": "a"}, {}]}}, {"spec": {"list": [{"v": 1}]}}, {"spec": 3}, {},
        {"k1": {"x": 1}, "k2": {"x": "bad"}, "k3": {}}, {"a.b": 1, "c.d": "x"}, {"xq": 1, "xz": "s", "other": True},
        {"a": 1, "c": 1},
    ])

# --- combinators
for name, sch in {
    "allof": {"allOf": [{"type": "integer"}, {"minimum": 5}, {"maximum": 10}]},
    "allof-obj": {"allOf": [obj({"a": INT}, required=["a"]), obj({"b": STR}, required=["b"])]},
    "anyof": {"anyOf": [{"type": "integer", "minimum": 5}, {"type": "string", "minLength": 2}]},
    "anyof-obj": {"anyOf": [obj({"a": INT}, required=["a"]), obj({"b": STR}, required=["b"])]},
    "oneof": {"oneOf": [{"type": "integer"}, {"type": "number", "minimum": 5}]},
    "oneof-obj": {"oneOf": [obj({"a": INT}, required=["a"]), obj({"b": STR}, required=["b"])]},
    "oneof-str": {"oneOf": [{"type": "string", "maxLength": 3}, {"type": "string", "pattern": "^a"}]},
    "not": {"not": {"type": "string"}},
    "not-obj": {"not": obj({"a": INT}, required=["a"])},
    "mixed": {"type": "object", "allOf": [{"required": ["a"]}], "anyOf": [{"required": ["b"]}, {"required": ["c"]}],
              "oneOf": [{"properties": {"a": INT}}, {"properties": {"a": STR}}], "not": {"required": ["d"]}},
    "nested-comb": obj({"x": {"anyOf": [INT, {"type": "string", "enum": ["a", "b"]}]}}),
    "oneof-in-array": {"type": "array", "items": {"oneOf": [INT, STR]}},
    "anyof-best": {"anyOf": [obj({"a": INT, "b": INT}, required=["a", "b"]), obj({"a": STR}, required=["a"]), {"type": "string"}]},
}.items():
    scalar_cases(name, sch, [
        {"a": 1}, {"b": "x"}, {"a": 1, "b": "x"}, {"c": 1}, {"a": 1, "b": "x", "d": 2}, {"a": "s", "b": 3},
        {"x": 1}, {"x": "a"}, {"x": "z"}, {"x": True}, [1, "a"], [True], 5, "a", "ab", "abcd",
    ])

# --- root-level / path shape
add("path-root-required", {"type": "object", "required": ["a"]}, {})
add("path-nested-array-index", obj({"l": {"type": "array", "items": obj({"m": {"type": "array", "items": INT}})}}),
    {"l": [{"m": [1, "x"]}, {"m": ["y"]}]})
add("path-map-key-dot", {"type": "object", "additionalProperties": INT}, {"a.b": "x"})
add("path-prop-dotted", obj({"a.b": INT}), {"a.b": "x"})
add("path-root-type", {"type": "object"}, "s")
add("path-root-null", {"type": "object"}, None)

# --- seeded random schemas x random values
def rand_schema(depth=0):
    r = rnd.random()
    if depth >= 2 or r < 0.35:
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
            if rnd.random() < .2: s["exclusiveMinimum"] = True
        if rnd.random() < .2: s["nullable"] = True
        return s
    if r < 0.6:
        s = {"type": "array", "items": rand_schema(depth + 1)}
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


for i in range(400):
    sch = rand_schema()
    for j in range(4):
        add(f"rand-{i}-{j}", sch, rand_value())

out = sys.argv[1] if len(sys.argv) > 1 else "cases.json"
with open(out, "w") as f:
    json.dump({"cases": cases}, f, indent=1, sort_keys=True)
    f.write("\n")
print(f"{len(cases)} cases")
