#!/usr/bin/env python3
"""Write cases.json: schemas with x-kubernetes-validations x (object, old) pairs."""
import json, os

def V(rule, **kw):
    d = {"rule": rule}
    d.update(kw)
    return d

def obj(props, vals=None, **kw):
    s = {"type": "object", "properties": props}
    if vals:
        s["x-kubernetes-validations"] = vals
    s.update(kw)
    return s

INT = {"type": "integer"}
STR = {"type": "string"}
cases = []

def add(cid, schema, o, old=None, budget=0, root=False):
    c = {"id": cid, "schema": schema, "object": o}
    if old is not None:
        c["oldObject"] = old
    if budget:
        c["budget"] = budget
    if root:
        c["root"] = True
    cases.append(c)

# --- plain rules on an object
S = obj({"a": INT, "b": INT, "s": STR}, [V("self.a < self.b")])
for i, o in enumerate([{"a": 1, "b": 2}, {"a": 3, "b": 2}, {"a": 1}, {}, {"a": "x", "b": 2}]):
    add(f"plain-{i}", S, o)

# values that do not match the schema: `UnstructuredToVal` returns a
# `types.NewErr` for the value, raised when the value is accessed (#5635)
INTS = {"type": "array", "items": INT}
M = obj({"a": INT, "o": obj({"x": INT}), "l": INTS, "m": {"type": "object", "additionalProperties": INT},
         "d": {"type": "string", "format": "duration"}, "t": {"type": "string", "format": "date-time"},
         "n": {"type": "integer", "nullable": True}, "b": {"type": "boolean"}, "s": STR,
         "ios": {"x-kubernetes-int-or-string": True}, "num": {"type": "number"}})
def bad(cid, rule, o, old=None, schema=None):
    s = dict(schema or M)
    s["x-kubernetes-validations"] = [V(rule)]
    add(f"lazy-{cid}", s, o, old)

bad("unused", "self.a == 1", {"a": 1, "s": 5})
bad("has", "has(self.a)", {"a": "x"})
bad("access", "self.a == 1", {"a": "x"})
bad("nested-object", "self.o.x == 1", {"o": "x"})
bad("nested-field", "self.o.x == 1", {"o": {"x": "y"}})
bad("has-nested", "has(self.o.x)", {"o": "x"})
bad("or-absorbs", "self.a == 1 || self.s == 'q'", {"a": "x", "s": "q"})
bad("and-absorbs", "self.a == 1 && self.s == 'no'", {"a": "x", "s": "q"})
bad("index", "self.l[1] == 2", {"l": [1, "x"]})
bad("index-good", "self.l[0] == 1", {"l": [1, "x"]})
bad("size", "self.l.size() == 2", {"l": [1, "x"]})
bad("all", "self.l.all(x, x > 0)", {"l": [1, "x"]})
bad("exists", "self.l.exists(x, x == 1)", {"l": ["x", 1]})
bad("in", "1 in self.l", {"l": ["x", 1]})
bad("in-missing", "3 in self.l", {"l": ["x", 1]})
bad("list-eq", "self.l == [1, 2]", {"l": [1, "x"]})
bad("list-eq-size", "self.l == [1]", {"l": [1, "x"]})
bad("list-ne", "self.l != [1, 2]", {"l": [1, "x"]})
bad("map-value", "self.m['k'] == 1", {"m": {"k": "x"}})
bad("map-eq", "self.m == {'k': 1}", {"m": {"k": "x"}})
bad("sum", "self.l.sum() == 1", {"l": [1, "x"]})
bad("list-type", "self.l.size() == 1", {"l": "x"})
bad("duration", "self.d > duration('1s')", {"d": "soon"})
bad("date-time", "self.t > timestamp('2000-01-01T00:00:00Z')", {"t": "soon"})
bad("boolean", "self.b", {"b": "x"})
bad("number", "self.num > 1.0", {"num": "x"})
bad("int-or-string", "self.ios == 1", {"ios": True})
bad("null-property", "has(self.n)", {"n": None})
bad("null-item", "self.l[0] == 1", {"l": [None]})
bad("null-item-nullable", "self.l[0] == null", {"l": [None]}, schema=obj({"l": {"type": "array", "items": {"type": "integer", "nullable": True}}}))
bad("oldself", "self.a == oldSelf.a", {"a": 1}, {"a": "x"})
bad("root", "self > 0", "x", schema={"type": "integer"})
bad("has-absent-parent", "has(self.o.x)", {})
bad("absent-parent", "self.o.x == 1", {})
bad("absent-key", "self.m['zz'] == 1", {"m": {}})
bad("key-in-map", "'k' in self.m", {"m": {"k": "x"}})
bad("key-in-object", "has(self.o)", {"o": "x"})
bad("all-false-first", "self.l.all(x, x > 5)", {"l": [1, "x"]})
bad("all-error-first", "self.l.all(x, x > 5)", {"l": ["x", 1]})
bad("exists-none", "self.l.exists(x, x == 5)", {"l": ["x", 1]})
bad("map-macro", "self.l.map(x, x + 1).size() == 2", {"l": ["x", 1]})
bad("filter-macro", "self.l.filter(x, true).size() == 2", {"l": [1, "x"]})
bad("oldself-optional-unused", "self.a == 1", {"a": 1}, {"a": "x"})
bad("map-literal", "{'k': self.a}.size() == 1", {"a": "x"})
bad("list-literal", "[self.a, 1].size() == 2", {"a": "x"})
bad("list-ne-literal", "[self.a] != [1]", {"a": "x"})

# string formats: `strfmt` / `time.Parse` / `encoding/base64` accept-and-error
F = obj({"d": {"type": "string", "format": "date"}, "t": {"type": "string", "format": "date-time"},
         "y": {"type": "string", "format": "byte"}})
for i, v in enumerate(["x", "2020-1-02", "2020-13-01", "2020-02-30", "2020-01-02x", "2020-01-02", ""]):
    bad(f"date-{i}", "self.d > timestamp('2000-01-01T00:00:00Z')", {"d": v}, schema=F)
for i, v in enumerate(["2020-01-02", "2020-01-02T3:04:05", "2020-01-02T03:04:05", "2020-01-02T25:04:05",
                       "2020-01-02T03:04:05+01:00", "2020-01-02T03:04:05.5Z", "2020-01-02T03:04:60Z",
                       "2020-01-02T03:04:05junk", "2020-02-30T03:04:05", ""]):
    bad(f"date-time-{i}", "self.t > timestamp('2000-01-01T00:00:00Z')", {"t": v}, schema=F)
for i, v in enumerate(["!!!!", "YQ", "YQ=", "YQ==x", "Y=Q=", "YQ==", "YQ\n==", "", "YWJjZ", "YR=="]):
    bad(f"byte-{i}", "size(self.y) > 0", {"y": v}, schema=F)

# list library over mismatched elements: isSorted / indexOf stop early
L = obj({"l": INTS, "s": {"type": "array", "items": STR}, "o": {"type": "array", "items": INTS}})
def lib(cid, rule, o, schema=L):
    bad(f"lib-{cid}", rule, o, schema=schema)
lib("sorted-unsorted-first", "self.l.isSorted()", {"l": [2, 1, "x"]})
lib("sorted-error-first", "self.l.isSorted()", {"l": ["x", 2, 1]})
lib("sorted-error-after-sorted", "self.l.isSorted()", {"l": [1, 2, "x"]})
lib("not-sorted", "!self.l.isSorted()", {"l": [2, 1, "x"]})
lib("sum", "self.l.sum() > 0", {"l": [1, "x"]})
lib("min", "self.l.min() > 0", {"l": ["x", 1]})
lib("max", "self.l.max() > 0", {"l": [1, "x"]})
lib("indexof-before", "self.l.indexOf(1) == 0", {"l": [1, "x"]})
lib("indexof-after", "self.l.indexOf(1) == 1", {"l": ["x", 1]})
lib("indexof-missing", "self.l.indexOf(3) == -1", {"l": ["x", 1]})
lib("lastindexof", "self.l.lastIndexOf(1) == 1", {"l": ["x", 1]})
lib("join", "self.s.join() == 'a'", {"s": ["a", 1]})
lib("literal-eq", "[1, 2] == self.l", {"l": [1, "x"]})
lib("literal-ne", "[1, 2] != self.l", {"l": [1, "x"]})
lib("literal-eq-false", "[3, 2] == self.l", {"l": [1, "x"]})
lib("literal-in", "self.l in [[1, 2]]", {"l": [1, "x"]})

# `x-kubernetes-list-type` map / set equality and `+`
def lst(items, **kw):
    return dict({"type": "array", "items": items}, **kw)
def SET(items=INT):
    return lst(items, **{"x-kubernetes-list-type": "set"})
ITEM = obj({"k": STR, "v": INT})
MAP = lst(ITEM, **{"x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k"]})
T = obj({"s": SET(), "s2": SET(), "m": MAP, "m2": MAP, "a": lst(INT), "a2": lst(INT),
         "d": SET({"type": "string", "format": "date"}), "d2": SET({"type": "string", "format": "date"}),
         "w": obj({"s": SET()}), "w2": obj({"s": SET()}),
         "n": lst(SET()), "n2": lst(SET()),
         "am": {"type": "object", "additionalProperties": SET()}, "am2": {"type": "object", "additionalProperties": SET()}})
def lt(cid, rule, o, old=None):
    bad(f"lt-{cid}", rule, o, old, schema=T)
kv = lambda k, v: {"k": k, "v": v}
for name, rule, o in [
    ("set-reordered", "self.s == self.s2", {"s": [1, 2], "s2": [2, 1]}),
    ("set-ne", "self.s != self.s2", {"s": [1, 2], "s2": [2, 1]}),
    ("set-differs", "self.s == self.s2", {"s": [1, 2], "s2": [2, 3]}),
    ("set-size", "self.s == self.s2", {"s": [1, 2], "s2": [1]}),
    ("set-invalid-self", "self.s == self.s2", {"s": [1, "x"], "s2": [1, 2]}),
    ("set-invalid-other", "self.s == self.s2", {"s": [1, 2], "s2": [1, "x"]}),
    ("set-invalid-both", "self.s == self.s2", {"s": [1, "x"], "s2": [1, "x"]}),
    ("set-invalid-ne", "self.s != self.s2", {"s": [1, "x"], "s2": [1, "x"]}),
    ("set-literal", "self.s == [2, 1]", {"s": [1, 2]}),
    ("literal-set", "[2, 1] == self.s", {"s": [1, 2]}),
    ("set-add", "self.s + self.s2 == self.s", {"s": [1, 2], "s2": [2, 1]}),
    ("set-add-size", "(self.s + [2, 3]).size() == 3", {"s": [1, 2]}),
    ("set-add-literal", "self.s + [3] == [3, 2, 1]", {"s": [1, 2]}),
    ("atomic-reordered", "self.a == self.a2", {"a": [1, 2], "a2": [2, 1]}),
    ("atomic-add-size", "(self.a + self.a2).size() == 4", {"a": [1, 2], "a2": [2, 1]}),
    ("date-set", "self.d == self.d2", {"d": ["2020-01-01"], "d2": ["2020-01-01"]}),
    ("nested-list", "self.n == self.n2", {"n": [[1, 2]], "n2": [[2, 1]]}),
    ("nested-map", "self.am == self.am2", {"am": {"k": [1, 2]}, "am2": {"k": [2, 1]}}),
    ("list-literal", "[self.s] == [self.s2]", {"s": [1, 2], "s2": [2, 1]}),
    ("in", "self.s in self.n", {"s": [2, 1], "n": [[1, 2]]}),
    ("indexof", "self.n.indexOf(self.s) == 0", {"s": [2, 1], "n": [[1, 2]]}),
    ("iter-var", "self.n.all(x, x == self.s)", {"s": [2, 1], "n": [[1, 2]]}),
    ("index", "self.n[0] == self.s", {"s": [2, 1], "n": [[1, 2]]}),
    ("conditional", "(self.s.size() > 0 ? self.s : self.a) == self.s2", {"s": [1, 2], "a": [], "s2": [2, 1]}),
]:
    lt(name, rule, o)
lt("oldself", "self.s == oldSelf.s", {"s": [1, 2]}, {"s": [2, 1]})
# object types differ per field, so maps and objects compare against oldSelf
AB, BA = [kv("a", 1), kv("b", 2)], [kv("b", 2), kv("a", 1)]
AX = [kv("a", "x"), kv("b", 2)]
for name, rule, new, old in [
    ("map-reordered", "self.m == oldSelf.m", AB, BA),
    ("map-ne", "self.m != oldSelf.m", AB, BA),
    ("map-differs", "self.m == oldSelf.m", [kv("a", 1)], [kv("a", 2)]),
    ("map-missing-key", "self.m == oldSelf.m", [kv("a", 1)], [kv("b", 1)]),
    ("map-invalid-self", "self.m == oldSelf.m", AX, BA),
    ("map-invalid-old", "self.m == oldSelf.m", BA, AX),
    ("map-invalid-ne", "self.m != oldSelf.m", AX, BA),
    ("map-add", "self.m + oldSelf.m == self.m", AB, [kv("a", 1)]),
    ("map-add-overwrite", "(self.m + oldSelf.m)[0].v == 9", [kv("a", 1)], [kv("a", 9), kv("c", 3)]),
    ("map-in", "self.m[0] in oldSelf.m", AB, BA),
    ("map-size", "self.m == oldSelf.m", AB, [kv("a", 1)]),
]:
    lt(name, rule, {"m": new}, {"m": old})
# an element that is not an object: `toMapKey` returns a `types.NewErr` that is
# used as the key itself, so nothing finds it
GOOD = [kv("a", 1), kv("b", 2)]
for name, bad_el in [("string", "x"), ("null", None), ("list", [1])]:
    for side, new, old in [("self", [bad_el, kv("b", 2)], GOOD), ("old", GOOD, [bad_el, kv("b", 2)]),
                           ("both", [bad_el, kv("b", 2)], [bad_el, kv("b", 2)]),
                           ("last", [kv("a", 1), bad_el], GOOD)]:
        for op, rule in [("eq", "self.m == oldSelf.m"), ("ne", "self.m != oldSelf.m")]:
            lt(f"map-element-{name}-{side}-{op}", rule, {"m": new}, {"m": old})
lt("map-element-add-self", "(self.m + oldSelf.m).size() == 3", {"m": ["x", kv("b", 2)]}, {"m": GOOD})
lt("map-element-add-old", "(self.m + oldSelf.m).size() == 3", {"m": GOOD}, {"m": ["x", kv("b", 2)]})
lt("nested-object", "self.w == oldSelf.w", {"w": {"s": [1, 2]}}, {"w": {"s": [2, 1]}})
lib("sum-first", "self.l.sum() > 0", {"l": ["x", 1]})
lib("max-first", "self.l.max() > 0", {"l": ["x", 1]})
lib("join-first", "self.s.join() == 'a'", {"s": [1, "a"]})
lib("join-first-separator", "self.s.join(',') == 'a'", {"s": [1, "a"]})
lib("size-first", "self.l.size() == 2", {"l": ["x", 1]})
lib("add-first", "(self.l + [1]).size() == 3", {"l": ["x", 1]})
lib("add-second", "([1] + self.l).size() == 3", {"l": ["x", 1]})
lib("sets-contains-first", "sets.contains(self.l, [1])", {"l": ["x", 1]})
lib("sets-contains-later", "sets.contains(self.l, [1])", {"l": [1, "x"]})
lib("sets-contains-missing", "sets.contains(self.l, [3])", {"l": [1, "x"]})
lib("sets-equivalent", "sets.equivalent(self.l, [1])", {"l": [1, "x"]})
lib("sets-intersects", "sets.intersects([1], self.l)", {"l": [1, "x"]})
lib("sets-contains-right", "sets.contains([1], self.l)", {"l": [1, "x"]})
lib("optional-of", "optional.of(self.l[0]).hasValue()", {"l": [1]})
lib("ip-canonical", "ip.isCanonical(self.s[0])", {"s": ["127.0.0.1"]})
lib("join-separator", "self.s.join(',') == 'a'", {"s": ["a", 1]})
# the needle of a list function is an error: the operator is strict
N = obj({"a": INT, "l": INTS, "e": INTS, "s": SET(), "m": {"type": "object", "additionalProperties": INT}})
BAD_NEEDLE = {"a": "x", "l": [1, 2], "e": [], "s": [1, 2], "m": {"k": 1}}
for name, rule in [
    ("in-list", "self.a in self.l"), ("not-in-list", "!(self.a in self.l)"), ("in-empty", "self.a in self.e"),
    ("in-set", "self.a in self.s"), ("in-literal", "self.a in [1, 2]"), ("in-map", "string(self.a) in self.m"),
    ("in-dyn", "dyn(self.a) in self.l"), ("in-concat", "self.a in (self.l + self.e)"),
    ("in-element", "[self.a][0] in self.l"), ("in-absorbed", "self.a in self.l || self.l.size() == 2"),
    ("in-var", "[self.a].exists(x, x in self.l)"), ("indexof", "self.l.indexOf(self.a) == -1"),
    ("lastindexof", "self.l.lastIndexOf(self.a) == -1"), ("sets-contains", "sets.contains(self.l, [self.a])"),
    ("sets-intersects", "!sets.intersects([self.a], self.l)"),
]:
    lib(f"needle-{name}", rule, BAD_NEEDLE, schema=N)
# the operand of a relative attribute is an error: the attribute is still observed
for name, rule in [
    ("index", "[self.a][0] == 1"), ("index-div", "[1 / 0][0] == 1"), ("select", "[self.a][0].x == 1"),
    ("select-div", "{'x': 1 / 0}.x == 1"), ("has", "has([dyn(self.a)][0].x)"), ("map-index", "{'x': self.a}['x'] == 1"),
    ("key-div", "self.l[1 / 0] == 1"), ("literal-key-div", "[1, 2][1 / 0] == 1"), ("nested", "[[self.a][0]][0] == 1"),
    ("call-base", "dyn(self.a)[0] == 1"), ("attr-base", "self.l[self.a] == 1"),
]:
    lib(f"attr-error-{name}", rule, BAD_NEEDLE, schema=N)
lib("needle-item", "self.o[0][0] in self.l", {"o": [["x"]], "l": [1]})
lib("needle-comprehension", "self.s.all(x, x in self.l)", {"s": ["a", 1], "l": [1]}, schema=obj({"s": lst(INT), "l": INTS}))
lib("indexof-error-item", "self.o.indexOf([1]) == 1", {"o": [["x"], [1]]})

# message / default message / whitespace trimmed
for i, m in enumerate(["", "a must be less than b", "  padded  ", "multi\nline"]):
    add(f"message-{i}", obj({"a": INT, "b": INT}, [V("self.a < self.b", message=m)]), {"a": 5, "b": 1})

# messageExpression
for i, me in enumerate([
    "'a=' + string(self.a)", "'x' + 'y'", "self.zzz", "1 + 1", "''", "'bad\\nnewline'",
    "'a' * 3", "string(self.a / 0)", "self.a < self.b ? 'lt' : 'ge'",
]):
    add(f"msgexpr-{i}", obj({"a": INT, "b": INT}, [V("self.a < self.b", message="static", messageExpression=me)]), {"a": 5, "b": 1})
add("msgexpr-no-message", obj({"a": INT}, [V("self.a < 0", messageExpression="'got ' + string(self.a)")]), {"a": 5})

# reasons
for r in ["FieldValueInvalid", "FieldValueForbidden", "FieldValueRequired", "FieldValueDuplicate"]:
    add(f"reason-{r}", obj({"a": INT}, [V("self.a < 0", reason=r, message="neg")]), {"a": 1})
    add(f"reason-nested-{r}", obj({"spec": obj({"a": INT}, [V("self.a < 0", reason=r, message="neg")])}), {"spec": {"a": 1}})

# fieldPath
for i, fp in enumerate([".a", ".b", ".c.d", ".l[0]", ".m['k']", ".a.b", ".s"]):
    sch = obj({"a": INT, "b": INT, "s": STR,
               "c": obj({"d": INT}),
               "l": {"type": "array", "items": INT},
               "m": {"type": "object", "additionalProperties": INT}},
              [V("self.a < 0", fieldPath=fp, message="bad path")])
    add(f"fieldpath-{i}", sch, {"a": 1, "b": 2, "s": "q", "c": {"d": 4}, "l": [7], "m": {"k": 9}})
add("fieldpath-reason", obj({"a": INT}, [V("self.a < 0", fieldPath=".a", reason="FieldValueForbidden", message="no")]), {"a": 1})

# value types in the error (scalar rules render the value; object/array omit it)
add("scalar-int", {"type": "integer", "x-kubernetes-validations": [V("self > 5")]}, 3)
add("scalar-str", {"type": "string", "x-kubernetes-validations": [V("self.startsWith('a')")]}, "bcd")
add("scalar-bool", {"type": "boolean", "x-kubernetes-validations": [V("self")]}, False)
add("scalar-num", {"type": "number", "x-kubernetes-validations": [V("self > 1.5")]}, 1.25)
add("array-fail", {"type": "array", "items": INT, "x-kubernetes-validations": [V("size(self) > 2")]}, [1])
add("map-fail", {"type": "object", "additionalProperties": INT, "x-kubernetes-validations": [V("size(self) > 2")]}, {"a": 1})
add("null-skipped", obj({"a": {"type": "integer", "nullable": True, "x-kubernetes-validations": [V("self > 100")]}}), {"a": None})
add("int-or-string", {"x-kubernetes-int-or-string": True, "x-kubernetes-validations": [V("type(self) == int ? self > 1 : self != ''")]}, 0)
add("int-or-string-str", {"x-kubernetes-int-or-string": True, "x-kubernetes-validations": [V("type(self) == int ? self > 1 : self != ''")]}, "")

# several rules, multiple failures
add("multi-rule", obj({"a": INT, "b": INT}, [V("self.a > 10", message="m1"), V("self.b > 10", message="m2"), V("self.a < self.b")]), {"a": 1, "b": 2})

# runtime errors
add("rt-nosuchkey", obj({"a": INT}, [V("self.a > 0 && self.zzz > 0")]), {"a": 1})
add("rt-nosuchkey-opt", obj({"a": INT, "b": INT}, [V("self.b > 0")]), {"a": 1})
add("rt-divzero", obj({"a": INT}, [V("10 / self.a > 0")]), {"a": 0})
add("rt-index", obj({"l": {"type": "array", "items": INT}}, [V("self.l[5] > 0")]), {"l": [1]})
add("rt-overflow", obj({"a": INT}, [V("self.a + 9223372036854775807 > 0")]), {"a": 5})
add("rt-has-ok", obj({"a": INT}, [V("has(self.a) && self.a > 0")]), {})
add("rt-msg-on-error", obj({"a": INT}, [V("10 / self.a > 0", message="custom")]), {"a": 0})

# nested: rules at several levels, lists, maps
NEST = obj({
    "spec": obj({
        "replicas": INT,
        "min": INT,
        "items": {"type": "array", "items": obj({"n": INT, "m": INT}, [V("self.n <= self.m", message="item order")])},
        "byName": {"type": "object", "additionalProperties": obj({"v": INT}, [V("self.v > 0", message="positive")])},
        "tags": {"type": "array", "items": {"type": "string", "x-kubernetes-validations": [V("self != ''", message="empty tag")]}},
    }, [V("self.replicas >= self.min", message="replicas>=min")]),
}, [V("self.spec.replicas < 100", message="root cap")])
add("nest-ok", NEST, {"spec": {"replicas": 3, "min": 1, "items": [{"n": 1, "m": 2}], "byName": {"a": {"v": 1}}, "tags": ["x"]}})
add("nest-bad", NEST, {"spec": {"replicas": 300, "min": 400, "items": [{"n": 3, "m": 2}, {"n": 1, "m": 2}, {"n": 5, "m": 4}], "byName": {"a": {"v": 0}, "b": {"v": 2}, "c": {"v": -1}}, "tags": ["", "x", ""]}})

# transition rules
TR = obj({"a": INT, "b": INT}, [V("self.a >= oldSelf.a", message="a must not decrease")])
add("trans-create", TR, {"a": 1, "b": 1})
add("trans-update-ok", TR, {"a": 2}, old={"a": 1})
add("trans-update-bad", TR, {"a": 0}, old={"a": 1})
add("trans-update-missing-old-field", TR, {"a": 0}, old={"b": 1})
TRS = {"type": "string", "x-kubernetes-validations": [V("self == oldSelf", message="immutable")]}
add("trans-scalar-same", obj({"s": TRS}), {"s": "x"}, old={"s": "x"})
add("trans-scalar-diff", obj({"s": TRS}), {"s": "y"}, old={"s": "x"})
add("trans-scalar-new-field", obj({"s": TRS}), {"s": "y"}, old={})
OOS = obj({"a": {"type": "integer", "x-kubernetes-validations": [V("!oldSelf.hasValue() || self >= oldSelf.value()", optionalOldSelf=True, message="oos")]}})
add("optold-create", OOS, {"a": 1})
add("optold-update-bad", OOS, {"a": 0}, old={"a": 5})
add("optold-update-ok", OOS, {"a": 7}, old={"a": 5})
add("optold-update-new", OOS, {"a": 7}, old={})
LM = obj({"l": {"type": "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k"],
                "items": obj({"k": STR, "v": INT}, [V("self.v >= oldSelf.v", message="v monotone")])}})
add("trans-listmap", LM, {"l": [{"k": "a", "v": 1}, {"k": "b", "v": 5}, {"k": "c", "v": 0}]},
    old={"l": [{"k": "b", "v": 6}, {"k": "a", "v": 0}]})
LA = obj({"l": {"type": "array", "items": obj({"v": INT}, [V("self.v >= oldSelf.v", message="atomic idx")])}})
add("trans-list-atomic", LA, {"l": [{"v": 1}]}, old={"l": [{"v": 5}]})

# ratcheting: an unchanged failing value becomes a warning; changed stays an error
RAT = obj({"a": {"type": "integer", "x-kubernetes-validations": [V("self > 10", message="a>10")]}, "b": INT})
add("rat-unchanged", RAT, {"a": 1, "b": 2}, old={"a": 1, "b": 1})
add("rat-changed", RAT, {"a": 2, "b": 2}, old={"a": 1, "b": 1})
add("rat-new-field", RAT, {"a": 2}, old={})
RATP = obj({"spec": obj({"a": INT, "b": INT}, [V("self.a > self.b", message="a>b")])})
add("rat-parent-unchanged", RATP, {"spec": {"a": 1, "b": 2}}, old={"spec": {"a": 1, "b": 2}})
add("rat-parent-changed", RATP, {"spec": {"a": 1, "b": 3}}, old={"spec": {"a": 1, "b": 2}})
RATL = obj({"l": {"type": "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["k"],
                  "items": obj({"k": STR, "v": INT}, [V("self.v > 0", message="v>0")])}})
add("rat-listmap", RATL, {"l": [{"k": "a", "v": 0}, {"k": "b", "v": 0}]}, old={"l": [{"k": "a", "v": 0}, {"k": "b", "v": 1}]})
RATA = obj({"l": {"type": "array", "items": obj({"v": INT}, [V("self.v > 0", message="v>0")])}})
add("rat-list-atomic", RATA, {"l": [{"v": 0}]}, old={"l": [{"v": 0}]})
RATM = obj({"m": {"type": "object", "additionalProperties": obj({"v": INT}, [V("self.v > 0", message="v>0")])}})
add("rat-map", RATM, {"m": {"a": {"v": 0}, "b": {"v": 0}}}, old={"m": {"a": {"v": 0}, "b": {"v": 5}}})
RATT = obj({"a": {"type": "integer", "x-kubernetes-validations": [V("self > 10 && self >= oldSelf", message="t")]}})
add("rat-transition-not-ratcheted", RATT, {"a": 1}, old={"a": 1})

# cost budget
LOOP = obj({"l": {"type": "array", "items": INT, "maxItems": 1000}}, [V("self.l.all(x, self.l.all(y, x + y >= 0))", message="loop")])
big = list(range(0, 60))
add("cost-ok", LOOP, {"l": big})
add("cost-small-budget", LOOP, {"l": big}, budget=100)
add("cost-tiny-budget", obj({"a": INT}, [V("self.a > 0")]), {"a": 1}, budget=1)
add("cost-rules-drain", obj({"a": INT}, [V("self.a > 0", message="r1"), V("self.a > 1", message="r2"), V("self.a > 2", message="r3")]), {"a": 1}, budget=4)
add("cost-second-node", obj({"x": obj({"a": INT}, [V("self.a > 5", message="x")]), "y": obj({"a": INT}, [V("self.a > 5", message="y")])}), {"x": {"a": 1}, "y": {"a": 1}}, budget=3)

# string/list/map functions, formats
add("fn-str", obj({"s": STR}, [V("self.s.matches('^[a-z]+$')", message="lower"), V("self.s.size() < 4", message="short")]), {"s": "ABCDEF"})
add("fn-dt", obj({"t": {"type": "string", "format": "date-time"}}, [V("timestamp(self.t) > timestamp('2030-01-01T00:00:00Z')", message="future")]), {"t": "2020-01-01T00:00:00Z"})
add("fn-dur", obj({"d": {"type": "string", "format": "duration"}}, [V("self.d < duration('1h')", message="short dur")]), {"d": "2h"})
add("fn-quantity", obj({"q": STR}, [V("quantity(self.q).isLessThan(quantity('1'))", message="small")]), {"q": "5"})
add("fn-set", obj({"l": {"type": "array", "items": STR}}, [V("self.l.all(x, self.l.exists_one(y, y == x))", message="uniq")]), {"l": ["a", "a", "b"]})
add("fn-map", obj({"m": {"type": "object", "additionalProperties": STR}}, [V("self.m.all(k, k.startsWith('k')) && self.m.size() > 5", message="prefixed")]), {"m": {"k1": "a", "k2": "b"}})  # no short-circuit: Go iterates maps in random order, so a failing all() has a nondeterministic cost
add("fn-url", obj({"u": STR}, [V("url(self.u).getHostname() == 'ok'", message="host")]), {"u": "http://bad.example/x"})
add("fn-escape", obj({"namespace": INT, "self": INT, "int": INT}, [V("self.__namespace__ > 0 && self.__self__ > 0 && self.__int__ > 0", message="esc")]), {"namespace": 0, "self": 1, "int": 1})
add("fn-preserve", {"type": "object", "x-kubernetes-preserve-unknown-fields": True, "x-kubernetes-validations": [V("self.size() > 5", message="unk")]}, {"a": 1})
add("fn-embedded", obj({"e": {"type": "object", "x-kubernetes-embedded-resource": True, "x-kubernetes-preserve-unknown-fields": True, "x-kubernetes-validations": [V("self.metadata.name == 'x'", message="name")]}}), {"e": {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "y"}}})
add("fn-root-meta", obj({"spec": INT}, [V("self.metadata.name == 'x'", message="rootname")]), {"spec": 1, "metadata": {"name": "y"}}, root=True)
add("fn-bytes", obj({"b": {"type": "string", "format": "byte"}}, [V("size(self.b) > 5", message="bytes")]), {"b": "YWJj"})

# kubernetes.quantity library (apiserver/pkg/cel/library/quantity.go)
def qrule(rule, val="5", **kw):
    return (obj({"q": STR, "r": STR}, [V(rule, **kw)]), {"q": val, "r": "2"})
for i, (rule, q) in enumerate([
    ("quantity(self.q).isLessThan(quantity('1'))", "5"),
    ("quantity(self.q).isGreaterThan(quantity('10'))", "5"),
    ("quantity(self.q).compareTo(quantity('5')) == 1", "5"),
    ("quantity(self.q).compareTo(quantity('0.2G')) == 0", "200M"),
    ("quantity(self.q).compareTo(quantity('50Mi')) == 1", "50M"),
    ("quantity(self.q).compareTo(quantity('50M')) == 1", "50Mi"),
    ("quantity(self.q).isInteger()", "50k"),
    ("quantity(self.q).isInteger()", "9999999999999999999999999999999999999G"),
    ("quantity(self.q).isInteger()", "1500m"),
    ("quantity(self.q).asInteger() == 1", "50k"),
    ("quantity(self.q).asInteger() == 1", "9999999999999999999999999999999999999G"),
    ("quantity(self.q).asInteger() == 1", "1500m"),
    ("quantity(self.q).asApproximateFloat() > 1.0", "1500m"),
    ("quantity(self.q).asApproximateFloat() < 1.0", "50k"),
    ("sign(quantity(self.q)) == 1", "-5"),
    ("sign(quantity(self.q)) == 1", "0"),
    ("sign(quantity(self.q)) == -1", "3"),
    ("quantity(self.q).add(quantity('20k')) == quantity('70k')", "40k"),
    ("quantity(self.q).add(quantity('20k')) == quantity('70k')", "50k"),
    ("quantity(self.q).add(20) == quantity('50020')", "50k"),
    ("quantity(self.q).add(20) == quantity('50021')", "50k"),
    ("quantity(self.q).sub(quantity('20k')) == quantity('30k')", "40k"),
    ("quantity(self.q).sub(20000) == quantity('30k')", "40k"),
    ("quantity(self.q).add(20).sub(quantity('100k')).sub(-50000) == quantity('20')", "50k"),
    ("isQuantity(self.q)", "1.3Gi"),
    ("isQuantity(self.q)", "1,3G"),
    ("isQuantity(self.q)", "10000k"),
    ("isQuantity(self.q)", "200K"),
    ("isQuantity(self.q)", "Three"),
    ("isQuantity(self.q)", "Mi"),
    ("isQuantity(self.q)", ""),
    ("isQuantity(self.q)", "1e3"),
    ("isQuantity(self.q)", "1E3"),
    ("isQuantity(self.q)", ".5"),
    ("isQuantity(self.q)", "+5"),
    ("isQuantity(self.q)", "5 "),
    ("quantity(self.q) == quantity('1000')", "1k"),
    ("quantity(self.q) == quantity('1000')", "1Ki"),
    ("quantity(self.q) == quantity('1')", "1000m"),
    ("quantity(self.q) != quantity('1')", "1000m"),
    ("quantity(self.q).isLessThan(quantity(self.r))", "1"),
    ("quantity(self.q).isGreaterThan(quantity(self.r))", "1"),
    ("quantity(self.q).add(quantity(self.r)).isGreaterThan(quantity('100'))", "1"),
    ("quantity(self.q).isInteger()", ""),
    ("sign(quantity(self.q)) > 0", "abc"),
]):
    sch, o = qrule(rule, q)
    add(f"quantity-{i}", sch, o)
# Quantity parsing edge cases: isQuantity verdict and the parsed value.
for i, q in enumerate(["Mi", "M", "Ki", ".", "1.", "1.G", ".5", "-.5", "-", "+", "0.5Mi", "1e", "1e3", "1E-3", "1e+3", "1ee3", "1.5Ki", "0", "00", "007", "0.0", "1m", "1u", "1n", "1.0001n", "0.1234567891m", "1k1", "1 k", " 1", "1_0", "١", "1Gi", "1Pi", "8Ei", "9Ei", "-9223372036854775808", "9223372036854775807", "9223372036854775808", "1e18", "1e19", "123456789012345678901234567890", "1e-30", "5ki", "5Ei1", "1E", "1E+", "1e1000"]):
    add(f"quantity-parse-{i}", obj({"q": STR}, [V("isQuantity(self.q)")]), {"q": q})
    add(f"quantity-int-{i}", obj({"q": STR}, [V("quantity(self.q).asInteger() == 424242")]), {"q": q})
    add(f"quantity-flt-{i}", obj({"q": STR}, [V("quantity(self.q).asApproximateFloat() == 424242.0")]), {"q": q})
    add(f"quantity-isint-{i}", obj({"q": STR}, [V("quantity(self.q).isInteger() && false")]), {"q": q})

add("quantity-msgexpr", obj({"q": STR}, [V("sign(quantity(self.q)) < 0", message="m", messageExpression="'q=' + string(quantity(self.q).asInteger())")]), {"q": "7"})
add("quantity-type-int", obj({"q": STR}, [V("type(quantity(self.q)) == int")]), {"q": "7"})

# kubernetes.urls library (apiserver/pkg/cel/library/urls.go)
for i, (rule, u) in enumerate([
    ("url(self.u).getScheme() == 'x'", "https://user:pw@example.com:8080/a/b%20c?q=1&q=2&z=#frag"),
    ("url(self.u).getHost() == 'x'", "https://user:pw@example.com:8080/a/b?q=1"),
    ("url(self.u).getHostname() == 'x'", "https://example.com:8080/a"),
    ("url(self.u).getHostname() == 'x'", "http://[::1]:80/a"),
    ("url(self.u).getHost() == 'x'", "http://[::1]:80/a"),
    ("url(self.u).getPort() == 'x'", "https://example.com:8080/a"),
    ("url(self.u).getPort() == 'x'", "https://example.com/a"),
    ("url(self.u).getEscapedPath() == 'x'", "https://example.com/a/b%20c/d%2Fe"),
    ("url(self.u).getEscapedPath() == 'x'", "https://example.com"),
    ("url(self.u).getEscapedPath() == 'x'", "https://example.com/a b"),
    ("url(self.u).getQuery()['q'] == ['x']", "https://example.com/a?q=1&q=2"),
    ("url(self.u).getQuery()['zz'] == ['x']", "https://example.com/a?q=1"),
    ("size(url(self.u).getQuery()) == 99", "https://example.com/a?q=1&r=2&s"),
    ("url(self.u).getQuery()['q'] == ['x']", "https://example.com/a?q=%41%20b"),
    ("url(self.u).getScheme() == 'x'", "/just/a/path"),
    ("url(self.u).getScheme() == 'x'", "not a url"),
    ("url(self.u).getScheme() == 'x'", ""),
    ("url(self.u).getScheme() == 'x'", "mailto:a@b.c"),
    ("url(self.u).getScheme() == 'x'", "http://example.com/a#frag"),
    ("url(self.u).getEscapedPath() == 'x'", "http://example.com/a#frag"),
    ("url(self.u).getQuery()['q'] == ['x']", "http://example.com/a?q=1#frag"),
    ("url(self.u).getHost() == 'x'", "http://exa mple.com/"),
    ("url(self.u).getHost() == 'x'", "http://example.com:abc/"),
    ("url(self.u).getHost() == 'x'", "//example.com/a"),
    ("url(self.u).getScheme() == 'x'", "HTTP://EXAMPLE.com/A"),
    ("url(self.u).getHostname() == 'x'", "HTTP://EXAMPLE.com/A"),
    ("isURL(self.u)", "https://example.com/a"),
    ("isURL(self.u)", "/a/b"),
    ("isURL(self.u)", "a/b"),
    ("isURL(self.u)", ""),
    ("isURL(self.u)", "http://[::1"),
    ("isURL(self.u)", "http://a b/"),
    ("isURL(self.u)", "http://example.com/%zz"),
    ("isURL(self.u)", "mailto:x@y.z"),
    ("isURL(self.u)", "https://example.com/a#frag"),
    ("url(self.u) == url('https://example.com/')", "https://example.com/"),
    ("type(url(self.u)) == string", "https://example.com/a"),
]):
    add(f"url-{i}", obj({"u": STR}, [V(rule)]), {"u": u})

# allOf: upstream builds AllOfValidators (validation.go:153-163) and evaluates
# them in Validator.validate (:322-335), BUT NewValidator is gated by
# hasXValidations (:896-917), which does not look at allOf. Rules only under
# allOf therefore never run (the *-only cases); with a rule elsewhere the
# validator exists and allOf rules run (the *-with-gate cases).
AO = {"allOf": [{"x-kubernetes-validations": [V("self.a < self.b", message="a<b in allOf")]}]}
GATE = [V("true", message="gate")]
S_AO = obj({"a": INT, "b": INT}, None, **AO)
S_AOG = obj({"a": INT, "b": INT}, GATE, **AO)
add("allof-only-root-fail", S_AO, {"a": 3, "b": 2}, root=True)
add("allof-only-nested-prop-fail", obj({"spec": S_AO}), {"spec": {"a": 3, "b": 2}})
add("allof-with-gate-root-fail", S_AOG, {"a": 3, "b": 2}, root=True)
add("allof-with-gate-root-ok", S_AOG, {"a": 1, "b": 2}, root=True)
add("allof-with-gate-root-fail-update", S_AOG, {"a": 3, "b": 2}, {"a": 1, "b": 2}, root=True)
add("allof-with-gate-nested-prop-fail", obj({"spec": S_AOG}), {"spec": {"a": 3, "b": 2}})
add("allof-with-gate-array-item-fail", {"type": "array", "items": S_AOG}, [{"a": 1, "b": 2}, {"a": 3, "b": 2}])
add("allof-with-gate-map-value-fail", {"type": "object", "additionalProperties": S_AOG}, {"k": {"a": 3, "b": 2}})
add("allof-with-gate-transition-fail", obj({"a": INT}, GATE, allOf=[{"x-kubernetes-validations": [V("self.a >= oldSelf.a", message="no decrease")]}]),
    {"a": 1}, {"a": 5}, root=True)
add("allof-two-branches", obj({"a": INT, "b": INT}, GATE, allOf=[
    {"x-kubernetes-validations": [V("self.a > 10", message="first")]},
    {"x-kubernetes-validations": [V("self.b > 10", message="second")]}]), {"a": 1, "b": 1}, root=True)
add("allof-plus-own-rule", obj({"a": INT, "b": INT}, [V("self.a > 10", message="own")],
    allOf=[{"x-kubernetes-validations": [V("self.b > 10", message="allof")]}]), {"a": 1, "b": 1}, root=True)

# compile errors surfaced at validate time
add("compile-error", obj({"a": INT}, [V("self.a >> 2")]), {"a": 1})
add("compile-type-error", obj({"a": INT}, [V("self.a == 'x'")]), {"a": 1})
add("compile-undeclared", obj({"a": INT}, [V("foo > 1")]), {"a": 1})
add("compile-nonbool", obj({"a": INT}, [V("self.a + 1")]), {"a": 1})
add("compile-empty-rule", obj({"a": INT}, [V("")]), {"a": 1})

json.dump({"seed": None, "cases": cases}, open(os.path.join(os.path.dirname(__file__), "cases.json"), "w"), indent=1)
print(len(cases), "cases")
