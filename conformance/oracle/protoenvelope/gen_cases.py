#!/usr/bin/env python3
"""Deterministic corpus for the protoenvelope oracle: hand-written edge cases
plus seeded mutations of valid envelopes. Usage: gen_cases.py <cases.json>"""
import json, random, sys

PFX = bytes([0x6B, 0x38, 0x73, 0x00])


def varint(v):
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def ld(tag, body):
    return bytes([tag]) + varint(len(body)) + body


def tm(api, kind):
    return ld(0x0A, api) + ld(0x12, kind)


def msg(api=b"v1", kind=b"Pod", raw=b"\x01\x02", enc=b"", ctype=b"", with_raw=True):
    b = ld(0x0A, tm(api, kind))
    if with_raw:
        b += ld(0x12, raw)
    b += ld(0x1A, enc) + ld(0x22, ctype)
    return b


cases = []


def dec(name, data):
    cases.append({"id": "decode/" + name, "op": "decode", "hex": data.hex()})


def enc(name, api=b"", kind=b"", raw=None, ce=b"", ct=b""):
    cases.append({
        "id": "encode/" + name, "op": "encode", "apiVersion": api.hex(), "kind": kind.hex(),
        "rawHex": None if raw is None else raw.hex(),
        "contentEncoding": ce.hex(), "contentType": ct.hex(),
    })


# prefix / framing
dec("empty", b"")
dec("short-prefix", PFX[:3])
dec("wrong-prefix", b"{\"kind\":\"Pod\"}")
dec("prefix-only", PFX)
dec("empty-body-field", PFX + b"\x0a\x00")
# valid
dec("valid", PFX + msg())
dec("valid-no-raw", PFX + msg(with_raw=False))
dec("valid-empty-raw", PFX + msg(raw=b""))
dec("valid-content-type", PFX + msg(ctype=b"application/vnd.kubernetes.protobuf", enc=b"gzip"))
dec("raw-has-prefix", PFX + msg(raw=PFX + b"abc"))
dec("raw-has-prefix-keeps-type", PFX + msg(raw=PFX, ctype=b"x"))
dec("repeated-raw-last-wins", PFX + ld(0x12, b"a") + ld(0x12, b"bc"))
dec("repeated-typemeta-merges", PFX + ld(0x0A, ld(0x0A, b"v1")) + ld(0x0A, ld(0x12, b"Pod")))
dec("invalid-utf8-kind", PFX + ld(0x0A, ld(0x12, b"\xff\xfe")))
# wire types for known fields
for field, tagbase in (("typemeta", 1), ("raw", 2), ("enc", 3), ("ctype", 4)):
    for wt, body in ((0, b"\x05"), (1, b"\x00" * 8), (5, b"\x00" * 4), (3, b""), (6, b""), (7, b"")):
        dec("unknown-field%d-wiretype%d" % (tagbase, wt), PFX + bytes([(tagbase << 3) | wt]) + body)
for field, tagbase in (("apiVersion", 1), ("kind", 2)):
    for wt, body in ((0, b"\x05"), (1, b"\x00" * 8), (5, b"\x00" * 4), (3, b"")):
        dec("typemeta-field%d-wiretype%d" % (tagbase, wt), PFX + ld(0x0A, bytes([(tagbase << 3) | wt]) + body))
# field number zero / end group
dec("field0-varint", PFX + b"\x00\x01")
dec("field0-ld", PFX + b"\x02\x00")
dec("typemeta-field0", PFX + ld(0x0A, b"\x00\x01"))
dec("end-group", PFX + b"\x0c")
dec("typemeta-end-group", PFX + ld(0x0A, b"\x0c"))
dec("unknown-end-group", PFX + b"\x2c")
# field numbers beyond int32: Go decodes int32(wire >> 3), so the error prints
# a signed number, and numbers that wrap to 1..4 select a known field.
def tag_of(field, wt):
    return varint((field << 3) | wt)


for f in (0x7FFFFFFF, 0x80000000, 0x80000001, 0xFFFFFFFF, 0x100000000, 0x100000001, 0x100000002,
          0x1FFFFFFFF, 0x7FFFFFFFFFFFFFFF >> 3):
    for wt in (0, 2, 5):
        body = {0: b"\x01", 2: b"\x01a", 5: b"\x00" * 4}[wt]
        dec("bigfield-%x-wt%d" % (f, wt), PFX + tag_of(f, wt) + body)
        dec("typemeta-bigfield-%x-wt%d" % (f, wt), PFX + ld(0x0A, tag_of(f, wt) + body))
dec("bigfield-then-raw", PFX + tag_of(0x7FFFFFFF, 0) + b"\x01" + ld(0x12, b"\x09"))

# unknown fields and groups
dec("unknown-varint", PFX + b"\x28\x07" + ld(0x12, b"\x09"))
dec("unknown-fixed64", PFX + b"\x29" + b"\x00" * 8 + ld(0x12, b"\x09"))
dec("unknown-fixed32", PFX + b"\x2d" + b"\x00" * 4 + ld(0x12, b"\x09"))
dec("unknown-ld", PFX + ld(0x2A, b"zz") + ld(0x12, b"\x09"))
dec("unknown-group", PFX + b"\x2b" + b"\x08\x01" + b"\x2c" + ld(0x12, b"\x09"))
dec("unknown-nested-group", PFX + b"\x2b\x33\x34\x2c" + ld(0x12, b"\x09"))
dec("unknown-group-unterminated", PFX + b"\x2b\x08\x01")
dec("typemeta-unknown-group", PFX + ld(0x0A, b"\x2b\x08\x01\x2c" + ld(0x0A, b"v1")))
dec("illegal-wiretype6-unknown", PFX + b"\x2e")
dec("illegal-wiretype7-unknown", PFX + b"\x2f")
# truncation / lengths
dec("truncated-len", PFX + b"\x0a\x05ab")
dec("varint-eof", PFX + b"\x0a\x80")
dec("varint-overflow", PFX + b"\x0a" + b"\xff" * 10 + b"\x01")
dec("length-negative", PFX + b"\x12" + b"\xff" * 9 + b"\x01")
dec("length-huge", PFX + b"\x12" + b"\xff\xff\xff\xff\x0f" + b"ab")
dec("tag-overflow", PFX + b"\xff" * 10 + b"\x01")
dec("typemeta-inner-truncated", PFX + ld(0x0A, b"\x0a\x05ab"))
dec("unknown-ld-truncated", PFX + b"\x2a\x05ab")
# nested error ordering: bad TypeMeta before a bad later field
dec("typemeta-error-before-later-error", PFX + ld(0x0A, b"\x00\x01") + b"\x12\x09")
dec("later-error-after-ok-typemeta", PFX + ld(0x0A, tm(b"v1", b"Pod")) + b"\x12\x09")

# encode
enc("zero")
enc("nil-raw", b"v1", b"Pod")
enc("empty-raw", b"v1", b"Pod", b"")
enc("full", b"apps/v1", b"Deployment", b"\x01\x02\x03", b"gzip", b"application/vnd.kubernetes.protobuf")
enc("only-type", b"", b"Pod", b"abc")
enc("big-raw", b"v1", b"Pod", bytes(range(256)) * 3)
enc("invalid-utf8", b"\xff", b"\xfe", None)

# ExtraValue.Unmarshal (authentication/v1): repeated string items = 1.
def ev(name, data):
    cases.append({"id": "extravalue/" + name, "op": "extravalue", "hex": data.hex()})


ev("empty", b"")
ev("two-items", ld(0x0A, b"a") + ld(0x0A, b"bc"))
ev("empty-item", ld(0x0A, b""))
ev("wrong-wiretype-varint", b"\x08\x01")
ev("wrong-wiretype-fixed32", b"\x0d\x00\x00\x00\x00")
ev("field0", b"\x02\x00")
ev("end-group", b"\x0c")
ev("unknown-varint", b"\x10\x05" + ld(0x0A, b"a"))
ev("unknown-ld", ld(0x12, b"zz") + ld(0x0A, b"a"))
ev("unknown-group", b"\x13\x08\x01\x14" + ld(0x0A, b"a"))
ev("illegal-wiretype6", b"\x16")
ev("truncated", b"\x0a\x05ab")
ev("varint-eof", b"\x0a\x80")
ev("length-negative", b"\x0a" + b"\xff" * 9 + b"\x01")
for f in (0x7FFFFFFF, 0x80000000, 0x80000001, 0xFFFFFFFF, 0x100000000, 0x100000001, 0x100000002,
          0x1FFFFFFFF, 0x7FFFFFFFFFFFFFFF >> 3):
    for wt in (0, 2, 5):
        body = {0: b"\x01", 2: b"\x01a", 5: b"\x00" * 4}[wt]
        ev("bigfield-%x-wt%d" % (f, wt), tag_of(f, wt) + body)
        ev("bigfield-%x-wt%d-then-item" % (f, wt), tag_of(f, wt) + body + ld(0x0A, b"z"))

# seeded mutations of valid envelopes
rng = random.Random(5133)
bases = [
    PFX + msg(),
    PFX + msg(with_raw=False, ctype=b"x/y", enc=b"gzip"),
    PFX + msg(api=b"apps/v1", kind=b"Deployment", raw=bytes(range(40))),
]
for i in range(500):
    b = bytearray(rng.choice(bases))
    for _ in range(rng.randint(1, 3)):
        op = rng.choice(["flip", "set", "trunc", "ins", "del"])
        if len(b) <= 4:
            break
        p = rng.randrange(4, len(b))
        if op == "flip":
            b[p] ^= 1 << rng.randrange(8)
        elif op == "set":
            b[p] = rng.randrange(256)
        elif op == "trunc":
            b = b[:p]
        elif op == "ins":
            b.insert(p, rng.randrange(256))
        else:
            del b[p]
    dec("mutant-%03d" % i, bytes(b))

json.dump(cases, open(sys.argv[1], "w"), indent=1)
open(sys.argv[1], "a").write("\n")
