#!/usr/bin/env python3
"""Writes cases.json for the x509 CommonNameUserConversion/verifySubject oracle."""
import json, random, sys

cases = []


def A(t, v, enc="utf8", hex=None):
    a = {"t": t, "v": v, "enc": enc}
    if hex is not None:
        a["hex"] = hex
    return a


def add(cid, attrs, allowed=None):
    cases.append({"id": cid, "attrs": attrs, "allowed": allowed or []})


add("cn-only", [A("cn", "alice")])
add("cn-and-orgs", [A("cn", "alice"), A("o", "dev"), A("o", "ops")])
add("orgs-before-cn", [A("o", "dev"), A("cn", "alice"), A("o", "ops")])
add("no-cn", [A("o", "dev")])
add("empty-cn", [A("cn", "")])
add("no-subject", [])
add("two-cn", [A("cn", "first"), A("cn", "second")])
add("two-cn-first-empty", [A("cn", ""), A("cn", "second")])
add("two-cn-second-empty", [A("cn", "first"), A("cn", "")])
add("three-cn", [A("cn", "a"), A("cn", "b"), A("cn", "c")])
add("cn-printable", [A("cn", "bob", "printable")])
add("cn-ia5", [A("cn", "carol", "ia5")])
add("cn-int", [A("cn", "x", "int")])
add("cn-int-then-string", [A("cn", "x", "int"), A("cn", "real")])
add("cn-string-then-int", [A("cn", "real"), A("cn", "x", "int")])
add("o-printable", [A("cn", "a"), A("o", "dev", "printable")])
add("o-int-skipped", [A("cn", "a"), A("o", "x", "int"), A("o", "dev")])
add("o-empty", [A("cn", "a"), A("o", "")])
add("o-duplicate", [A("cn", "a"), A("o", "dev"), A("o", "dev")])
add("ou-ignored", [A("cn", "a"), A("ou", "unit")])
add("country-ignored", [A("cn", "a"), A("c", "NL", "printable")])
add("unicode-cn", [A("cn", "zoë-üser")])
add("unicode-org", [A("cn", "a"), A("o", "tëam")])
add("spaces-cn", [A("cn", " padded ")])
add("long-cn", [A("cn", "x" * 200)])
add("uid", [A("cn", "a"), A("uid", "uid-1")])
add("uid-empty", [A("cn", "a"), A("uid", "")])
add("uid-two", [A("cn", "a"), A("uid", "u1"), A("uid", "u2")])
add("uid-two-same", [A("cn", "a"), A("uid", "u1"), A("uid", "u1")])
add("uid-int", [A("cn", "a"), A("uid", "", "int")])
add("uid-printable", [A("cn", "a"), A("uid", "u1", "printable")])
add("uid-ia5", [A("cn", "a"), A("uid", "u1", "ia5")])
add("uid-without-cn", [A("uid", "u1")])
add("uid-empty-without-cn", [A("uid", "")])
add("uid-before-cn", [A("uid", "u1"), A("cn", "a")])
for i, (allowed, cn) in enumerate([
    ([], "anyone"), (["a"], "a"), (["a"], "b"), (["a", "b"], "b"), (["a", "b"], "c"),
    (["a"], ""), ([""], ""), (["A"], "a"), (["a "], "a"), (["front-proxy-client"], "front-proxy-client"),
    (["a"], "aa"), (["*"], "a"),
]):
    add(f"allowed-{i}", [A("cn", cn)] if cn else [], allowed)
add("allowed-two-cn-last-wins", [A("cn", "first"), A("cn", "second")], ["second"])
add("allowed-two-cn-first-listed", [A("cn", "first"), A("cn", "second")], ["first"])
add("allowed-no-cn-restricted", [A("o", "dev")], ["a"])
# crypto/x509 parseASN1String: raw-content string cases (parser.go, go1.25).
add("cn-printable-star", [A("cn", "*.example", "printable")])
add("cn-printable-amp", [A("cn", "a&b", "printable")])
add("cn-utf8-nul", [A("cn", "", "utf8", "6100620063")])
add("cn-bmp-plain", [A("cn", "", "bmp", "00610062")])
add("cn-bmp-trailing-nul", [A("cn", "", "bmp", "006100620000")])
add("cn-bmp-embedded-nul", [A("cn", "", "bmp", "006100000062")])
add("cn-bmp-odd-length", [A("cn", "", "bmp", "006100")])
add("cn-bmp-surrogate", [A("cn", "", "bmp", "0061d800")])
add("cn-bmp-noncharacter-fffe", [A("cn", "", "bmp", "0061fffe")])
add("cn-bmp-noncharacter-ffff", [A("cn", "", "bmp", "0061ffff")])
add("cn-bmp-noncharacter-fdd0", [A("cn", "", "bmp", "0061fdd0")])
add("cn-bmp-noncharacter-fdef", [A("cn", "", "bmp", "0061fdef")])
add("cn-bmp-fdcf-allowed", [A("cn", "", "bmp", "0061fdcf")])
add("allowed-no-cn-unrestricted", [A("o", "dev")], [])

rng = random.Random(4824)
words = ["alice", "bob", "system:node:n1", "system:masters", "x", "", "zoë", "a b", "ca"]
for n in range(80):
    attrs = []
    for _ in range(rng.randint(0, 6)):
        t = rng.choice(["cn", "cn", "o", "o", "ou", "uid", "c"])
        enc = rng.choice(["utf8", "utf8", "utf8", "printable", "ia5", "int"])
        v = rng.choice(words)
        if enc in ("printable", "ia5") and any(ord(ch) > 127 for ch in v):
            v = "plain"
        if enc == "printable" and ":" in v:
            v = "plain"
        attrs.append(A(t, v, enc))
    allowed = rng.choice([[], [], ["alice"], ["bob", "x"], ["system:masters"], [""]])
    add(f"rand-{n}", attrs, allowed)

json.dump(cases, open(sys.argv[1], "w"), indent=1)
