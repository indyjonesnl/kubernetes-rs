#!/usr/bin/env python3
"""Writes cases.json for the bootstrap-token authenticator oracle (seeded)."""
import json, random, sys

ID, SEC = "abc123", "0123456789abcdef"
TOK = f"{ID}.{SEC}"
TYPE = "bootstrap.kubernetes.io/token"
FAR_PAST = "2000-01-01T00:00:00Z"
FAR_FUTURE = "2999-01-01T00:00:00Z"


def data(**kw):
    d = {"token-id": ID, "token-secret": SEC, "usage-bootstrap-authentication": "true"}
    for k, v in kw.items():
        k = k.replace("_", "-")
        if v is None:
            d.pop(k, None)
        else:
            d[k] = v
    return d


def secret(d, name=f"bootstrap-token-{ID}", ns="kube-system", typ=TYPE, deleted=False):
    return {"name": name, "namespace": ns, "type": typ, "data": d, "deleted": deleted}


cases = []


def add(cid, token, sec):
    cases.append({"id": cid, "token": token, "secret": sec})


add("valid", TOK, secret(data()))
add("no-secret", TOK, None)
for i, t in enumerate([
    "", "abc123", "abc123.", ".0123456789abcdef", "abc12.0123456789abcdef",
    "abc1234.0123456789abcdef", "abc123.0123456789abcde", "abc123.0123456789abcdefg",
    "ABC123.0123456789abcdef", "abc123.0123456789ABCDEF", "abc123:0123456789abcdef",
    "abc123.0123456789abcdef\n", " abc123.0123456789abcdef", "abc123.0123456789abcdef.x",
    "abc-23.0123456789abcdef", "abc123.0123456789abcd_f", "Bearer abc123.0123456789abcdef",
]):
    add(f"bad-token-{i}", t, secret(data()))
add("wrong-name", TOK, secret(data(), name="bootstrap-token-zzzzzz"))
add("other-namespace", TOK, secret(data(), ns="default"))
add("deleted", TOK, secret(data(), deleted=True))
add("wrong-type", TOK, secret(data(), typ="Opaque"))
add("empty-type", TOK, secret(data(), typ=""))
add("nil-data", TOK, secret(None))
add("empty-data", TOK, secret({}))
add("wrong-secret", f"{ID}.fedcba9876543210", secret(data()))
add("secret-key-missing", TOK, secret(data(token_secret=None)))
add("secret-key-empty", TOK, secret(data(token_secret="")))
add("id-mismatch", TOK, secret(data(token_id="zzzzzz")))
add("id-missing", TOK, secret(data(token_id=None)))
add("id-empty", TOK, secret(data(token_id="")))
add("usage-missing", TOK, secret(data(usage_bootstrap_authentication=None)))
add("usage-false", TOK, secret(data(usage_bootstrap_authentication="false")))
add("usage-True", TOK, secret(data(usage_bootstrap_authentication="True")))
add("usage-empty", TOK, secret(data(usage_bootstrap_authentication="")))
add("expired", TOK, secret(data(expiration=FAR_PAST)))
add("not-expired", TOK, secret(data(expiration=FAR_FUTURE)))
add("expiration-empty", TOK, secret(data(expiration="")))
add("expiration-garbage", TOK, secret(data(expiration="tomorrow")))
add("expiration-no-tz", TOK, secret(data(expiration="2999-01-01T00:00:00")))
add("expiration-offset", TOK, secret(data(expiration="2999-01-01T00:00:00+02:00")))
add("expiration-offset-past", TOK, secret(data(expiration="2000-01-01T00:00:00-05:00")))
add("expiration-fraction", TOK, secret(data(expiration="2999-01-01T00:00:00.123456789Z")))
add("expiration-date-only", TOK, secret(data(expiration="2999-01-01")))
add("expiration-space", TOK, secret(data(expiration=" 2999-01-01T00:00:00Z")))
G = "system:bootstrappers:"
for i, g in enumerate([
    G + "a", G + "a,"+G+"b", G + "b," + G + "a", G + "a," + G + "a", G + "a-b:c",
    "", G, G + "-", G + "a-", G + "A", G + "a b", "system:bootstrappers", "foo",
    G + "a," + "foo", G + "a,,"+G+"b", " " + G + "a", G + "a ", G + "x" * 256,
    G + "x" * 257, G + "a:" + "-" * 255 + "z", G + "a\n",
    G + "a," + G + "b," + G + "c", G + "z," + G + "m," + G + "a",
]):
    add(f"groups-{i}", TOK, secret(data(auth_extra_groups=g)))
add("data-extra-keys", TOK, secret(dict(data(), description="x", **{"auth-extra-groups": G + "ops"})))
add("secret-value-prefix", f"{ID}.0123456789abcdee", secret(data()))
add("secret-longer", TOK, secret(data(token_secret=SEC + "x")))
add("secret-shorter", TOK, secret(data(token_secret=SEC[:-1])))

rng = random.Random(4824)
alpha = "abcdefghijklmnopqrstuvwxyz0123456789"
for n in range(60):
    tid = "".join(rng.choice(alpha) for _ in range(6))
    tsec = "".join(rng.choice(alpha) for _ in range(16))
    d = {"token-id": tid, "token-secret": tsec, "usage-bootstrap-authentication": "true"}
    token = f"{tid}.{tsec}"
    # mutate
    for _ in range(rng.randint(0, 3)):
        m = rng.choice(["id", "sec", "usage", "exp", "groups", "type", "del", "name", "tok"])
        if m == "id":
            d["token-id"] = rng.choice(["", tid, "zzzzzz", tid.upper()])
        elif m == "sec":
            d["token-secret"] = rng.choice(["", tsec, tsec[:-1], tsec + "x"])
        elif m == "usage":
            d["usage-bootstrap-authentication"] = rng.choice(["true", "false", "", "TRUE", "1"])
        elif m == "exp":
            d["expiration"] = rng.choice([FAR_PAST, FAR_FUTURE, "", "bad", "2999-01-01T00:00:00+14:00"])
        elif m == "groups":
            d["auth-extra-groups"] = ",".join(rng.choice([G + "a", G + "b", G + "bad!", "x", G + "a", ""]) for _ in range(rng.randint(0, 3)))
        elif m == "tok":
            token = rng.choice([token, token + "x", token.upper(), token[:-1]])
    typ, deleted, name = TYPE, False, f"bootstrap-token-{tid}"
    for _ in range(rng.randint(0, 1)):
        k = rng.choice(["type", "del", "name"])
        if k == "type":
            typ = rng.choice(["Opaque", "", TYPE])
        elif k == "del":
            deleted = True
        else:
            name = "bootstrap-token-zzzzzz"
    add(f"rand-{n}", token, secret(d, name=name, typ=typ, deleted=deleted))

json.dump(cases, open(sys.argv[1], "w"), indent=1)
