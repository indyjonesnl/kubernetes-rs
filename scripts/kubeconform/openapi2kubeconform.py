#!/usr/bin/env python3
"""Convert a Kubernetes OpenAPI v2 document (the one an apiserver serves at
/openapi/v2) into one kubeconform-compatible JSON schema file per kind.

Output (lowercased; matches the schema-location templates used by run.sh,
kubeconform cannot resolve an empty {{.Group}}, so core kinds live apart):
  <out>/core/<kind>_<version>.json
  <out>/groups/<group>_<kind>_<version>.json Each file is
self-contained: the kind's definition plus the transitive closure of the
definitions it references, so kubeconform can resolve "#/definitions/..." refs.

Usage: openapi2kubeconform.py <openapi-v2.json> <out-dir>
"""
import json
import os
import sys


def refs(node, acc):
    if isinstance(node, dict):
        r = node.get("$ref")
        if isinstance(r, str) and r.startswith("#/definitions/"):
            acc.add(r[len("#/definitions/"):])
        for v in node.values():
            refs(v, acc)
    elif isinstance(node, list):
        for v in node:
            refs(v, acc)


def closure(defs, root):
    seen, todo = set(), [root]
    while todo:
        n = todo.pop()
        if n in seen or n not in defs:
            continue
        seen.add(n)
        found = set()
        refs(defs[n], found)
        todo.extend(found)
    return {n: defs[n] for n in sorted(seen)}


def strictify(node):
    """kubectl's validator rejects unknown fields: mirror it (additionalProperties
    false on every object schema that declares properties). Skips objects that
    carry x-kubernetes-preserve-unknown-fields."""
    if isinstance(node, dict):
        if "properties" in node and "additionalProperties" not in node and not node.get(
            "x-kubernetes-preserve-unknown-fields"
        ):
            node["additionalProperties"] = False
        for v in node.values():
            strictify(v)
    elif isinstance(node, list):
        for v in node:
            strictify(v)


def int_or_string(node):
    if isinstance(node, dict):
        if node.get("format") == "int-or-string":
            node.pop("format")
            node.pop("type", None)
            node["oneOf"] = [{"type": "string"}, {"type": "integer"}]
        for v in node.values():
            int_or_string(v)
    elif isinstance(node, list):
        for v in node:
            int_or_string(v)


def main():
    doc = json.load(open(sys.argv[1]))
    out = sys.argv[2]
    os.makedirs(os.path.join(out, "core"), exist_ok=True)
    os.makedirs(os.path.join(out, "groups"), exist_ok=True)
    defs = doc["definitions"]
    n = 0
    for name, d in defs.items():
        for gvk in d.get("x-kubernetes-group-version-kind", []):
            group = gvk.get("group") or ""
            sub = "groups" if group else "core"
            prefix = f"{group}_" if group else ""
            fname = f"{sub}/{prefix}{gvk['kind']}_{gvk['version']}.json".lower()
            schema = {"$ref": f"#/definitions/{name}", "definitions": closure(defs, name)}
            # Fresh copy per file: strictify/int_or_string mutate in place.
            schema = json.loads(json.dumps(schema))
            strictify(schema["definitions"])
            int_or_string(schema["definitions"])
            with open(os.path.join(out, fname), "w") as f:
                json.dump(schema, f)
            n += 1
    print(f"wrote {n} kind schemas to {out}")


if __name__ == "__main__":
    main()
