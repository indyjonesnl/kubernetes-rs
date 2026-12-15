#!/usr/bin/env python3
"""Generate crates/common/src/crd_openapi_data.json, the data the Rust port of
apiextensions-apiserver `pkg/controller/openapi/builder` (paths half) needs.

  options     query parameters of metav1 {Get,List,Create,Update,Patch,Delete}Options,
              derived like `endpoints.AddObjectParams` (struct field order, json tag,
              typeToJSON, description from types_swagger_doc_generated.go).
              Read from ../kubernetes (release-1.35).
  definitions the 15 definitions the builder publishes besides the CRD's own
              (v2 and v3 form), as real Go built them: copied from expected.json
              case paths-Namespaced-both. Re-run after `regen.sh crdopenapi`.
"""
import ast, json, os, re, sys

here = os.path.dirname(os.path.abspath(__file__))
k8s = os.environ.get("K8S", "/home/jones/github-projects/kubernetes")
meta = k8s + "/staging/src/k8s.io/apimachinery/pkg/apis/meta/v1/"
types_go = open(meta + "types.go").read()
docs_go = open(meta + "types_swagger_doc_generated.go").read()

def docs(name):
    m = re.search(r"var map_%s = map\[string\]string\{\n(.*?)\n\}\n" % name, docs_go, re.S)
    out = {}
    for line in m.group(1).split("\n"):
        mm = re.match(r'\s*("(?:[^"\\]|\\.)*"):\s*("(?:[^"\\]|\\.)*"),\s*$', line)
        out[ast.literal_eval(mm.group(1))] = ast.literal_eval(mm.group(2))
    return out

def type_to_json(t):
    return {"bool": "boolean", "*bool": "boolean", "*int64": "integer", "int64": "integer",
            "[]string": "string", "ResourceVersionMatch": "string",
            "*DeletionPropagation": "string"}.get(t, t)

options = {}
for n in ["GetOptions", "ListOptions", "CreateOptions", "UpdateOptions", "PatchOptions", "DeleteOptions"]:
    body = re.search(r"\ntype %s struct \{\n(.*?)\n\}\n" % n, types_go, re.S).group(1)
    d = docs(n)
    params = []
    for line in body.split("\n"):
        line = line.strip()
        m = re.match(r"(\w+)\s+(\S+)\s+`json:\"([^\",]*)", line)
        if not m or not m.group(3):
            continue
        _, typ, jn = m.groups()
        if typ.startswith("*") and typ[1:] in ("Preconditions",):
            continue  # AddObjectParams skips pointers to structs
        params.append({"name": jn, "description": d[jn], "type": type_to_json(typ)})
    options[n] = params

exp = json.load(open(here + "/expected.json"))
r = next(x for x in exp["results"] if x["id"] == "paths-Namespaced-both")
defs = {}
for ver in ("v2", "v3"):
    kind, lst = r[ver]["kind"], r[ver]["list"]
    defs[ver] = r[ver]["otherDefinitions"]
out = {"options": options, "definitions": defs}
dest = here + "/../../../crates/common/src/crd_openapi_data.json"
json.dump(out, open(dest, "w"), indent=1, sort_keys=True)
open(dest, "a").write("\n")
print("wrote", dest, {k: len(v) for k, v in defs.items()})
