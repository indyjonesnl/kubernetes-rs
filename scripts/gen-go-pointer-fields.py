#!/usr/bin/env python3
"""Generate crates/common/src/equality_pointer_fields.json: for every API
struct in the vendored swagger.json, the JSON names of its fields that are Go
pointers in release-1.35.

`apiequality.Semantic.DeepEqual` compares Go values, where a nil pointer
differs from a pointer to a zero value, while an unset value field IS the zero
value. The OpenAPI document (and so patch_meta.json) does not say which a field
is; only the types.go files do.

Usage: python3 scripts/gen-go-pointer-fields.py [path/to/kubernetes]
"""
import json
import pathlib
import re
import sys

root = pathlib.Path(__file__).resolve().parent.parent
k8s = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else root.parent / "kubernetes")
swagger = root / "tests/upstream/k8s-1.35/openapi-spec/swagger.json"
dst = root / "crates/common/src/equality_pointer_fields.json"
defs = json.load(open(swagger))["definitions"]

# The comparison upstream makes is between INTERNAL objects. Where the v1
# conversion always allocates a pointer, unset and zero are the same value:
# pkg/apis/core/v1/conversion.go, Convert_v1_PodSpec_To_core_PodSpec.
ALWAYS_ALLOCATED = {("io.k8s.api.core.v1.PodSpec", "securityContext")}

PACKAGES = {
    "io.k8s.apimachinery.pkg.apis.meta.v1": "apimachinery/pkg/apis/meta/v1",
    "io.k8s.apiextensions-apiserver.pkg.apis.apiextensions.v1": "apiextensions-apiserver/pkg/apis/apiextensions/v1",
    "io.k8s.kube-aggregator.pkg.apis.apiregistration.v1": "kube-aggregator/pkg/apis/apiregistration/v1",
}

# `type X v1.Y`: the same fields as another package's struct.
ALIAS = re.compile(r"^type (\w+) v1\.(\w+)$", re.M)
STRUCT = re.compile(r"^type (\w+) struct \{\n(.*?)^\}", re.M | re.S)
FIELD = re.compile(r'^\t(?:\w+[ \t]+)?(\*?)([\w.\[\]*]+)[ \t]+`[^`]*?json:"([^"]*)"', re.M)


def package_dir(package):
    if package in PACKAGES:
        return k8s / "staging/src/k8s.io" / PACKAGES[package]
    group, version = package.removeprefix("io.k8s.api.").split(".")
    return k8s / "staging/src/k8s.io/api" / group / version


def structs_of(package):
    out = {}
    files = sorted(package_dir(package).glob("*.go"))
    if not files:
        sys.exit(f"no Go files for {package} under {k8s}")
    for path in files:
        if path.name.endswith("_test.go") or path.name.startswith("zz_generated"):
            continue
        source = path.read_text()
        for name, body in STRUCT.findall(source):
            out[name] = FIELD.findall(body)
        for name, target in ALIAS.findall(source):
            out[name] = structs_of(package.rsplit(".", 1)[0] + ".v1")[target]
    return out


def pointers(structs, name):
    for star, go_type, tag in structs.get(name, []):
        json_name, _, options = tag.partition(",")
        if "inline" in options.split(",") or not json_name:
            yield from pointers(structs, go_type.rsplit(".", 1)[-1])
        elif star and json_name != "-":
            yield json_name


cache, out = {}, {}
for name, d in sorted(defs.items()):
    package, type_name = name.rsplit(".", 1)
    props = d.get("properties")
    if not props or not (package in PACKAGES or package.startswith("io.k8s.api.")):
        continue
    if package not in cache:
        cache[package] = structs_of(package)
    if type_name not in cache[package]:
        sys.exit(f"{name}: struct not found")
    fields = sorted(
        f for f in pointers(cache[package], type_name) if f in props and (name, f) not in ALWAYS_ALLOCATED
    )
    if fields:
        out[name] = fields

with open(dst, "w") as fh:
    json.dump(out, fh, separators=(",", ":"), sort_keys=True)
    fh.write("\n")
print(dst, dst.stat().st_size)
