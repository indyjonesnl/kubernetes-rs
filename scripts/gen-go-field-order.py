#!/usr/bin/env python3
"""Generate crates/kubectl/src/printers/go_field_order.json: the JSON names of
every API struct's fields in Go declaration order, with each field's struct
type.

`json.Marshal` writes a typed object's fields in that order, and the KYAML
printer keeps it (kyaml.go `FromObject`). The OpenAPI document sorts
properties, so the order comes from the types.go files; the field types come
from the vendored swagger.json, except for clientcmd, which is not in it.

Usage: python3 scripts/gen-go-field-order.py [path/to/kubernetes]
"""
import json
import pathlib
import re
import sys

root = pathlib.Path(__file__).resolve().parent.parent
k8s = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else root.parent / "kubernetes")
swagger = root / "tests/upstream/k8s-1.35/openapi-spec/swagger.json"
dst = root / "crates/kubectl/src/printers/go_field_order.json"
defs = json.load(open(swagger))["definitions"]

PACKAGES = {
    "io.k8s.apimachinery.pkg.apis.meta.v1": "apimachinery/pkg/apis/meta/v1",
    "io.k8s.apiextensions-apiserver.pkg.apis.apiextensions.v1": "apiextensions-apiserver/pkg/apis/apiextensions/v1",
    "io.k8s.kube-aggregator.pkg.apis.apiregistration.v1": "kube-aggregator/pkg/apis/apiregistration/v1",
}

ALIAS = re.compile(r"^type (\w+) v1\.(\w+)$", re.M)
STRUCT = re.compile(r"^type (\w+) struct \{\n(.*?)^\}", re.M | re.S)
FIELD = re.compile(r'^\t(?:\w+[ \t]+)?(\*?)([\w.\[\]*]+)[ \t]+`[^`]*?json:"([^"]*)"', re.M)


def package_dir(package):
    if package in PACKAGES:
        return k8s / "staging/src/k8s.io" / PACKAGES[package]
    group, version = package.removeprefix("io.k8s.api.").split(".")
    return k8s / "staging/src/k8s.io/api" / group / version


def parse(source, package, out):
    for name, body in STRUCT.findall(source):
        out[name] = FIELD.findall(body)
    for name, target in ALIAS.findall(source):
        out[name] = structs_of(package.rsplit(".", 1)[0] + ".v1")[target]


def structs_of(package):
    out = {}
    files = sorted(package_dir(package).glob("*.go"))
    if not files:
        sys.exit(f"no Go files for {package} under {k8s}")
    for path in files:
        if path.name.endswith("_test.go") or path.name.startswith("zz_generated"):
            continue
        parse(path.read_text(), package, out)
    return out


def fields(structs, name, package):
    """(JSON name, Go type) of `name`, embedded structs expanded in place."""
    for _, go_type, tag in structs.get(name, []):
        json_name, _, options = tag.partition(",")
        bare = go_type.rsplit(".", 1)[-1]
        if "inline" in options.split(",") or not json_name:
            if bare == "TypeMeta":
                yield "kind", "string"
                yield "apiVersion", "string"
            elif bare in structs:
                yield from fields(structs, bare, package)
            else:
                # `v1.RuleWithOperations` embedded by an older version.
                v1 = package.rsplit(".", 1)[0] + ".v1"
                yield from fields(structs_of(v1), bare, v1)
        elif json_name != "-":
            yield json_name, go_type


# These marshal as the schema they hold (apiextensions v1/marshal.go).
SCHEMA_WRAPPERS = ("JSONSchemaPropsOrArray", "JSONSchemaPropsOrBool", "JSONSchemaPropsOrStringArray")


def child(prop):
    """The definition a property (or its elements) refers to, "*" followed by
    that of a map's values, else ""."""
    prop = prop.get("items", prop)
    if values := prop.get("additionalProperties"):
        name = child(values)
        return f"*{name}" if name else ""
    ref = prop.get("$ref") or (prop.get("allOf") or [{}])[0].get("$ref")
    name = ref.rsplit("/", 1)[1] if ref else ""
    package, _, type_name = name.rpartition(".")
    if type_name in SCHEMA_WRAPPERS:
        name = f"{package}.JSONSchemaProps"
    return name if "properties" in defs.get(name, {}) else ""


cache, out, gvks = {}, {}, {}
for name, d in sorted(defs.items()):
    package, type_name = name.rsplit(".", 1)
    props = d.get("properties")
    if not props or not (package in PACKAGES or package.startswith("io.k8s.api.")):
        continue
    if package not in cache:
        cache[package] = structs_of(package)
    order = [f for f, _ in fields(cache[package], type_name, package)]
    if missing := set(props) - set(order):
        sys.exit(f"{name}: no Go field for {sorted(missing)}")
    out[name] = [[f, child(props[f])] for f in order if f in props]
    for g in d.get("x-kubernetes-group-version-kind") or []:
        api_version = f'{g["group"]}/{g["version"]}' if g["group"] else g["version"]
        gvks[f'{api_version}/{g["kind"]}'] = name

def add_unpublished(prefix, path):
    """Types that are not in swagger.json: every field's struct from the file."""
    structs = {}
    parse((k8s / "staging/src/k8s.io" / path).read_text(), prefix, structs)
    for type_name in structs:
        out[f"{prefix}.{type_name}"] = [
            [f, f"{prefix}.{bare}" if (bare := t.lstrip("[]*")) in structs else ""]
            for f, t in fields(structs, type_name, prefix)
        ]


# `kubectl config view` prints clientcmd's v1 Config.
add_unpublished("clientcmd", "client-go/tools/clientcmd/api/v1/types.go")
gvks["v1/Config"] = "clientcmd.Config"
# `kubectl alpha kuberc view` prints this whatever type the file names.
add_unpublished("kuberc", "kubectl/pkg/config/v1beta1/types.go")

with open(dst, "w") as fh:
    json.dump({"gvk": gvks, "defs": out}, fh, separators=(",", ":"), sort_keys=True)
    fh.write("\n")
print(dst, dst.stat().st_size)
