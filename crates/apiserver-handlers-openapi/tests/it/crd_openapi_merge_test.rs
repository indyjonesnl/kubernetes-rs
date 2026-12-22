//! `builder/merge.go` (`MergeSpecs`, `MergeSpecsV3`) and the apiextensions
//! OpenAPI controllers that call them, as ported in `crd_openapi.rs`.
//!
//! Upstream tests: `pkg/controller/openapi/builder/merge_test.go`,
//! `pkg/controller/openapi/controller_test.go`.

use kubernetes_rs_apiserver_handlers_openapi::openapi::build_swagger_spec_for_crds;
use kubernetes_rs_apiserver_plumbing::crd_openapi::crd_swagger;
use kubernetes_rs_apiserver_plumbing::crd_openapi::crd_v3_documents;
use kubernetes_rs_apiserver_plumbing::crd_openapi::is_established;
use kubernetes_rs_apiserver_plumbing::crd_openapi::merge_specs;
use kubernetes_rs_apiserver_plumbing::crd_openapi::merge_specs_v3;
use serde_json::{json, Value};

fn crd(name: &str, group: &str, versions: &[(&str, bool)], established: bool) -> Value {
    let versions: Vec<Value> = versions
        .iter()
        .map(|(v, served)| {
            json!({
                "name": v,
                "served": served,
                "storage": false,
                "schema": { "openAPIV3Schema": {
                    "type": "object",
                    "properties": { "spec": { "type": "string", "default": "x" } }
                } },
            })
        })
        .collect();
    let mut c = json!({
        "metadata": { "name": name },
        "spec": {
            "group": group,
            "scope": "Namespaced",
            "names": { "kind": "Foo", "listKind": "FooList", "plural": "foos", "singular": "foo" },
            "versions": versions,
        },
    });
    if established {
        c["status"] = json!({ "conditions": [{ "type": "Established", "status": "True" }] });
    }
    c
}

#[test]
fn established_requires_the_condition_true() {
    assert!(is_established(&crd("a", "g.io", &[("v1", true)], true)));
    assert!(!is_established(&crd("a", "g.io", &[("v1", true)], false)));
    let mut c = crd("a", "g.io", &[("v1", true)], false);
    c["status"] = json!({ "conditions": [{ "type": "Established", "status": "False" }] });
    assert!(!is_established(&c));
}

/// `MergeSpecs`: the static spec has the highest priority; its paths are not
/// overridden by a CRD and its metadata is kept.
#[test]
fn merge_specs_static_paths_win_and_metadata_is_kept() {
    let static_spec = json!({
        "swagger": "2.0",
        "info": { "title": "static", "version": "1" },
        "paths": { "/a": { "get": { "description": "static" } } },
        "definitions": { "D": { "type": "string" } },
    });
    let crd_spec = json!({
        "info": { "title": "crd", "version": "2" },
        "paths": {
            "/a": { "get": { "description": "crd" } },
            "/b": { "get": { "description": "crd" } },
        },
        "definitions": { "E": { "type": "object" } },
        "parameters": { "p": { "name": "p", "in": "query", "type": "string" } },
    });
    let merged = merge_specs(&static_spec, &[crd_spec]).unwrap();
    assert_eq!(merged["info"]["title"], "static");
    assert_eq!(merged["paths"]["/a"]["get"]["description"], "static");
    assert_eq!(merged["paths"]["/b"]["get"]["description"], "crd");
    assert!(merged["definitions"]["D"].is_object());
    assert!(merged["definitions"]["E"].is_object());
    assert!(merged["parameters"]["p"].is_object());
    // the inputs are untouched
    assert!(static_spec["paths"].get("/b").is_none());
}

/// A CRD definition that conflicts with a different static one is renamed and
/// the CRD's references follow (kube-openapi
/// `MergeSpecsIgnorePathConflictRenamingDefinitionsAndParameters`).
#[test]
fn merge_specs_renames_conflicting_definitions() {
    let static_spec = json!({ "paths": {}, "definitions": { "D": { "type": "string" } } });
    let crd_spec = json!({
        "paths": { "/b": { "get": { "responses": { "200": {
            "description": "ok", "schema": { "$ref": "#/definitions/D" } } } } } },
        "definitions": { "D": { "type": "integer" } },
    });
    let merged = merge_specs(&static_spec, &[crd_spec]).unwrap();
    assert_eq!(merged["definitions"]["D"]["type"], "string");
    assert_eq!(merged["definitions"]["D_v2"]["type"], "integer");
    assert_eq!(
        merged["paths"]["/b"]["get"]["responses"]["200"]["schema"]["$ref"],
        "#/definitions/D_v2"
    );
}

/// A source without paths merges nothing (its definitions are unused).
#[test]
fn merge_specs_ignores_a_source_without_paths() {
    let static_spec = json!({ "paths": {}, "definitions": {} });
    let merged = merge_specs(
        &static_spec,
        &[json!({ "definitions": { "X": { "type": "string" } } })],
    )
    .unwrap();
    assert!(merged["definitions"].get("X").is_none());
}

/// `MergeSpecsV3`: meta.v1 / autoscaling.v1 conflicts are skipped, any other
/// schema conflict is an error.
#[test]
fn merge_specs_v3_skips_shared_types_and_rejects_other_conflicts() {
    let spec = |schemas: Value, path: &str| {
        json!({
            "openapi": "3.0.0",
            "info": { "title": "t" },
            "paths": { path: {} },
            "components": { "schemas": schemas },
        })
    };
    let a = spec(
        json!({ "io.k8s.apimachinery.pkg.apis.meta.v1.Status": { "type": "object" },
                "io.k8s.api.autoscaling.v1.Scale": { "type": "object" },
                "x.v1.A": { "type": "object" } }),
        "/a",
    );
    let b = spec(
        json!({ "io.k8s.apimachinery.pkg.apis.meta.v1.Status": { "type": "string" },
                "io.k8s.api.autoscaling.v1.Scale": { "type": "string" },
                "x.v1.B": { "type": "object" } }),
        "/b",
    );
    let merged = merge_specs_v3(&[a.clone(), b]).unwrap();
    assert_eq!(merged["openapi"], "3.0.0");
    assert_eq!(
        merged["components"]["schemas"]["io.k8s.apimachinery.pkg.apis.meta.v1.Status"]["type"],
        "object",
        "the first definition is kept"
    );
    assert!(merged["components"]["schemas"]["x.v1.B"].is_object());
    assert!(merged["paths"]["/a"].is_object() && merged["paths"]["/b"].is_object());

    let clash = spec(json!({ "x.v1.A": { "type": "string" } }), "/c");
    let err = merge_specs_v3(&[a, clash]).unwrap_err();
    assert_eq!(err, "OpenAPI V3 merge schema conflict on x.v1.A");
}

/// controller.go `createSpecCache`: unserved versions are not published and the
/// defaults of the CRD schema are pruned (`handler.PruneDefaults`).
#[test]
fn crd_swagger_publishes_served_versions_with_defaults_pruned() {
    let c = crd("foos.g.io", "g.io", &[("v1", true), ("v2", false)], true);
    let spec = crd_swagger(&json!({ "paths": {}, "definitions": {} }), &[c]).unwrap();
    let defs = spec["definitions"].as_object().unwrap();
    assert!(defs.contains_key("io.g.v1.Foo"));
    assert!(!defs.contains_key("io.g.v2.Foo"));
    assert!(spec["paths"]["/apis/g.io/v1/namespaces/{namespace}/foos"]["post"].is_object());
    assert!(spec["paths"]
        .get("/apis/g.io/v2/namespaces/{namespace}/foos")
        .is_none());
    assert!(
        defs["io.g.v1.Foo"]["properties"]["spec"]
            .get("default")
            .is_none(),
        "defaults are pruned from the published v2 definitions"
    );
}

/// The Go-built meta definitions (after pruning defaults) equal the static
/// spec's, so merging a CRD into the served static spec renames nothing
/// (`_v2` suffixes would mean the static and builder definitions diverge).
#[test]
fn crd_definitions_merge_into_the_static_spec_without_renames() {
    let spec = build_swagger_spec_for_crds(&[crd("foos.g.io", "g.io", &[("v1", true)], true)]);
    let defs = spec["definitions"].as_object().unwrap();
    let renamed: Vec<&String> = defs.keys().filter(|k| k.contains("_v2")).collect();
    assert!(renamed.is_empty(), "renamed definitions: {renamed:?}");
    assert!(defs.contains_key("io.g.v1.Foo") && defs.contains_key("io.g.v1.FooList"));
    assert!(spec["paths"]["/apis/g.io/v1/namespaces/{namespace}/foos/{name}"]["patch"].is_object());
}

/// openapiv3 controller: one document per group version, the merge of the
/// CRDs serving it; every document resolves its own references.
#[test]
fn crd_v3_documents_merge_the_crds_of_a_group_version() {
    let mut other = crd("bars.g.io", "g.io", &[("v1", true)], true);
    other["spec"]["names"] =
        json!({ "kind": "Bar", "listKind": "BarList", "plural": "bars", "singular": "bar" });
    let docs = crd_v3_documents(&[
        crd("foos.g.io", "g.io", &[("v1", true), ("v2", true)], true),
        other,
    ]);
    assert_eq!(docs.len(), 2);
    let v1 = &docs[&("g.io".to_string(), "v1".to_string())];
    let schemas = v1["components"]["schemas"].as_object().unwrap();
    assert!(schemas.contains_key("io.g.v1.Foo") && schemas.contains_key("io.g.v1.Bar"));
    assert!(v1["paths"]["/apis/g.io/v1/namespaces/{namespace}/bars"].is_object());
    let v2 = &docs[&("g.io".to_string(), "v2".to_string())];
    assert!(v2["components"]["schemas"].get("io.g.v1.Bar").is_none());
    // every `$ref` of a document points into its own components
    let text = serde_json::to_string(v1).unwrap();
    for part in text.split("\"#/components/schemas/").skip(1) {
        let name = part.split('"').next().unwrap();
        assert!(schemas.contains_key(name), "dangling ref {name}");
    }
}
