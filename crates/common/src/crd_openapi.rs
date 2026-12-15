//! The schemas of the OpenAPI document a CRD is published with.
//!
//! Port of the schema half of
//! `staging/src/k8s.io/apiextensions-apiserver/pkg/controller/openapi/builder/builder.go`
//! (`generateBuilder`, `newBuilder`, `buildKubeNative`, `addEmbeddedProperties`,
//! `addTypeMetaProperties`, `buildListSchema`, `buildSelectableFields`,
//! `gvkToModelName`), with
//! `pkg/controller/openapi/v2/conversion.go` (`ToStructuralOpenAPIV2`) and, from
//! `pkg/apiserver/schema/`, `unfold.go` (`Unfold`), `skeleton.go`
//! (`StripValueValidations`, `StripNullable`), `visitor.go` (`Visitor`) and
//! `kubeopenapi.go` (`ToKubeOpenAPI`).
//!
//! The output is the JSON a kube-openapi `spec.Schema` marshals to. For OpenAPI v3
//! kube-openapi's builder3 turns a `$ref` that has sibling keys into
//! `allOf: [{$ref}]`; [`build_schemas`] does the same for `Options::v2 == false`.
//!
//! Oracle: `conformance/oracle/crdopenapi`.

use serde_json::{json, Map, Value};

use crate::resources::JSONSchemaProps;
use crate::validation::field::Path;
use crate::validation::structural::{
    int_or_string_any_of, is_int_or_string_all_of_pattern, is_int_or_string_any_of_pattern,
    new_structural, validate_structural, NestedValueValidation, Structural, StructuralOrBool,
    ValueValidation,
};

/// `builder.Options`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Options {
    /// Convert to OpenAPI v2.
    pub v2: bool,
    /// Strip value validation.
    pub strip_value_validation: bool,
    /// Strip nullable.
    pub strip_nullable: bool,
    /// Build swagger for a schema that fits the structural type but does not
    /// meet all structural invariants.
    pub allow_non_structural: bool,
    pub include_selectable_fields: bool,
}

/// The two definitions a CRD version adds to a document.
#[derive(Debug, Clone)]
pub struct BuiltSchemas {
    pub kind: Value,
    pub list: Value,
}

const OBJECT_META_SCHEMA_REF: &str =
    "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta";
const LIST_META_SCHEMA_REF: &str = "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ListMeta";
const OPENAPI_V3_TYPES: [&str; 6] = ["array", "boolean", "integer", "number", "object", "string"];

/// `metav1beta1.PartialObjectMetadata{}.SwaggerDoc()["metadata"]`.
const PARTIAL_OBJECT_METADATA_METADATA_DOC: &str = "Standard object's metadata. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#metadata";
/// `metav1beta1.PartialObjectMetadataList{}.SwaggerDoc()["metadata"]`.
const PARTIAL_OBJECT_METADATA_LIST_METADATA_DOC: &str = "Standard list metadata. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#types-kinds";

/// `TypeMeta.apiVersion` / `.kind` of the generated OpenAPI definitions.
const TYPE_META_API_VERSION_DOC: &str = "APIVersion defines the versioned schema of this representation of an object. Servers should convert recognized schemas to the latest internal value, and may reject unrecognized values. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#resources";
const TYPE_META_KIND_DOC: &str = "Kind is a string value representing the REST resource this object represents. Servers may infer this from the endpoint the client submits requests to. Cannot be updated. In CamelCase. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#types-kinds";
/// The descriptions `addEmbeddedProperties` gives the embedded resource's fields.
const EMBEDDED_API_VERSION_DOC: &str = "apiVersion defines the versioned schema of this representation of an object. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#resources";
const EMBEDDED_KIND_DOC: &str = "kind is a string value representing the type of this object. In CamelCase. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#types-kinds";
const LIST_ITEMS_DOC_SUFFIX: &str =
    "More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md";

// ---------------------------------------------------------------------------
// visitor.go
// ---------------------------------------------------------------------------

/// `Visitor.visitStructural` with only the `Structural` callback (the callers
/// here never set `NestedValueValidation`).
///
/// Go ranges over `s.Properties` with `for k, v := range`, so the callback gets
/// a *copy* of the property's struct. The copy is stored back only when the
/// callback (or a descendant) reported a change; the pointer and map fields it
/// shares with the original (`Items`, `AdditionalProperties`, `ValueValidation`,
/// `Properties`) are mutated in place and so persist either way. Assignments to
/// the copy's own fields (`Type`, `Nullable`, ...) are lost when `changed` is
/// false, which is how upstream behaves.
fn visit_structural(s: &mut Structural, f: &mut dyn FnMut(&mut Structural) -> bool) -> bool {
    let mut ret = f(s);

    if let Some(items) = s.items.as_mut() {
        visit_structural(items, f);
    }
    let keys: Vec<String> = s.properties.keys().cloned().collect();
    for k in keys {
        let original = s.properties[&k].clone();
        let mut copy = original.clone();
        let changed = visit_structural(&mut copy, f);
        if changed {
            ret = true;
            s.properties.insert(k, copy);
        } else {
            let mut kept = original;
            if copy.value_validation.is_some() {
                kept.value_validation = copy.value_validation;
            }
            if copy.items.is_some() {
                kept.items = copy.items;
            }
            if !copy.properties.is_empty() {
                kept.properties = copy.properties;
            }
            if copy.additional_properties.is_some() {
                kept.additional_properties = copy.additional_properties;
            }
            s.properties.insert(k, kept);
        }
    }
    if let Some(ap) = s.additional_properties.as_mut() {
        if let Some(st) = ap.structural.as_mut() {
            visit_structural(st, f);
        }
    }
    ret
}

// ---------------------------------------------------------------------------
// unfold.go, skeleton.go
// ---------------------------------------------------------------------------

/// `Structural.Unfold`: expands `x-kubernetes-int-or-string`.
pub fn unfold(s: &mut Structural) {
    visit_structural(s, &mut |s| {
        if !s.extensions.x_int_or_string {
            return false;
        }
        if is_int_or_string_any_of_pattern(s) || is_int_or_string_all_of_pattern(s) {
            return false;
        }
        let vv = s
            .value_validation
            .get_or_insert_with(ValueValidation::default);
        if vv.any_of.is_empty() {
            vv.any_of = int_or_string_any_of();
        } else {
            vv.all_of.insert(
                0,
                NestedValueValidation {
                    value_validation: ValueValidation {
                        any_of: int_or_string_any_of(),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            );
        }
        true
    });
}

/// `Structural.StripValueValidations`.
pub fn strip_value_validations(s: &Structural) -> Structural {
    let mut s = s.clone();
    visit_structural(&mut s, &mut |s| {
        if s.value_validation.is_some() {
            s.value_validation = None;
            return true;
        }
        false
    });
    s
}

/// `Structural.StripNullable`.
pub fn strip_nullable(s: &Structural) -> Structural {
    let mut s = s.clone();
    visit_structural(&mut s, &mut |s| {
        let changed = s.generic.nullable;
        s.generic.nullable = false;
        changed
    });
    s
}

// ---------------------------------------------------------------------------
// v2/conversion.go
// ---------------------------------------------------------------------------

/// `filterOut`.
fn filter_out(ss: &[String], x: &str) -> (Vec<String>, bool) {
    if ss.iter().any(|s| s == x) {
        (ss.iter().filter(|s| *s != x).cloned().collect(), true)
    } else {
        (ss.to_vec(), false)
    }
}

/// `ToStructuralOpenAPIV2`: converts the internal OpenAPI v3 structural schema to
/// a v2 compatible one.
///
/// Like upstream the callback assigns the result of `filterOut` to `changed`
/// inside the loop over the properties, so with several nullable properties the
/// outcome depends on Go's random map order; properties are visited in sorted
/// order here. Upstream dereferences `s.ValueValidation` there without a nil
/// check (a panic after `StripValueValidations`); a missing one is skipped.
pub fn to_structural_openapi_v2(input: &Structural) -> Structural {
    let mut out = input.clone();
    visit_structural(&mut out, &mut |s| {
        let mut changed = false;
        if let Some(vv) = s.value_validation.as_mut() {
            if !vv.all_of.is_empty() {
                vv.all_of.clear();
                changed = true;
            }
            if !vv.one_of.is_empty() {
                vv.one_of.clear();
                changed = true;
            }
            if !vv.any_of.is_empty() {
                vv.any_of.clear();
                changed = true;
            }
            if vv.not.is_some() {
                vv.not = None;
                changed = true;
            }
        }

        // https://github.com/kubernetes/kube-openapi/pull/143
        if s.generic.nullable {
            s.generic.type_.clear();
            s.generic.nullable = false;
            // untyped values break if items or properties are set in kubectl
            s.items = None;
            s.properties.clear();
            changed = true;
        }

        if s.extensions.x_preserve_unknown_fields {
            // unknown fields break if items or properties are set in kubectl
            s.items = None;
            s.properties.clear();
            changed = true;
        }

        if s.items.is_none() && s.generic.type_ == "array" {
            // kubectl cannot cope with array without item schema
            s.generic.type_.clear();
            changed = true;
        }

        if s.extensions.x_preserve_unknown_fields && s.generic.type_ == "object" {
            s.generic.type_.clear();
            changed = true;
        }

        let nullable_props: Vec<String> = s
            .properties
            .iter()
            .filter(|(_, fs)| fs.generic.nullable)
            .map(|(f, _)| f.clone())
            .collect();
        for f in nullable_props {
            if let Some(vv) = s.value_validation.as_mut() {
                let (required, c) = filter_out(&vv.required, &f);
                vv.required = required;
                changed = c;
            }
        }
        if s.additional_properties
            .as_ref()
            .and_then(|ap| ap.structural.as_ref())
            .is_some_and(|st| st.generic.nullable)
        {
            if let Some(vv) = s.value_validation.as_mut() {
                vv.required = Vec::new();
            }
            changed = true;
        }
        changed
    });
    out
}

// ---------------------------------------------------------------------------
// kubeopenapi.go
// ---------------------------------------------------------------------------

/// A JSON number the way Go prints a `float64`: integral values without `.0`.
fn num(f: f64) -> Value {
    if f.fract() == 0.0 && f.abs() < 1e15 {
        Value::from(f as i64)
    } else {
        Value::from(f)
    }
}

fn generic_to_openapi(g: &crate::validation::structural::Generic, ret: &mut Map<String, Value>) {
    if !g.type_.is_empty() {
        ret.insert("type".into(), json!(g.type_));
    }
    if g.nullable {
        ret.insert("nullable".into(), json!(true));
    }
    if !g.description.is_empty() {
        ret.insert("description".into(), json!(g.description));
    }
    if !g.title.is_empty() {
        ret.insert("title".into(), json!(g.title));
    }
    if let Some(d) = &g.default {
        ret.insert("default".into(), d.clone());
    }
}

fn extensions_to_openapi(
    x: &crate::validation::structural::Extensions,
    ret: &mut Map<String, Value>,
) {
    if x.x_preserve_unknown_fields {
        ret.insert("x-kubernetes-preserve-unknown-fields".into(), json!(true));
    }
    if x.x_embedded_resource {
        ret.insert("x-kubernetes-embedded-resource".into(), json!(true));
    }
    if x.x_int_or_string {
        ret.insert("x-kubernetes-int-or-string".into(), json!(true));
    }
    if !x.x_list_map_keys.is_empty() {
        ret.insert(
            "x-kubernetes-list-map-keys".into(),
            json!(x.x_list_map_keys),
        );
    }
    if let Some(t) = &x.x_list_type {
        ret.insert("x-kubernetes-list-type".into(), json!(t));
    }
    if let Some(t) = &x.x_map_type {
        ret.insert("x-kubernetes-map-type".into(), json!(t));
    }
}

/// `ValidationRule` marshals through the internal type: `rule` always, the
/// other fields when set.
fn validation_extensions_to_openapi(
    x: &crate::validation::structural::ValidationExtensions,
    ret: &mut Map<String, Value>,
) {
    if x.x_validations.is_empty() {
        return;
    }
    let rules: Vec<Value> = x
        .x_validations
        .iter()
        .map(|r| {
            let mut m = Map::new();
            m.insert(
                "rule".into(),
                r.get("rule").cloned().unwrap_or_else(|| json!("")),
            );
            for key in ["message", "messageExpression", "reason", "fieldPath"] {
                match r.get(key) {
                    Some(Value::String(s)) if !s.is_empty() => {
                        m.insert(key.into(), json!(s));
                    }
                    _ => {}
                }
            }
            if let Some(b) = r.get("optionalOldSelf").filter(|b| b.is_boolean()) {
                m.insert("optionalOldSelf".into(), b.clone());
            }
            Value::Object(m)
        })
        .collect();
    ret.insert("x-kubernetes-validations".into(), Value::Array(rules));
}

fn value_validation_to_openapi(v: &ValueValidation, ret: &mut Map<String, Value>) {
    if !v.format.is_empty() {
        ret.insert("format".into(), json!(v.format));
    }
    if let Some(m) = v.maximum {
        ret.insert("maximum".into(), num(m));
    }
    if v.exclusive_maximum {
        ret.insert("exclusiveMaximum".into(), json!(true));
    }
    if let Some(m) = v.minimum {
        ret.insert("minimum".into(), num(m));
    }
    if v.exclusive_minimum {
        ret.insert("exclusiveMinimum".into(), json!(true));
    }
    if let Some(n) = v.max_length {
        ret.insert("maxLength".into(), json!(n));
    }
    if let Some(n) = v.min_length {
        ret.insert("minLength".into(), json!(n));
    }
    if !v.pattern.is_empty() {
        ret.insert("pattern".into(), json!(v.pattern));
    }
    if let Some(n) = v.max_items {
        ret.insert("maxItems".into(), json!(n));
    }
    if let Some(n) = v.min_items {
        ret.insert("minItems".into(), json!(n));
    }
    if v.unique_items {
        ret.insert("uniqueItems".into(), json!(true));
    }
    if let Some(m) = v.multiple_of {
        ret.insert("multipleOf".into(), num(m));
    }
    if !v.enum_.is_empty() {
        ret.insert("enum".into(), Value::Array(v.enum_.clone()));
    }
    if let Some(n) = v.max_properties {
        ret.insert("maxProperties".into(), json!(n));
    }
    if let Some(n) = v.min_properties {
        ret.insert("minProperties".into(), json!(n));
    }
    if !v.required.is_empty() {
        ret.insert("required".into(), json!(v.required));
    }
    for (key, list) in [
        ("allOf", &v.all_of),
        ("anyOf", &v.any_of),
        ("oneOf", &v.one_of),
    ] {
        if !list.is_empty() {
            ret.insert(
                key.into(),
                Value::Array(list.iter().map(nested_to_openapi).collect()),
            );
        }
    }
    if let Some(n) = &v.not {
        ret.insert("not".into(), nested_to_openapi(n));
    }
}

fn nested_to_openapi(vv: &NestedValueValidation) -> Value {
    let mut ret = Map::new();
    value_validation_to_openapi(&vv.value_validation, &mut ret);
    validation_extensions_to_openapi(&vv.validation_extensions, &mut ret);
    if let Some(items) = &vv.items {
        ret.insert("items".into(), nested_to_openapi(items));
    }
    if !vv.properties.is_empty() {
        let props: Map<String, Value> = vv
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), nested_to_openapi(v)))
            .collect();
        ret.insert("properties".into(), Value::Object(props));
    }
    // normally empty. Exception: int-or-string
    generic_to_openapi(&vv.forbidden_generics, &mut ret);
    extensions_to_openapi(&vv.forbidden_extensions, &mut ret);
    Value::Object(ret)
}

/// `Structural.ToKubeOpenAPI`.
pub fn to_kube_openapi(s: &Structural) -> Value {
    let mut ret = Map::new();
    if let Some(items) = &s.items {
        ret.insert("items".into(), to_kube_openapi(items));
    }
    if !s.properties.is_empty() {
        let props: Map<String, Value> = s
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), to_kube_openapi(v)))
            .collect();
        ret.insert("properties".into(), Value::Object(props));
    }
    if let Some(ap) = &s.additional_properties {
        let StructuralOrBool { structural, bool_ } = &**ap;
        ret.insert(
            "additionalProperties".into(),
            match structural {
                Some(st) => to_kube_openapi(st),
                None => json!(*bool_),
            },
        );
    }
    generic_to_openapi(&s.generic, &mut ret);
    extensions_to_openapi(&s.extensions, &mut ret);
    if let Some(vv) = &s.value_validation {
        value_validation_to_openapi(vv, &mut ret);
    }
    validation_extensions_to_openapi(&s.validation_extensions, &mut ret);
    Value::Object(ret)
}

// ---------------------------------------------------------------------------
// builder.go
// ---------------------------------------------------------------------------

/// `refForOpenAPIVersion`.
fn ref_for_openapi_version(schema_ref: &str, v2: bool) -> String {
    if v2 {
        schema_ref.to_string()
    } else {
        schema_ref.replacen("#/definitions/", "#/components/schemas/", 1)
    }
}

/// `spec.RefSchema(ref).WithDescription(desc)`.
fn ref_schema(r: String, description: &str) -> Value {
    json!({ "$ref": r, "description": description })
}

/// `gvkToModelName`.
pub fn gvk_to_model_name(g: &str, v: &str, k: &str) -> String {
    let mut parts: Vec<&str> = g.split('.').collect();
    parts.reverse();
    format!("{}.{}.{}", parts.join("."), v, k)
}

/// `Schema.SetProperty`.
fn set_property(schema: &mut Value, name: &str, prop: Value) {
    if let Some(obj) = schema.as_object_mut() {
        let props = obj
            .entry("properties")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(m) = props.as_object_mut() {
            m.insert(name.to_string(), prop);
        }
    }
}

/// `addTypeMetaProperties`.
fn add_type_meta_properties(s: &mut Value) {
    set_property(
        s,
        "apiVersion",
        json!({ "description": TYPE_META_API_VERSION_DOC, "type": "string" }),
    );
    set_property(
        s,
        "kind",
        json!({ "description": TYPE_META_KIND_DOC, "type": "string" }),
    );
}

fn ext_is_true(s: &Value, key: &str) -> bool {
    s.get(key) == Some(&Value::Bool(true))
}

/// `addEmbeddedProperties`.
fn add_embedded_properties(s: &mut Value, opts: &Options) {
    let Some(obj) = s.as_object_mut() else {
        return;
    };
    if let Some(Value::Object(props)) = obj.get_mut("properties") {
        for (_, v) in props.iter_mut() {
            add_embedded_properties(v, opts);
        }
    }
    if let Some(items) = obj.get_mut("items") {
        add_embedded_properties(items, opts);
    }
    if let Some(ap) = obj.get_mut("additionalProperties") {
        if ap.is_object() {
            add_embedded_properties(ap, opts);
        }
    }

    let s_val = Value::Object(obj.clone());
    if ext_is_true(&s_val, "x-kubernetes-preserve-unknown-fields") && opts.v2 {
        // don't add metadata properties if we're publishing to openapi v2 and are allowing unknown fields.
        return;
    }
    if ext_is_true(&s_val, "x-kubernetes-embedded-resource") {
        let mut s = Value::Object(std::mem::take(obj));
        set_property(
            &mut s,
            "apiVersion",
            json!({ "description": EMBEDDED_API_VERSION_DOC, "type": "string" }),
        );
        set_property(
            &mut s,
            "kind",
            json!({ "description": EMBEDDED_KIND_DOC, "type": "string" }),
        );
        set_property(
            &mut s,
            "metadata",
            ref_schema(
                ref_for_openapi_version(OBJECT_META_SCHEMA_REF, opts.v2),
                PARTIAL_OBJECT_METADATA_METADATA_DOC,
            ),
        );
        let mut required: Vec<Value> = s
            .get("required")
            .and_then(|r| r.as_array().cloned())
            .unwrap_or_default();
        let has = |r: &[Value], n: &str| r.iter().any(|v| v == n);
        let (has_kind, has_api_version) = (has(&required, "kind"), has(&required, "apiVersion"));
        if !has_kind {
            required.push(json!("kind"));
        }
        if !has_api_version {
            required.push(json!("apiVersion"));
        }
        if let Some(m) = s.as_object_mut() {
            m.insert("required".into(), Value::Array(required));
        }
        *obj = match s {
            Value::Object(m) => m,
            _ => Map::new(),
        };
    }
}

/// `buildSelectableFields`.
fn build_selectable_fields(version: &Value) -> Option<Value> {
    let fields = version.get("selectableFields")?.as_array()?;
    if fields.is_empty() {
        return None;
    }
    Some(Value::Array(
        fields
            .iter()
            .map(|sf| {
                let path = sf.get("jsonPath").and_then(Value::as_str).unwrap_or("");
                json!({ "fieldPath": path.strip_prefix('.').unwrap_or(path) })
            })
            .collect(),
    ))
}

fn gvk_extension(group: &str, version: &str, kind: &str) -> Value {
    json!([{ "group": group, "version": version, "kind": kind }])
}

/// `buildKubeNative`.
#[allow(clippy::too_many_arguments)]
fn build_kube_native(
    group: &str,
    version: &str,
    kind: &str,
    version_json: &Value,
    schema: Option<&Structural>,
    opts: &Options,
    crd_preserve_unknown_fields: bool,
) -> Value {
    let mut ret = match schema {
        // only add properties if we have a schema. Otherwise, kubectl would (wrongly) assume
        // additionalProperties=false and forbid anything outside of apiVersion, kind and metadata.
        None => json!({ "type": "object" }),
        Some(s)
            if opts.v2
                && (s.extensions.x_preserve_unknown_fields || crd_preserve_unknown_fields) =>
        {
            // no, we cannot add more properties here, not even TypeMeta/ObjectMeta because kubectl
            // will complain about unknown fields for anything else.
            json!({ "type": "object" })
        }
        Some(s) => {
            let converted;
            let s = if opts.v2 {
                converted = to_structural_openapi_v2(s);
                &converted
            } else {
                s
            };
            let mut ret = to_kube_openapi(s);
            set_property(
                &mut ret,
                "metadata",
                ref_schema(
                    ref_for_openapi_version(OBJECT_META_SCHEMA_REF, opts.v2),
                    PARTIAL_OBJECT_METADATA_METADATA_DOC,
                ),
            );
            add_type_meta_properties(&mut ret);
            add_embedded_properties(&mut ret, opts);
            ret
        }
    };
    if let Some(obj) = ret.as_object_mut() {
        obj.insert(
            "x-kubernetes-group-version-kind".into(),
            gvk_extension(group, version, kind),
        );
        if opts.include_selectable_fields {
            if let Some(sf) = build_selectable_fields(version_json) {
                obj.insert("x-kubernetes-selectable-fields".into(), sf);
            }
        }
    }
    ret
}

/// `buildListSchema`.
fn build_list_schema(
    group: &str,
    version: &str,
    kind: &str,
    list_kind: &str,
    plural: &str,
    version_json: &Value,
    opts: &Options,
) -> Value {
    let name = format!("#/definitions/{}", gvk_to_model_name(group, version, kind));
    let doc = format!("List of {plural}. {LIST_ITEMS_DOC_SUFFIX}");
    let mut s = json!({
        "type": "object",
        "description": format!("{list_kind} is a list of {kind}"),
        "required": ["items"],
        "properties": {
            "items": {
                "type": "array",
                "items": { "$ref": ref_for_openapi_version(&name, opts.v2) },
                "description": doc,
            },
            "metadata": ref_schema(
                ref_for_openapi_version(LIST_META_SCHEMA_REF, opts.v2),
                PARTIAL_OBJECT_METADATA_LIST_METADATA_DOC,
            ),
        },
    });
    add_type_meta_properties(&mut s);
    if let Some(obj) = s.as_object_mut() {
        obj.insert(
            "x-kubernetes-group-version-kind".into(),
            gvk_extension(group, version, list_kind),
        );
        if opts.include_selectable_fields {
            if let Some(sf) = build_selectable_fields(version_json) {
                obj.insert("x-kubernetes-selectable-fields".into(), sf);
            }
        }
    }
    s
}

/// builder3: a `$ref` with sibling keys becomes `allOf: [{$ref}]` plus the siblings.
fn wrap_refs_with_siblings(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if k != "$ref" {
                    wrap_refs_with_siblings(v);
                }
            }
            if map.get("$ref").is_some_and(Value::is_string) && map.len() > 1 {
                if let Some(r) = map.remove("$ref") {
                    map.insert("allOf".into(), json!([{ "$ref": r }]));
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(wrap_refs_with_siblings),
        _ => {}
    }
}

/// `SchemaHasInvalidTypes`.
fn schema_has_invalid_types(s: &JSONSchemaProps) -> bool {
    crate::validation::crd::schema_has(s, &|s| {
        let t = s.type_.as_deref().unwrap_or("");
        !t.is_empty() && !OPENAPI_V3_TYPES.contains(&t)
    })
}

/// The structural schema `generateBuilder` derives from a version's
/// `openAPIV3Schema`, or `None` when it publishes the bare object.
fn structural_for_publishing(schema: &JSONSchemaProps, opts: &Options) -> Option<Structural> {
    if schema_has_invalid_types(schema) {
        return None;
    }
    let mut ss = new_structural(schema).ok()?;
    // skip non-structural schemas unless explicitly asked to produce swagger from them
    if !(opts.allow_non_structural || validate_structural(&Path::new(""), &ss).is_empty()) {
        return None;
    }
    // This adds ValueValidation fields (anyOf, allOf) which may be stripped below.
    unfold(&mut ss);
    if opts.strip_value_validation {
        ss = strip_value_validations(&ss);
    }
    if opts.strip_nullable {
        ss = strip_nullable(&ss);
    }
    Some(ss)
}

/// `newBuilder` + `generateBuilder`'s schema half: the kind and list definitions
/// of one CRD version.
pub fn build_schemas(crd: &Value, version: &str, opts: &Options) -> Result<BuiltSchemas, String> {
    let versions = crd
        .pointer("/spec/versions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let Some(version_json) = versions
        .iter()
        .find(|v| v.get("name").and_then(Value::as_str) == Some(version))
    else {
        return Err(format!(
            "version {version} not found in apiextensionsv1.CustomResourceDefinition: {}",
            crd.pointer("/metadata/name")
                .and_then(Value::as_str)
                .unwrap_or("")
        ));
    };

    let schema = version_json
        .pointer("/schema/openAPIV3Schema")
        .and_then(|s| serde_json::from_value::<JSONSchemaProps>(s.clone()).ok())
        .and_then(|s| structural_for_publishing(&s, opts));

    let str_at = |p: &str| crd.pointer(p).and_then(Value::as_str).unwrap_or("");
    let (group, kind, list_kind, plural) = (
        str_at("/spec/group"),
        str_at("/spec/names/kind"),
        str_at("/spec/names/listKind"),
        str_at("/spec/names/plural"),
    );
    let preserve = crd
        .pointer("/spec/preserveUnknownFields")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut kind_schema = build_kube_native(
        group,
        version,
        kind,
        version_json,
        schema.as_ref(),
        opts,
        preserve,
    );
    let mut list_schema =
        build_list_schema(group, version, kind, list_kind, plural, version_json, opts);
    if !opts.v2 {
        wrap_refs_with_siblings(&mut kind_schema);
        wrap_refs_with_siblings(&mut list_schema);
    }
    Ok(BuiltSchemas {
        kind: kind_schema,
        list: list_schema,
    })
}
