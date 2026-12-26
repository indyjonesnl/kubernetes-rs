//! Port of the schema side of strategic merge patch: apimachinery
//! `pkg/util/strategicpatch/meta.go` (`LookupPatchMeta`, `PatchMeta`,
//! `PatchMetaFromStruct`) over
//! `third_party/forked/golang/json/fields.go:LookupPatchMetadataForStruct`.
//!
//! The apiserver's `smpPatcher` builds `NewPatchMetaFromStruct(versionedObj)`
//! (apiserver `endpoints/handlers/patch.go`), so list strategy and merge key
//! come from the Go struct tags `patchStrategy` / `patchMergeKey`. We have no
//! Go structs; the upstream swagger spec is generated from the same tags
//! (`x-kubernetes-patch-strategy`, `x-kubernetes-patch-merge-key`), and
//! `scripts/gen-patch-meta.py` flattens it into `patch_meta.json`: one entry
//! per definition (struct), one per field, carrying the field's type and its
//! tags.

use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

/// `strategicpatch.PatchMeta`: the tags of one field.
#[derive(Debug, Clone, Default)]
pub(crate) struct PatchMeta {
    /// `GetPatchStrategies`: `strings.Split(tag, ",")`, so an untagged field
    /// is `[""]` (fields.go:64).
    pub(crate) strategies: Vec<String>,
    /// `GetPatchMergeKey`.
    pub(crate) merge_key: String,
}

/// The Go type of a field, as far as the lookups distinguish it.
#[derive(Debug, Clone)]
pub(crate) enum Ty {
    /// A struct (definition name).
    Struct(String),
    /// `[]T`.
    Slice(Box<Ty>),
    /// `map[string]T`. The patch lookups never consult the element type
    /// (upstream's struct lookup rejects anything but a struct);
    /// [`crate::equality`] does.
    Map(Box<Ty>),
    /// Anything else; carries the `reflect.Kind` string.
    Prim(String),
}

impl Ty {
    fn parse(s: &str) -> Ty {
        match s.split_once(':') {
            Some(("S", d)) => Ty::Struct(d.to_string()),
            Some(("L", e)) => Ty::Slice(Box::new(Ty::parse(e))),
            Some(("M", e)) => Ty::Map(Box::new(Ty::parse(e))),
            Some((_, k)) => Ty::Prim(k.to_string()),
            None => Ty::Prim(s.to_string()),
        }
    }

    /// `reflect.Type.Kind().String()`.
    fn kind(&self) -> String {
        match self {
            Ty::Struct(_) => "struct".to_string(),
            Ty::Slice(_) => "slice".to_string(),
            Ty::Map(_) => "map".to_string(),
            Ty::Prim(k) => k.clone(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Field {
    pub(crate) name: String,
    pub(crate) ty: Ty,
    meta: PatchMeta,
}

/// The struct definitions the lookups walk.
#[derive(Debug, Default)]
pub(crate) struct Defs {
    defs: HashMap<String, Vec<Field>>,
    gvk: HashMap<String, String>,
    /// Definitions read from a served OpenAPI document: a field is found by
    /// its exact name only (meta.go `PatchMetaFromOpenAPIV3.traverse`, and
    /// `kindItem.VisitKind` for v2).
    exact: bool,
}

impl Defs {
    /// Parse the `patch_meta.json` layout (see `scripts/gen-patch-meta.py`).
    pub(crate) fn from_json(json: &str) -> Defs {
        let v: Value = serde_json::from_str(json).expect("patch_meta.json is valid JSON");
        let mut out = Defs::default();
        if let Some(gvk) = v.get("gvk").and_then(Value::as_object) {
            for (k, d) in gvk {
                if let Some(d) = d.as_str() {
                    out.gvk.insert(k.clone(), d.to_string());
                }
            }
        }
        if let Some(defs) = v.get("defs").and_then(Value::as_object) {
            for (name, fields) in defs {
                let mut list = Vec::new();
                for (f, spec) in fields.as_object().into_iter().flatten() {
                    let s = |i: usize| spec.get(i).and_then(Value::as_str).unwrap_or("");
                    list.push(Field {
                        name: f.clone(),
                        ty: Ty::parse(s(0)),
                        meta: PatchMeta {
                            strategies: s(1).split(',').map(str::to_string).collect(),
                            merge_key: s(2).to_string(),
                        },
                    });
                }
                out.defs.insert(name.clone(), list);
            }
        }
        out
    }

    /// Add the definition `name` of an OpenAPI schema and of the objects
    /// declared inline in it.
    fn add_openapi(&mut self, name: &str, schema: &Value, ref_prefix: &str) {
        let mut fields = Vec::new();
        let properties = schema.get("properties").and_then(Value::as_object);
        for (field, sub) in properties.into_iter().flatten() {
            // `parsePatchMetadata`: the extensions of the field's own schema,
            // not of the one it refers to.
            let extension = |key: &str| sub.get(key).and_then(Value::as_str).unwrap_or("");
            fields.push(Field {
                name: field.clone(),
                // '#' cannot occur in a definition name.
                ty: self.openapi_ty(&format!("{name}#{field}"), sub, ref_prefix),
                meta: PatchMeta {
                    strategies: extension("x-kubernetes-patch-strategy")
                        .split(',')
                        .map(str::to_string)
                        .collect(),
                    merge_key: extension("x-kubernetes-patch-merge-key").to_string(),
                },
            });
        }
        self.defs.insert(name.to_string(), fields);
    }

    /// The type of one OpenAPI schema; `resolve` (meta.go) reads through
    /// `allOf[0]` and `$ref`.
    fn openapi_ty(&mut self, name: &str, schema: &Value, ref_prefix: &str) -> Ty {
        let schema = schema.pointer("/allOf/0").unwrap_or(schema);
        if let Some(r) = schema.get("$ref").and_then(Value::as_str) {
            return Ty::Struct(r.strip_prefix(ref_prefix).unwrap_or(r).to_string());
        }
        let type_name = schema.get("type").and_then(Value::as_str);
        if type_name == Some("array") {
            let items = schema.get("items").unwrap_or(&Value::Null);
            return Ty::Slice(Box::new(self.openapi_ty(name, items, ref_prefix)));
        }
        if schema.get("properties").is_some() {
            self.add_openapi(name, schema, ref_prefix);
            return Ty::Struct(name.to_string());
        }
        match schema.get("additionalProperties") {
            Some(values) => Ty::Map(Box::new(self.openapi_ty(name, values, ref_prefix))),
            None if type_name == Some("object") => Ty::Map(Box::new(Ty::Prim(String::new()))),
            None => Ty::Prim(type_name.unwrap_or_default().to_string()),
        }
    }

    /// The definition name of a served kind.
    pub(crate) fn definition_of(&self, group: &str, version: &str, kind: &str) -> Option<&str> {
        self.gvk
            .get(&format!("{group}/{version}/{kind}"))
            .map(String::as_str)
    }

    /// The fields of a definition; empty for one with no properties (a type
    /// with its own JSON encoding).
    pub(crate) fn fields(&self, def: &str) -> &[Field] {
        self.defs.get(def).map(Vec::as_slice).unwrap_or(&[])
    }

    pub(crate) fn embedded() -> &'static Arc<Defs> {
        static DEFS: OnceLock<Arc<Defs>> = OnceLock::new();
        DEFS.get_or_init(|| Arc::new(Defs::from_json(include_str!("patch_meta.json"))))
    }
}

fn decode(defs: &Defs, ty: &Ty, field: &str, value: &mut Value) -> Result<(), String> {
    let got = match value {
        Value::Null => return Ok(()),
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    };
    // encoding/json names an out-of-range number by its text.
    let described = match value {
        Value::Number(n) => format!("number {n}"),
        _ => got.to_string(),
    };
    let wrong = |want: &str| {
        Err(format!(
            "json: cannot unmarshal {described} into Go struct field {field} of type {want}"
        ))
    };
    match (ty, value) {
        (Ty::Struct(def), value) => {
            let name = def.rsplit('.').next().unwrap_or(def);
            let fields = defs.fields(def);
            // A type with its own JSON encoding lists no fields.
            if fields.is_empty() {
                return match (name, got) {
                    ("IntOrString" | "Quantity", "string" | "number")
                    | ("Time" | "MicroTime", "string") => Ok(()),
                    ("IntOrString" | "Quantity" | "Time" | "MicroTime", _) => wrong(name),
                    _ => Ok(()),
                };
            }
            let Value::Object(object) = value else {
                return wrong(name);
            };
            object.retain(|key, _| fields.iter().any(|f| f.name == *key));
            for (key, value) in object {
                if let Some(f) = fields.iter().find(|f| f.name == *key) {
                    decode(defs, &f.ty, &format!("{name}.{key}"), value)?;
                }
            }
            Ok(())
        }
        (Ty::Slice(elem), Value::Array(items)) => items
            .iter_mut()
            .try_for_each(|v| decode(defs, elem, field, v)),
        (Ty::Map(elem), Value::Object(map)) => map
            .values_mut()
            .try_for_each(|v| decode(defs, elem, field, v)),
        (Ty::Slice(_), _) => wrong("slice"),
        (Ty::Map(_), _) => wrong("map"),
        (Ty::Prim(kind), value) => {
            let fits = match kind.as_str() {
                "string" => value.is_string(),
                "bool" => value.is_boolean(),
                "int32" => value.as_i64().is_some_and(|n| i32::try_from(n).is_ok()),
                "int64" | "int" => value.is_i64(),
                "float64" => value.is_number(),
                _ => true,
            };
            if fits {
                Ok(())
            } else {
                wrong(kind)
            }
        }
    }
}

/// `LookupPatchMeta`: the schema of one value, walked key by key.
#[derive(Debug, Clone)]
pub struct PatchSchema {
    defs: Arc<Defs>,
    ty: Ty,
}

impl PatchSchema {
    /// The schema of the served kind, `NewPatchMetaFromStruct(&Kind{})`.
    /// `None` for a kind without a built-in definition (nothing to look up).
    pub fn for_kind(group: &str, version: &str, kind: &str) -> Option<PatchSchema> {
        let defs = Defs::embedded();
        let def = defs.gvk.get(&format!("{group}/{version}/{kind}"))?;
        Some(PatchSchema {
            defs: defs.clone(),
            ty: Ty::Struct(def.clone()),
        })
    }

    /// The schema `root` of the definitions of a served OpenAPI document
    /// (`PatchMetaFromOpenAPIV3`, `PatchMetaFromOpenAPI`). `ref_prefix` is
    /// `#/components/schemas/` for v3 and `#/definitions/` for v2.
    pub fn from_openapi(
        definitions: &serde_json::Map<String, Value>,
        root: &str,
        ref_prefix: &str,
    ) -> PatchSchema {
        let mut defs = Defs {
            exact: true,
            ..Defs::default()
        };
        for (name, schema) in definitions {
            defs.add_openapi(name, schema, ref_prefix);
        }
        PatchSchema {
            defs: Arc::new(defs),
            ty: Ty::Struct(root.to_string()),
        }
    }

    /// The schema named by the object's own `apiVersion`/`kind`.
    pub fn for_object(obj: &Value) -> Option<PatchSchema> {
        let api_version = obj.get("apiVersion")?.as_str()?;
        let kind = obj.get("kind")?.as_str()?;
        let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
        PatchSchema::for_kind(group, version, kind)
    }

    pub fn for_test(json: &str, root: &str) -> PatchSchema {
        PatchSchema {
            defs: Arc::new(Defs::from_json(json)),
            ty: Ty::Struct(root.to_string()),
        }
    }

    /// The schema of the property `name` and its list patch tags
    /// (whether the strategy is `merge`, and the merge key), as kyaml reads
    /// them from a property of an OpenAPI schema (`ResourceSchema.Field`):
    /// exact names only, and any key of a map.
    pub fn property(&self, name: &str) -> Option<(PatchSchema, bool, String)> {
        let (ty, meta) = match &self.ty {
            Ty::Struct(def) => {
                let fields = self.defs.defs.get(def)?;
                let field = fields.iter().find(|f| f.name == name)?;
                (field.ty.clone(), field.meta.clone())
            }
            Ty::Map(values) => ((**values).clone(), PatchMeta::default()),
            _ => return None,
        };
        let merge = meta.strategies.iter().any(|s| s == "merge");
        let schema = PatchSchema {
            defs: self.defs.clone(),
            ty,
        };
        Some((schema, merge, meta.merge_key))
    }

    /// The schema of the elements of a list (`ResourceSchema.Elements`).
    pub fn elements(&self) -> Option<PatchSchema> {
        match &self.ty {
            Ty::Slice(elem) => Some(PatchSchema {
                defs: self.defs.clone(),
                ty: (**elem).clone(),
            }),
            _ => None,
        }
    }

    /// `LookupPatchMetadataForStruct` (meta.go:78-88 over fields.go:29-70).
    pub(crate) fn lookup_struct(&self, key: &str) -> Result<(PatchSchema, PatchMeta), String> {
        let (ty, meta) = self.lookup_field(key)?;
        Ok((
            PatchSchema {
                defs: self.defs.clone(),
                ty,
            },
            meta,
        ))
    }

    /// `LookupPatchMetadataForSlice` (meta.go:90-125).
    pub(crate) fn lookup_slice(&self, key: &str) -> Result<(PatchSchema, PatchMeta), String> {
        let (ty, meta) = self.lookup_field(key)?;
        match ty {
            Ty::Slice(elem) => {
                if matches!(*elem, Ty::Slice(_)) {
                    return Err("unexpected slice of slice".to_string());
                }
                Ok((
                    PatchSchema {
                        defs: self.defs.clone(),
                        ty: *elem,
                    },
                    meta,
                ))
            }
            other => Err(format!(
                "expected slice or array type, but got: {}",
                other.kind()
            )),
        }
    }

    /// `PatchMetaFromStruct.Name` (meta.go:127-129): the Go kind.
    pub(crate) fn name(&self) -> String {
        self.ty.kind()
    }

    /// What a non-strict decode into the Go type does to `value`: the fields
    /// the type does not have are dropped, and a value of the wrong JSON type
    /// is `json.UnmarshalTypeError`'s message. `null` fits every type.
    pub fn decode(&self, value: &mut Value) -> Result<(), String> {
        decode(&self.defs, &self.ty, "", value)
    }

    fn lookup_field(&self, key: &str) -> Result<(Ty, PatchMeta), String> {
        let Ty::Struct(def) = &self.ty else {
            return Err(format!(
                "merging an object in json but data type is not struct, instead is: {}",
                self.ty.kind()
            ));
        };
        let fields = self.defs.defs.get(def).map(Vec::as_slice).unwrap_or(&[]);
        // fields.go:44-53: an exact name wins, else the first
        // case-insensitive match.
        let found = fields.iter().find(|f| f.name == key).or_else(|| {
            if self.defs.exact {
                return None;
            }
            let k = key.to_lowercase();
            fields.iter().find(|f| f.name.to_lowercase() == k)
        });
        match found {
            Some(f) => Ok((f.ty.clone(), f.meta.clone())),
            None => Err(format!(
                "unable to find api field in struct {} for the json field {:?}",
                def.rsplit('.').next().unwrap_or(def),
                key
            )),
        }
    }
}
