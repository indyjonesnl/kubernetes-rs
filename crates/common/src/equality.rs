//! Port of `k8s.io/apimachinery/pkg/api/equality`.

use std::collections::HashMap;
use std::sync::OnceLock;

use serde::Serialize;
use serde_json::{Map, Value};

use crate::patch::meta::{Defs, Ty};
use crate::quantity::Quantity;

/// `apiequality.Semantic.DeepEqual` over serialized values: unlike
/// `reflect.DeepEqual` it treats nil and empty slices and maps as equal
/// (third_party/forked/golang/reflect/deep_equal.go). Serialized, "nil" is an
/// absent key or `null`, so both sides drop those and empty containers first.
pub fn semantic_equal<A: Serialize>(a: &A, b: &A) -> bool {
    fn normalize(v: &mut serde_json::Value) -> bool {
        use serde_json::Value;
        match v {
            Value::Null => true,
            Value::Object(map) => {
                map.retain(|_, child| !normalize(child));
                map.is_empty()
            }
            Value::Array(items) => {
                for item in items.iter_mut() {
                    normalize(item);
                }
                items.is_empty()
            }
            _ => false,
        }
    }
    let normalized = |v: &A| {
        let mut v = serde_json::to_value(v).unwrap_or_default();
        if normalize(&mut v) {
            v = serde_json::Value::Null;
        }
        v
    };
    normalized(a) == normalized(b)
}

const QUANTITY: &str = "io.k8s.apimachinery.pkg.api.resource.Quantity";
const TIME: &str = "io.k8s.apimachinery.pkg.apis.meta.v1.Time";
const MICRO_TIME: &str = "io.k8s.apimachinery.pkg.apis.meta.v1.MicroTime";
const INT_OR_STRING: &str = "io.k8s.apimachinery.pkg.util.intstr.IntOrString";
const MANAGED_FIELDS_ENTRY: &str = "io.k8s.apimachinery.pkg.apis.meta.v1.ManagedFieldsEntry";

/// The Go pointer fields per definition (`scripts/gen-go-pointer-fields.py`).
fn pointer_fields() -> &'static HashMap<String, Vec<String>> {
    static FIELDS: OnceLock<HashMap<String, Vec<String>>> = OnceLock::new();
    FIELDS.get_or_init(|| {
        serde_json::from_str(include_str!("equality_pointer_fields.json"))
            .expect("equality_pointer_fields.json is valid JSON")
    })
}

/// `equality.Semantic.DeepEqual` of two built-in API objects in their JSON
/// form, ignoring `managedFields[].time` (the extra equality
/// `getAvoidTimestampEqualities` adds, `endpoints/handlers/fieldmanager/
/// equality.go:54-61`).
///
/// JSON does not say what Go type a value has, so both objects are walked with
/// the types of their kind (`apiVersion`/`kind` of either one), as
/// `third_party/forked/golang/reflect/deep_equal.go` walks them:
/// - nil and empty slices and maps are equal, at any depth;
/// - a map key with a zero value is not the same as no key;
/// - a nil pointer differs from a pointer to a zero value (`emptyDir: {}` is
///   not "no emptyDir"), while an unset value field is its zero value;
/// - quantities compare by value and times by instant
///   (`apimachinery/pkg/api/equality/semantic.go`).
///
/// Objects of a kind with no built-in definition compare as they are.
pub fn semantic_equal_ignoring_managed_fields_time(mut a: Value, mut b: Value) -> bool {
    let defs = Defs::embedded();
    let definition = |v: &Value| {
        let api_version = v.get("apiVersion")?.as_str()?;
        let kind = v.get("kind")?.as_str()?;
        let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
        defs.definition_of(group, version, kind)
    };
    let Some(def) = definition(&a).or_else(|| definition(&b)) else {
        return a == b;
    };
    // Upstream compares internal objects, whose TypeMeta is empty.
    for v in [&mut a, &mut b] {
        if let Some(m) = v.as_object_mut() {
            m.remove("apiVersion");
            m.remove("kind");
        }
    }
    let ty = Ty::Struct(def.to_string());
    canonical(defs, &ty, a) == canonical(defs, &ty, b)
}

/// One form for all the JSON spellings of a Go value of type `ty`;
/// `Value::Null` is the zero value. A pointer field keeps its key when it is
/// set, even to zero, so it stays distinct from nil.
fn canonical(defs: &Defs, ty: &Ty, v: Value) -> Value {
    match (ty, v) {
        (Ty::Slice(elem), Value::Array(items)) if !items.is_empty() => items
            .into_iter()
            .map(|item| canonical(defs, elem, item))
            .collect(),
        (Ty::Map(elem), Value::Object(map)) if !map.is_empty() => Value::Object(
            map.into_iter()
                .map(|(k, x)| (k, canonical(defs, elem, x)))
                .collect(),
        ),
        (Ty::Slice(_), Value::Array(_)) | (Ty::Map(_), Value::Object(_)) => Value::Null,
        (Ty::Struct(def), v) => match def.as_str() {
            QUANTITY => canonical_quantity(v),
            TIME | MICRO_TIME => canonical_time(v),
            INT_OR_STRING if v.as_i64() == Some(0) => Value::Null,
            _ => canonical_struct(defs, def, v),
        },
        (Ty::Prim(kind), v) if kind != "interface" => match v {
            Value::Bool(false) => Value::Null,
            Value::String(s) if s.is_empty() => Value::Null,
            Value::Number(n) if n.as_f64() == Some(0.0) => Value::Null,
            v => v,
        },
        (_, v) => v,
    }
}

fn canonical_struct(defs: &Defs, def: &str, v: Value) -> Value {
    let fields = defs.fields(def);
    let map = match v {
        // No properties: the type has its own encoding (`FieldsV1`,
        // `RawExtension`, `apiextensionsv1.JSON`), compared as written.
        Value::Object(map) if !fields.is_empty() => map,
        v => return v,
    };
    let pointers = pointer_fields().get(def);
    let mut out = Map::new();
    for (key, x) in map {
        if x.is_null() || (def == MANAGED_FIELDS_ENTRY && key == "time") {
            continue;
        }
        let Some(field) = fields.iter().find(|f| f.name == key) else {
            out.insert(key, x);
            continue;
        };
        let x = canonical(defs, &field.ty, x);
        if !x.is_null() || pointers.is_some_and(|p| p.contains(&key)) {
            out.insert(key, x);
        }
    }
    if out.is_empty() {
        Value::Null
    } else {
        Value::Object(out)
    }
}

/// `a.Cmp(b) == 0`: the value without its format.
fn canonical_quantity(v: Value) -> Value {
    let parsed = match &v {
        Value::String(s) => Quantity::parse(s).ok(),
        Value::Number(n) => Quantity::parse(&n.to_string()).ok(),
        _ => None,
    };
    let Some(q) = parsed else {
        return v;
    };
    let (mut mantissa, mut scale) = (q.mantissa, q.scale);
    if mantissa == 0 {
        return Value::Null;
    }
    while mantissa % 10 == 0 {
        mantissa /= 10;
        scale += 1;
    }
    Value::String(format!("{mantissa}e{scale}"))
}

/// `a.UTC() == b.UTC()`.
fn canonical_time(v: Value) -> Value {
    match v
        .as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
    {
        Some(t) => Value::String(t.with_timezone(&chrono::Utc).to_rfc3339()),
        None => v,
    }
}
