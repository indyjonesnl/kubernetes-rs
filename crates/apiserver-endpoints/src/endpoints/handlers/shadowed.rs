//! Decoding a request body with duplicated object keys: the object it builds
//! and the errors it reports, in document order.
//!
//! Upstream decodes a body once, straight into the typed object (create.go:133
//! `decoder.Decode`; sigs.k8s.io/json `UnmarshalCaseSensitivePreserveInts`).
//! Every member is decoded in document order, a repeated one included, so the
//! first bad value is the one reported even when a later member wins. A member
//! repeated in a struct decodes into what the earlier one built
//! (vendor/sigs.k8s.io/json/internal/golang/encoding/json/decode.go `object`,
//! `array`, `literalStore`, `indirect`): objects and slice elements merge, a
//! map keeps its other keys but decodes a repeated one into a fresh element,
//! and `null` only clears a nillable destination.
//!
//! `serde_json::Value` drops the earlier member and a serde struct decode stops
//! at the repeated field, so here the merged document is built from every
//! member, following the upstream Go types (`go_json_types.txt`, written by
//! scripts/gen-go-json-types), and the leaf values are decoded one at a time
//! for their errors.

use std::collections::HashMap;
use std::fmt;

use kubernetes_rs_common::dump::decode_request_body;
use kubernetes_rs_common::{Error, Result};
use serde::de::{DeserializeOwned, MapAccess, SeqAccess, Visitor};
use serde_json::Value;

/// `=apiVersion kind id` for every kind, then one line of `name:type` per
/// struct id. A type is `*` pointer, `[` slice, `{` map, `b` []byte, `s` string,
/// `n` number, `o` bool, `t` Time, `q` Quantity, `i` IntOrString, `r` raw JSON
/// or a struct id. No served type has an interface field.
const GO_TYPES: &str = include_str!("go_json_types.txt");

/// A JSON document that keeps every object member, in document order.
enum Node {
    Object(Vec<(String, Node)>),
    Array(Vec<Node>),
    Scalar(Value),
}

impl<'de> serde::Deserialize<'de> for Node {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        d.deserialize_any(NodeVisitor)
    }
}

struct NodeVisitor;

impl<'de> Visitor<'de> for NodeVisitor {
    type Value = Node;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Node, E> {
        Ok(Node::Scalar(Value::Null))
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> std::result::Result<Node, E> {
        Ok(Node::Scalar(v.into()))
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Node, E> {
        Ok(Node::Scalar(v.into()))
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Node, E> {
        Ok(Node::Scalar(v.into()))
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Node, E> {
        Ok(Node::Scalar(v.into()))
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Node, E> {
        Ok(Node::Scalar(v.into()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Node, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Node::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Node, A::Error> {
        let mut members = Vec::new();
        while let Some(member) = map.next_entry()? {
            members.push(member);
        }
        Ok(Node::Object(members))
    }
}

/// One step of the path from the document root to a value.
enum Step<'a> {
    Key(&'a str),
    Index,
}

/// Called with a leaf's path, its value and whether it is shadowed.
type LeafVisitor<'f, 'a> = dyn FnMut(&[Step<'a>], Value, bool) -> Result<()> + 'f;

impl Node {
    /// Visits every leaf (scalar or empty container) in document order, with
    /// its path and whether a later duplicate key shadows it.
    fn each_leaf<'a>(
        &'a self,
        path: &mut Vec<Step<'a>>,
        shadowed: bool,
        visit: &mut LeafVisitor<'_, 'a>,
    ) -> Result<()> {
        match self {
            Node::Object(members) if members.is_empty() => {
                visit(path, Value::Object(Default::default()), shadowed)
            }
            Node::Object(members) => {
                let last: HashMap<&str, usize> = members
                    .iter()
                    .enumerate()
                    .map(|(i, (k, _))| (k.as_str(), i))
                    .collect();
                for (i, (k, v)) in members.iter().enumerate() {
                    path.push(Step::Key(k));
                    v.each_leaf(path, shadowed || last.get(k.as_str()) != Some(&i), visit)?;
                    path.pop();
                }
                Ok(())
            }
            Node::Array(items) if items.is_empty() => {
                visit(path, Value::Array(Vec::new()), shadowed)
            }
            Node::Array(items) => {
                for v in items {
                    path.push(Step::Index);
                    v.each_leaf(path, shadowed, visit)?;
                    path.pop();
                }
                Ok(())
            }
            Node::Scalar(v) => visit(path, v.clone(), shadowed),
        }
    }
}

/// A document holding only `value` at `path`, and the root `apiVersion` /
/// `kind` of `root`.
fn alone(path: &[Step<'_>], value: Value, root: &[(&str, &Value)]) -> Vec<u8> {
    let mut document = path.iter().rev().fold(value, |inner, step| match step {
        Step::Key(k) => Value::Object(std::iter::once(((*k).to_string(), inner)).collect()),
        Step::Index => Value::Array(vec![inner]),
    });
    if let Some(object) = document.as_object_mut() {
        for (key, v) in root {
            object.entry(*key).or_insert_with(|| (*v).clone());
        }
    }
    document.to_string().into_bytes()
}

struct GoTypes {
    structs: Vec<&'static str>,
    root: Option<&'static str>,
}

impl GoTypes {
    fn new(api_version: &str, kind: &str) -> Self {
        let mut root = None;
        let mut structs = Vec::new();
        for line in GO_TYPES.lines() {
            match line.strip_prefix('=') {
                Some(line) => {
                    let mut parts = line.split(' ');
                    if parts.next() == Some(api_version) && parts.next() == Some(kind) {
                        root = parts.next();
                    }
                }
                None => structs.push(line),
            }
        }
        Self { structs, root }
    }

    /// The type of member `name` of the struct `ty`.
    fn field(&self, ty: &str, name: &str) -> Option<&'static str> {
        let line = self.structs.get(ty.parse::<usize>().ok()?)?;
        line.split(',')
            .filter_map(|field| field.split_once(':'))
            .find_map(|(n, t)| (n == name).then_some(t))
    }
}

/// What has been decoded into one destination so far.
enum Slot {
    Scalar(Value),
    /// `IntOrString` keeps the value of both of its types.
    IntOrString {
        is_string: bool,
        int: Value,
        string: Value,
    },
    Object(HashMap<String, Slot>),
    /// A Go slice keeps the elements beyond its length, and a later, longer
    /// array decodes into them again.
    Array {
        len: usize,
        items: Vec<Option<Slot>>,
    },
}

impl Slot {
    fn into_value(self) -> Value {
        match self {
            Slot::Scalar(v) => v,
            Slot::IntOrString {
                is_string,
                int,
                string,
            } => {
                if is_string {
                    string
                } else {
                    int
                }
            }
            Slot::Object(members) => Value::Object(
                members
                    .into_iter()
                    .map(|(k, v)| (k, v.into_value()))
                    .collect(),
            ),
            Slot::Array { len, items } => Value::Array(
                items
                    .into_iter()
                    .take(len)
                    .map(|v| v.map_or(Value::Null, Slot::into_value))
                    .collect(),
            ),
        }
    }
}

/// The Go zero value of `ty`, as JSON.
fn zero(ty: Option<&str>) -> Value {
    match ty {
        Some("s") => "".into(),
        Some("n" | "i") => 0.into(),
        Some("o") => false.into(),
        Some("q") => "0".into(),
        Some(t) if t.starts_with(|c: char| c.is_ascii_digit()) => Value::Object(Default::default()),
        _ => Value::Null,
    }
}

/// `literalStore` and `indirect` for `null`: a pointer, slice or map is
/// cleared (`None`), `UnmarshalJSON` of a non-pointer gets the `null`, and
/// anything else is left alone.
fn decode_null(ty: Option<&str>, old: Option<Slot>) -> Option<Slot> {
    let Some(t) = ty else {
        return Some(Slot::Scalar(Value::Null));
    };
    match t.chars().next() {
        // Nil already, or nil now.
        Some('*' | '[' | '{' | 'b') => old.is_none().then_some(Slot::Scalar(Value::Null)),
        // Time.UnmarshalJSON zeroes the time.
        Some('t') => None,
        // Quantity.UnmarshalJSON zeroes the quantity.
        Some('q') => Some(Slot::Scalar(zero(ty))),
        // IntOrString.UnmarshalJSON: the type is Int again, IntVal is kept.
        Some('i') => match old {
            Some(Slot::IntOrString { int, string, .. }) => Some(Slot::IntOrString {
                is_string: false,
                int,
                string,
            }),
            _ => Some(Slot::Scalar(zero(ty))),
        },
        // RawExtension, FieldsV1 and JSON ignore it, as do scalars and structs.
        _ => old.or(Some(Slot::Scalar(Value::Null))),
    }
}

/// Decodes `node` into a destination of Go type `ty` holding `old`; `None`
/// when that leaves it nil.
fn decode_into(types: &GoTypes, ty: Option<&str>, old: Option<Slot>, node: &Node) -> Option<Slot> {
    // A pointer decodes into what it already points to.
    let elem = ty.map(|t| t.trim_start_matches('*'));
    match node {
        Node::Scalar(Value::Null) => decode_null(ty, old),
        Node::Scalar(v) if elem == Some("i") => {
            let (mut int, mut string) = match old {
                Some(Slot::IntOrString { int, string, .. }) => (int, string),
                _ => (0.into(), "".into()),
            };
            let is_string = v.is_string();
            if is_string {
                string = v.clone();
            } else {
                int = v.clone();
            }
            Some(Slot::IntOrString {
                is_string,
                int,
                string,
            })
        }
        Node::Scalar(v) => Some(Slot::Scalar(v.clone())),
        Node::Object(members) => {
            // Raw JSON replaces what was there.
            let mut object = match old {
                Some(Slot::Object(object)) if elem != Some("r") => object,
                _ => HashMap::new(),
            };
            let map = elem.and_then(|t| t.strip_prefix('{'));
            for (k, v) in members {
                let earlier = object.remove(k);
                let new = match map {
                    // Each member of a map decodes into a fresh element.
                    Some(value) => Some(element(types, Some(value), None, v)),
                    None => {
                        let field = elem.and_then(|t| types.field(t, k));
                        decode_into(types, field, earlier.filter(|_| field.is_some()), v)
                    }
                };
                if let Some(new) = new {
                    object.insert(k.clone(), new);
                }
            }
            Some(Slot::Object(object))
        }
        Node::Array(values) => {
            // []byte takes an array of numbers as well.
            let inner = match elem {
                Some("b") => Some("n"),
                other => other.and_then(|t| t.strip_prefix('[')),
            };
            // An empty array makes a new slice.
            let mut items = match old {
                Some(Slot::Array { items, .. }) if inner.is_some() && !values.is_empty() => items,
                _ => Vec::new(),
            };
            items.resize_with(items.len().max(values.len()), || None);
            for (item, v) in items.iter_mut().zip(values) {
                let earlier = item.take();
                *item = Some(element(types, inner, earlier, v));
            }
            Some(Slot::Array {
                len: values.len(),
                items,
            })
        }
    }
}

/// [`decode_into`] for a map or slice element, which exists even when nil or
/// zero.
fn element(types: &GoTypes, ty: Option<&str>, old: Option<Slot>, node: &Node) -> Slot {
    let fresh_null = old.is_none() && matches!(node, Node::Scalar(Value::Null));
    match decode_into(types, ty, old, node) {
        Some(slot) if !fresh_null => slot,
        _ => Slot::Scalar(zero(ty)),
    }
}

/// Whether the value at `path` is decoded by a type's own `UnmarshalJSON`,
/// whose error ends the decode at once (decode.go `literalStore`), unlike a
/// type error, which is saved while the decode goes on (`saveError`).
fn has_unmarshaler(types: &GoTypes, path: &[Step<'_>]) -> bool {
    let custom = |ty: &str| matches!(ty.trim_start_matches('*'), "t" | "q" | "i" | "r");
    let mut ty = types.root;
    for step in path {
        let Some(t) = ty else { return false };
        if custom(t) {
            return true;
        }
        let t = t.trim_start_matches('*');
        ty = match step {
            Step::Key(k) => t.strip_prefix('{').or_else(|| types.field(t, k)),
            Step::Index => t.strip_prefix('['),
        };
    }
    ty.is_some_and(custom)
}

/// The document `body` decodes into the served kind as, its repeated members
/// merged.
pub(super) fn merged_document(api_version: &str, kind: &str, body: &[u8]) -> Result<Value> {
    let document: Node =
        serde_json::from_slice(body).map_err(|e| Error::BadRequest(e.to_string()))?;
    let types = GoTypes::new(api_version, kind);
    Ok(decode_into(&types, types.root, None, &document).map_or(Value::Null, Slot::into_value))
}

/// Returns the error upstream reports: the first of an `UnmarshalJSON`, or
/// else the first in document order, of decoding the leaves of `body`
/// into `T`, each alone in a document holding only the path to it (and the root
/// `apiVersion` / `kind` of `kept`). A field that document merely lacks is not
/// an error. Unless `kept_failed`, the members that won decode and only the
/// shadowed ones are tried.
pub(super) fn decode_in_document_order<T: DeserializeOwned>(
    api_version: &str,
    kind: &str,
    body: &[u8],
    kept: &Value,
    kept_failed: bool,
) -> Result<()> {
    let document: Node =
        serde_json::from_slice(body).map_err(|e| Error::BadRequest(e.to_string()))?;
    let types = GoTypes::new(api_version, kind);
    let mut saved = Ok(());
    document.each_leaf(&mut Vec::new(), false, &mut |path, leaf, shadowed| {
        if !shadowed && !kept_failed {
            return Ok(());
        }
        // `literalStore`: `null` is never a decode error.
        if leaf.is_null() {
            return Ok(());
        }
        let root: Vec<(&str, &Value)> = ["apiVersion", "kind"]
            .into_iter()
            .filter_map(|key| kept.get(key).map(|v| (key, v)))
            .collect();
        let alone = alone(path, leaf, &root);
        match serde_json::from_slice::<T>(&alone) {
            Err(e) if !e.to_string().contains("missing field") => {
                let result = decode_request_body::<T>(&alone).map(drop);
                if has_unmarshaler(&types, path) {
                    return result;
                }
                if saved.is_ok() {
                    saved = result;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    })?;
    saved
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn merged(kind: &str, members: &str) -> Value {
        let body = format!("{{{members}}}");
        merged_document("v1", kind, body.as_bytes()).unwrap()
    }

    fn pod_spec(members: &str) -> Value {
        merged("Pod", &format!("\"spec\":{{{members}}}"))["spec"].clone()
    }

    #[test]
    fn a_repeated_struct_merges_and_null_leaves_it() {
        let pod = merged(
            "Pod",
            r#""metadata":{"name":"a"},"metadata":{"namespace":"b"},"metadata":null"#,
        );
        assert_eq!(pod["metadata"], json!({"name":"a","namespace":"b"}));
    }

    #[test]
    fn a_map_keeps_other_keys_and_replaces_a_repeated_one() {
        assert_eq!(
            pod_spec(r#""nodeSelector":{"a":"1","b":"1"},"nodeSelector":{"b":null}"#),
            json!({"nodeSelector":{"a":"1","b":""}})
        );
        assert_eq!(
            pod_spec(r#""nodeSelector":{"a":"1"},"nodeSelector":null"#),
            json!({})
        );
    }

    #[test]
    fn a_slice_reuses_its_elements() {
        assert_eq!(
            pod_spec(r#""containers":[{"name":"a","image":"n"}],"containers":[{"name":"b"}]"#),
            json!({"containers":[{"name":"b","image":"n"}]})
        );
        // Elements beyond the length are kept, until an empty array.
        assert_eq!(
            pod_spec(
                r#""containers":[{"name":"a"},{"name":"b"}],"containers":[{}],"containers":[{},{}]"#
            ),
            json!({"containers":[{"name":"a"},{"name":"b"}]})
        );
        assert_eq!(
            pod_spec(r#""containers":[{"name":"a"}],"containers":[],"containers":[{}]"#),
            json!({"containers":[{}]})
        );
        assert_eq!(pod_spec(r#""volumes":[{}],"volumes":null"#), json!({}));
    }

    #[test]
    fn a_pointer_merges_and_null_clears_it() {
        assert_eq!(
            pod_spec(
                r#""securityContext":{"runAsUser":1},"securityContext":{"runAsGroup":2},"priority":1,"priority":null"#
            ),
            json!({"securityContext":{"runAsUser":1,"runAsGroup":2}})
        );
        assert_eq!(
            pod_spec(r#""securityContext":{"runAsUser":1},"securityContext":null"#),
            json!({})
        );
    }

    #[test]
    fn null_leaves_a_scalar() {
        assert_eq!(
            pod_spec(
                r#""hostNetwork":true,"hostNetwork":null,"nodeName":"n","nodeName":null,"activeDeadlineSeconds":null"#
            ),
            json!({"hostNetwork":true,"nodeName":"n","activeDeadlineSeconds":null})
        );
    }

    #[test]
    fn int_or_string_keeps_its_int() {
        let port = |members: &str| {
            merged(
                "Service",
                &format!("\"spec\":{{\"ports\":[{{{members}}}]}}"),
            )["spec"]["ports"][0]["targetPort"]
                .clone()
        };
        assert_eq!(
            port(r#""targetPort":8080,"targetPort":"http","targetPort":null"#),
            json!(8080)
        );
        assert_eq!(
            port(r#""targetPort":8080,"targetPort":"http""#),
            json!("http")
        );
        assert_eq!(port(r#""targetPort":"http","targetPort":null"#), json!(0));
    }

    #[test]
    fn null_zeroes_a_quantity_and_a_time() {
        assert_eq!(
            pod_spec(r#""overhead":{"cpu":"1"},"overhead":{"cpu":null}"#),
            json!({"overhead":{"cpu":"0"}})
        );
        let pod = merged(
            "Pod",
            r#""metadata":{"creationTimestamp":"2020-01-01T00:00:00Z","creationTimestamp":null}"#,
        );
        assert_eq!(pod["metadata"], json!({}));
    }

    #[test]
    fn raw_json_is_replaced_whole_and_ignores_null() {
        let body = br#"{"data":{"a":1},"data":{"b":2},"data":null}"#;
        let revision = merged_document("apps/v1", "ControllerRevision", body).unwrap();
        assert_eq!(revision["data"], json!({"b":2}));
    }

    /// `enum` is `[]v1.JSON`, a struct whose `UnmarshalJSON` ignores `null`
    /// (apiextensions/v1 marshal.go), so a reused element keeps its value;
    /// `default` is `*v1.JSON`, which `null` clears.
    #[test]
    fn a_reused_json_element_ignores_null() {
        let body = br#"{"spec":{"versions":[{"schema":{"openAPIV3Schema":{"enum":[{"x":1}],"enum":[null],"default":{"x":1},"default":null}}}]}}"#;
        let crd =
            merged_document("apiextensions.k8s.io/v1", "CustomResourceDefinition", body).unwrap();
        assert_eq!(
            crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"],
            json!({"enum":[{"x":1}]})
        );
    }

    #[test]
    fn only_unmarshalers_end_the_decode() {
        let types = GoTypes::new("v1", "Pod");
        let path = [Step::Key("metadata"), Step::Key("creationTimestamp")];
        assert!(has_unmarshaler(&types, &path));
        let path = [Step::Key("metadata"), Step::Key("name")];
        assert!(!has_unmarshaler(&types, &path));
    }
}
