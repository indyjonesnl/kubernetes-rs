//! The OpenAPI v2 renderer of `kubectl explain`, ported from release-1.35
//! `staging/src/k8s.io/kubectl/pkg/explain/` (`model_printer.go`,
//! `fields_printer.go`, `recursive_fields_printer.go`, `field_lookup.go`,
//! `typename.go`, `formatter.go`), over the definitions classified as
//! `vendor/k8s.io/kube-openapi/pkg/util/proto/document.go` `ParseSchema` does.

use super::openapi::Gvr;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

const WRAP: usize = 80;
/// `fieldIndentLevel`, `descriptionIndentLevel`, `indentDesc`, `indentPerLevel`.
const FIELD_INDENT: usize = 3;
const DESCRIPTION_INDENT: usize = 5;
const DESC_INDENT: usize = 2;
const RECURSIVE_INDENT: usize = 3;

/// A `proto.Schema`, borrowed from the document.
enum Node<'a> {
    Reference(&'a str),
    Array(&'a Value),
    /// The value schema; `None` is the arbitrary value of a bare object.
    Map(Option<&'a Value>),
    Kind(&'a Map<String, Value>),
    Primitive(&'a str),
    Arbitrary,
}

fn node(schema: &Value) -> Node<'_> {
    if let Some(reference) = schema["$ref"].as_str() {
        return Node::Reference(reference.trim_start_matches("#/definitions/"));
    }
    let properties = schema["properties"].as_object();
    match (types(schema).first().copied(), properties) {
        (None | Some("object"), Some(p)) => Node::Kind(p),
        (None, None) => Node::Arbitrary,
        (Some("object"), None) => {
            Node::Map(Some(&schema["additionalProperties"]).filter(|s| s.is_object()))
        }
        // `parse_schema` has checked that there is exactly one item schema.
        (Some("array"), _) => Node::Array(item(schema).unwrap_or(&Value::Null)),
        (Some(t), _) => Node::Primitive(t),
    }
}

/// The `type` list of a schema (a string or an array of strings).
fn types(schema: &Value) -> Vec<&str> {
    match &schema["type"] {
        Value::String(t) => vec![t.as_str()],
        Value::Array(t) => t.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

/// The one schema of `items`; `None` when there is none or more than one.
fn item(schema: &Value) -> Option<&Value> {
    match &schema["items"] {
        items @ Value::Object(_) => Some(items),
        Value::Array(items) if items.len() == 1 => items.first(),
        _ => None,
    }
}

/// `Definitions.ParseSchema` and its `parse*` helpers (proto/document.go):
/// what makes `NewOpenAPIData` reject a document.
fn parse_schema(
    definitions: &Map<String, Value>,
    schema: &Value,
    path: &str,
) -> Result<(), String> {
    let error = |message: String| Err(format!("SchemaError({path}): {message}"));
    let types = types(schema);
    let properties = schema["properties"].as_object();
    if let Some(reference) = schema["$ref"].as_str().filter(|r| !r.is_empty()) {
        if properties.is_some_and(|p| !p.is_empty()) {
            return error("unallowed embedded type definition".into());
        }
        if !types.is_empty() {
            return error("definition reference can't have a type".into());
        }
        let Some(name) = reference.strip_prefix("#/definitions/") else {
            return error(format!(
                "unallowed reference to non-definition {reference:?}"
            ));
        };
        if !definitions.contains_key(name) {
            return error(format!("unknown model in reference: {name:?}"));
        }
        return Ok(());
    }
    if types.len() > 1 {
        return error("definitions with multiple types aren't supported".into());
    }
    let kind = |properties: &Map<String, Value>| {
        properties.iter().try_for_each(|(name, field)| {
            parse_schema(definitions, field, &format!("{path}.{name}"))
        })
    };
    match (types.first().copied(), properties) {
        (None | Some("object"), Some(properties)) => kind(properties),
        (None, None) => Ok(()),
        (Some("object"), None) => match &schema["additionalProperties"] {
            sub @ Value::Object(_) => parse_schema(definitions, sub, path),
            _ => Ok(()),
        },
        (Some("array"), _) => match item(schema) {
            Some(sub) => parse_schema(definitions, sub, path),
            None => error("array should have exactly one sub-item".into()),
        },
        (Some("string" | "number" | "integer" | "boolean"), _) => Ok(()),
        (Some(other), _) => error(format!("Unknown primitive type: {other:?}")),
    }
}

fn description(schema: &Value) -> &str {
    schema["description"].as_str().unwrap_or("")
}

/// The group, version and kind of a model.
#[derive(Debug, Clone)]
pub struct Gvk {
    pub group: String,
    pub version: String,
    pub kind: String,
}

impl Gvk {
    fn group_version(&self) -> String {
        if self.group.is_empty() {
            self.version.clone()
        } else {
            format!("{}/{}", self.group, self.version)
        }
    }
}

struct Printer<'a> {
    definitions: &'a Map<String, Value>,
    out: String,
}

impl<'a> Printer<'a> {
    fn resolve(&self, reference: &str) -> Result<&'a Value, String> {
        self.definitions
            .get(reference)
            .ok_or_else(|| format!("unknown model in reference: \"{reference}\""))
    }

    /// `Formatter.Write`: an empty line carries no indent.
    fn write(&mut self, indent: usize, line: &str) {
        if !line.is_empty() {
            self.out.push_str(&" ".repeat(indent));
            self.out.push_str(line);
        }
        self.out.push('\n');
    }

    fn write_wrapped(&mut self, indent: usize, text: &str) {
        for line in wrap_string(text, WRAP.saturating_sub(indent)) {
            self.write(indent, &line);
        }
    }

    /// `GetTypeName`.
    fn type_name(&self, schema: &Value) -> Result<String, String> {
        Ok(match node(schema) {
            Node::Array(items) => format!("[]{}", self.type_name(items)?),
            Node::Kind(_) => "Object".to_string(),
            Node::Map(Some(sub)) => format!("map[string]{}", self.type_name(sub)?),
            Node::Map(None) => "map[string]".to_string(),
            Node::Primitive(t) => t.to_string(),
            Node::Reference(r) => self.type_name(self.resolve(r)?)?,
            Node::Arbitrary => String::new(),
        })
    }

    /// `LookupSchemaForField`. The flag says that the path went into a bare
    /// object: the schema found is its `Arbitrary` subtype, which carries the
    /// object's description (`parseMap`, proto/document.go).
    fn lookup(&self, schema: &'a Value, path: &[String]) -> Result<(&'a Value, bool), String> {
        let Some((field, rest)) = path.split_first() else {
            return Ok((schema, false));
        };
        match node(schema) {
            Node::Array(items) => self.lookup(items, path),
            Node::Map(Some(sub)) => self.lookup(sub, path),
            Node::Reference(r) => self.lookup(self.resolve(r)?, path),
            Node::Kind(fields) => {
                let sub = fields
                    .get(field)
                    .ok_or_else(|| format!("field \"{field}\" does not exist"))?;
                self.lookup(sub, rest)
            }
            Node::Map(None) => Ok((schema, true)),
            Node::Primitive(_) | Node::Arbitrary => Ok((schema, false)),
        }
    }

    fn kind_and_version(&mut self, gvk: &Gvk) {
        self.write(0, &format!("KIND:     {}", gvk.kind));
        self.write(0, &format!("VERSION:  {}\n", gvk.group_version()));
    }

    fn print_description(&mut self, inherited: &[&str], own: &str) {
        self.write(0, "DESCRIPTION:");
        let mut empty = true;
        for (i, desc) in inherited.iter().copied().chain([own]).enumerate() {
            if desc.is_empty() {
                continue;
            }
            empty = false;
            if i != 0 {
                self.write(0, "");
            }
            self.write_wrapped(DESCRIPTION_INDENT, desc);
        }
        if empty {
            self.write_wrapped(DESCRIPTION_INDENT, "<empty>");
        }
    }

    /// `modelPrinter`.
    fn print_model(
        &mut self,
        name: &str,
        gvk: &Gvk,
        schema: &'a Value,
        recursive: bool,
    ) -> Result<(), String> {
        let mut inherited: Vec<&str> = Vec::new();
        let mut type_name = String::new();
        let mut schema = schema;
        // Arrays, maps and references are walked through, keeping their
        // descriptions and the outermost type name.
        loop {
            let next = match node(schema) {
                Node::Array(items) => {
                    if type_name.is_empty() {
                        type_name = self.type_name(schema)?;
                    }
                    items
                }
                Node::Map(sub) => {
                    if type_name.is_empty() {
                        type_name = self.type_name(schema)?;
                    }
                    match sub {
                        Some(sub) => sub,
                        None => {
                            // The arbitrary value shares the map's description.
                            inherited.push(description(schema));
                            self.kind_and_version(gvk);
                            self.print_description(&inherited, description(schema));
                            return Ok(());
                        }
                    }
                }
                Node::Reference(r) => self.resolve(r)?,
                _ => break,
            };
            inherited.push(description(schema));
            schema = next;
        }
        if type_name.is_empty() {
            type_name = self.type_name(schema)?;
        }
        match node(schema) {
            Node::Kind(_) => {
                self.kind_and_version(gvk);
                if !name.is_empty() {
                    self.write(0, &format!("RESOURCE: {name} <{type_name}>\n"));
                }
                self.print_description(&inherited, description(schema));
                self.write(0, "\nFIELDS:");
                if recursive {
                    self.recursive_fields(schema, FIELD_INDENT, &mut BTreeSet::new())
                } else {
                    self.fields(schema, FIELD_INDENT)
                }
            }
            Node::Primitive(_) => {
                self.kind_and_version(gvk);
                self.write(0, &format!("FIELD:    {name} <{type_name}>\n"));
                self.print_description(&inherited, description(schema));
                Ok(())
            }
            _ => {
                self.kind_and_version(gvk);
                self.print_description(&inherited, description(schema));
                Ok(())
            }
        }
    }

    /// `regularFieldsPrinter`.
    fn fields(&mut self, schema: &'a Value, indent: usize) -> Result<(), String> {
        match node(schema) {
            Node::Array(items) => self.fields(items, indent),
            Node::Map(Some(sub)) => self.fields(sub, indent),
            Node::Reference(r) => self.fields(self.resolve(r)?, indent),
            Node::Kind(fields) => {
                let required: Vec<&str> = schema["required"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect();
                let mut keys: Vec<&String> = fields.keys().collect();
                keys.sort();
                for key in keys {
                    let field = &fields[key];
                    let mark = if required.contains(&key.as_str()) {
                        " -required-"
                    } else {
                        ""
                    };
                    let type_name = self.type_name(field)?;
                    self.write(indent, &format!("{key}\t<{type_name}>{mark}"));
                    self.write_wrapped(indent + DESC_INDENT, description(field));
                    self.write(indent, "");
                }
                Ok(())
            }
            Node::Map(None) | Node::Primitive(_) | Node::Arbitrary => Ok(()),
        }
    }

    /// `recursiveFieldsPrinter`; `visited` breaks reference cycles.
    fn recursive_fields(
        &mut self,
        schema: &'a Value,
        indent: usize,
        visited: &mut BTreeSet<&'a str>,
    ) -> Result<(), String> {
        match node(schema) {
            Node::Array(items) => self.recursive_fields(items, indent, visited),
            Node::Map(Some(sub)) => self.recursive_fields(sub, indent, visited),
            Node::Reference(r) => {
                if !visited.insert(r) {
                    return Ok(());
                }
                self.recursive_fields(self.resolve(r)?, indent, visited)?;
                visited.remove(r);
                Ok(())
            }
            Node::Kind(fields) => {
                let mut keys: Vec<&String> = fields.keys().collect();
                keys.sort();
                for key in keys {
                    let field = &fields[key];
                    let type_name = self.type_name(field)?;
                    self.write(indent, &format!("{key}\t<{type_name}>"));
                    self.recursive_fields(field, indent + RECURSIVE_INDENT, visited)?;
                }
                Ok(())
            }
            Node::Map(None) | Node::Primitive(_) | Node::Arbitrary => Ok(()),
        }
    }
}

/// `wrapString` (formatter.go).
fn wrap_string(text: &str, wrap: usize) -> Vec<String> {
    let mut wrapped: Vec<String> = Vec::new();
    let mut line: Vec<&str> = Vec::new();
    let mut length = 0;
    let mut last_word = "";
    for part in text.split('\n') {
        let preformatted = part.starts_with("    ");
        let blank = !wrapped.is_empty() && part.trim().is_empty();
        if (preformatted || blank || starts_new_line(last_word, part)) && !line.is_empty() {
            wrapped.push(line.join(" "));
            line.clear();
            length = 0;
            last_word = "";
        }
        if preformatted {
            wrapped.push(part.to_string());
            continue;
        }
        if blank {
            wrapped.push(String::new());
            continue;
        }
        for word in part.split_whitespace() {
            last_word = word;
            if !line.is_empty() && length + 1 + word.len() > wrap {
                wrapped.push(line.join(" "));
                line.clear();
                length = 0;
                last_word = "";
            }
            length += word.len() + usize::from(!line.is_empty());
            line.push(word);
        }
    }
    if !line.is_empty() {
        wrapped.push(line.join(" "));
    }
    wrapped
}

/// `shouldStartNewLine`, with its bullet pattern `^(\d+\.?|-|\*)\s`.
fn starts_new_line(last_word: &str, part: &str) -> bool {
    if last_word.ends_with(':') || part.starts_with("    ") {
        return true;
    }
    let part = part.trim();
    let Some((first, _)) = part.split_once(char::is_whitespace) else {
        return part.is_empty();
    };
    let digits = first.strip_suffix('.').unwrap_or(first);
    first == "-"
        || first == "*"
        || (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// The model carrying `gvk` (`NewOpenAPIData` `LookupResource`).
fn lookup_model<'a>(definitions: &'a Map<String, Value>, gvk: &Gvk) -> Option<&'a Value> {
    // Models are registered in name order, so the last one carrying a kind wins.
    definitions.values().rfind(|model| {
        model["x-kubernetes-group-version-kind"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|x| {
                x["group"] == gvk.group.as_str()
                    && x["version"] == gvk.version.as_str()
                    && x["kind"] == gvk.kind.as_str()
            })
    })
}

/// `explain.PrintModelDescription` over the `/openapi/v2` document.
pub fn print_model_description(
    document: &Value,
    gvk: &Gvk,
    fields_path: &[String],
    recursive: bool,
) -> Result<String, String> {
    let empty = Map::new();
    let definitions = document["definitions"].as_object().unwrap_or(&empty);
    // `NewOpenAPIData` parses every model before any is looked up.
    for (name, model) in definitions {
        parse_schema(definitions, model, name)?;
    }
    let schema = lookup_model(definitions, gvk).ok_or_else(|| {
        format!(
            "couldn't find resource for \"{}/{}, Kind={}\"",
            gvk.group, gvk.version, gvk.kind
        )
    })?;
    let mut printer = Printer {
        definitions,
        out: String::new(),
    };
    let (schema, arbitrary) = printer.lookup(schema, fields_path)?;
    if arbitrary {
        // `modelPrinter.VisitArbitrary`: its own description, once.
        printer.kind_and_version(gvk);
        printer.print_description(&[], description(schema));
    } else {
        let name = fields_path.last().map_or("", String::as_str);
        printer.print_model(name, gvk, schema, recursive)?;
    }
    Ok(printer.out)
}

/// The kind the mapper serves for `gvr`, with `--api-version` overriding the
/// group and version (`renderOpenAPIV2`, explain.go:236-258).
pub fn gvk_for(gvr: &Gvr, kind: &str, api_version: Option<(&str, &str)>) -> Gvk {
    let (group, version) = api_version.unwrap_or((gvr.group.as_str(), gvr.version.as_str()));
    Gvk {
        group: group.to_string(),
        version: version.to_string(),
        kind: kind.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn document() -> Value {
        json!({"definitions": {
            "io.Widget": {
                "description": "A widget.",
                "type": "object",
                "required": ["spec"],
                "properties": {
                    "spec": {"$ref": "#/definitions/io.Spec", "description": "What is wanted."},
                    "kind": {"type": "string", "description": "The kind."}
                },
                "x-kubernetes-group-version-kind": [{"group": "", "version": "v1", "kind": "Widget"}]
            },
            "io.Spec": {
                "description": "The spec.",
                "type": "object",
                "properties": {
                    "tags": {"type": "object", "additionalProperties": {"type": "string"}},
                    "parts": {"type": "array", "items": {"$ref": "#/definitions/io.Spec"}}
                }
            }
        }})
    }

    fn explain(path: &[&str], recursive: bool) -> Result<String, String> {
        let gvk = Gvk {
            group: String::new(),
            version: "v1".into(),
            kind: "Widget".into(),
        };
        let path: Vec<String> = path.iter().map(|s| s.to_string()).collect();
        print_model_description(&document(), &gvk, &path, recursive)
    }

    #[test]
    fn a_kind_lists_its_sorted_fields() {
        assert_eq!(
            explain(&[], false).unwrap(),
            "KIND:     Widget\nVERSION:  v1\n\nDESCRIPTION:\n     A widget.\n\nFIELDS:\n   kind\t<string>\n     The kind.\n\n   spec\t<Object> -required-\n     What is wanted.\n\n"
        );
    }

    #[test]
    fn a_field_path_walks_references() {
        assert_eq!(
            explain(&["spec"], false).unwrap(),
            "KIND:     Widget\nVERSION:  v1\n\nRESOURCE: spec <Object>\n\nDESCRIPTION:\n     What is wanted.\n\n     The spec.\n\nFIELDS:\n   parts\t<[]Object>\n\n   tags\t<map[string]string>\n\n"
        );
        assert_eq!(
            explain(&["spec", "nope"], false).unwrap_err(),
            "field \"nope\" does not exist"
        );
    }

    #[test]
    fn recursion_stops_at_a_reference_cycle() {
        let out = explain(&[], true).unwrap();
        assert!(
            out.ends_with(
                "   spec\t<Object>\n      parts\t<[]Object>\n      tags\t<map[string]string>\n"
            ),
            "{out:?}"
        );
    }

    #[test]
    fn a_bare_object_prints_its_description_twice_only_as_the_leaf() {
        let document = json!({"definitions": {"io.Widget": {
            "type": "object",
            "properties": {"settings": {"type": "object", "description": "Free."}},
            "x-kubernetes-group-version-kind": [{"group": "", "version": "v1", "kind": "Widget"}]
        }}});
        let gvk = Gvk {
            group: String::new(),
            version: "v1".into(),
            kind: "Widget".into(),
        };
        let explain = |path: &[&str]| {
            let path: Vec<String> = path.iter().map(|s| s.to_string()).collect();
            print_model_description(&document, &gvk, &path, false).unwrap()
        };
        let head = "KIND:     Widget\nVERSION:  v1\n\nDESCRIPTION:\n     Free.\n";
        assert_eq!(explain(&["settings"]), format!("{head}\n     Free.\n"));
        assert_eq!(explain(&["settings", "some"]), head);
    }

    #[test]
    fn a_schema_new_openapi_data_rejects_is_an_error() {
        let gvk = Gvk {
            group: String::new(),
            version: "v1".into(),
            kind: "Widget".into(),
        };
        for (schema, message) in [
            (
                json!({"type": "array"}),
                "array should have exactly one sub-item",
            ),
            (
                json!({"type": "array", "items": [{"type": "string"}, {"type": "string"}]}),
                "array should have exactly one sub-item",
            ),
            (
                json!({"$ref": "#/definitions/nope"}),
                "unknown model in reference: \"nope\"",
            ),
            (json!({"type": "null"}), "Unknown primitive type: \"null\""),
        ] {
            let document = json!({"definitions": {
                "io.Bad": {"type": "object", "properties": {"a": schema}}
            }});
            assert_eq!(
                print_model_description(&document, &gvk, &[], false).unwrap_err(),
                format!("SchemaError(io.Bad.a): {message}")
            );
        }
    }

    #[test]
    fn long_text_wraps_and_bullets_keep_their_line() {
        assert_eq!(
            wrap_string("aaa bbb ccc\n- ddd", 7),
            ["aaa bbb", "ccc", "- ddd"]
        );
    }
}
