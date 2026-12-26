//! Port of `staging/src/k8s.io/kubectl/pkg/cmd/get/customcolumn.go`
//! (release-1.35): the `-o custom-columns=<header>:<jsonpath>,...` and
//! `-o custom-columns-file=<template>` printer.
//!
//! Deviations (Rust value model, no reflection): objects are
//! `serde_json::Value`, so `runtime.Decoder` / `runtime.Unknown` decoding and
//! the `metav1.WatchEvent` unwrap have no counterpart, and `lastType`
//! (a `reflect.Type`) is the object's `kind`. `PrintObj` writes tab-separated
//! text for the caller's tabwriter (the "already a `*tabwriter.Writer`" arm);
//! [`CustomColumnsPrinter::print_obj_aligned`] is the standalone arm, which
//! `GetNewTabWriter`s and flushes.

use super::jsonpath::JsonPath;
use super::table::tab_format;
use kubernetes_rs_common::patch::mergepatch::go_fmt_v;
use serde_json::Value;

/// `Column`: a user specified column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// The header to print above the column, general style is ALL_CAPS.
    pub header: String,
    /// The pointer to the field in the object, in JSONPath form (`{.metadata.name}`).
    pub field_spec: String,
}

/// `CustomColumnsPrinter`.
#[derive(Debug, Clone, Default)]
pub struct CustomColumnsPrinter {
    pub columns: Vec<Column>,
    pub no_headers: bool,
    /// Type of the resource printed last, so the header is not repeated for the
    /// same type.
    last_type: Option<String>,
}

/// `RelaxedJSONPathExpression`: accepts `metadata.name`, `{metadata.name}`,
/// `.metadata.name` and `{.metadata.name}` and returns `{.metadata.name}`.
/// Implements `^\{\.?([^{}]+)\}$|^\.?([^{}]+)$` without a regex engine.
pub fn relaxed_json_path_expression(path_expression: &str) -> Result<String, String> {
    if path_expression.is_empty() {
        return Ok(String::new());
    }
    let field_spec = |s: &str| -> Option<String> {
        if s.is_empty() || s.contains(['{', '}']) {
            return None;
        }
        // `\.?` is greedy but backtracks when it would leave nothing for `[^{}]+`.
        Some(match s.strip_prefix('.') {
            Some(rest) if !rest.is_empty() => rest.to_string(),
            _ => s.to_string(),
        })
    };
    let braced = path_expression
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .and_then(field_spec);
    match braced.or_else(|| field_spec(path_expression)) {
        Some(spec) => Ok(format!("{{.{spec}}}")),
        None => Err("unexpected path string, expected a 'name1.name2' or '.name1.name2' or '{name1.name2}' or '{.name1.name2}'".to_string()),
    }
}

/// `splitOnWhitespace` (`bufio.ScanWords`).
fn split_on_whitespace(line: &str) -> Vec<&str> {
    line.split_whitespace().collect()
}

/// `terminalEscaper` (cli-runtime/pkg/printers/terminal.go): ESC -> `^[`, CR -> `\r`.
pub(crate) fn escape_terminal(s: &str) -> String {
    s.replace('\x1b', "^[").replace('\r', "\\r")
}

impl CustomColumnsPrinter {
    /// `NewCustomColumnsPrinterFromSpec`: a comma separated list of
    /// `<header>:<jsonpath-field-spec>` pairs.
    pub fn from_spec(spec: &str, no_headers: bool) -> Result<Self, String> {
        if spec.is_empty() {
            return Err("custom-columns format specified but no custom columns given".to_string());
        }
        let mut columns = Vec::new();
        for part in spec.split(',') {
            let Some((header, expr)) = part.split_once(':') else {
                return Err(format!(
                    "unexpected custom-columns spec: {part}, expected <header>:<json-path-expr>"
                ));
            };
            columns.push(Column {
                header: header.to_string(),
                field_spec: relaxed_json_path_expression(expr)?,
            });
        }
        Ok(Self {
            columns,
            no_headers,
            last_type: None,
        })
    }

    /// `NewCustomColumnsPrinterFromTemplate`: two whitespace separated lines, the
    /// headers and then the jsonpath field specs.
    pub fn from_template(template: &str) -> Result<Self, String> {
        const FORMAT: &str = "Expected format is one line of space separated headers, one line of space separated column specs.";
        let mut lines = template.lines();
        let Some(header_line) = lines.next() else {
            return Err(format!("invalid template, missing header line. {FORMAT}"));
        };
        let headers = split_on_whitespace(header_line);
        let Some(spec_line) = lines.next() else {
            return Err(format!("invalid template, missing spec line. {FORMAT}"));
        };
        let specs = split_on_whitespace(spec_line);
        if headers.len() != specs.len() {
            return Err(format!(
                "number of headers ({}) and field specifications ({}) don't match",
                headers.len(),
                specs.len()
            ));
        }
        let mut columns = Vec::new();
        for (h, s) in headers.iter().zip(specs) {
            columns.push(Column {
                header: (*h).to_string(),
                field_spec: relaxed_json_path_expression(s)?,
            });
        }
        Ok(Self {
            columns,
            no_headers: false,
            last_type: None,
        })
    }

    /// `PrintObj` onto an existing tabwriter: tab-separated lines, the header
    /// only when the object type changed. List objects print one line per item.
    pub fn print_obj(&mut self, obj: &Value) -> Result<String, String> {
        let mut out = String::new();
        let t = obj.get("kind").and_then(Value::as_str).unwrap_or("");
        if !self.no_headers && self.last_type.as_deref() != Some(t) {
            let headers: Vec<&str> = self.columns.iter().map(|c| c.header.as_str()).collect();
            out.push_str(&headers.join("\t"));
            out.push('\n');
            self.last_type = Some(t.to_string());
        }
        let mut parsers = Vec::with_capacity(self.columns.len());
        for (ix, c) in self.columns.iter().enumerate() {
            let mut p = JsonPath::new(&format!("column{ix}")).allow_missing_keys(true);
            p.parse(&c.field_spec)?;
            parsers.push(p);
        }
        match list_items(obj) {
            Some(items) => {
                for item in items {
                    print_one_object(item, &parsers, &mut out)?;
                }
            }
            None => print_one_object(obj, &parsers, &mut out)?,
        }
        Ok(out)
    }

    /// `PrintObj` onto a plain writer: `GetNewTabWriter` + `Flush`.
    pub fn print_obj_aligned(&mut self, obj: &Value) -> Result<String, String> {
        Ok(tab_format(&self.print_obj(obj)?))
    }
}

/// `meta.IsListType` + `meta.ExtractList`.
fn list_items(obj: &Value) -> Option<&Vec<Value>> {
    let is_list = obj
        .get("kind")
        .and_then(Value::as_str)
        .is_some_and(|k| k.ends_with("List"));
    if !is_list {
        return None;
    }
    obj.get("items").and_then(Value::as_array)
}

/// `printOneObject`.
fn print_one_object(obj: &Value, parsers: &[JsonPath], out: &mut String) -> Result<(), String> {
    let mut columns = Vec::with_capacity(parsers.len());
    for parser in parsers {
        let values = parser.find_results(obj)?;
        let mut value_strings: Vec<String> = Vec::new();
        if values.is_empty() || values[0].is_empty() {
            value_strings.push("<none>".to_string());
        }
        for arr in &values {
            for v in arr {
                value_strings.push(escape_terminal(&go_fmt_v(v)));
            }
        }
        columns.push(value_strings.join(","));
    }
    out.push_str(&columns.join("\t"));
    out.push('\n');
    Ok(())
}
