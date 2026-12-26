use crate::commands::diff::omit_managed_fields;
use crate::printers::go_template::GoTemplatePrinter;
use anyhow::{Context, Result};
use chrono::Utc;
use futures::StreamExt;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::resources::{
    CronJob, DaemonSet, Deployment, Job, Namespace, Node, PersistentVolume, PersistentVolumeClaim,
    Pod, Service, StatefulSet,
};
use serde::Serialize;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, PartialEq)]
pub enum OutputFormat {
    Table,
    Json,
    Yaml,
    /// `-o kyaml` (`KYAMLPrinter`) of an unstructured object.
    Kyaml,
    /// `-o kyaml` of a typed object; see [`OutputFormat::typed`].
    KyamlTyped,
    Wide,
    Name,
    JsonPath(String),
    /// `-o jsonpath-as-json=<template>` (`EnableJSONOutput`).
    JsonPathAsJson(String),
    /// `-o custom-columns=<spec>` (`NewCustomColumnsPrinterFromSpec`).
    CustomColumns(String),
    /// `-o custom-columns-file=<file>` (`NewCustomColumnsPrinterFromTemplate`);
    /// holds the template text read from the file.
    CustomColumnsFile(String),
    /// `-o go-template[-file]=` and its `template[file]` aliases.
    GoTemplate(Box<GoTemplatePrinter>),
}

/// `--allow-missing-template-keys`, read by the JSONPath and Go template
/// printers (genericclioptions/{jsonpath,template}_flags.go).
static ALLOW_MISSING_TEMPLATE_KEYS: AtomicBool = AtomicBool::new(true);

pub fn set_allow_missing_template_keys(allow: bool) {
    ALLOW_MISSING_TEMPLATE_KEYS.store(allow, Ordering::Relaxed);
}

fn allow_missing_template_keys() -> bool {
    ALLOW_MISSING_TEMPLATE_KEYS.load(Ordering::Relaxed)
}

/// The formats of `GoTemplatePrintFlags` (template_flags.go:30-35).
pub const TEMPLATE_FORMATS: [&str; 4] = [
    "go-template",
    "go-template-file",
    "template",
    "templatefile",
];

/// Whether `-o` names a template format, with or without its template; a
/// template printer is then built, or fails, rather than another printer used.
pub fn is_template_format(output: &str) -> bool {
    TEMPLATE_FORMATS.contains(&output.split_once('=').map_or(output, |(f, _)| f))
}

/// The formats whose printers read `--template` (get_flags.go: the go-template,
/// JSONPath and custom-columns flags share the argument).
const TEMPLATE_ARGUMENT_FORMATS: [&str; 9] = [
    "go-template",
    "go-template-file",
    "template",
    "templatefile",
    "jsonpath",
    "jsonpath-as-json",
    "jsonpath-file",
    "custom-columns",
    "custom-columns-file",
];

/// `get`'s `--template`: without `-o` it implies `go-template`, and a bare
/// template format takes its value from it. Upstream matches no printer for
/// `-o <format>=<template>` together with `--template`: the value is only split
/// off the format when `--template` is empty (template_flags.go `ToPrinter`).
pub fn template_output(output: Option<String>, template: Option<String>) -> Result<Option<String>> {
    let Some(template) = template.filter(|t| !t.is_empty()) else {
        return Ok(output);
    };
    let Some(format) = output.as_deref().filter(|f| !f.is_empty()) else {
        return Ok(Some(format!("go-template={template}")));
    };
    if TEMPLATE_ARGUMENT_FORMATS.contains(&format) {
        return Ok(Some(format!("{format}={template}")));
    }
    if format
        .split_once('=')
        .is_some_and(|(name, _)| TEMPLATE_ARGUMENT_FORMATS.contains(&name))
    {
        anyhow::bail!(
            "unable to match a printer suitable for the output format {format:?}, allowed formats are: {},json,kyaml,name,wide,yaml",
            TEMPLATE_ARGUMENT_FORMATS.join(",")
        );
    }
    Ok(output)
}

/// `GoTemplatePrintFlags.ToPrinter` for `<format>[=<template or file>]`.
/// `KUBECTL_KYAML` gates `-o kyaml`, on unless set to `false`
/// (genericclioptions/json_yaml_flags.go:36).
pub(crate) fn kyaml_enabled() -> bool {
    std::env::var("KUBECTL_KYAML").map_or(true, |v| !v.eq_ignore_ascii_case("false"))
}

/// `output` as the printers see it: `JSONYamlPrintFlags.ToPrinter`
/// (json_yaml_flags.go:56) and `NamePrintFlags.ToPrinter` (name_flags.go:61)
/// lowercase the format; every other printer matches it as given.
pub(crate) fn canonical_format(output: &str) -> String {
    let lower = output.to_lowercase();
    if matches!(lower.as_str(), "json" | "yaml" | "kyaml" | "name") {
        lower
    } else {
        output.to_string()
    }
}

fn go_template_format(output: &str) -> Option<Result<OutputFormat>> {
    let (format, value) = output.split_once('=').unwrap_or((output, ""));
    if !TEMPLATE_FORMATS.contains(&format) {
        return None;
    }
    Some(go_template_printer(format, value))
}

fn go_template_printer(format: &str, value: &str) -> Result<OutputFormat> {
    if value.is_empty() {
        anyhow::bail!("template format specified but no template given");
    }
    let template = if matches!(format, "templatefile" | "go-template-file") {
        std::fs::read_to_string(value)
            .map_err(|e| anyhow::anyhow!("error reading --template {value}, {e}"))?
    } else {
        value.to_string()
    };
    let printer = GoTemplatePrinter::new(&template)
        .map_err(|e| anyhow::anyhow!("error parsing template {template}, {e}"))?
        .allow_missing_keys(allow_missing_template_keys());
    Ok(OutputFormat::GoTemplate(Box::new(printer)))
}

/// `GoTemplatePrinter.PrintObj` into `out`; a failed execution still writes
/// what upstream writes before returning the error.
pub(crate) fn write_go_template(
    out: &mut dyn std::io::Write,
    printer: &GoTemplatePrinter,
    value: &serde_json::Value,
) -> Result<()> {
    match printer.execute(value) {
        Ok(text) => Ok(out.write_all(text.as_bytes())?),
        Err(e) => {
            out.write_all(e.output.as_bytes())?;
            out.flush()?;
            Err(anyhow::anyhow!(e.message))
        }
    }
}

impl OutputFormat {
    /// For the commands that print typed objects (builders `WithScheme`, typed
    /// clients), not `Unstructured()` ones: only KYAML tells them apart.
    ///
    /// `set env` (set_env.go:288, :360), `rollout` (rollout_history.go:145,
    /// rollout_pause.go:136, rollout_restart.go:147, rollout_resume.go:140,
    /// rollout_undo.go:143) and `taint` (taint.go:189) are typed, although
    /// they are held as `Value` here: `Builder.WithScheme` decodes through
    /// `UniversalDecoder` into Go structs (cli-runtime resource/builder.go:345).
    /// Only `Builder.Unstructured` (:308) yields maps.
    pub(crate) fn typed(self) -> Self {
        match self {
            Self::Kyaml => Self::KyamlTyped,
            other => other,
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Result<Self> {
        if let Some(format) = go_template_format(s) {
            return format;
        }
        match canonical_format(s).as_str() {
            "json" => Ok(Self::Json),
            "yaml" => Ok(Self::Yaml),
            // json_yaml_flags.go:36, :68.
            "kyaml" if kyaml_enabled() => Ok(Self::Kyaml),
            "wide" => Ok(Self::Wide),
            "name" => Ok(Self::Name),
            _ if s.starts_with("custom-columns=") => {
                Ok(Self::CustomColumns(s["custom-columns=".len()..].to_string()))
            }
            _ if s.starts_with("custom-columns-file=") => {
                let path = &s["custom-columns-file=".len()..];
                let tpl = std::fs::read_to_string(path)
                    .with_context(|| format!("Failed to read custom-columns file: {}", path))?;
                Ok(Self::CustomColumnsFile(tpl))
            }
            _ if s.starts_with("jsonpath=") => Ok(Self::JsonPath(s[9..].to_string())),
            _ if s.starts_with("jsonpath-as-json=") => {
                Ok(Self::JsonPathAsJson(s["jsonpath-as-json=".len()..].to_string()))
            }
            _ if s.starts_with("jsonpath-file=") => {
                let path = &s[14..];
                let expr = std::fs::read_to_string(path)
                    .with_context(|| format!("Failed to read jsonpath file: {}", path))?;
                Ok(Self::JsonPath(expr.trim().to_string()))
            }
            _ => anyhow::bail!(
                "Unknown output format: {}. Supported formats: json, yaml, wide, name, custom-columns=<spec>, custom-columns-file=<file>, jsonpath=<expr>, go-template=<template>, go-template-file=<file>",
                s
            ),
        }
    }
}

/// `-o custom-columns[-file]` (cmd/get/customcolumn.go `PrintObj`). A bare
/// item list (the collection path) is wrapped in a `List` like kubectl's
/// `v1.List`, so the header prints once and each item is a row.
pub fn print_custom_columns(
    value: &serde_json::Value,
    format: &OutputFormat,
    no_headers: bool,
) -> Result<()> {
    use crate::printers::custom_columns::CustomColumnsPrinter;
    let mut printer = match format {
        OutputFormat::CustomColumns(spec) => CustomColumnsPrinter::from_spec(spec, no_headers),
        OutputFormat::CustomColumnsFile(tpl) => CustomColumnsPrinter::from_template(tpl),
        _ => anyhow::bail!("not a custom-columns format"),
    }
    .map_err(anyhow::Error::msg)?;
    let wrapped;
    let obj = if value.is_array() {
        wrapped = serde_json::json!({"kind": "List", "apiVersion": "v1", "items": value});
        &wrapped
    } else {
        value
    };
    print!(
        "{}",
        printer.print_obj_aligned(obj).map_err(anyhow::Error::msg)?
    );
    Ok(())
}

pub fn format_output<T: Serialize>(resource: &T, format: &OutputFormat) -> Result<()> {
    match format {
        OutputFormat::CustomColumns(_) | OutputFormat::CustomColumnsFile(_) => {
            print_custom_columns(&serde_json::to_value(resource)?, format, false)?;
        }
        OutputFormat::Json => {
            println!("{}", serde_json::to_string_pretty(resource)?);
        }
        OutputFormat::Yaml => {
            print!("{}", crate::printers::go_yaml::marshal(resource)?);
        }
        OutputFormat::Kyaml => {
            let value = serde_json::to_value(resource)?;
            print!("{}", crate::printers::kyaml::to_kyaml(&value)?);
        }
        OutputFormat::KyamlTyped => {
            let value = serde_json::to_value(resource)?;
            print!("{}", crate::printers::kyaml::to_kyaml_typed(&value)?);
        }
        OutputFormat::JsonPath(expr) => {
            let value = serde_json::to_value(resource)?;
            let result = evaluate_jsonpath(&value, expr)?;
            print!("{}", result);
        }
        OutputFormat::JsonPathAsJson(expr) => {
            let value = serde_json::to_value(resource)?;
            let result = evaluate_jsonpath_with(&value, expr, true)?;
            print!("{}", result);
        }
        OutputFormat::GoTemplate(printer) => {
            write_go_template(
                &mut std::io::stdout(),
                printer,
                &serde_json::to_value(resource)?,
            )?;
        }
        OutputFormat::Name => {
            // Print kind/name format
            let value = serde_json::to_value(resource)?;
            let kind = value
                .get("kind")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            let name = value
                .pointer("/metadata/name")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            println!("{}/{}", kind.to_lowercase(), name);
        }
        _ => {
            // For table and wide, just use JSON for now
            println!("{}", serde_json::to_string_pretty(resource)?);
        }
    }
    Ok(())
}

/// Evaluate a kubectl jsonpath template against a JSON value with the full
/// client-go executor (`printers::jsonpath::JsonPath`).
///
/// Mirrors `JSONPathPrinter.PrintObj` (cli-runtime/pkg/printers/jsonpath.go)
/// with `AllowMissingKeys` from `--allow-missing-template-keys`
/// (genericclioptions/jsonpath_flags.go).
pub fn evaluate_jsonpath(value: &serde_json::Value, expr: &str) -> Result<String> {
    evaluate_jsonpath_with(value, expr, false)
}

/// As [`evaluate_jsonpath`]; `as_json` is `-o jsonpath-as-json`
/// (`EnableJSONOutput`).
pub fn evaluate_jsonpath_with(
    value: &serde_json::Value,
    expr: &str,
    as_json: bool,
) -> Result<String> {
    let mut jp = crate::printers::jsonpath::JsonPath::new("kubectl")
        .allow_missing_keys(allow_missing_template_keys())
        .enable_json_output(as_json);
    jp.parse(expr)
        .map_err(|e| anyhow::anyhow!("error parsing jsonpath {}, {}", expr, e))?;
    jp.execute(value).map_err(|e| anyhow::anyhow!("{}", e))
}

pub fn resolve_path(value: &serde_json::Value, path: &str) -> Result<String> {
    // Handle string literals like "\n", "\t"
    if path.starts_with('"') && path.ends_with('"') {
        let s = &path[1..path.len() - 1];
        return Ok(s.replace("\\n", "\n").replace("\\t", "\t"));
    }

    // Strip leading dot
    let path = path.strip_prefix('.').unwrap_or(path);

    if path.is_empty() {
        return format_value(value);
    }

    // Split on first dot or bracket
    let mut current = value;
    let mut remaining = path;

    while !remaining.is_empty() {
        if remaining.starts_with('[') {
            // Array index or filter
            let end = remaining.find(']').unwrap_or(remaining.len());
            let idx_str = &remaining[1..end];
            remaining = remaining
                .get(end + 1..)
                .unwrap_or("")
                .trim_start_matches('.');

            if let Ok(idx) = idx_str.parse::<usize>() {
                match current.get(idx) {
                    Some(v) => current = v,
                    None => return Ok(String::new()),
                }
            } else if idx_str.starts_with('?') {
                // Filter expression like [?(@.type=="Ready")]
                // For now just return empty string for unsupported filters
                return Ok(String::new());
            } else {
                return Ok(String::new());
            }
        } else {
            // Field access
            let (key, rest) = match remaining.find(['.', '[']) {
                Some(i) => {
                    let (k, r) = remaining.split_at(i);
                    (k, r.trim_start_matches('.'))
                }
                None => (remaining, ""),
            };
            remaining = rest;
            match current.get(key) {
                Some(v) => current = v,
                None => return Ok(String::new()),
            }
        }
    }

    format_value(current)
}

pub fn format_value(value: &serde_json::Value) -> Result<String> {
    match value {
        serde_json::Value::String(s) => Ok(s.clone()),
        serde_json::Value::Null => Ok(String::new()),
        serde_json::Value::Bool(b) => Ok(b.to_string()),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        serde_json::Value::Array(arr) => {
            let parts: Result<Vec<_>> = arr.iter().map(format_value).collect();
            Ok(parts?.join(" "))
        }
        serde_json::Value::Object(_) => Ok(serde_json::to_string(value)?),
    }
}

/// Parse resource_type for slash syntax (e.g. "pod/nginx") and return (type, optional_name)
pub fn parse_resource_slash(resource_type: &str) -> (&str, Option<&str>) {
    if let Some(idx) = resource_type.find('/') {
        let rtype = &resource_type[..idx];
        let rname = &resource_type[idx + 1..];
        if rname.is_empty() {
            (rtype, None)
        } else {
            (rtype, Some(rname))
        }
    } else {
        (resource_type, None)
    }
}

/// Resolve a JSONPath expression to a sortable value from a serde_json::Value
pub fn resolve_sort_key(value: &serde_json::Value, sort_expr: &str) -> String {
    let path = sort_expr
        .trim()
        .strip_prefix('{')
        .unwrap_or(sort_expr.trim());
    let path = path.strip_suffix('}').unwrap_or(path);
    let path = path.strip_prefix('.').unwrap_or(path);

    let mut current = value;
    for key in path.split('.') {
        if key.is_empty() {
            continue;
        }
        match current.get(key) {
            Some(v) => current = v,
            None => return String::new(),
        }
    }
    match current {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => format!("{:020}", n.as_f64().unwrap_or(0.0) as i64),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// Sort a vector of serializable items by a JSONPath expression
pub fn sort_by_jsonpath<T: Serialize>(items: &mut [T], sort_expr: &str) {
    items.sort_by(|a, b| {
        let va = serde_json::to_value(a).unwrap_or(serde_json::Value::Null);
        let vb = serde_json::to_value(b).unwrap_or(serde_json::Value::Null);
        let ka = resolve_sort_key(&va, sort_expr);
        let kb = resolve_sort_key(&vb, sort_expr);
        ka.cmp(&kb)
    });
}

/// `TableSorter` (kubectl/pkg/cmd/get/sorter.go NewTableSorter, Less, `isLess`):
/// rows are ordered by the first JSONPath result of each row's object, with a
/// missing value sorting first, and an error when no row has the field.
fn sort_table_rows(rows: &mut [crate::printers::table::TableRow], expr: &str) -> Result<()> {
    use serde_json::Value;
    let field = crate::printers::custom_columns::relaxed_json_path_expression(expr)
        .unwrap_or_else(|_| expr.to_string());
    let mut jp = crate::printers::jsonpath::JsonPath::new("sorting").allow_missing_keys(true);
    jp.parse(&field)
        .map_err(|e| anyhow::anyhow!("sorting error: {}", e))?;
    let mut keyed: Vec<(Option<Value>, crate::printers::table::TableRow)> = Vec::new();
    let mut found_once = false;
    for row in rows.iter() {
        let obj = row.object.clone().unwrap_or(Value::Null);
        let results = jp
            .find_results(&obj)
            .map_err(|e| anyhow::anyhow!("Failed to get values for {} ({})", field, e))?;
        let key = results
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next());
        found_once |= key.is_some();
        keyed.push((key, row.clone()));
    }
    if !keyed.is_empty() && !found_once {
        anyhow::bail!(
            "couldn't find any field with path \"{}\" in the list of objects",
            field
        );
    }
    // sort.Sort(TableSorter): Less(i, j) = missing i -> true, missing j -> false,
    // else isLess. An unsortable type is fatal upstream (klog.Exitf), an error here.
    let mut sort_err: Option<anyhow::Error> = None;
    let mut less = |a: &Option<Value>, b: &Option<Value>| -> bool {
        match (a, b) {
            (None, _) => true,
            (_, None) => false,
            (Some(a), Some(b)) => match is_less(a, b) {
                Ok(l) => l,
                Err(e) => {
                    sort_err.get_or_insert(e);
                    false
                }
            },
        }
    };
    keyed.sort_by(|(a, _), (b, _)| {
        if less(a, b) {
            std::cmp::Ordering::Less
        } else if less(b, a) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
    if let Some(e) = sort_err {
        return Err(e);
    }
    for (slot, (_, row)) in rows.iter_mut().zip(keyed) {
        *slot = row;
    }
    Ok(())
}

/// `isLess` (kubectl/pkg/cmd/get/sorter.go:172-293) over decoded JSON values:
/// numbers numerically, strings as resource.Quantity when both parse else
/// lexically, arrays element-wise; null orders first; anything else (bool,
/// object, mismatched types) is an unsortable error.
fn is_less(i: &serde_json::Value, j: &serde_json::Value) -> Result<bool> {
    use serde_json::Value;
    match (i, j) {
        (Value::Null, Value::Null) => Ok(false),
        (Value::Null, _) => Ok(true),
        (_, Value::Null) => Ok(false),
        // The interface branch requires identical concrete types (int64 /
        // uint64 / float64): an int64 against a float64 is "unsortable interface".
        (Value::Number(a), Value::Number(b)) => match (a.as_i64(), b.as_i64()) {
            (Some(a), Some(b)) => Ok(a < b),
            (None, None) => match (a.as_u64(), b.as_u64()) {
                (Some(a), Some(b)) => Ok(a < b),
                (None, None) => Ok(a.as_f64() < b.as_f64()),
                _ => anyhow::bail!("unsortable interface: interface"),
            },
            _ => anyhow::bail!("unsortable interface: interface"),
        },
        (Value::String(a), Value::String(b)) => {
            use kubernetes_rs_common::quantity::Quantity;
            match (Quantity::parse(a), Quantity::parse(b)) {
                (Ok(qa), Ok(qb)) => Ok(qa.cmp_value(&qb) == std::cmp::Ordering::Less),
                _ => Ok(a < b),
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            for (x, y) in a.iter().zip(b.iter()) {
                let l = is_less(x, y)?;
                if !l {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (Value::Bool(_), _) => anyhow::bail!("unsortable type: bool"),
        (Value::Object(_), _) => anyhow::bail!("unsortable type: map[string]interface {{}}"),
        _ => anyhow::bail!("unsortable interface: interface"),
    }
}

/// Format labels as a comma-separated string for --show-labels output
pub fn format_labels(labels: &Option<std::collections::HashMap<String, String>>) -> String {
    match labels {
        Some(l) if !l.is_empty() => {
            let mut pairs: Vec<_> = l.iter().map(|(k, v)| format!("{}={}", k, v)).collect();
            pairs.sort();
            pairs.join(",")
        }
        _ => "<none>".to_string(),
    }
}

/// `OmitManagedFieldsPrinter` (cli-runtime printers/managedfields.go:45), which
/// only the JSON and YAML printers are wrapped in (json_yaml_flags.go:74).
fn omit_managed_fields_for(format: &OutputFormat, show: bool) -> bool {
    !show
        && matches!(
            format,
            OutputFormat::Json
                | OutputFormat::Yaml
                | OutputFormat::Kyaml
                | OutputFormat::KyamlTyped
        )
}

/// Objects that are printed and then not watched: `Result.Watch`
/// (cli-runtime/pkg/resource/result.go:223-239) takes one source holding one
/// object, and get.go `watch` prints what `r.Object()` returned before asking.
struct Refused {
    objects: Vec<serde_json::Value>,
    error: String,
}

/// Watch resources by streaming newline-delimited JSON from the API
#[allow(clippy::too_many_arguments)]
async fn watch_resources(
    client: &ApiClient,
    api_path: &str,
    // The single object of `get <type> <name>`, watched alone.
    name: Option<&str>,
    list_query: &str,
    watch_query: &str,
    extras: &GetPrintExtras,
    // `printers.PrintOptions` of the human-readable path.
    print_options: crate::printers::table::PrintOptions,
    output: Option<&str>,
    // Several objects: print these instead of listing, then fail.
    mut refused: Option<Refused>,
) -> Result<()> {
    use crate::printers::custom_columns::CustomColumnsPrinter;
    // Every format but the human-readable ones prints each watched object
    // through its printer (get.go ToPrinter); `--output-watch-events` wraps it
    // in a WatchEvent (get.go:670, :698).
    let out_format = match output.map(OutputFormat::from_str).transpose()? {
        Some(OutputFormat::Table | OutputFormat::Wide) | None => None,
        f => f,
    };
    // One custom-columns printer for the whole watch: it prints the header only
    // when the type changes (customcolumn.go `PrintObj`).
    let mut columns = match &out_format {
        Some(OutputFormat::CustomColumns(spec)) => Some(
            CustomColumnsPrinter::from_spec(spec, print_options.no_headers)
                .map_err(anyhow::Error::msg)?,
        ),
        Some(OutputFormat::CustomColumnsFile(tpl)) => {
            Some(CustomColumnsPrinter::from_template(tpl).map_err(anyhow::Error::msg)?)
        }
        _ => None,
    };
    let wrap = extras.output_watch_events;
    // Custom columns collect their lines in `rows`, which the caller aligns
    // and prints at each of get.go's `writer.Flush()`es.
    let mut emit = |event_type: &str,
                    object: &serde_json::Value,
                    rows: &mut String|
     -> Result<bool> {
        let Some(f) = &out_format else {
            return Ok(false);
        };
        // name.go:48 unwraps the event to its object.
        let changed;
        let value = if wrap && !matches!(f, OutputFormat::Name) {
            changed = serde_json::json!({"type": event_type, "object": object});
            &changed
        } else if omit_managed_fields_for(f, extras.show_managed_fields) {
            let mut o = object.clone();
            omit_managed_fields(&mut o);
            changed = o;
            &changed
        } else {
            object
        };
        match &mut columns {
            Some(printer) => rows.push_str(&printer.print_obj(value).map_err(anyhow::Error::msg)?),
            // printers/json.go:44: an event is one compact line.
            None if wrap && matches!(f, OutputFormat::Json) => {
                println!("{}", serde_json::to_string(value)?)
            }
            None => format_output(value, f)?,
        }
        Ok(true)
    };
    use crate::printers::table::{HumanReadablePrinter, Table, TABLE_ACCEPT};
    // GetOptions.watch reuses the configured human-readable printer for every
    // event (get.go ToPrinter), and `transformRequests` (get.go:424) asks for
    // Tables, in the list and in each watch event.
    let accept = if out_format.is_none() {
        TABLE_ACCEPT
    } else {
        ""
    };
    let human_event = |event_type: &str| {
        if wrap {
            event_type.to_string()
        } else {
            String::new()
        }
    };
    let mut printer = HumanReadablePrinter::new(print_options);
    // A Table, or `printObjectMeta` for a server that sent the object itself.
    let mut print_human = |object: &serde_json::Value, event_type: &str| -> Result<()> {
        let text = match Table::from_value(object) {
            Some(table) => printer.print_table(table, event_type)?,
            None => printer.print_object(object, event_type)?,
        };
        print!("{text}");
        Ok(())
    };
    // get.go watch() (:608-687): list first (RequestChunksOf(o.ChunkSize), so the
    // list is paged with `limit`/`continue`), print the initial objects, then
    // `r.Watch(rv)` from the list's resourceVersion (:644-657, :687).
    let list_base = format!("{}{}", api_path, list_query);
    let mut initial: Vec<serde_json::Value> = Vec::new();
    // `meta.NewAccessor().ResourceVersion(obj)` (get.go:650): the list rv as-is.
    let mut rv = String::new();
    let mut cont = String::new();
    if let Some(refused) = &mut refused {
        initial = std::mem::take(&mut refused.objects);
    } else if let Some(name) = name {
        // `watch`: get the object itself, then `WatchSingle` it from
        // resourceVersion 0 (get.go, resource/helper.go).
        initial.push(
            client
                .get_with_accept::<serde_json::Value>(&format!("{api_path}/{name}"), accept)
                .await
                .map_err(crate::ops::map_get_error)?,
        );
        rv = "0".to_string();
    }
    while name.is_none() && refused.is_none() {
        let path = crate::ops::with_continue(&list_base, &cont);
        let list: serde_json::Value = client
            .get_with_accept::<serde_json::Value>(&path, accept)
            .await
            .map_err(crate::ops::map_get_error)?;
        if Table::from_value(&list).is_some() {
            // Each page of a chunked list is a Table of its own; the printer
            // writes the headers for the first only.
            initial.push(list.clone());
        } else if let Some(i) = list.get("items").and_then(|i| i.as_array()) {
            // List items carry no type; upstream's decoded objects do.
            let api_version = list.get("apiVersion");
            let item_kind = list
                .get("kind")
                .and_then(|k| k.as_str())
                .and_then(|k| k.strip_suffix("List"))
                .filter(|k| !k.is_empty());
            initial.extend(i.iter().cloned().map(|mut item| {
                if let (Some(object), Some(kind), Some(api_version)) =
                    (item.as_object_mut(), item_kind, api_version)
                {
                    object.entry("kind").or_insert_with(|| kind.into());
                    object
                        .entry("apiVersion")
                        .or_insert_with(|| api_version.clone());
                }
                item
            }));
        }
        // The resourceVersion of the final page is the list's (the paged list
        // is one consistent snapshot).
        if let Some(v) = list
            .pointer("/metadata/resourceVersion")
            .and_then(|v| v.as_str())
        {
            rv = v.to_string();
        }
        cont = crate::ops::list_continue(&list);
        if cont.is_empty() {
            break;
        }
    }

    // get.go:663-676: the initial objects are printed as ordinary objects
    // (not watch events; only --output-watch-events wraps them in ADDED).
    // `--watch-only` suppresses the initial objects (outputObjects =
    // !WatchOnly, get.go:635); `--output-watch-events` prints them as ADDED
    // events (get.go:669-672).
    let flush = |rows: &mut String| {
        print!("{}", crate::printers::table::tab_format(rows));
        rows.clear();
    };
    let mut rows = String::new();
    if !extras.watch_only {
        for object in &initial {
            if emit("ADDED", object, &mut rows)? {
                continue;
            }
            print_human(object, &human_event("ADDED"))?;
        }
    }
    flush(&mut rows);
    if let Some(refused) = refused {
        anyhow::bail!(refused.error);
    }

    let mut print_event = |event_type: &str, object: &serde_json::Value| -> Result<()> {
        if emit(event_type, object, &mut rows)? {
            flush(&mut rows);
            return Ok(());
        }
        print_human(object, &human_event(event_type))
    };

    // `WatchSingle`: the field selector picks the object by name.
    let watch_query = match name {
        Some(name) => format!(
            "?fieldSelector={}",
            crate::commands::get::urlencoding::encode(&format!("metadata.name={name}"))
        ),
        None => watch_query.to_string(),
    };
    // A watch from resourceVersion 0 starts with a synthetic ADDED event for
    // the object already printed (get.go `outputObjects`).
    let mut skip_events = usize::from(name.is_some());
    let sep = if watch_query.is_empty() { '?' } else { '&' };
    let rv_param = if rv.is_empty() {
        String::new()
    } else {
        format!(
            "&resourceVersion={}",
            crate::commands::get::urlencoding::encode(&rv)
        )
    };
    let watch_path = format!("{}{}{}watch=true{}", api_path, watch_query, sep, rv_param);

    let response = client
        .get_stream_with_accept(&watch_path, accept)
        .await
        .map_err(crate::ops::map_get_error)?;

    let mut stream = response.bytes_stream();
    let mut buffer = String::new();

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("Error reading watch stream")?;
        buffer.push_str(&String::from_utf8_lossy(&chunk));

        // Process complete lines
        while let Some(newline_pos) = buffer.find('\n') {
            let line = buffer[..newline_pos].trim().to_string();
            buffer = buffer[newline_pos + 1..].to_string();

            if line.is_empty() {
                continue;
            }

            // Parse watch event: {"type": "ADDED/MODIFIED/DELETED", "object": {...}}
            if let Ok(event) = serde_json::from_str::<serde_json::Value>(&line) {
                let event_type = event
                    .get("type")
                    .and_then(|t| t.as_str())
                    .unwrap_or("UNKNOWN");
                let object = event.get("object").unwrap_or(&event);
                if skip_events > 0 {
                    skip_events -= 1;
                    continue;
                }
                print_event(event_type, object)?;
            }
        }
    }

    Ok(())
}

/// Human-readable printer flags (`HumanPrintFlags`,
/// kubectl/pkg/cmd/get/humanreadable_flags.go): `-L/--label-columns` and
/// `--show-kind`.
#[derive(Debug, Clone, Default)]
pub struct GetPrintExtras {
    pub label_columns: Vec<String>,
    pub show_kind: bool,
    /// `--chunk-size`: `limit` per request, 0 disables (get.go:455-460 forces
    /// 0 with `--sort-by`).
    pub chunk_size: i64,
    /// `--watch-only` (get.go:66): watch without printing the initial objects.
    pub watch_only: bool,
    /// `--output-watch-events` (get.go:69): print each event as `{type, object}`.
    pub output_watch_events: bool,
    /// `--show-managed-fields` (genericclioptions/json_yaml_flags.go:87).
    pub show_managed_fields: bool,
    /// `--subresource` (get.go:192): get this subresource of the named object.
    pub subresource: Option<String>,
    /// `-f/--filename`: get the objects these manifests name.
    pub filenames: Vec<String>,
    /// `-R/--recursive`.
    pub recursive: bool,
    /// `-k/--kustomize`.
    pub kustomize: Option<String>,
    /// `--namespace` was given: manifests must not name another one.
    pub enforce_namespace: bool,
}

/// The flags `--raw` cannot be combined with (get.go `Validate`).
pub struct RawConflicts<'a> {
    pub watch: bool,
    pub selector: Option<&'a str>,
    pub output: Option<&'a str>,
}

/// `kubectl get --raw URI`: `GetOptions.Validate` (get.go:300-309), then
/// `rawhttp.RawGet` (cmd/util/rawhttp/raw.go), which requests the URI with the
/// kubeconfig's transport and copies the response body to `out`.
pub async fn raw(
    client: &ApiClient,
    uri: &str,
    conflicts: &RawConflicts<'_>,
    out: &mut (dyn std::io::Write + Send),
) -> Result<()> {
    let set = |v: Option<&str>| v.is_some_and(|v| !v.is_empty());
    if conflicts.watch || set(conflicts.selector) {
        anyhow::bail!("--raw may not be specified with other flags that filter the server request or alter the output");
    }
    if set(conflicts.output) {
        anyhow::bail!("--raw and --output are mutually exclusive");
    }
    let path = raw_request_path(uri)?;
    let mut response = client
        .get_stream(&path)
        .await
        .map_err(crate::ops::map_get_error)?;
    while let Some(chunk) = response.chunk().await? {
        out.write_all(&chunk)?;
    }
    out.flush()?;
    Ok(())
}

/// `url.ParseRequestURI` (Go net/url `parse` with `viaRequest`) accepts an
/// absolute path or an absolute URI without control characters and with
/// well-formed percent escapes outside the query. `Request.RequestURI`
/// (client-go/rest/request.go:394) then keeps only the path and query.
pub(crate) fn raw_request_path(uri: &str) -> Result<String> {
    let invalid = |why: String| anyhow::anyhow!("--raw must be a valid URL path: {why}");
    if uri.bytes().any(|b| b.is_ascii_control()) {
        return Err(invalid("invalid control character in URL".into()));
    }
    // `unescape`: every `%` of the path (`ParseRequestURI`) and of the
    // fragment (`url.Parse`, `setFragment`) starts two hex digits.
    let path = uri.split('?').next().unwrap_or_default();
    let fragment = uri.split_once('#').map_or("", |(_, fragment)| fragment);
    for part in [path.as_bytes(), fragment.as_bytes()] {
        for (i, _) in part.iter().enumerate().filter(|(_, b)| **b == b'%') {
            let escape = &part[i..part.len().min(i + 3)];
            if escape.len() < 3 || !escape[1..].iter().all(u8::is_ascii_hexdigit) {
                return Err(invalid(format!(
                    "invalid URL escape \"{}\"",
                    String::from_utf8_lossy(escape)
                )));
            }
        }
    }
    // `url.Parse` cuts off the fragment.
    let uri = uri.split('#').next().unwrap_or_default();
    let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
    // `url.Parse` reads a `//` reference, unless it starts `///`, as
    // authority and path.
    let network_path = path
        .strip_prefix("//")
        .filter(|rest| !rest.starts_with('/'));
    let path = if let Some(rest) = network_path {
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        if !authority.is_empty() {
            reqwest::Url::parse(&format!("http://{authority}"))
                .map_err(|e| invalid(e.to_string()))?;
        }
        path.to_string()
    } else if path.starts_with('/') {
        path.to_string()
    } else {
        let url = reqwest::Url::parse(path).map_err(|e| invalid(e.to_string()))?;
        // An opaque URI (`scheme:rest`) has no `URL.Path`.
        match url.cannot_be_a_base() {
            true => String::new(),
            false => url.path().to_string(),
        }
    };
    let path = request_path(&path);
    Ok(match encode_query(query) {
        query if query.is_empty() => path,
        query => format!("{path}?{query}"),
    })
}

/// What `Request.RequestURI` and `Request.URL` make of a path: decode it
/// (`URL.Path`), clean it as `AbsPath`'s `path.Join` does, keeping a trailing
/// slash, and escape it again (`URL.EscapedPath`).
fn request_path(path: &str) -> String {
    // The escapes were validated by `raw_request_path`.
    let decoded = unescape(path, false).unwrap_or_default();
    let mut segments: Vec<&[u8]> = Vec::new();
    for segment in decoded.split(|b| *b == b'/') {
        match segment {
            b"" | b"." => {}
            b".." => {
                segments.pop();
            }
            segment => segments.push(segment),
        }
    }
    let mut out = String::new();
    for segment in &segments {
        out.push('/');
        out.push_str(&escape_path(segment));
    }
    if out.is_empty() || (decoded.len() > 1 && decoded.ends_with(b"/")) {
        out.push('/');
    }
    out
}

/// The bytes of one segment as `URL.EscapedPath` writes them.
fn escape_path(segment: &[u8]) -> String {
    segment
        .iter()
        .map(|&b| {
            if b.is_ascii_alphanumeric() || b"-_.~$&+,:;=@".contains(&b) {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

/// `Request.Name` / `Request.SubResource` (client-go/rest/request.go):
/// `IsValidPathSegmentName`, then the escaping of the request URL.
pub(crate) fn path_segment(what: &str, value: &str) -> Result<String> {
    if value.is_empty() {
        anyhow::bail!("{what} may not be empty");
    }
    let problems: Vec<String> = if value == "." || value == ".." {
        vec![format!("may not be '{value}'")]
    } else {
        ['/', '%']
            .iter()
            .filter(|c| value.contains(**c))
            .map(|c| format!("may not contain '{c}'"))
            .collect()
    };
    if !problems.is_empty() {
        anyhow::bail!("invalid {what} \"{value}\": [{}]", problems.join(" "));
    }
    Ok(escape_path(value.as_bytes()))
}

/// Go `net/url` `unescape`; `+` is a space only in a query.
fn unescape(s: &str, query: bool) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len());
    let mut bytes = s.bytes();
    while let Some(b) = bytes.next() {
        out.push(match b {
            b'+' if query => b' ',
            b'%' => {
                let hex = |b: Option<u8>| char::from(b?).to_digit(16);
                (hex(bytes.next())? * 16 + hex(bytes.next())?) as u8
            }
            b => b,
        });
    }
    Some(out)
}

/// `url.ParseQuery` followed by `url.Values.Encode`, as `Request.URL` sends
/// the parameters: sorted by key, pairs that do not parse dropped.
fn encode_query(query: &str) -> String {
    // `url.QueryEscape`.
    fn escape(s: &[u8]) -> String {
        s.iter()
            .map(|&b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    char::from(b).to_string()
                }
                b' ' => "+".to_string(),
                b => format!("%{b:02X}"),
            })
            .collect()
    }
    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = query
        .split('&')
        .filter(|pair| !pair.is_empty() && !pair.contains(';'))
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            Some((unescape(key, true)?, unescape(value, true)?))
        })
        .collect();
    // Stable: the values of one key keep their order.
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    pairs
        .iter()
        .map(|(key, value)| format!("{}={}", escape(key), escape(value)))
        .collect::<Vec<_>>()
        .join("&")
}

/// Enhanced execute with all new parameters — now backed by RestMapper.
#[allow(clippy::too_many_arguments)]
pub async fn execute_enhanced(
    client: &ApiClient,
    resource_type: &str,
    names: &[String],
    namespace: Option<&str>,
    all_namespaces: bool,
    output: Option<&str>,
    no_headers: bool,
    selector: Option<&str>,
    field_selector: Option<&str>,
    watch: bool,
    show_labels: bool,
    sort_by: Option<&str>,
    ignore_not_found: bool,
) -> Result<()> {
    execute_enhanced_with(
        client,
        resource_type,
        names,
        namespace,
        all_namespaces,
        output,
        no_headers,
        selector,
        field_selector,
        watch,
        show_labels,
        sort_by,
        ignore_not_found,
        &GetPrintExtras::default(),
    )
    .await
}

/// [`execute_enhanced`] plus the `-L` / `--show-kind` printer flags.
#[allow(clippy::too_many_arguments)]
pub async fn execute_enhanced_with(
    client: &ApiClient,
    resource_type: &str,
    names: &[String],
    namespace: Option<&str>,
    all_namespaces: bool,
    output: Option<&str>,
    no_headers: bool,
    selector: Option<&str>,
    field_selector: Option<&str>,
    watch: bool,
    show_labels: bool,
    sort_by: Option<&str>,
    ignore_not_found: bool,
    extras: &GetPrintExtras,
) -> Result<()> {
    // GetOptions.Validate (get.go:316).
    if extras.output_watch_events && !(watch || extras.watch_only) {
        anyhow::bail!("--output-watch-events option can only be used with --watch or --watch-only");
    }
    // Build query string for label selector and field selector
    let mut query_params = Vec::new();
    if let Some(sel) = selector {
        query_params.push(format!("labelSelector={}", urlencoding::encode(sel)));
    }
    if let Some(fs) = field_selector {
        query_params.push(format!("fieldSelector={}", urlencoding::encode(fs)));
    }

    let join_query = |params: &[String]| {
        if params.is_empty() {
            String::new()
        } else {
            format!("?{}", params.join("&"))
        }
    };
    let limit_param = format!("limit={}", extras.chunk_size);
    let with_limit = |params: &[String]| {
        let mut v = vec![limit_param.clone()];
        v.extend_from_slice(params);
        join_query(&v)
    };
    // get.go Run() :455-460: `--sort-by` forces chunkSize 0 for a plain get.
    let query_string = if extras.chunk_size > 0 && sort_by.is_none() {
        with_limit(&query_params)
    } else {
        join_query(&query_params)
    };
    // get.go watch() (:608-687) calls RequestChunksOf(o.ChunkSize) without the
    // sort-by check (that lives after the :451 watch dispatch): the initial list
    // is chunked, then `r.Watch(rv)` opens the stream with only the selectors;
    // `limit` is never sent with `watch=true`.
    let watch_list_query = if extras.chunk_size > 0 {
        with_limit(&query_params)
    } else {
        join_query(&query_params)
    };
    let watch_query_string = join_query(&query_params);

    // Build the REST mapper once per invocation (one discovery round-trip).
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;

    let from_files = !extras.filenames.is_empty() || extras.kustomize.is_some();
    let mut args = vec![resource_type.to_string()];
    args.extend_from_slice(names);
    // `-f` needs no resource type.
    if from_files && resource_type.is_empty() {
        args.remove(0);
    }
    // builder.go `ResourceTypeOrNameArgs`: categories (`all`) are expanded in
    // the type argument only, and not in the `TYPE/NAME` form, which several
    // types with names are normalized to.
    let mut expanded = false;
    if !from_files
        && !args.iter().any(|a| a.contains('/'))
        && (names.is_empty() || !resource_type.contains(','))
    {
        let replaced = mapper.replace_aliases(resource_type);
        expanded = replaced != resource_type;
        args[0] = replaced;
    }
    // `visitByName`.
    if expanded && !names.is_empty() && args[0].contains(',') {
        anyhow::bail!("you must specify only one resource");
    }
    // With `-f` the arguments only matter to be refused (`visitByPaths`).
    let requests = if from_files {
        Vec::new()
    } else {
        crate::resource_builder::resource_requests(&args)?
    };
    let subresource = extras.subresource.as_deref().filter(|s| !s.is_empty());
    let named = requests.iter().any(|(_, n)| n.is_some());

    // resource/builder.go `visitorResult` and `visitBySelector`: these fail the
    // whole command before any request.
    let has_selector = [selector, field_selector]
        .iter()
        .any(|v| v.is_some_and(|v| !v.trim().is_empty()));
    if named && has_selector && !from_files {
        if resource_type.contains('/') {
            anyhow::bail!(
                "selectors and the all flag cannot be used when passing resource/name arguments"
            );
        }
        anyhow::bail!("name cannot be provided when a selector is specified");
    }
    if subresource.is_some() && requests.iter().any(|(_, n)| n.is_none()) {
        anyhow::bail!("subresource cannot be used when bulk resources are specified");
    }

    // Every type is mapped before anything is fetched (builder.go `mappingFor`).
    let mut resolved: Vec<Request> = Vec::new();
    // `ContinueOnError` (get.go:471): a failed object or request does not stop
    // the others.
    let mut errs: Vec<anyhow::Error> = Vec::new();
    for (rtype, name) in requests {
        let mapping = match mapper.resolve_or_refresh(client, &rtype).await.cloned() {
            Some(m) => m,
            None => anyhow::bail!("error: the server doesn't have a resource type \"{rtype}\""),
        };
        if name.is_some() && all_namespaces && mapping.namespaced {
            anyhow::bail!("error: a resource cannot be retrieved by name across all namespaces");
        }
        resolved.push(Request {
            mapping,
            name,
            namespace: namespace.map(str::to_string),
            local: None,
        });
    }
    // `Result.sources`: the manifests `-f`/`-k` name, after expansion.
    let mut sources = 0;
    if from_files {
        sources = file_requests(
            client,
            &mut mapper,
            &args,
            namespace,
            all_namespaces,
            extras,
            &mut resolved,
            &mut errs,
        )
        .await?;
    }

    // `FilterByLabelSelector` over what `RetrieveLatest` returned, for `-f`
    // only (builder.go:1158-1164). A server-side Table has no labels, so
    // upstream prints none of them with a selector either.
    let file_filter = match selector
        .map(str::trim)
        .filter(|s| from_files && !s.is_empty())
    {
        Some(sel) => Some(
            kubernetes_rs_common::label_selector::LabelSelector::parse(sel).map_err(|e| {
                anyhow::anyhow!("the provided selector \"{sel}\" is not valid: {e}")
            })?,
        ),
        None => None,
    };
    if watch || extras.watch_only {
        // get.go watch(): `SingleResourceType`, and `Result.Watch` takes one
        // source.
        // get.go watch(): an error from `r.Infos()` ends the command.
        if let Some(e) = crate::resource_builder::aggregate(errs) {
            return Err(e);
        }
        // get.go `Validate` (:272-281).
        if sort_by.is_some_and(|s| !s.is_empty()) {
            if watch {
                eprintln!("warning: --watch requested, --sort-by will be ignored for watch events received");
            } else {
                eprintln!("warning: --watch-only requested, --sort-by will be ignored");
            }
        }
        if let Some(filter) = &file_filter {
            let mut selected = Vec::new();
            for request in resolved {
                match current_objects(client, std::slice::from_ref(&request), all_namespaces).await
                {
                    Ok(objects) if objects.iter().all(|o| filter.matches_resource(o)) => {
                        selected.push(request)
                    }
                    Ok(_) => {}
                    Err(e)
                        if ignore_not_found
                            && kubernetes_rs_client::api_status::is_not_found(&e) => {}
                    Err(e) => return Err(e),
                }
            }
            resolved = selected;
        }
        let Some(first) = resolved.first() else {
            return Ok(());
        };
        let (mapping, name) = (&first.mapping, &first.name);
        // `SingleResourceType` (builder.go `resourceMappings`) is about the
        // resource arguments, not the kinds of the manifests.
        if !from_files && resolved.iter().any(|r| !same_gvk(&r.mapping, mapping)) {
            anyhow::bail!("error: you may only specify a single resource type");
        }
        // `Result.Watch` (result.go:223-239): one source holding one object.
        // Each name argument and each manifest is a source.
        let one_source =
            "error: you may only watch a single resource or type of resource at a time";
        let refusal = if (from_files && sources != 1) || (!from_files && resolved.len() > 1) {
            Some(one_source.to_string())
        } else if resolved.len() > 1 {
            Some(format!(
                "error: watch is only supported on individual resources and resource collections - {} resources were found",
                resolved.len()
            ))
        } else {
            None
        };
        let refused = match refusal {
            None => None,
            Some(error) => match current_objects(client, &resolved, all_namespaces).await {
                Ok(objects) => Some(Refused { objects, error }),
                Err(e)
                    if ignore_not_found && kubernetes_rs_client::api_status::is_not_found(&e) =>
                {
                    return Ok(());
                }
                Err(e) => return Err(e),
            },
        };
        let kind = if mapping.group.is_empty() {
            mapping.kind.clone()
        } else {
            format!("{}.{}", mapping.kind, mapping.group)
        };
        // ops::list_path applies the all-namespaces cluster-wide override, so
        // `get pods -A --watch` hits `/api/v1/pods`.
        let list_path = crate::ops::list_path(mapping, first.namespace.as_deref(), all_namespaces);
        return match watch_resources(
            client,
            &list_path,
            name.as_deref(),
            &watch_list_query,
            &watch_query_string,
            extras,
            crate::printers::table::PrintOptions {
                no_headers,
                with_namespace: all_namespaces,
                with_kind: extras.show_kind,
                wide: output == Some("wide"),
                show_labels,
                kind: Some(kind),
                column_labels: extras.label_columns.clone(),
            },
            output,
            refused,
        )
        .await
        {
            // get.go:625-629: NotFound from the watch lookup is ignored with the flag.
            Err(e) if ignore_not_found && kubernetes_rs_client::api_status::is_not_found(&e) => {
                Ok(())
            }
            other => other,
        };
    }

    // get.go `Run`: `r.Infos()` fetches every requested resource before anything
    // is printed, which lets `multipleGVKsRequested(infos)` (:815) look at the
    // objects that were actually returned. Phase 1 fetches, phase 2 prints.
    let human = is_human_output(output)?;
    // `IntoSingleItemImplied`: exactly one object was asked for by name.
    // builder.go `Path`, `Stdin`: one manifest source that is not a stream.
    let single_file = sources == 1 && !extras.filenames.iter().any(|f| f == "-");
    let single_implied = resolved.len() == 1 && (single_file || (!expanded && named));
    let mut fetched: Vec<(crate::discovery::ResourceMapping, Fetched)> = Vec::new();
    for Request {
        mapping,
        name,
        namespace,
        local,
    } in resolved
    {
        let result = match local {
            Some(object) => Ok(Fetched::Single(object)),
            None => {
                fetch_kind(
                    client,
                    &mapping,
                    name.as_deref(),
                    namespace.as_deref(),
                    all_namespaces,
                    output,
                    &query_string,
                    sort_by,
                    subresource,
                )
                .await
            }
        };
        if let (Some(filter), Ok(Fetched::Single(object))) = (&file_filter, &result) {
            if !filter.matches_resource(object) {
                continue;
            }
        }
        match result {
            Ok(f) if human => push_human(&mut fetched, mapping, f),
            Ok(f) => fetched.push((mapping, f)),
            // get.go:477-478 IgnoreErrors(IsNotFound).
            Err(e) if ignore_not_found && kubernetes_rs_client::api_status::is_not_found(&e) => {}
            Err(e) => errs.push(e),
        }
    }

    // get.go:484 `!o.IsHumanReadablePrinter` -> printGeneric.
    if !human {
        // printGeneric returns at once when the single item failed.
        if !(single_implied && !errs.is_empty()) {
            print_generic(
                fetched,
                output,
                no_headers,
                sort_by,
                ignore_not_found,
                single_implied,
                extras.show_managed_fields,
            )?;
        }
        return crate::resource_builder::aggregate(errs).map_or(Ok(()), Err);
    }

    // get.go:815-826 multipleGVKsRequested(infos): the kind prefix is used only
    // when the objects returned span more than one GVK.
    let mut gvks: Vec<(&str, &str, &str)> = Vec::new();
    for (m, f) in &fetched {
        if f.object_count() > 0 {
            let gvk = (m.group.as_str(), m.version.as_str(), m.kind.as_str());
            if !gvks.contains(&gvk) {
                gvks.push(gvk);
            }
        }
    }
    let with_kind = gvks.len() > 1;
    // get.go:518 `allResourcesNamespaced && info.Namespaced()` runs per returned
    // Info, so an empty collection (no Infos) does not influence it.
    let all_namespaced = fetched
        .iter()
        .filter(|(_, f)| f.object_count() > 0)
        .all(|(m, _)| m.namespaced);

    // Tracks whether any kind produced output (drives the blank-line separators
    // between non-empty kinds).
    let mut printed_any = false;
    for (mapping, f) in fetched {
        // get.go: kinds are separated only after written output, and not with
        // --no-headers.
        let leading_separator = printed_any && !no_headers;
        let printed = render_kind(
            &mapping,
            f,
            all_namespaces,
            output,
            no_headers,
            show_labels,
            sort_by,
            leading_separator,
            with_kind,
            extras,
        )?;
        printed_any = printed_any || printed;
    }

    // get.go:566-573: if no output was written, no error occurred and
    // NotFound is not being ignored, say so once for the whole command.
    if !printed_any && !ignore_not_found && errs.is_empty() {
        if !all_namespaces && all_namespaced {
            eprintln!(
                "No resources found in {} namespace.",
                namespace.unwrap_or("default")
            );
        } else {
            eprintln!("No resources found");
        }
    }

    crate::resource_builder::aggregate(errs).map_or(Ok(()), Err)
}

/// `r.Object()` over several requests: every object as it is now.
async fn current_objects(
    client: &ApiClient,
    requests: &[Request],
    all_namespaces: bool,
) -> Result<Vec<serde_json::Value>> {
    let mut objects = Vec::new();
    for r in requests {
        if let Some(local) = &r.local {
            objects.push(local.clone());
            continue;
        }
        let list_path = crate::ops::list_path(&r.mapping, r.namespace.as_deref(), all_namespaces);
        let path = match &r.name {
            Some(name) => format!("{list_path}/{name}"),
            None => list_path,
        };
        let mut object: serde_json::Value =
            client.get(&path).await.map_err(crate::ops::map_get_error)?;
        match object.get_mut("items").and_then(|i| i.as_array_mut()) {
            Some(items) if r.name.is_none() => objects.append(items),
            _ => objects.push(object),
        }
    }
    Ok(objects)
}

/// One `resource.Info` still to be fetched.
struct Request {
    mapping: crate::discovery::ResourceMapping,
    /// `None` selects the whole collection.
    name: Option<String>,
    namespace: Option<String>,
    /// A manifest object without a name, printed as read.
    local: Option<serde_json::Value>,
}

/// `FilenameParam` with `Latest` (get.go:461-475, builder.go `visitByPaths`):
/// the objects of the manifests, to be read back from the server
/// (`RetrieveLatest`, visitor.go:687-701). Returns the number of sources.
#[allow(clippy::too_many_arguments)]
async fn file_requests(
    client: &ApiClient,
    mapper: &mut crate::discovery::RestMapper,
    args: &[String],
    namespace: Option<&str>,
    all_namespaces: bool,
    extras: &GetPrintExtras,
    requests: &mut Vec<Request>,
    errs: &mut Vec<anyhow::Error>,
) -> Result<usize> {
    let selection = crate::resource_builder::Selection {
        args,
        // `AllNamespaces` clears the namespace objects would default to.
        namespace: namespace.unwrap_or_default(),
        enforce_namespace: extras.enforce_namespace && !all_namespaces,
        filenames: &extras.filenames,
        recursive: extras.recursive,
        kustomize: extras.kustomize.as_deref(),
        selector: None,
        field_selector: None,
        all: false,
        all_namespaces,
        chunk_size: 0,
    };
    let objects = crate::resource_builder::read_objects(&selection, errs)?;
    let sources = match extras.kustomize {
        Some(_) => 1,
        None => crate::commands::apply::collect_files(&extras.filenames, extras.recursive)?.len(),
    };
    for object in objects {
        match crate::resource_builder::file_target(client, &selection, mapper, object).await {
            Ok(t) => {
                if !t.name.is_empty() && t.mapping.namespaced && t.namespace.is_empty() {
                    errs.push(anyhow::anyhow!(
                        "no namespace set on resource {} \"{}\"",
                        t.mapping.plural,
                        t.name
                    ));
                    continue;
                }
                requests.push(Request {
                    local: t.name.is_empty().then_some(t.object).flatten(),
                    name: (!t.name.is_empty()).then_some(t.name),
                    namespace: Some(t.namespace),
                    mapping: t.mapping,
                });
            }
            Err(e) => errs.push(e),
        }
    }
    Ok(sources)
}

fn same_gvk(a: &crate::discovery::ResourceMapping, b: &crate::discovery::ResourceMapping) -> bool {
    (&a.group, &a.version, &a.kind) == (&b.group, &b.version, &b.kind)
}

/// get.go `shouldGetNewPrinterForMapping`: consecutive results of one kind
/// share a printer, so their rows form one table under one header.
fn push_human(
    fetched: &mut Vec<(crate::discovery::ResourceMapping, Fetched)>,
    mapping: crate::discovery::ResourceMapping,
    f: Fetched,
) {
    let f = match f {
        Fetched::Single(value) => match crate::printers::table::Table::from_value(&value) {
            Some(table) => Fetched::Table(table),
            None => Fetched::Single(value),
        },
        f => f,
    };
    match (fetched.last_mut(), f) {
        (Some((last, Fetched::Table(table))), Fetched::Table(next)) if same_gvk(last, &mapping) => {
            table.rows.extend(next.rows);
        }
        (_, f) => fetched.push((mapping, f)),
    }
}

pub mod urlencoding {
    pub fn encode(s: &str) -> String {
        s.chars()
            .map(|c| match c {
                'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' | '~' | '=' | ',' | '!' => {
                    c.to_string()
                }
                ' ' => "+".to_string(),
                _ => format!("%{:02X}", c as u8),
            })
            .collect()
    }
}

/// What one resolved resource kind returned (get.go `resource.Info` list).
enum Fetched {
    /// A named object (Table in human mode, the object otherwise).
    Single(serde_json::Value),
    /// A server-side Table collection (human output, no `--sort-by`).
    Table(crate::printers::table::Table),
    /// Raw items (every other output format, `--sort-by`, or no Table support).
    Items(Vec<serde_json::Value>),
}

impl Fetched {
    fn object_count(&self) -> usize {
        match self {
            Fetched::Single(_) => 1,
            // An unstructured Table has `rows`, not `items`, so FlattenListVisitor
            // (cli-runtime visitor.go:431, meta.IsListType) keeps it as one Info
            // even when it has no rows.
            Fetched::Table(_) => 1,
            Fetched::Items(i) => i.len(),
        }
    }
}

fn is_human_output(output: Option<&str>) -> Result<bool> {
    Ok(matches!(
        output.map(OutputFormat::from_str).transpose()?,
        None | Some(OutputFormat::Table | OutputFormat::Wide)
    ))
}

/// `printGeneric` (cmd/get/get.go:714-805): every fetched object, of every
/// requested type, goes into one `v1.List`, unless a single object was asked
/// for by name.
fn print_generic(
    fetched: Vec<(crate::discovery::ResourceMapping, Fetched)>,
    output: Option<&str>,
    no_headers: bool,
    sort_by: Option<&str>,
    ignore_not_found: bool,
    single_implied: bool,
    show_managed_fields: bool,
) -> Result<()> {
    use serde_json::Value;

    let format = output
        .map(OutputFormat::from_str)
        .transpose()?
        .unwrap_or(OutputFormat::Table);

    let mut objects: Vec<Value> = Vec::new();
    for (mapping, f) in fetched {
        match f {
            Fetched::Single(object) => objects.push(object),
            Fetched::Items(items) => {
                // Items of a typed list carry no apiVersion/kind; client-go's
                // unstructured decoder fills them in from the list's.
                let api_version = if mapping.group.is_empty() {
                    mapping.version.clone()
                } else {
                    format!("{}/{}", mapping.group, mapping.version)
                };
                objects.extend(items.into_iter().map(|mut item| {
                    if let Some(o) = item.as_object_mut() {
                        o.entry("apiVersion")
                            .or_insert_with(|| api_version.clone().into());
                        o.entry("kind")
                            .or_insert_with(|| mapping.kind.clone().into());
                    }
                    item
                }));
            }
            // Only the human-readable path asks the server for a Table.
            Fetched::Table(_) => {}
        }
    }

    // get.go:729.
    if objects.is_empty() && (ignore_not_found || single_implied) {
        return Ok(());
    }
    if let Some(expr) = sort_by {
        sort_by_jsonpath(&mut objects, expr);
    }
    if omit_managed_fields_for(&format, show_managed_fields) {
        objects.iter_mut().for_each(omit_managed_fields);
    }

    // `NamePrinter` prints each item of a list.
    if matches!(format, OutputFormat::Name) {
        for object in &objects {
            print!(
                "{}",
                crate::commands::create_common::print_obj(
                    object,
                    "name",
                    crate::commands::create_common::DryRunStrategy::None,
                )?
            );
        }
        return Ok(());
    }

    let object = if single_implied && objects.len() == 1 {
        objects.remove(0)
    } else {
        serde_json::json!({
            "apiVersion": "v1",
            "kind": "List",
            "metadata": {"resourceVersion": ""},
            "items": objects,
        })
    };
    match format {
        OutputFormat::CustomColumns(_) | OutputFormat::CustomColumnsFile(_) => {
            print_custom_columns(&object, &format, no_headers)
        }
        _ => format_output(&object, &format),
    }
}

/// Fetch a single resolved resource kind (no printing).
#[allow(clippy::too_many_arguments)]
async fn fetch_kind(
    client: &ApiClient,
    mapping: &crate::discovery::ResourceMapping,
    name: Option<&str>,
    namespace: Option<&str>,
    all_namespaces: bool,
    output: Option<&str>,
    query: &str,
    sort_by: Option<&str>,
    subresource: Option<&str>,
) -> Result<Fetched> {
    use crate::ops::{get_value, list_value};
    use crate::printers::table::{Table, TABLE_ACCEPT};

    let human = is_human_output(output)?;
    if let Some(n) = name {
        // Single-resource GET. selectors are not forwarded to single-item
        // by-name GETs (they don't apply).
        // resource/helper.go `Get`: `.../<name>/<subresource>`.
        let mut target = path_segment("resource name", n)?;
        if let Some(sub) = subresource {
            target = format!("{target}/{}", path_segment("subresource", sub)?);
        }
        let value = if human {
            // transformRequests (get.go:424): ask for a Table.
            let ns = if mapping.namespaced {
                Some(namespace.unwrap_or("default"))
            } else {
                None
            };
            let mut path = crate::ops::build_path(mapping, ns, Some(&target));
            if sort_by.is_some() {
                path.push_str("?includeObject=Object");
            }
            client
                .get_with_accept(&path, TABLE_ACCEPT)
                .await
                .map_err(crate::ops::map_get_error)?
        } else {
            get_value(client, mapping, namespace, &target).await?
        };
        return Ok(Fetched::Single(value));
    }

    // Collection GET — all path logic (including the all-namespaces
    // cluster-wide override) lives in ops::list_value / ops::list_path.
    // Table negotiation (get.go:424 transformRequests). When sorting, ask for
    // the full object per row (includeObject=Object) so the rows can be sorted
    // by JSONPath, as SortingPrinter/TableSorter do (sorter.go:45-66, :385).
    if human {
        let q = if sort_by.is_some() {
            let sep = if query.is_empty() { '?' } else { '&' };
            format!("{query}{sep}includeObject=Object")
        } else {
            query.to_string()
        };
        let resp = crate::ops::list_table(client, mapping, namespace, all_namespaces, &q).await?;
        if let Some(table) = Table::from_value(&resp) {
            return Ok(Fetched::Table(table));
        }
    }
    Ok(Fetched::Items(
        list_value(client, mapping, namespace, all_namespaces, query).await?,
    ))
}

/// Print one fetched resource kind.
///
/// `leading_separator` requests a blank line before this kind's output; it is
/// honored only when the kind actually prints, so an empty kind never leaves a
/// stray blank line. Returns whether any output was produced.
#[allow(clippy::too_many_arguments)]
fn render_kind(
    mapping: &crate::discovery::ResourceMapping,
    fetched: Fetched,
    all_namespaces: bool,
    output: Option<&str>,
    no_headers: bool,
    show_labels: bool,
    sort_by: Option<&str>,
    leading_separator: bool,
    with_kind: bool,
    extras: &GetPrintExtras,
) -> Result<bool> {
    use crate::printers::table::{HumanReadablePrinter, PrintOptions, Table};

    // `printers.PrintOptions` for the human-readable path. `with_kind` is
    // get.go's `multipleGVKs` (kind/name prefix when several types print).
    let print_opts = PrintOptions {
        no_headers,
        with_namespace: all_namespaces,
        // humanreadable_flags.go ToPrinter: WithKind / ColumnLabels.
        with_kind: with_kind || extras.show_kind,
        wide: output == Some("wide"),
        show_labels,
        kind: Some(if mapping.group.is_empty() {
            mapping.kind.clone()
        } else {
            format!("{}.{}", mapping.kind, mapping.group)
        }),
        column_labels: extras.label_columns.clone(),
    };

    let format = output
        .map(OutputFormat::from_str)
        .transpose()?
        .unwrap_or(OutputFormat::Table);

    match fetched {
        Fetched::Single(value) => {
            if leading_separator {
                println!();
            }
            let mut printer = HumanReadablePrinter::new(print_opts);
            match Table::from_value(&value) {
                Some(t) => print!("{}", printer.print_table(t, "")?),
                None => print!("{}", printer.print_object(&value, "")?),
            }
        }
        Fetched::Table(table) => {
            if table.rows.is_empty() {
                // The empty-collection message is printed once by the caller,
                // after every kind was handled (get.go:566).
                return Ok(false);
            }
            if leading_separator {
                println!();
            }
            let mut table = table;
            // SortingPrinter.PrintObj (sorter.go:46): tables with >1 rows are
            // sorted by row object, then handed to the same configured printer.
            if let Some(expr) = sort_by {
                if table.rows.len() > 1 {
                    sort_table_rows(&mut table.rows, expr)?;
                }
            }
            let mut printer = HumanReadablePrinter::new(print_opts);
            print!("{}", printer.print_table(table, "")?);
        }
        Fetched::Items(mut items) => {
            if items.is_empty() {
                // Nothing to print; the caller prints "No resources found" once if
                // no kind printed anything (get.go:566).
                return Ok(false);
            }

            if let Some(sort_expr) = sort_by {
                sort_by_jsonpath(&mut items, sort_expr);
            }

            // Emit the inter-kind separator only now that we know this kind prints.
            if leading_separator {
                println!();
            }

            // For well-known kinds with typed printers, attempt to deserialize and
            // use the column-aware printer. Fall back to generic Value output if
            // deserialization fails or the kind isn't recognized.
            // -L / --show-kind are printer options (HumanPrintFlags.ToPrinter), so
            // with either set the items go through the configured printer below
            // (printObjectMeta fallback) instead of the fixed-column typed printers.
            let typed_kind = if extras.label_columns.is_empty() && !extras.show_kind {
                mapping.kind.as_str()
            } else {
                ""
            };
            match (typed_kind, &format) {
                ("Pod", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<Pod> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_pods(&typed, no_headers, show_labels);
                }
                ("Service", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<Service> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_services(&typed, no_headers, show_labels);
                }
                ("Deployment", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<Deployment> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_deployments(&typed, no_headers, show_labels);
                }
                ("Node", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<Node> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_nodes(&typed, no_headers, show_labels);
                }
                ("Namespace", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<Namespace> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_namespaces(&typed, no_headers, show_labels);
                }
                ("StatefulSet", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<StatefulSet> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_statefulsets(&typed, no_headers, show_labels);
                }
                ("DaemonSet", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<DaemonSet> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_daemonsets(&typed, no_headers, show_labels);
                }
                ("Job", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<Job> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_jobs(&typed, no_headers, show_labels);
                }
                ("CronJob", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<CronJob> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_cronjobs(&typed, no_headers, show_labels);
                }
                ("PersistentVolume", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<PersistentVolume> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_pvs(&typed, no_headers, show_labels);
                }
                ("PersistentVolumeClaim", OutputFormat::Table | OutputFormat::Wide) => {
                    let typed: Vec<PersistentVolumeClaim> = items
                        .iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect();
                    print_pvcs(&typed, no_headers, show_labels);
                }
                (_, OutputFormat::Table | OutputFormat::Wide) => {
                    // The server ignored the Table Accept header: printObjectMeta.
                    let mut printer = HumanReadablePrinter::new(print_opts);
                    for item in &items {
                        print!("{}", printer.print_object(item, "")?);
                    }
                }
                // `render_kind` is only reached for table and wide output.
                _ => {}
            }
        }
    }

    Ok(true)
}

pub fn print_pods(pods: &[Pod], no_headers: bool, show_labels: bool) {
    if !no_headers {
        if show_labels {
            println!("{:<30} {:<15} {:<15} LABELS", "NAME", "STATUS", "NODE");
        } else {
            println!("{:<30} {:<15} {:<15}", "NAME", "STATUS", "NODE");
        }
    }
    for pod in pods {
        let status = pod
            .status
            .as_ref()
            .map(|s| format!("{:?}", s.phase))
            .unwrap_or_else(|| "Unknown".to_string());
        let node = pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_ref())
            .map(|n| n.as_str())
            .unwrap_or("<none>");
        if show_labels {
            println!(
                "{:<30} {:<15} {:<15} {}",
                pod.metadata.name,
                status,
                node,
                format_labels(&pod.metadata.labels)
            );
        } else {
            println!("{:<30} {:<15} {:<15}", pod.metadata.name, status, node);
        }
    }
}

pub fn print_services(services: &[Service], no_headers: bool, show_labels: bool) {
    if !no_headers {
        if show_labels {
            println!("{:<30} {:<20} {:<10} LABELS", "NAME", "CLUSTER-IP", "PORTS");
        } else {
            println!("{:<30} {:<20} {:<10}", "NAME", "CLUSTER-IP", "PORTS");
        }
    }
    for service in services {
        let cluster_ip = service.spec.cluster_ip.as_deref().unwrap_or("<none>");
        let ports = service
            .spec
            .ports
            .iter()
            .map(|p| p.port.to_string())
            .collect::<Vec<_>>()
            .join(",");
        if show_labels {
            println!(
                "{:<30} {:<20} {:<10} {}",
                service.metadata.name,
                cluster_ip,
                ports,
                format_labels(&service.metadata.labels)
            );
        } else {
            println!(
                "{:<30} {:<20} {:<10}",
                service.metadata.name, cluster_ip, ports
            );
        }
    }
}

pub fn format_duration(duration: chrono::Duration) -> String {
    let days = duration.num_days();
    if days > 0 {
        return format!("{}d", days);
    }
    let hours = duration.num_hours();
    if hours > 0 {
        return format!("{}h", hours);
    }
    let minutes = duration.num_minutes();
    if minutes > 0 {
        return format!("{}m", minutes);
    }
    let seconds = duration.num_seconds();
    format!("{}s", seconds)
}

pub fn print_deployments(deployments: &[Deployment], no_headers: bool, show_labels: bool) {
    if !no_headers {
        if show_labels {
            println!(
                "{:<30} {:<15} {:<15} {:<15} {:<10} LABELS",
                "NAME", "READY", "UP-TO-DATE", "AVAILABLE", "AGE"
            );
        } else {
            println!(
                "{:<30} {:<15} {:<15} {:<15} {:<10}",
                "NAME", "READY", "UP-TO-DATE", "AVAILABLE", "AGE"
            );
        }
    }
    for deployment in deployments {
        let desired = deployment.spec.replicas.unwrap_or(1);
        let ready = deployment
            .status
            .as_ref()
            .and_then(|s| s.ready_replicas)
            .unwrap_or(0);
        let updated = deployment
            .status
            .as_ref()
            .and_then(|s| s.updated_replicas)
            .unwrap_or(0);
        let available = deployment
            .status
            .as_ref()
            .and_then(|s| s.available_replicas)
            .unwrap_or(0);
        let age = deployment
            .metadata
            .creation_timestamp
            .map(|ts| format_duration(Utc::now().signed_duration_since(ts)))
            .unwrap_or_else(|| "<unknown>".to_string());
        if show_labels {
            println!(
                "{:<30} {:<15} {:<15} {:<15} {:<10} {}",
                deployment.metadata.name,
                format!("{}/{}", ready, desired),
                updated,
                available,
                age,
                format_labels(&deployment.metadata.labels)
            );
        } else {
            println!(
                "{:<30} {:<15} {:<15} {:<15} {:<10}",
                deployment.metadata.name,
                format!("{}/{}", ready, desired),
                updated,
                available,
                age
            );
        }
    }
}

pub fn print_statefulsets(statefulsets: &[StatefulSet], no_headers: bool, show_labels: bool) {
    if !no_headers {
        if show_labels {
            println!("{:<30} {:<10} {:<10} LABELS", "NAME", "READY", "AGE");
        } else {
            println!("{:<30} {:<10} {:<10}", "NAME", "READY", "AGE");
        }
    }
    for sts in statefulsets {
        let desired = sts.spec.replicas.unwrap_or(0);
        let ready = sts
            .status
            .as_ref()
            .and_then(|s| s.ready_replicas)
            .unwrap_or(0);
        let age = sts
            .metadata
            .creation_timestamp
            .map(|ts| format_duration(Utc::now().signed_duration_since(ts)))
            .unwrap_or_else(|| "<unknown>".to_string());
        if show_labels {
            println!(
                "{:<30} {:<10} {:<10} {}",
                sts.metadata.name,
                format!("{}/{}", ready, desired),
                age,
                format_labels(&sts.metadata.labels)
            );
        } else {
            println!(
                "{:<30} {:<10} {:<10}",
                sts.metadata.name,
                format!("{}/{}", ready, desired),
                age
            );
        }
    }
}

pub fn print_daemonsets(daemonsets: &[DaemonSet], no_headers: bool, show_labels: bool) {
    if !no_headers {
        if show_labels {
            println!(
                "{:<30} {:<9} {:<9} {:<7} {:<12} {:<11} {:<20} {:<10} LABELS",
                "NAME",
                "DESIRED",
                "CURRENT",
                "READY",
                "UP-TO-DATE",
                "AVAILABLE",
                "NODE SELECTOR",
                "AGE"
            );
        } else {
            println!(
                "{:<30} {:<9} {:<9} {:<7} {:<12} {:<11} {:<20} {:<10}",
                "NAME",
                "DESIRED",
                "CURRENT",
                "READY",
                "UP-TO-DATE",
                "AVAILABLE",
                "NODE SELECTOR",
                "AGE"
            );
        }
    }
    for ds in daemonsets {
        let desired = ds
            .status
            .as_ref()
            .map(|s| s.desired_number_scheduled)
            .unwrap_or(0);
        let current = ds
            .status
            .as_ref()
            .map(|s| s.current_number_scheduled)
            .unwrap_or(0);
        let ready = ds.status.as_ref().map(|s| s.number_ready).unwrap_or(0);
        let updated = ds
            .status
            .as_ref()
            .and_then(|s| s.updated_number_scheduled)
            .unwrap_or(0);
        let available = ds
            .status
            .as_ref()
            .and_then(|s| s.number_available)
            .unwrap_or(0);
        let node_selector = match &ds.spec.template.spec.node_selector {
            Some(sel) if !sel.is_empty() => {
                let mut pairs: Vec<_> = sel.iter().map(|(k, v)| format!("{}={}", k, v)).collect();
                pairs.sort();
                pairs.join(",")
            }
            _ => "<none>".to_string(),
        };
        let age = ds
            .metadata
            .creation_timestamp
            .map(|ts| format_duration(Utc::now().signed_duration_since(ts)))
            .unwrap_or_else(|| "<unknown>".to_string());
        if show_labels {
            println!(
                "{:<30} {:<9} {:<9} {:<7} {:<12} {:<11} {:<20} {:<10} {}",
                ds.metadata.name,
                desired,
                current,
                ready,
                updated,
                available,
                node_selector,
                age,
                format_labels(&ds.metadata.labels)
            );
        } else {
            println!(
                "{:<30} {:<9} {:<9} {:<7} {:<12} {:<11} {:<20} {:<10}",
                ds.metadata.name, desired, current, ready, updated, available, node_selector, age
            );
        }
    }
}

pub fn print_nodes(nodes: &[Node], no_headers: bool, show_labels: bool) {
    if !no_headers {
        if show_labels {
            println!("{:<30} {:<15} LABELS", "NAME", "STATUS");
        } else {
            println!("{:<30} {:<15}", "NAME", "STATUS");
        }
    }
    for node in nodes {
        let status = node
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .and_then(|c| c.iter().find(|cond| cond.condition_type == "Ready"))
            .map(|c| c.status.as_str())
            .unwrap_or("Unknown");
        if show_labels {
            println!(
                "{:<30} {:<15} {}",
                node.metadata.name,
                status,
                format_labels(&node.metadata.labels)
            );
        } else {
            println!("{:<30} {:<15}", node.metadata.name, status);
        }
    }
}

pub fn print_namespaces(namespaces: &[Namespace], no_headers: bool, show_labels: bool) {
    if !no_headers {
        if show_labels {
            println!("{:<30} {:<15} LABELS", "NAME", "STATUS");
        } else {
            println!("{:<30} {:<15}", "NAME", "STATUS");
        }
    }
    for namespace in namespaces {
        let status = namespace
            .status
            .as_ref()
            .map(|s| format!("{:?}", s.phase))
            .unwrap_or_else(|| "Unknown".to_string());
        if show_labels {
            println!(
                "{:<30} {:<15} {}",
                namespace.metadata.name,
                status,
                format_labels(&namespace.metadata.labels)
            );
        } else {
            println!("{:<30} {:<15}", namespace.metadata.name, status);
        }
    }
}

pub fn print_pvs(pvs: &[PersistentVolume], no_headers: bool, _show_labels: bool) {
    if !no_headers {
        println!(
            "{:<30} {:<15} {:<20} {:<15}",
            "NAME", "CAPACITY", "ACCESS MODES", "STATUS"
        );
    }
    for pv in pvs {
        let capacity = pv
            .spec
            .capacity
            .get("storage")
            .map(|s| s.as_str())
            .unwrap_or("<none>");
        let access_modes = pv
            .spec
            .access_modes
            .iter()
            .map(|m| format!("{:?}", m))
            .collect::<Vec<_>>()
            .join(",");
        let status = pv
            .status
            .as_ref()
            .map(|s| format!("{:?}", s.phase))
            .unwrap_or_else(|| "Unknown".to_string());
        println!(
            "{:<30} {:<15} {:<20} {:<15}",
            pv.metadata.name, capacity, access_modes, status
        );
    }
}

pub fn print_pvcs(pvcs: &[PersistentVolumeClaim], no_headers: bool, _show_labels: bool) {
    if !no_headers {
        println!(
            "{:<30} {:<15} {:<20} {:<20} {:<15}",
            "NAME", "STATUS", "VOLUME", "CAPACITY", "ACCESS MODES"
        );
    }
    for pvc in pvcs {
        let status = pvc
            .status
            .as_ref()
            .map(|s| format!("{:?}", s.phase))
            .unwrap_or_else(|| "Unknown".to_string());
        let volume = pvc.spec.volume_name.as_deref().unwrap_or("<none>");
        let capacity = pvc
            .status
            .as_ref()
            .and_then(|s| s.capacity.as_ref())
            .and_then(|c| c.get("storage"))
            .map(|s| s.as_str())
            .unwrap_or("<none>");
        let access_modes = pvc
            .spec
            .access_modes
            .iter()
            .map(|m| format!("{:?}", m))
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "{:<30} {:<15} {:<20} {:<20} {:<15}",
            pvc.metadata.name, status, volume, capacity, access_modes
        );
    }
}

pub fn print_jobs(jobs: &[Job], no_headers: bool, _show_labels: bool) {
    if !no_headers {
        println!("{:<30} {:<15} {:<10}", "NAME", "COMPLETIONS", "AGE");
    }
    for job in jobs {
        let completions = job.spec.completions.unwrap_or(1);
        let succeeded = job.status.as_ref().and_then(|s| s.succeeded).unwrap_or(0);
        let age = job
            .metadata
            .creation_timestamp
            .map(|ts| format_duration(Utc::now().signed_duration_since(ts)))
            .unwrap_or_else(|| "<unknown>".to_string());
        println!(
            "{:<30} {:<15} {:<10}",
            job.metadata.name,
            format!("{}/{}", succeeded, completions),
            age
        );
    }
}

pub fn print_cronjobs(cronjobs: &[CronJob], no_headers: bool, _show_labels: bool) {
    if !no_headers {
        println!(
            "{:<30} {:<20} {:<10} {:<20} {:<10}",
            "NAME", "SCHEDULE", "SUSPEND", "ACTIVE", "LAST SCHEDULE"
        );
    }
    for cronjob in cronjobs {
        let schedule = &cronjob.spec.schedule;
        let suspend = cronjob.spec.suspend.unwrap_or(false);
        let active = cronjob.status.as_ref().map(|s| s.active.len()).unwrap_or(0);
        let last_schedule = cronjob
            .status
            .as_ref()
            .and_then(|s| s.last_schedule_time)
            .map(|ts| format_duration(Utc::now().signed_duration_since(ts)))
            .unwrap_or_else(|| "<none>".to_string());
        println!(
            "{:<30} {:<20} {:<10} {:<20} {:<10}",
            cronjob.metadata.name, schedule, suspend, active, last_schedule
        );
    }
}
