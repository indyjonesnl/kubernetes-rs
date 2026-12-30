use crate::commands::describe::events::human_duration;
use crate::commands::drain::enhance_list_error;
use crate::printers::custom_columns::escape_terminal;
use crate::printers::table::tab_format_remembering;
use anyhow::Result;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::io::Write;
use tokio::signal::unix::{signal, SignalKind};

/// List events in a namespace, optionally filtered by resource.
///
/// Equivalent to:
///   kubectl events
///   kubectl events --for pod/nginx
///   kubectl events -A
///   kubectl events --types=Warning
#[allow(clippy::too_many_arguments)]
pub async fn execute(
    client: &ApiClient,
    namespace: &str,
    all_namespaces: bool,
    for_object: Option<&str>,
    types: &[String],
    watch: bool,
    no_headers: bool,
    output: Option<&str>,
    show_managed_fields: bool,
) -> Result<()> {
    let ns_path = if all_namespaces {
        "/api/v1/events".to_string()
    } else {
        format!("/api/v1/namespaces/{}/events", namespace)
    };

    // `ToOptions`: `--for` is decoded, then the printer is built; `Validate`
    // checks the types after both.
    let selector = match for_object {
        Some(for_object) => for_selector(client, for_object).await?,
        None => None,
    };
    let printer = match output.filter(|o| !o.is_empty()) {
        Some(output) => Some(events_printer(output)?),
        None => None,
    };
    // A `StringSlice`: repeatable, comma-separated, and empty for "".
    let type_filters: Vec<String> = types
        .iter()
        .filter(|value| !value.is_empty())
        .flat_map(|value| value.split(','))
        .map(str::to_string)
        .collect();
    for t in &type_filters {
        if !t.eq_ignore_ascii_case("Normal") && !t.eq_ignore_ascii_case("Warning") {
            anyhow::bail!("valid --types are Normal or Warning");
        }
    }

    let field_selector = selector.clone().unwrap_or_default();
    let path = match selector {
        Some(selector) => format!(
            "{ns_path}?fieldSelector={}",
            super::cp::urlencoding::encode(&selector)
        ),
        None => ns_path,
    };

    if watch {
        let table = EventPrinter::new(no_headers, all_namespaces);
        return execute_watch(
            client,
            &path,
            &type_filters,
            table,
            printer,
            show_managed_fields,
        )
        .await;
    }

    let items = list_all_events(client, &path)
        .await
        .map_err(|e| enhance_list_error(e, "", &field_selector, "events"))?;

    // `filteredEventType`.
    let filtered: Vec<&Value> = items
        .iter()
        .filter(|event| of_type(event, &type_filters))
        .collect();

    if filtered.is_empty() {
        if all_namespaces {
            eprintln!("No events found.");
        } else {
            eprintln!("No events found in {} namespace.", namespace);
        }
        return Ok(());
    }

    // Sort events by lastTimestamp (or eventTime)
    let mut sorted: Vec<&Value> = filtered;
    sorted.sort_by_key(|e| event_time(e));

    match printer {
        // `Run` hands `PrintObj` the typed `EventList`, which `NamePrinter`
        // refuses ("list types are not supported by name printing",
        // cli-runtime/pkg/printers/name.go), and drops the error: nothing is
        // printed and the command succeeds.
        Some(super::get::OutputFormat::Name) => {}
        Some(format) => {
            let list = serde_json::json!({
                "apiVersion": "v1",
                "kind": "EventList",
                // An empty `ListMeta` is still written.
                "metadata": {},
                "items": sorted
                    .into_iter()
                    .map(|event| printed_event(listed_event(event), &format, show_managed_fields))
                    .collect::<Vec<_>>(),
            });
            print_obj(&list, &format);
        }
        None => {
            let mut table = EventPrinter::new(no_headers, all_namespaces);
            print!("{}", table.print(&sorted, Utc::now()));
        }
    }

    Ok(())
}

/// `PrintFlags.ToPrinter` of `events`: the JSON/YAML, name and template
/// printers, no human-readable one.
fn events_printer(output: &str) -> Result<super::get::OutputFormat> {
    let canonical = super::get::canonical_format(output);
    let (format, template) = canonical
        .split_once('=')
        .map_or((canonical.as_str(), None), |(f, t)| (f, Some(t)));
    let kyaml = super::get::kyaml_enabled();
    match format {
        "json" | "yaml" | "name" if template.is_none() => {}
        "kyaml" if kyaml && template.is_none() => {}
        "jsonpath" | "jsonpath-as-json" | "jsonpath-file" => {
            if template.is_none_or(str::is_empty) {
                anyhow::bail!("template format specified but no template given");
            }
        }
        _ if super::get::is_template_format(&canonical) => {}
        _ => {
            let kyaml = if kyaml { "kyaml," } else { "" };
            anyhow::bail!(
                "unable to match a printer suitable for the output format \"{output}\", allowed formats are: go-template,go-template-file,json,jsonpath,jsonpath-as-json,jsonpath-file,{kyaml}name,template,templatefile,yaml"
            );
        }
    }
    let printer = super::get::OutputFormat::from_str(&canonical)?.typed();
    // `JSONPathPrintFlags.ToPrinter` parses here, before anything is listed
    // (jsonpath_flags.go); later errors are dropped.
    if let super::get::OutputFormat::JsonPath(expr)
    | super::get::OutputFormat::JsonPathAsJson(expr) = &printer
    {
        crate::printers::jsonpath::JsonPath::new("out")
            .parse(expr)
            .map_err(|e| anyhow::anyhow!("error parsing jsonpath {expr}, {e}"))?;
    }
    Ok(printer)
}

/// `Run` types an item of the list only when its GroupVersionKind is empty as
/// a whole (`GroupVersionKind.Empty`, schema/group_version.go); a partial one
/// is kept, and `TypeMeta`'s empty fields are omitted.
fn listed_event(event: &Value) -> Value {
    let field = |name| event.get(name).and_then(Value::as_str).unwrap_or("");
    let (api_version, kind) = (field("apiVersion"), field("kind"));
    // `FromAPIVersionAndKind`: an `apiVersion` that does not parse
    // (`ParseGroupVersion`) leaves group and version empty.
    let no_group_version = matches!(api_version, "" | "/") || api_version.matches('/').count() > 1;
    if kind.is_empty() && no_group_version {
        return v1_event(event);
    }
    let absent = [("apiVersion", api_version), ("kind", kind)];
    let mut event = event.clone();
    if let Some(object) = event.as_object_mut() {
        for (name, value) in absent {
            if value.is_empty() {
                object.remove(name);
            }
        }
    }
    event
}

/// The event as a `v1.Event`. A watched one always is: the client's decoder
/// clears the GroupVersionKind (`WithoutVersionDecoder`, runtime/helper.go)
/// before `runWatch` sets it.
fn v1_event(event: &Value) -> Value {
    let mut event = event.clone();
    if let Some(object) = event.as_object_mut() {
        object.insert("apiVersion".into(), "v1".into());
        object.insert("kind".into(), "Event".into());
    }
    event
}

/// An event as `format` prints it: the JSON and YAML printers are wrapped in
/// `OmitManagedFieldsPrinter` unless `--show-managed-fields`
/// (json_yaml_flags.go `ToPrinter`).
fn printed_event(
    mut event: Value,
    format: &super::get::OutputFormat,
    show_managed_fields: bool,
) -> Value {
    use super::get::OutputFormat::{Json, Kyaml, KyamlTyped, Yaml};
    if !show_managed_fields && matches!(format, Json | Yaml | Kyaml | KyamlTyped) {
        super::diff::omit_managed_fields(&mut event);
    }
    event
}

/// `decodeResourceTypeName` and the selector of `EventsOptions.Run`
/// (events.go). The type is resolved either way, but `Run` selects only when
/// the name is not empty: `--for pod/` lists everything.
async fn for_selector(client: &ApiClient, for_object: &str) -> Result<Option<String>> {
    let segments: Vec<&str> = for_object.split('/').collect();
    let (resource, name) = match segments[..] {
        [_] => anyhow::bail!("--for must be in resource/name form"),
        [resource, name] => (resource, name),
        _ => anyhow::bail!("arguments in resource/name form may not have more than one slash"),
    };
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    let mapping = mapper
        .resolve_or_refresh(client, &resource.to_lowercase())
        .await
        .ok_or_else(|| anyhow::anyhow!("the server doesn't have a resource type \"{resource}\""))?;
    if name.is_empty() {
        return Ok(None);
    }
    let api_version = match mapping.group.as_str() {
        "" => mapping.version.clone(),
        group => format!("{group}/{}", mapping.version),
    };
    // `fields.EscapeValue`.
    let name = name
        .replace('\\', r"\\")
        .replace(',', r"\,")
        .replace('=', r"\=");
    Ok(Some(format!(
        "involvedObject.kind={},involvedObject.apiVersion={api_version},involvedObject.name={name}",
        mapping.kind
    )))
}

fn of_type(event: &Value, types: &[String]) -> bool {
    let event_type = event.get("type").and_then(Value::as_str).unwrap_or("");
    types.is_empty() || types.iter().any(|t| t.eq_ignore_ascii_case(event_type))
}

/// `runWatch` (events.go): the watch itself delivers the existing events, and
/// each is printed and flushed as it arrives.
async fn execute_watch(
    client: &ApiClient,
    path: &str,
    type_filters: &[String],
    mut table: EventPrinter,
    printer: Option<super::get::OutputFormat>,
    show_managed_fields: bool,
) -> Result<()> {
    let watch_path = format!("{}&watch=true", list_path(path, DEFAULT_CHUNK_SIZE, ""));
    let response = client
        .get_stream(&watch_path)
        .await
        .map_err(crate::ops::map_get_error)?;
    exit_on_termination_signal()?;
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::new();
    let mut printed = false;
    // `UntilWithoutRetry`'s error is dropped: the watch just ends.
    while let Some(Ok(chunk)) = stream.next().await {
        buffer.extend_from_slice(&chunk);
        while let Some(end) = buffer.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = buffer.drain(..=end).collect();
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            // What the decoder refuses ends the watch.
            let Some(watch_event) = decode_watch_event(&line) else {
                return Ok(());
            };
            if let Some(event) = watched_event(&watch_event).filter(|e| of_type(e, type_filters)) {
                print_watched_event(
                    event,
                    &mut table,
                    printer.as_ref(),
                    show_managed_fields,
                    &mut printed,
                );
            }
        }
    }
    Ok(())
}

/// `interrupt.New(nil, cancel)`, which `runWatch` runs the watch under: a
/// termination signal ends the process with status 1
/// (kubectl/pkg/util/interrupt/interrupt.go `Handler.Signal`).
fn exit_on_termination_signal() -> Result<()> {
    for kind in [
        SignalKind::hangup(),
        SignalKind::interrupt(),
        SignalKind::terminate(),
        SignalKind::quit(),
    ] {
        let mut signals = signal(kind)?;
        tokio::spawn(async move {
            if signals.recv().await.is_some() {
                std::process::exit(1);
            }
        });
    }
    Ok(())
}

/// `Decoder.Decode` (client-go/rest/watch/decoder.go): a watch event of a
/// known type. `StreamWatcher.receive` stops at anything else.
fn decode_watch_event(line: &[u8]) -> Option<Value> {
    let event: Value = serde_json::from_slice(line).ok()?;
    matches!(
        event.get("type")?.as_str()?,
        "ADDED" | "MODIFIED" | "DELETED" | "ERROR" | "BOOKMARK"
    )
    .then_some(event)
}

/// `runWatch`'s guard: deletions (events expire after an hour) and objects
/// that are not Events (a `Status`, a bookmark) are not printed.
fn watched_event(watch_event: &Value) -> Option<&Value> {
    let event_type = watch_event.get("type").and_then(Value::as_str)?;
    if event_type == "DELETED" {
        return None;
    }
    watch_event
        .get("object")
        .filter(|o| o.get("kind").and_then(Value::as_str).unwrap_or("Event") == "Event")
}

/// `runWatch`: every event goes through the selected printer, as a `v1.Event`,
/// and is flushed whatever the printer: a template need not end in a newline.
fn print_watched_event(
    event: &Value,
    table: &mut EventPrinter,
    printer: Option<&super::get::OutputFormat>,
    show_managed_fields: bool,
    printed: &mut bool,
) {
    match printer {
        None => print!("{}", table.print(&[event], Utc::now())),
        Some(format) => {
            // One `YAMLPrinter` separates its documents (`printCount`, yaml.go).
            if std::mem::replace(printed, true) && matches!(format, super::get::OutputFormat::Yaml)
            {
                println!("---");
            }
            print_obj(
                &printed_event(v1_event(event), format, show_managed_fields),
                format,
            );
        }
    }
    // `w.Flush()`, whose error `runWatch` drops.
    let _ = std::io::stdout().flush();
}

/// `Run` and `runWatch` drop `PrintObj`'s error (events.go): a template that
/// fails to execute leaves what its printer wrote, and the command goes on.
fn print_obj(object: &Value, format: &super::get::OutputFormat) {
    if matches!(format, super::get::OutputFormat::Json) {
        if let Ok(json) = indented_json(object) {
            println!("{json}");
        }
        return;
    }
    let _ = super::get::format_output(object, format);
}

/// `JSONPrinter.PrintObj` (printers/json.go): `MarshalIndent` with four spaces,
/// which also escapes what `encoding/json` escapes for HTML. Those characters
/// only occur inside strings.
fn indented_json(object: &Value) -> Result<String> {
    use serde::Serialize;
    let mut out = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
    object.serialize(&mut serde_json::Serializer::with_formatter(
        &mut out, formatter,
    ))?;
    let mut json = String::from_utf8(out)?;
    for c in ['<', '>', '&', '\u{2028}', '\u{2029}'] {
        json = json.replace(c, &format!("\\u{:04x}", u32::from(c)));
    }
    Ok(json)
}

/// `cmdutil.DefaultChunkSize` (`kubectl/pkg/cmd/util/helpers.go:55`).
pub const DEFAULT_CHUNK_SIZE: i64 = 500;

/// `with ListOptions{Limit, Continue}` as a query string appended to `path`.
pub fn list_path(path: &str, limit: i64, continue_token: &str) -> String {
    let sep = if path.contains('?') { '&' } else { '?' };
    let mut p = format!("{path}{sep}limit={limit}");
    if !continue_token.is_empty() {
        p.push_str("&continue=");
        p.push_str(&super::cp::urlencoding::encode(continue_token));
    }
    p
}

/// `EventsOptions.Run` list step (`events.go:228-258`): list with
/// `Limit: DefaultChunkSize` and follow `metadata.continue`
/// (`runtimeresource.FollowContinue`), concatenating all items.
async fn list_all_events(client: &ApiClient, path: &str) -> Result<Vec<Value>> {
    let mut items = Vec::new();
    let mut token = String::new();
    loop {
        let page: Value = client
            .get(&list_path(path, DEFAULT_CHUNK_SIZE, &token))
            .await
            .map_err(crate::ops::map_get_error)?;
        if let Some(a) = page.get("items").and_then(|i| i.as_array()) {
            items.extend(a.iter().cloned());
        }
        token = page
            .pointer("/metadata/continue")
            .and_then(|c| c.as_str())
            .unwrap_or("")
            .to_string();
        if token.is_empty() {
            return Ok(items);
        }
    }
}

fn parse_time(v: Option<&Value>) -> Option<DateTime<Utc>> {
    v.and_then(|t| t.as_str())
        .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.with_timezone(&Utc))
}

/// `eventTime` (`events.go:366`): `series.lastObservedTime` when a series
/// exists, else `lastTimestamp` when set, else `eventTime`.
pub fn event_time(event: &Value) -> DateTime<Utc> {
    let zero = DateTime::<Utc>::MIN_UTC;
    if let Some(series) = event.get("series").filter(|s| !s.is_null()) {
        return parse_time(series.get("lastObservedTime")).unwrap_or(zero);
    }
    if let Some(t) = parse_time(event.get("lastTimestamp")) {
        return t;
    }
    parse_time(event.get("eventTime")).unwrap_or(zero)
}

/// `translateTimestampSince` / `translateMicroTimestampSince`
/// (event_printer.go).
fn since(timestamp: Option<&Value>, now: DateTime<Utc>) -> String {
    match parse_time(timestamp) {
        Some(t) => human_duration(now - t),
        None => "<unknown>".to_string(),
    }
}

/// `getInterval` (event_printer.go).
pub fn interval(event: &Value, now: DateTime<Utc>) -> String {
    let first = match parse_time(event.get("eventTime")) {
        Some(t) => human_duration(now - t),
        None => since(event.get("firstTimestamp"), now),
    };
    let count = |v: &Value| v.get("count").and_then(Value::as_i64).unwrap_or(0);
    if let Some(series) = event.get("series").filter(|s| !s.is_null()) {
        let last = since(series.get("lastObservedTime"), now);
        format!("{last} (x{} over {first})", count(series))
    } else if count(event) > 1 {
        let last = since(event.get("lastTimestamp"), now);
        format!("{last} (x{} over {first})", count(event))
    } else {
        first
    }
}

/// `EventPrinter` (event_printer.go) on a `GetNewTabWriter`: every `print` is
/// one flush, the headings are written once and a column never narrows.
pub struct EventPrinter {
    headings: bool,
    all_namespaces: bool,
    widths: Vec<usize>,
}

impl EventPrinter {
    pub fn new(no_headers: bool, all_namespaces: bool) -> Self {
        Self {
            headings: !no_headers,
            all_namespaces,
            widths: Vec::new(),
        }
    }

    pub fn print(&mut self, events: &[&Value], now: DateTime<Utc>) -> String {
        let mut out = String::new();
        if std::mem::take(&mut self.headings) {
            if self.all_namespaces {
                out.push_str("NAMESPACE\t");
            }
            out.push_str("LAST SEEN\tTYPE\tREASON\tOBJECT\tMESSAGE\n");
        }
        for event in events {
            let field = |pointer: &str| {
                let value = event.pointer(pointer).and_then(Value::as_str);
                escape_terminal(value.unwrap_or(""))
            };
            if self.all_namespaces {
                out.push_str(&field("/metadata/namespace"));
                out.push('\t');
            }
            let message = event.get("message").and_then(Value::as_str).unwrap_or("");
            out.push_str(&format!(
                "{}\t{}\t{}\t{}/{}\t{}\n",
                interval(event, now),
                field("/type"),
                field("/reason"),
                field("/involvedObject/kind"),
                field("/involvedObject/name"),
                escape_terminal(message.trim()),
            ));
        }
        tab_format_remembering(&out, &mut self.widths)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_listed_event_is_typed_only_when_its_gvk_is_empty() {
        let v1 = json!({"apiVersion": "v1", "kind": "Event"});
        for empty in [
            json!({}),
            json!({"apiVersion": "", "kind": ""}),
            json!({"apiVersion": null, "kind": null}),
            json!({"apiVersion": "a/b/c"}),
        ] {
            assert_eq!(listed_event(&empty), v1, "{empty}");
        }
        for (partial, printed) in [
            (
                json!({"kind": "Event", "apiVersion": ""}),
                json!({"kind": "Event"}),
            ),
            (
                json!({"apiVersion": "v1", "kind": ""}),
                json!({"apiVersion": "v1"}),
            ),
        ] {
            assert_eq!(listed_event(&partial), printed, "{partial}");
        }
    }
}
