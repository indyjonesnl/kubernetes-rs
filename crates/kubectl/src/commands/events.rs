use crate::commands::describe::events::human_duration;
use crate::printers::custom_columns::escape_terminal;
use crate::printers::table::tab_format;
use anyhow::Result;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::io::Write;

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
    types: Option<&str>,
    watch: bool,
    no_headers: bool,
    output: Option<&str>,
) -> Result<()> {
    let canonical = output.map(super::get::canonical_format);
    let output = canonical.as_deref();
    let ns_path = if all_namespaces {
        "/api/v1/events".to_string()
    } else {
        format!("/api/v1/namespaces/{}/events", namespace)
    };

    // Parse type filters
    let type_filters: Vec<String> = types
        .map(|t| t.split(',').map(|s| s.trim().to_string()).collect())
        .unwrap_or_default();

    // Validate type filters
    for t in &type_filters {
        if !t.eq_ignore_ascii_case("Normal") && !t.eq_ignore_ascii_case("Warning") {
            anyhow::bail!("valid --types are Normal or Warning");
        }
    }

    let selector = match for_object {
        Some(for_object) => for_selector(client, for_object).await?,
        None => None,
    };
    let path = match selector {
        Some(selector) => format!(
            "{ns_path}?fieldSelector={}",
            super::cp::urlencoding::encode(&selector)
        ),
        None => ns_path,
    };

    if watch {
        // `ToPrinter` (events.go `ToOptions`) fails before anything is listed.
        let printer = output
            .filter(|o| {
                matches!(*o, "json" | "yaml")
                    || (*o == "kyaml" && super::get::kyaml_enabled())
                    || super::get::is_template_format(o)
            })
            .map(super::get::OutputFormat::from_str)
            .transpose()?
            .map(super::get::OutputFormat::typed);
        let printer_table = EventPrinter::new(no_headers, all_namespaces);
        return execute_watch(client, &path, &type_filters, printer_table, printer).await;
    }

    let items = list_all_events(client, &path).await?;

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

    match output {
        Some("json") => {
            let output_list = serde_json::json!({
                "apiVersion": "v1",
                "kind": "EventList",
                "items": sorted,
            });
            println!("{}", serde_json::to_string_pretty(&output_list)?);
        }
        Some("yaml") => {
            let output_list = serde_json::json!({
                "apiVersion": "v1",
                "kind": "EventList",
                "items": sorted,
            });
            print!("{}", crate::printers::go_yaml::marshal(&output_list)?);
        }
        Some(o)
            if (o == "kyaml" && super::get::kyaml_enabled())
                || super::get::is_template_format(o) =>
        {
            let output_list = serde_json::json!({
                "apiVersion": "v1",
                "kind": "EventList",
                "items": sorted,
            });
            let format = super::get::OutputFormat::from_str(o)?.typed();
            super::get::format_output(&output_list, &format)?;
        }
        _ => {
            let mut table = EventPrinter::new(no_headers, all_namespaces);
            print!("{}", table.print(&sorted, Utc::now()));
        }
    }

    Ok(())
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
) -> Result<()> {
    let watch_path = format!("{}&watch=true", list_path(path, DEFAULT_CHUNK_SIZE, ""));
    let response = client
        .get_stream(&watch_path)
        .await
        .map_err(crate::ops::map_get_error)?;
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::new();
    // `UntilWithoutRetry`'s error is dropped: the watch just ends.
    while let Some(Ok(chunk)) = stream.next().await {
        buffer.extend_from_slice(&chunk);
        while let Some(end) = buffer.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = buffer.drain(..=end).collect();
            let Ok(watch_event) = serde_json::from_slice::<Value>(&line) else {
                continue;
            };
            if let Some(event) = watched_event(&watch_event).filter(|e| of_type(e, type_filters)) {
                print_watched_event(event, &mut table, printer.as_ref())?;
            }
        }
    }
    Ok(())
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

/// `runWatch`: every event goes through the selected printer, as a `v1.Event`.
fn print_watched_event(
    event: &Value,
    table: &mut EventPrinter,
    printer: Option<&super::get::OutputFormat>,
) -> Result<()> {
    let Some(format) = printer else {
        print!("{}", table.print(&[event], Utc::now()));
        std::io::stdout().flush()?;
        return Ok(());
    };
    let mut event = event.clone();
    if let Some(object) = event.as_object_mut() {
        object.entry("apiVersion").or_insert_with(|| "v1".into());
        object.entry("kind").or_insert_with(|| "Event".into());
    }
    super::get::format_output(&event, format)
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
            .map_err(|e| anyhow::anyhow!("failed to list events: {}", e))?;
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
/// one flush, and the headings are written once.
pub struct EventPrinter {
    headings: bool,
    all_namespaces: bool,
}

impl EventPrinter {
    pub fn new(no_headers: bool, all_namespaces: bool) -> Self {
        Self {
            headings: !no_headers,
            all_namespaces,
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
        tab_format(&out)
    }
}
