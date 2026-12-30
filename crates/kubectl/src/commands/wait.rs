use crate::commands::get::{urlencoding, OutputFormat};
use crate::discovery::RestMapper;
use crate::ops::build_path;
use crate::printers::custom_columns::relaxed_json_path_expression;
use crate::printers::jsonpath::JsonPath;
use crate::resource_builder::{aggregate, build_targets, Selection, Target};
use anyhow::Result;
use kubernetes_rs_client::api_status::ApiStatusError;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_client::reflector::{ApiListWatch, Store};
use kubernetes_rs_client::watch::WatchEvent;
use kubernetes_rs_client::watch_until::{
    until_with_sync, Context as WaitContext, UntilError, WatchItem,
};
use serde_json::Value;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The poll of the `create` branch of `RunWait` (wait.go).
const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// A parsed `--for` expression (`conditionFuncFor`, wait.go:193).
#[derive(Debug)]
pub enum WaitFor {
    Delete,
    Create,
    /// `condition=<name>[=<value>]`
    Condition {
        name: String,
        status: String,
    },
    /// `jsonpath=<expr>[=<value>]` (`jsonPathValue == None` matches any value).
    JsonPath {
        expr: String,
        value: Option<String>,
    },
}

/// `conditionFuncFor` (wait.go:193-236).
pub fn parse_for(condition: &str) -> Result<WaitFor> {
    if equal_fold(condition, "delete") {
        return Ok(WaitFor::Delete);
    }
    if equal_fold(condition, "create") {
        return Ok(WaitFor::Create);
    }
    if let Some(rest) = condition.strip_prefix("condition=") {
        let (name, status) = match rest.split_once('=') {
            Some((n, v)) => (n, v),
            None => (rest, "true"),
        };
        return Ok(WaitFor::Condition {
            name: name.to_string(),
            status: status.to_string(),
        });
    }
    if let Some(input) = condition.strip_prefix("jsonpath=") {
        let (expr, value) = process_jsonpath_input(input)?;
        // newJSONPathParser: validate the expression up front.
        new_jsonpath_parser(&expr)?;
        return Ok(WaitFor::JsonPath { expr, value });
    }
    anyhow::bail!("unrecognized condition: {:?}", condition)
}

fn new_jsonpath_parser(expr: &str) -> Result<JsonPath> {
    if expr.is_empty() {
        anyhow::bail!("jsonpath expression cannot be empty");
    }
    let mut j = JsonPath::new("wait").allow_missing_keys(true);
    j.parse(expr).map_err(anyhow::Error::msg)?;
    Ok(j)
}

/// `processJSONPathInput` (wait.go:251).
fn process_jsonpath_input(input: &str) -> Result<(String, Option<String>)> {
    let parts = split_jsonpath_input(input);
    if parts.is_empty() || parts.len() > 2 {
        anyhow::bail!("jsonpath wait format must be --for=jsonpath='{{.status.readyReplicas}}'=3 or --for=jsonpath='{{.status.readyReplicas}}'");
    }
    let relaxed = relaxed_json_path_expression(&parts[0]).map_err(anyhow::Error::msg)?;
    if parts.len() == 1 {
        return Ok((relaxed, None));
    }
    let value = parts[1].trim_matches(|c| c == '\'' || c == '"').to_string();
    if value.is_empty() {
        anyhow::bail!("jsonpath wait has to have a value after equal sign, like --for=jsonpath='{{.status.readyReplicas}}'=3");
    }
    Ok((relaxed, Some(value)))
}

/// `splitJSONPathInput` (wait.go:272): split on a single `=`; `==` is kept.
pub fn split_jsonpath_input(input: &str) -> Vec<String> {
    let b = input.as_bytes();
    let mut out = Vec::new();
    let mut el: Vec<u8> = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'=' {
            if i + 1 < b.len() && b[i + 1] == b'=' {
                el.extend_from_slice(b"==");
                i += 2;
                continue;
            }
            out.push(String::from_utf8_lossy(&el).into_owned());
            el.clear();
            i += 1;
            continue;
        }
        el.push(b[i]);
        i += 1;
    }
    out.push(String::from_utf8_lossy(&el).into_owned());
    out
}

/// `getObservedGeneration` (condition.go).
fn observed_generation(obj: &Value, condition: &Value) -> Option<i64> {
    condition
        .get("observedGeneration")
        .and_then(Value::as_i64)
        .or_else(|| {
            obj.pointer("/status/observedGeneration")
                .and_then(Value::as_i64)
        })
}

/// `ConditionalWait.checkCondition` (condition.go): names and values compare
/// with Unicode simple case folding, and a condition whose observedGeneration
/// lags `metadata.generation` is not yet met.
pub fn check_named_condition(obj: &Value, name: &str, status: &str) -> bool {
    let Some(conds) = obj.pointer("/status/conditions").and_then(Value::as_array) else {
        return false;
    };
    for c in conds {
        let Some(t) = c.get("type").and_then(Value::as_str) else {
            continue;
        };
        if !equal_fold(t, name) {
            continue;
        }
        let Some(st) = c.get("status").and_then(Value::as_str) else {
            continue;
        };
        if let Some(generation) = obj.pointer("/metadata/generation").and_then(Value::as_i64) {
            if let Some(og) = observed_generation(obj, c) {
                if og < generation {
                    return false;
                }
            }
        }
        return equal_fold(st, status);
    }
    false
}

/// `JSONPathWait.checkCondition` (json.go).
pub fn check_jsonpath(j: &JsonPath, obj: &Value, want: Option<&str>) -> Result<bool> {
    let results = j.find_results(obj).map_err(anyhow::Error::msg)?;
    if results.is_empty() || results[0].is_empty() {
        return Ok(false);
    }
    if results.len() > 1 {
        anyhow::bail!("given jsonpath expression matches more than one list");
    }
    if results[0].len() > 1 {
        anyhow::bail!("given jsonpath expression matches more than one value");
    }
    let Some(want) = want else {
        return Ok(true);
    };
    let s = match &results[0][0] {
        Value::Object(_) | Value::Array(_) => {
            anyhow::bail!("jsonpath leads to a nested object or list which is not supported")
        }
        Value::String(s) => s.clone(),
        Value::Null => "<nil>".to_string(),
        Value::Number(n) if n.is_f64() => go_format_float(n.as_f64().unwrap_or(0.0)),
        other => other.to_string(),
    };
    Ok(s.trim() == want.trim())
}

/// Go `fmt.Sprintf("%v", float64)` = strconv 'g' with shortest precision:
/// `%e` form when the decimal exponent is < -4 or >= 6 (strconv/ftoa.go:
/// `if shortest { eprec = 6 }`), else plain decimal.
fn go_format_float(v: f64) -> String {
    if v == 0.0 {
        return if v.is_sign_negative() { "-0" } else { "0" }.to_string();
    }
    let e = format!("{v:e}"); // shortest digits, e.g. 1e6, 1.5e-7
    let Some((m, x)) = e.split_once('e') else {
        return e;
    };
    let exp: i32 = x.parse().unwrap_or(0);
    if (-4..6).contains(&exp) {
        return format!("{v}");
    }
    let (sign, digits) = match x.strip_prefix('-') {
        Some(d) => ('-', d),
        None => ('+', x),
    };
    format!("{m}e{sign}{digits:0>2}")
}

/// Options for [`execute`] (`WaitFlags`, wait.go:84).
pub struct WaitArgs<'a> {
    pub resources: &'a [String],
    /// `--for`
    pub for_condition: &'a str,
    pub namespace: &'a str,
    /// `--namespace` was given: manifests must not name another one.
    pub enforce_namespace: bool,
    /// `-f/--filename`.
    pub filenames: &'a [String],
    /// `-R/--recursive` for directories in `-f`; `wait` defaults it to true.
    pub recursive: bool,
    /// `--field-selector`.
    pub field_selector: Option<&'a str>,
    pub all_namespaces: bool,
    /// `--all`: select every object of the type.
    pub all: bool,
    pub timeout: &'a str,
    pub selector: Option<&'a str>,
    /// `-o` (`PrintFlags`): empty is the default "condition met" name printer.
    pub output: &'a str,
    /// `--show-managed-fields` (`JSONYamlPrintFlags`).
    pub show_managed_fields: bool,
}

/// `ToOptions` timeout rules: `--timeout` is a `DurationVar` (Go
/// `time.ParseDuration`); negative means one week, zero checks once.
pub fn parse_duration(timeout: &str) -> Result<Duration> {
    if timeout.is_empty() {
        return Ok(Duration::from_secs(30)); // flag default
    }
    let ns = kubernetes_rs_common::go_duration::parse_go_duration(timeout)
        .map_err(anyhow::Error::msg)?;
    if ns < 0 {
        return Ok(Duration::from_secs(168 * 3600));
    }
    Ok(Duration::from_nanos(ns as u64))
}

/// `strings.EqualFold`: Unicode simple case folding, per character.
fn equal_fold(a: &str, b: &str) -> bool {
    let mut x = a.chars();
    let mut y = b.chars();
    loop {
        match (x.next(), y.next()) {
            (None, None) => return true,
            (Some(c), Some(d)) => {
                if c == d {
                    continue;
                }
                let lc: Vec<char> = c.to_lowercase().collect();
                let ld: Vec<char> = d.to_lowercase().collect();
                let uc: Vec<char> = c.to_uppercase().collect();
                let ud: Vec<char> = d.to_uppercase().collect();
                if !((lc.len() == 1 && ld.len() == 1 && lc == ld)
                    || (uc.len() == 1 && ud.len() == 1 && uc == ud))
                {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

/// Wait for a specific condition on resources (`WaitOptions.RunWait`).
pub async fn execute(client: &ApiClient, args: &WaitArgs<'_>) -> Result<()> {
    // `WaitFlags.ToOptions` (wait.go): the printer, then the condition func,
    // so a bad `-o` never costs a wait.
    // `RunWait` prints with this same printer.
    let format = super::create_common::create_printer(args.output)?;
    // `YAMLPrinter.printCount` (printers/yaml.go) of that one printer.
    let mut printed = 0;
    let cond = parse_for(args.for_condition)?;
    let timeout = parse_duration(args.timeout)?;
    let deadline = Instant::now() + timeout;
    let mut mapper = RestMapper::from_server(client).await?;
    // `LabelSelectorParam` trims and ignores an empty selector (builder.go:494-497).
    let selector = args.selector.map(str::trim).filter(|s| !s.is_empty());

    let is_delete = matches!(cond, WaitFor::Delete);
    // `ResourceBuilderFlags.ToBuilder` (cli-runtime builder_flags.go) passes
    // `--all` only as `allowEmptySelector` to `ResourceTypeOrNameArgs`, never
    // to `SelectAllParam`: it applies to a lone type and nothing else, and
    // either selector may accompany it (builder.go:628-637).
    let lone_type = matches!(args.resources, [t] if !t.contains('/'));
    let selection = Selection {
        args: args.resources,
        namespace: args.namespace,
        enforce_namespace: args.enforce_namespace,
        filenames: args.filenames,
        recursive: args.recursive,
        selector,
        field_selector: args.field_selector,
        all: args.all && lone_type,
        all_namespaces: args.all_namespaces,
        ..Selection::default()
    };
    // `create` polls the whole finder until it finds anything (wait.go
    // RunWait, `foundResource`).
    let (targets, errs) = loop {
        let (targets, errs) = build_targets(client, &selection, &mut mapper).await?;
        if !(matches!(cond, WaitFor::Create) && targets.is_empty() && errs.is_empty()) {
            break (targets, errs);
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for the condition");
        }
        // The context deadline bounds the poll; never sleep past it.
        tokio::time::sleep(POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())))
            .await;
    };
    if targets.is_empty() && errs.is_empty() && !is_delete {
        anyhow::bail!("no matching resources found");
    }

    // `create` polls the whole finder until every object is there, then
    // visits (wait.go `RunWait`).
    if matches!(cond, WaitFor::Create) {
        for t in &targets {
            while let Err(e) = fetch(client, t).await {
                if let GetError::Other(e) = e {
                    return Err(e);
                }
                if Instant::now() >= deadline {
                    anyhow::bail!("timed out waiting for the condition");
                }
                tokio::time::sleep(
                    POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
                )
                .await;
            }
        }
    }

    let mut errs = errs;
    for t in &targets {
        // `RunWait` creates ONE `ContextWithOptionalTimeout(o.Timeout)` that
        // bounds every condition func: one overall deadline for all targets.
        match wait_for_target(client, t, &cond, timeout, deadline).await {
            Ok(Some(o)) => {
                let mut out = Vec::new();
                if matches!(format, Some(OutputFormat::Yaml)) && printed > 0 {
                    out.extend_from_slice(b"---\n");
                }
                printed += 1;
                // `RunWait` drops `PrintObj`'s error; what was written stays.
                let _ = super::patch::print_object(
                    &mut out,
                    format.as_ref(),
                    o,
                    "condition met",
                    "none",
                    args.show_managed_fields,
                );
                std::io::stdout().write_all(&out)?;
            }
            Ok(None) => {}
            Err(e) => errs.push(e),
        }
    }
    // `ContinueOnError`.
    aggregate(errs).map_or(Ok(()), Err)
}

async fn fetch(client: &ApiClient, t: &Target) -> Result<Value, GetError> {
    let path = build_path(&t.mapping, Some(&t.namespace), Some(&t.name));
    client.get::<Value>(&path).await
}

/// One visit of `RunWait`: the builder's latest GET (`WithLatest`), then the
/// condition func. `Ok(None)` prints nothing.
async fn wait_for_target(
    client: &ApiClient,
    t: &Target,
    cond: &WaitFor,
    timeout: Duration,
    deadline: Instant,
) -> Result<Option<Value>> {
    let latest = match fetch(client, t).await {
        Ok(o) => o,
        // `visitor.IgnoreErrors(apierrors.IsNotFound)` for `delete`.
        Err(GetError::NotFound(_)) if matches!(cond, WaitFor::Delete) => return Ok(None),
        Err(e) => return Err(crate::ops::map_get_error(e)),
    };
    // `info.ObjectName()` (cli-runtime resource/visitor.go).
    let object_name = format!("{}/{}", t.mapping.plural, t.name);
    match cond {
        // `IsCreated` (create.go).
        WaitFor::Create => Ok(Some(latest)),
        // `IsDeleted` (delete.go); `wait` has no UIDMap.
        WaitFor::Delete if timeout.is_zero() => match fetch(client, t).await {
            Err(GetError::NotFound(_)) => Ok(Some(latest)),
            Err(GetError::Other(e)) => Err(e),
            Ok(_) => anyhow::bail!("condition not met for {object_name}"),
        },
        WaitFor::Delete => {
            let path = build_path(&t.mapping, Some(&t.namespace), Some(&t.name));
            let found =
                super::delete::wait_for_deletion_until(client, &path, None, deadline).await?;
            Ok(Some(found.unwrap_or(latest)))
        }
        WaitFor::Condition { name, status } => {
            let (name, status) = (name.clone(), status.clone());
            let check = move |o: &Value| Ok(check_named_condition(o, &name, &status));
            get_obj_and_check(client, t, check, timeout, deadline)
                .await
                .map(Some)
        }
        WaitFor::JsonPath { expr, value } => {
            let j = new_jsonpath_parser(expr)?;
            let value = value.clone();
            let check = move |o: &Value| check_jsonpath(&j, o, value.as_deref());
            get_obj_and_check(client, t, check, timeout, deadline)
                .await
                .map(Some)
        }
    }
}

/// `getObjAndCheckCondition` (condition.go): list the object by name, then
/// watch it until `check` holds. A zero timeout GETs and checks once.
async fn get_obj_and_check(
    client: &ApiClient,
    t: &Target,
    check: impl Fn(&Value) -> Result<bool> + Send + 'static,
    timeout: Duration,
    deadline: Instant,
) -> Result<Value> {
    let object_name = format!("{}/{}", t.mapping.plural, t.name);
    if timeout.is_zero() {
        let o = fetch(client, t).await.map_err(crate::ops::map_get_error)?;
        if !check(&o)? {
            anyhow::bail!("condition not met for {object_name}");
        }
        return Ok(o);
    }
    let timed_out = || anyhow::anyhow!("timed out waiting for the condition on {object_name}");
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(timed_out());
    }

    // `fields.OneTermEqualSelector("metadata.name", info.Name)` on list and watch.
    let lw = ApiListWatch::new(
        Arc::new(client.shared()),
        format!(
            "{}?fieldSelector=metadata.name%3D{}",
            build_path(&t.mapping, Some(&t.namespace), None),
            urlencoding::encode(&t.name)
        ),
    );
    // `preconditionFunc`: the object may have gone since the builder's GET.
    let group_resource = if t.mapping.group.is_empty() {
        t.mapping.plural.clone()
    } else {
        format!("{}.{}", t.mapping.plural, t.mapping.group)
    };
    let gone = crate::ops::map_get_error(GetError::NotFound(ApiStatusError {
        code: 404,
        reason: "NotFound".to_string(),
        message: format!(
            "Error from server (NotFound): {group_resource} \"{}\" not found",
            t.name
        ),
        retry_after_seconds: None,
        causes: Vec::new(),
        cause_messages: Vec::new(),
        details: None,
    }));
    let wanted = t.name.clone();
    let precondition = Box::new(move |store: &Store<Value>| {
        if store.get_arc(&wanted).is_none() {
            return Err(gone);
        }
        Ok(false)
    });
    let met = Arc::new(Mutex::new(None));
    let found = Arc::clone(&met);
    // `isConditionMet`: a Deleted event keeps waiting.
    let condition = Box::new(move |item: &WatchItem<Value>| match item {
        Ok(WatchEvent::Added(o) | WatchEvent::Modified(o)) => {
            let ok = check(o)?;
            if ok {
                *found.lock().unwrap() = Some(o.clone());
            }
            Ok(ok)
        }
        _ => Ok(false),
    });
    let (_, result) = until_with_sync(
        WaitContext::background().with_timeout(remaining),
        Arc::new(lw),
        // One namespace and one name are listed, so the name is the key.
        |o: &Value| crate::ops::value_name(o).unwrap_or_default(),
        Some(precondition),
        vec![condition],
    )
    .await;
    match result {
        Ok(()) => {}
        Err(UntilError::Interrupted) => return Err(timed_out()),
        Err(UntilError::Condition(e)) => return Err(e),
        Err(e) => return Err(e.into()),
    }
    let mut o = met.lock().unwrap().take().unwrap_or_default();
    // The dynamic client's list items carry their type; the server omits it.
    if let Some(map) = o.as_object_mut() {
        let api_version = if t.mapping.group.is_empty() {
            t.mapping.version.clone()
        } else {
            format!("{}/{}", t.mapping.group, t.mapping.version)
        };
        map.entry("apiVersion").or_insert(api_version.into());
        map.entry("kind").or_insert(t.mapping.kind.clone().into());
    }
    Ok(o)
}

pub fn parse_resource_type(resource_type: &str) -> Result<(&str, &str)> {
    Ok(match resource_type {
        "pod" | "pods" => ("api/v1", "pods"),
        "service" | "services" | "svc" => ("api/v1", "services"),
        "deployment" | "deployments" | "deploy" => ("apis/apps/v1", "deployments"),
        "daemonset" | "daemonsets" | "ds" => ("apis/apps/v1", "daemonsets"),
        "statefulset" | "statefulsets" | "sts" => ("apis/apps/v1", "statefulsets"),
        "replicaset" | "replicasets" | "rs" => ("apis/apps/v1", "replicasets"),
        "job" | "jobs" => ("apis/batch/v1", "jobs"),
        _ => anyhow::bail!("Unsupported resource type: {}", resource_type),
    })
}

pub fn parse_condition(condition: &str) -> (&str, &str) {
    // Parse "condition=Type=Status" or "condition=Type" or just "Type"
    if let Some(rest) = condition.strip_prefix("condition=") {
        if let Some((typ, status)) = rest.split_once('=') {
            (typ, status)
        } else {
            (rest, "True")
        }
    } else {
        (condition, "True")
    }
}

pub fn check_condition(
    resource: &Value,
    condition_type: &str,
    expected_status: &str,
) -> Result<bool> {
    // Check status.conditions array
    if let Some(conditions) = resource
        .get("status")
        .and_then(|s| s.get("conditions"))
        .and_then(|c| c.as_array())
    {
        for cond in conditions {
            if let Some(typ) = cond.get("type").and_then(|t| t.as_str()) {
                if typ == condition_type {
                    if let Some(status) = cond.get("status").and_then(|s| s.as_str()) {
                        return Ok(status == expected_status);
                    }
                }
            }
        }
    }
    Ok(false)
}

#[cfg(test)]
mod timeout_fold_tests {
    use super::*;

    #[test]
    fn negative_timeout_parses_first() {
        assert_eq!(
            parse_duration("-5s").unwrap(),
            Duration::from_secs(168 * 3600)
        );
        assert!(parse_duration("-abc").is_err());
        assert_eq!(parse_duration("1h30m").unwrap(), Duration::from_secs(5400));
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("1.5s").unwrap(), Duration::from_millis(1500));
        assert!(parse_duration("-").is_err());
        assert!(parse_duration("-0s").unwrap().is_zero());
        assert!(parse_duration("0s").unwrap().is_zero());
    }

    #[test]
    fn jsonpath_nested_value_needs_no_comparison() {
        let o = serde_json::json!({"status":{"ingress":[{"ip":"1.2.3.4"}],"obj":{"a":1}}});
        let list = new_jsonpath_parser("{.status.ingress}").unwrap();
        let obj = new_jsonpath_parser("{.status.obj}").unwrap();
        let missing = new_jsonpath_parser("{.status.nope}").unwrap();
        // json.go: matchAnyValue returns before stringifying the result.
        assert!(check_jsonpath(&list, &o, None).unwrap());
        assert!(check_jsonpath(&obj, &o, None).unwrap());
        assert!(!check_jsonpath(&missing, &o, None).unwrap());
        // With an expected value a nested result is an error.
        assert!(check_jsonpath(&list, &o, Some("x")).is_err());
        assert!(check_jsonpath(&obj, &o, Some("x")).is_err());
    }

    #[test]
    fn go_float_formatting() {
        assert_eq!(go_format_float(1.0), "1");
        assert_eq!(go_format_float(-0.0), "-0");
        assert_eq!(go_format_float(0.0), "0");
        assert_eq!(go_format_float(1.5), "1.5");
        assert_eq!(go_format_float(-2.0), "-2");
        assert_eq!(go_format_float(1e21), "1e+21");
        assert_eq!(go_format_float(1.5e-7), "1.5e-07");
        assert_eq!(go_format_float(123456789.0), "1.23456789e+08");
        assert_eq!(go_format_float(0.0001), "0.0001");
        assert_eq!(go_format_float(0.00001), "1e-05");
        assert_eq!(go_format_float(100000.0), "100000");
        assert_eq!(go_format_float(1000000.0), "1e+06");
    }

    #[test]
    fn equal_fold_is_simple_case_folding() {
        assert!(equal_fold("True", "tRUE"));
        assert!(equal_fold("Delete", "DELETE"));
        assert!(equal_fold("K", "\u{212A}")); // Kelvin sign folds to k
        assert!(!equal_fold("ß", "SS"));
        assert!(!equal_fold("a", "ab"));
    }
}
