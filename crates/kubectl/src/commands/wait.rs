use crate::discovery::{ResourceMapping, RestMapper};
use crate::ops::{
    build_path, label_selector_query, list_value, resource_label, value_name, value_namespace,
};
use crate::printers::custom_columns::relaxed_json_path_expression;
use crate::printers::jsonpath::JsonPath;
use anyhow::Result;
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::Value;
use std::time::{Duration, Instant};

/// Seconds-resolution poll interval. Upstream waits on a field-selected
/// list+watch (`getObjAndCheckCondition`, `IsDeleted`); we poll GET at the
/// cadence the `create` branch of `RunWait` itself uses (500ms).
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

/// One resolved wait target (`resource.Info`).
struct Target {
    mapping: ResourceMapping,
    namespace: String,
    name: String,
}

/// Options for [`execute`] (`WaitFlags`, wait.go:84).
pub struct WaitArgs<'a> {
    pub resources: &'a [String],
    /// `--for`
    pub for_condition: &'a str,
    pub namespace: &'a str,
    pub all_namespaces: bool,
    /// `--all`: select every object of the type.
    pub all: bool,
    pub timeout: &'a str,
    pub selector: Option<&'a str>,
    /// `-o` (`PrintFlags`): empty is the default "condition met" name printer.
    pub output: &'a str,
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
    if args.for_condition.is_empty() {
        anyhow::bail!("--for must be specified");
    }
    let cond = parse_for(args.for_condition)?;
    let timeout = parse_duration(args.timeout)?;
    let deadline = Instant::now() + timeout;
    let overall_deadline = deadline;
    let mut mapper = RestMapper::from_server(client).await?;
    let (want_type, names) = split_args(args.resources)?;
    // `LabelSelectorParam` trims and ignores an empty selector (builder.go:494-497).
    let selector = args.selector.map(str::trim).filter(|s| !s.is_empty());
    // ... and errors after `SelectAllParam` (builder.go:498-500).
    if let (true, Some(sel)) = (args.all, selector) {
        anyhow::bail!(
            "found non-empty label selector \"{sel}\" with previously set 'all' parameter. "
        );
    }

    let is_delete = matches!(cond, WaitFor::Delete);
    let mut targets: Vec<Target> = Vec::new();
    // `create` polls the whole finder (every requested type) and proceeds as
    // soon as it finds anything (wait.go RunWait, `foundResource`).
    'discover: loop {
        targets.clear();
        let mut polled_collection = false;
        for (rtype, name) in want_type_names(&want_type, &names) {
            let m = mapper
                .resolve_or_refresh(client, &rtype)
                .await
                .ok_or_else(|| {
                    anyhow::anyhow!("the server doesn't have a resource type \"{rtype}\"")
                })?;
            let ns = if args.all_namespaces {
                None
            } else {
                Some(args.namespace)
            };
            match name {
                Some(n) => {
                    // `visitBySelector` (builder.go:906-912): names and
                    // selectors/--all are exclusive.
                    if selector.is_some() {
                        anyhow::bail!("name cannot be provided when a selector is specified");
                    }
                    if args.all {
                        anyhow::bail!(
                        "selectors and the all flag cannot be used when passing resource/name arguments"
                    );
                    }
                    // `Builder.resourceTuples` (cli-runtime resource/builder.go
                    // :1028-1038): a namespaced resource named under `-A` has no
                    // namespace to be retrieved from.
                    if m.namespaced && args.all_namespaces {
                        anyhow::bail!(
                            "a resource cannot be retrieved by name across all namespaces"
                        );
                    }
                    targets.push(Target {
                        mapping: m.clone(),
                        namespace: args.namespace.to_string(),
                        name: n,
                    });
                }
                None => {
                    if !args.all && selector.is_none() {
                        anyhow::bail!("resource(s) were provided, but no name was specified");
                    }
                    polled_collection = true;
                    let q = label_selector_query(selector);
                    let items = list_value(client, m, ns, args.all_namespaces, &q).await?;
                    for it in &items {
                        if let Some(n) = value_name(it) {
                            targets.push(Target {
                                mapping: m.clone(),
                                namespace: value_namespace(it)
                                    .unwrap_or_else(|| args.namespace.to_string()),
                                name: n,
                            });
                        }
                    }
                }
            }
        }
        if matches!(cond, WaitFor::Create) && polled_collection && targets.is_empty() {
            if Instant::now() >= deadline {
                anyhow::bail!("timed out waiting for the condition");
            }
            // The context deadline bounds the poll; never sleep past it.
            tokio::time::sleep(
                POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
            continue 'discover;
        }
        break;
    }
    if targets.is_empty() && !is_delete {
        anyhow::bail!("no matching resources found");
    }

    let jp = match &cond {
        WaitFor::JsonPath { expr, .. } => Some(new_jsonpath_parser(expr)?),
        _ => None,
    };

    for t in &targets {
        let label = resource_label(&t.mapping, &t.name);
        let timed_out = || {
            anyhow::anyhow!(
                "timed out waiting for the condition on {}/{}",
                t.mapping.plural,
                t.name
            )
        };
        let mut first = true;
        // `RunWait` creates ONE `ContextWithOptionalTimeout(o.Timeout)` that
        // bounds every condition func (the per-object `endTime` in
        // condition.go/delete.go is always later than it): one overall
        // deadline for all targets.
        let deadline = overall_deadline;
        // The watch in `IsDeleted` (delete.go) is on the object that existed
        // at the start and ends on its Deleted event; a same-name replacement
        // is a different UID. Polling emulates that by pinning the first UID.
        let mut seen_uid: Option<String> = None;
        let mut last_obj: Option<Value> = None;
        loop {
            let got = fetch(client, t).await;
            if let Ok(o) = &got {
                last_obj = Some(o.clone());
            }
            if matches!(cond, WaitFor::Delete) {
                if let Ok(o) = &got {
                    let uid = o.pointer("/metadata/uid").and_then(Value::as_str);
                    match (&seen_uid, uid) {
                        (None, Some(u)) => seen_uid = Some(u.to_string()),
                        (Some(old), Some(u)) if old != u => break,
                        _ => {}
                    }
                }
            }
            match (&cond, got) {
                (WaitFor::Delete, Err(GetError::NotFound(_))) => break,
                (WaitFor::Delete, Err(GetError::Other(e))) => return Err(e),
                (WaitFor::Delete, Ok(_)) => {}
                (WaitFor::Create, Ok(_)) => break,
                (WaitFor::Create, Err(GetError::NotFound(_))) => {}
                (_, Err(GetError::NotFound(status))) => {
                    // preconditionFunc: the object disappeared. Render the
                    // server's Status message (#4756) via `map_get_error`.
                    return Err(crate::ops::map_get_error(GetError::NotFound(status)));
                }
                (_, Err(GetError::Other(e))) => return Err(e),
                (WaitFor::Condition { name, status }, Ok(o)) => {
                    if check_named_condition(&o, name, status) {
                        break;
                    }
                }
                (WaitFor::JsonPath { value, .. }, Ok(o)) => {
                    let j = jp.as_ref().expect("jsonpath parsed above");
                    if check_jsonpath(j, &o, value.as_deref())? {
                        break;
                    }
                }
            }
            if first && timeout.is_zero() {
                anyhow::bail!("condition not met for {label}");
            }
            first = false;
            if Instant::now() >= deadline {
                return Err(timed_out());
            }
            tokio::time::sleep(
                POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
        match (&last_obj, args.output.is_empty()) {
            (Some(o), false) => print!(
                "{}",
                super::create_common::print_obj_with_operation(o, args.output, "condition met")?
            ),
            _ => println!("{label} condition met"),
        }
    }
    Ok(())
}

async fn fetch(client: &ApiClient, t: &Target) -> Result<Value, GetError> {
    let path = build_path(&t.mapping, Some(&t.namespace), Some(&t.name));
    client.get::<Value>(&path).await
}

/// Split positional args into the `TYPE` and optional NAMEs
/// (`ResourceTypeOrNameArgs`): `type/name type/name2` or `type name...`.
fn split_args(args: &[String]) -> Result<(Vec<String>, Vec<String>)> {
    if args.is_empty() {
        anyhow::bail!("You must provide one or more resources by argument or filename.");
    }
    // `SplitResourceArgument` (builder.go:1203): comma-separated types,
    // de-duplicated in order.
    let split_types = |arg: &str| -> Vec<String> {
        let mut types: Vec<String> = Vec::new();
        for t in arg.split(',') {
            if !types.iter().any(|x| x == t) {
                types.push(t.to_string());
            }
        }
        types
    };
    // `normalizeMultipleResourcesArgs` (builder.go:698): `a,b c d` -> `a/c a/d b/c b/d`.
    let mut args = args.to_vec();
    if args.len() >= 2 {
        let types = split_types(&args[0]);
        if types.len() > 1 {
            let names = args[1..].to_vec();
            args = types
                .iter()
                .flat_map(|t| names.iter().map(move |n| format!("{t}/{n}")))
                .collect();
        }
    }
    // `hasCombinedTypeArgs` (builder.go:674).
    let slashes = args.iter().filter(|a| a.contains('/')).count();
    if slashes > 0 && slashes != args.len() {
        anyhow::bail!(
            "there is no need to specify a resource type as a separate argument when passing arguments in resource/name form (e.g. 'kubectl get resource/<resource_name>' instead of 'kubectl get resource resource/<resource_name>'"
        );
    }
    if slashes > 0 {
        // `splitResourceTypeName` (builder.go:719).
        for a in &args {
            let seg: Vec<&str> = a.split('/').collect();
            if seg.len() != 2 {
                anyhow::bail!("arguments in resource/name form may not have more than one slash");
            }
            if seg[0].is_empty() || seg[1].is_empty() || split_types(seg[0]).len() != 1 {
                anyhow::bail!(
                    "arguments in resource/name form must have a single resource and name"
                );
            }
        }
        return Ok((args, Vec::new()));
    }
    Ok((split_types(&args[0]), args[1..].to_vec()))
}

fn want_type_names(types: &[String], names: &[String]) -> Vec<(String, Option<String>)> {
    if names.is_empty() {
        types
            .iter()
            .map(|t| match t.split_once('/') {
                Some((r, n)) => (r.to_string(), Some(n.to_string())),
                None => (t.clone(), None),
            })
            .collect()
    } else {
        names
            .iter()
            .map(|n| (types[0].clone(), Some(n.clone())))
            .collect()
    }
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
    fn split_args_follows_resource_builder() {
        let a = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let (t, n) = split_args(&a(&["pods,services,pods"])).unwrap();
        assert_eq!(t, a(&["pods", "services"]));
        assert!(n.is_empty());
        // normalizeMultipleResourcesArgs: cartesian product of types and names.
        let (t, n) = split_args(&a(&["pods,services", "x", "y"])).unwrap();
        assert_eq!(t, a(&["pods/x", "pods/y", "services/x", "services/y"]));
        assert!(n.is_empty());
        let (t, n) = split_args(&a(&["pods", "x", "y"])).unwrap();
        assert_eq!((t, n), (a(&["pods"]), a(&["x", "y"])));
        // hasCombinedTypeArgs / splitResourceTypeName errors.
        assert!(split_args(&a(&["pods", "pods/x"])).is_err());
        assert!(split_args(&a(&["pods/x/y"])).is_err());
        assert!(split_args(&a(&["pods/"])).is_err());
        assert!(split_args(&a(&["/x"])).is_err());
        assert!(split_args(&a(&["pods,services/x"])).is_err());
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
