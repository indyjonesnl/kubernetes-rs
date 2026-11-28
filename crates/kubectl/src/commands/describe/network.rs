//! `kubectl describe` for Ingress, IngressClass, NetworkPolicy, Endpoints and
//! EndpointSlice.
//!
//! Ported from `staging/src/k8s.io/kubectl/pkg/describe/describe.go`:
//! `describeIngressV1` (:2668) with `describeBackendV1` (:2631),
//! `describeIngressTLSV1` (:2720), `ingressLoadBalancerStatusStringerV1`
//! (:5343), `serviceBackendStringer` (:5307), `formatEndpointSlices` (:5211);
//! `describeIngressClassV1` (:2747); `describeNetworkPolicy` (:4343) with
//! `describeNetworkPolicySpec`, `printNetworkPolicySpecIngressFrom` and
//! `printNetworkPolicySpecEgressTo` (:4356-4490), `policyTypesToString`
//! (:4757); `describeEndpoints` (:3074); `describeEndpointSliceV1` (:3149).
//! Each takes the already-fetched object; `events` is `None` when events were
//! not requested (`DescriberSettings.ShowEvents`). Registration in `execute`
//! is the wiring task (kubectl-P1-16).
//!
//! Deviation, documented: `NetworkPolicy` "Created on" prints Go's
//! `time.Time.String()` in UTC (`+0000 UTC`); Go prints the local zone.

use super::events::{
    describe_events_at, print_annotations_multiline, print_labels_multiline, PrefixWriter, LEVEL_0,
    LEVEL_1,
};
use super::workloads::format_label_selector;
use chrono::{DateTime, Utc};
use kubernetes_rs_common::resources::Event;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const LEVEL_2: usize = 2;
const LEVEL_3: usize = 3;

fn str_at<'a>(obj: &'a Value, ptr: &str) -> &'a str {
    obj.pointer(ptr).and_then(Value::as_str).unwrap_or("")
}

fn arr<'a>(obj: &'a Value, ptr: &str) -> &'a [Value] {
    obj.pointer(ptr)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn string_map(obj: &Value, ptr: &str) -> BTreeMap<String, String> {
    obj.pointer(ptr)
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                .collect()
        })
        .unwrap_or_default()
}

/// `fmt` of an `intstr.IntOrString` (`%s` / `%v`).
fn int_or_string(v: Option<&Value>) -> String {
    match v {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

fn join_strs(obj: &Value, ptr: &str, sep: &str) -> String {
    arr(obj, ptr)
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join(sep)
}

/// `net.JoinHostPort`.
fn join_host_port(host: &str, port: i64) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn events_block(w: &mut PrefixWriter, events: Option<&[Event]>, now: DateTime<Utc>) {
    if let Some(events) = events {
        describe_events_at(events, w, now);
    }
}

/// `serviceBackendStringer` (describe.go:5307-5319).
fn service_backend_string(svc: &Value) -> String {
    let number = svc
        .pointer("/port/number")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let port = if number != 0 {
        number.to_string()
    } else {
        str_at(svc, "/port/name").to_string()
    };
    format!("{}:{}", str_at(svc, "/name"), port)
}

/// `formatEndpointSlices` (describe.go:5211-5278). `ports` is the set of port
/// names to include; `None` includes every port (Go's nil set).
pub fn format_endpoint_slices(slices: &[Value], ports: Option<&BTreeSet<String>>) -> String {
    if slices.is_empty() {
        return "<none>".to_string();
    }
    const MAX: usize = 3;
    let mut list: Vec<String> = Vec::new();
    let mut more = false;
    let mut count: usize = 0;
    // `Conditions.Ready == nil || *Ready`: nil means unknown, treated ready.
    let is_ready = |ep: &Value| {
        ep.pointer("/conditions/ready")
            .and_then(Value::as_bool)
            .unwrap_or(true)
    };
    let first_addr = |ep: &Value| str_at(ep, "/addresses/0").to_string();
    for slice in slices {
        let sports = arr(slice, "/ports");
        let eps = arr(slice, "/endpoints");
        if sports.is_empty() {
            // Headless services with no ports.
            for ep in eps {
                if list.len() == MAX {
                    more = true;
                }
                if !is_ready(ep) {
                    continue;
                }
                if !more {
                    list.push(first_addr(ep));
                }
                count += 1;
            }
        } else {
            for port in sports {
                let name = str_at(port, "/name");
                if ports.is_none_or(|p| p.contains(name)) {
                    for ep in eps {
                        if list.len() == MAX {
                            more = true;
                        }
                        if !is_ready(ep) {
                            continue;
                        }
                        if !more {
                            let p = port.get("port").and_then(Value::as_i64).unwrap_or(0);
                            list.push(join_host_port(&first_addr(ep), p));
                        }
                        count += 1;
                    }
                }
            }
        }
    }
    let ret = list.join(",");
    if more {
        format!("{ret} + {} more...", count - MAX)
    } else {
        ret
    }
}

/// Result of resolving an Ingress service backend: the service's
/// EndpointSlices (label `kubernetes.io/service-name`) and the Service, or the
/// error text Go interpolates as `(<error: ...>)`.
pub type BackendLookup<'a> = &'a dyn Fn(&str) -> Result<(Vec<Value>, Value), String>;

/// `describeBackendV1` (describe.go:2631-2666).
fn describe_backend(backend: &Value, lookup: BackendLookup) -> String {
    if let Some(svc) = backend.get("service").filter(|s| !s.is_null()) {
        let sb = service_backend_string(svc);
        let name = str_at(svc, "/name");
        let (slices, service) = match lookup(name) {
            Ok(r) => r,
            Err(e) => return format!("{sb} (<error: {e}>)"),
        };
        let number = svc
            .pointer("/port/number")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let pname = str_at(svc, "/port/name");
        let mut sp_name = "";
        for sp in arr(&service, "/spec/ports") {
            let spn = str_at(sp, "/name");
            // Same two Go branches (port number match, port name match).
            let by_number = number != 0 && Some(number) == sp.get("port").and_then(Value::as_i64);
            let by_name = !pname.is_empty() && pname == spn;
            if by_number || by_name {
                sp_name = spn;
            }
        }
        let set: BTreeSet<String> = [sp_name.to_string()].into();
        return format!("{sb} ({})", format_endpoint_slices(&slices, Some(&set)));
    }
    if let Some(res) = backend.get("resource").filter(|r| !r.is_null()) {
        let api_group = res
            .get("apiGroup")
            .and_then(Value::as_str)
            .unwrap_or("<none>");
        return format!(
            "APIGroup: {api_group}, Kind: {}, Name: {}",
            str_at(res, "/kind"),
            str_at(res, "/name")
        );
    }
    String::new()
}

/// `ingressLoadBalancerStatusStringerV1` with `wide=true` (describe.go:5343).
fn ingress_load_balancer_status(obj: &Value) -> String {
    let mut set = BTreeSet::new();
    for i in arr(obj, "/status/loadBalancer/ingress") {
        let ip = str_at(i, "/ip");
        let host = str_at(i, "/hostname");
        if !ip.is_empty() {
            set.insert(ip.to_string());
        } else if !host.is_empty() {
            set.insert(host.to_string());
        }
    }
    set.into_iter().collect::<Vec<_>>().join(",")
}

/// `describeIngressV1` (describe.go:2668-2718).
pub fn describe_ingress(
    obj: &Value,
    lookup: BackendLookup,
    events: Option<&[Event]>,
    now: DateTime<Utc>,
) -> String {
    let mut w = PrefixWriter::new();
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(obj, "/metadata/name")),
    );
    print_labels_multiline(&mut w, "Labels", &string_map(obj, "/metadata/labels"));
    w.write(
        LEVEL_0,
        &format!("Namespace:\t{}\n", str_at(obj, "/metadata/namespace")),
    );
    w.write(
        LEVEL_0,
        &format!("Address:\t{}\n", ingress_load_balancer_status(obj)),
    );
    let class = obj
        .pointer("/spec/ingressClassName")
        .and_then(Value::as_str)
        .unwrap_or("<none>");
    w.write(LEVEL_0, &format!("Ingress Class:\t{class}\n"));
    let default_backend = match obj.pointer("/spec/defaultBackend").filter(|d| !d.is_null()) {
        Some(d) => describe_backend(d, lookup),
        None => "<default>".to_string(),
    };
    w.write(LEVEL_0, &format!("Default backend:\t{default_backend}\n"));
    let tls = arr(obj, "/spec/tls");
    if !tls.is_empty() {
        // `describeIngressTLSV1` (:2720)
        w.write(LEVEL_0, "TLS:\n");
        for t in tls {
            let hosts = join_strs(t, "/hosts", ",");
            let secret = str_at(t, "/secretName");
            if secret.is_empty() {
                w.write(LEVEL_1, &format!("SNI routes {hosts}\n"));
            } else {
                w.write(LEVEL_1, &format!("{secret} terminates {hosts}\n"));
            }
        }
    }
    w.write(LEVEL_0, "Rules:\n  Host\tPath\tBackends\n");
    w.write(LEVEL_1, "----\t----\t--------\n");
    let mut count = 0;
    for rule in arr(obj, "/spec/rules") {
        let Some(http) = rule.get("http").filter(|h| !h.is_null()) else {
            continue;
        };
        count += 1;
        let host = match str_at(rule, "/host") {
            "" => "*",
            h => h,
        };
        w.write(LEVEL_1, &format!("{host}\t\n"));
        for path in arr(http, "/paths") {
            let backend = path.get("backend").cloned().unwrap_or(Value::Null);
            w.write(
                LEVEL_2,
                &format!(
                    "\t{} \t{}\n",
                    str_at(path, "/path"),
                    describe_backend(&backend, lookup)
                ),
            );
        }
    }
    if count == 0 {
        w.write(LEVEL_1, &format!("*\t*\t{default_backend}\n"));
    }
    print_annotations_multiline(
        &mut w,
        "Annotations",
        &string_map(obj, "/metadata/annotations"),
    );
    events_block(&mut w, events, now);
    w.finish()
}

/// `describeIngressClassV1` (describe.go:2747-2770).
pub fn describe_ingress_class(obj: &Value, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    let mut w = PrefixWriter::new();
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(obj, "/metadata/name")),
    );
    print_labels_multiline(&mut w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(
        &mut w,
        "Annotations",
        &string_map(obj, "/metadata/annotations"),
    );
    w.write(
        LEVEL_0,
        &format!("Controller:\t{}\n", str_at(obj, "/spec/controller")),
    );
    if let Some(p) = obj.pointer("/spec/parameters").filter(|p| !p.is_null()) {
        w.write(LEVEL_0, "Parameters:\n");
        if let Some(g) = p.get("apiGroup").and_then(Value::as_str) {
            w.write(LEVEL_1, &format!("APIGroup:\t{g}\n"));
        }
        w.write(LEVEL_1, &format!("Kind:\t{}\n", str_at(p, "/kind")));
        w.write(LEVEL_1, &format!("Name:\t{}\n", str_at(p, "/name")));
    }
    events_block(&mut w, events, now);
    w.finish()
}

/// `time.Time.String()` of a `metav1.Time`, rendered in UTC.
fn go_time_string(rfc3339: &str) -> String {
    DateTime::parse_from_rfc3339(rfc3339)
        .map(|t| {
            t.with_timezone(&Utc)
                .format("%Y-%m-%d %H:%M:%S +0000 UTC")
                .to_string()
        })
        .unwrap_or_else(|_| "0001-01-01 00:00:00 +0000 UTC".to_string())
}

/// `policyTypesToString` (describe.go:4757): `<none>` when empty.
fn policy_types_to_string(obj: &Value) -> String {
    let s = join_strs(obj, "/spec/policyTypes", ", ");
    if s.is_empty() {
        "<none>".to_string()
    } else {
        s
    }
}

/// Ports of one ingress/egress rule (`To Port` / `To Port Range` lines).
fn print_rule_ports(w: &mut PrefixWriter, rule: &Value, indent: &str) {
    let ports = arr(rule, "/ports");
    if ports.is_empty() {
        w.write(
            LEVEL_0,
            &format!("{indent}To Port: <any> (traffic allowed to all ports)\n"),
        );
        return;
    }
    for port in ports {
        let proto = port
            .get("protocol")
            .and_then(Value::as_str)
            .unwrap_or("TCP");
        let p = int_or_string(port.get("port"));
        match port.get("endPort").and_then(Value::as_i64) {
            None => w.write(LEVEL_0, &format!("{indent}To Port: {p}/{proto}\n")),
            Some(e) => w.write(
                LEVEL_0,
                &format!("{indent}To Port Range: {p}-{e}/{proto}\n"),
            ),
        }
    }
}

/// The `From:` / `To:` peers of one rule.
fn print_rule_peers(w: &mut PrefixWriter, peers: &[Value], label: &str, indent: &str) {
    for peer in peers {
        w.write(LEVEL_0, &format!("{indent}{label}:\n"));
        let pod = peer.get("podSelector").filter(|s| !s.is_null());
        let ns = peer.get("namespaceSelector").filter(|s| !s.is_null());
        match (pod, ns) {
            (Some(p), Some(n)) => {
                w.write(
                    LEVEL_1,
                    &format!("{indent}NamespaceSelector: {}\n", format_label_selector(n)),
                );
                w.write(
                    LEVEL_1,
                    &format!("{indent}PodSelector: {}\n", format_label_selector(p)),
                );
            }
            (Some(p), None) => w.write(
                LEVEL_1,
                &format!("{indent}PodSelector: {}\n", format_label_selector(p)),
            ),
            (None, Some(n)) => w.write(
                LEVEL_1,
                &format!("{indent}NamespaceSelector: {}\n", format_label_selector(n)),
            ),
            (None, None) => {
                if let Some(b) = peer.get("ipBlock").filter(|b| !b.is_null()) {
                    w.write(LEVEL_1, &format!("{indent}IPBlock:\n"));
                    w.write(LEVEL_2, &format!("{indent}CIDR: {}\n", str_at(b, "/cidr")));
                    w.write(
                        LEVEL_2,
                        &format!("{indent}Except: {}\n", join_strs(b, "/except", ", ")),
                    );
                }
            }
        }
    }
}

/// `printNetworkPolicySpecIngressFrom` / `printNetworkPolicySpecEgressTo`
/// (describe.go:4396-4490); `ingress` selects the wording.
fn print_rules(w: &mut PrefixWriter, rules: &[Value], indent: &str, ingress: bool) {
    let (isolated, any, label, key) = if ingress {
        (
            "<none> (Selected pods are isolated for ingress connectivity)",
            "From: <any> (traffic not restricted by source)",
            "From",
            "/from",
        )
    } else {
        (
            "<none> (Selected pods are isolated for egress connectivity)",
            "To: <any> (traffic not restricted by destination)",
            "To",
            "/to",
        )
    };
    if rules.is_empty() {
        w.write(LEVEL_0, &format!("{indent}{isolated}\n"));
        return;
    }
    for (i, rule) in rules.iter().enumerate() {
        print_rule_ports(w, rule, indent);
        let peers = arr(rule, key);
        if peers.is_empty() {
            w.write(LEVEL_0, &format!("{indent}{any}\n"));
        } else {
            print_rule_peers(w, peers, label, indent);
        }
        if i != rules.len() - 1 {
            w.write(LEVEL_0, &format!("{indent}----------\n"));
        }
    }
}

/// `describeNetworkPolicy` (describe.go:4343-4394).
pub fn describe_network_policy(obj: &Value) -> String {
    let mut w = PrefixWriter::new();
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(obj, "/metadata/name")),
    );
    w.write(
        LEVEL_0,
        &format!("Namespace:\t{}\n", str_at(obj, "/metadata/namespace")),
    );
    w.write(
        LEVEL_0,
        &format!(
            "Created on:\t{}\n",
            go_time_string(str_at(obj, "/metadata/creationTimestamp"))
        ),
    );
    print_labels_multiline(&mut w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(
        &mut w,
        "Annotations",
        &string_map(obj, "/metadata/annotations"),
    );
    w.write(LEVEL_0, "Spec:\n");
    w.write(LEVEL_1, "PodSelector: ");
    let sel = obj
        .pointer("/spec/podSelector")
        .cloned()
        .unwrap_or(Value::Null);
    let has_labels = sel
        .get("matchLabels")
        .and_then(Value::as_object)
        .is_some_and(|m| !m.is_empty());
    let has_exprs = !arr(&sel, "/matchExpressions").is_empty();
    if !has_labels && !has_exprs {
        w.write(
            LEVEL_2,
            "<none> (Allowing the specific traffic to all pods in this namespace)\n",
        );
    } else {
        w.write(LEVEL_2, &format!("{}\n", format_label_selector(&sel)));
    }
    let types: Vec<&str> = arr(obj, "/spec/policyTypes")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    if types.contains(&"Ingress") {
        w.write(LEVEL_1, "Allowing ingress traffic:\n");
        print_rules(&mut w, arr(obj, "/spec/ingress"), "    ", true);
    } else {
        w.write(LEVEL_1, "Not affecting ingress traffic\n");
    }
    if types.contains(&"Egress") {
        w.write(LEVEL_1, "Allowing egress traffic:\n");
        print_rules(&mut w, arr(obj, "/spec/egress"), "    ", false);
    } else {
        w.write(LEVEL_1, "Not affecting egress traffic\n");
    }
    w.write(
        LEVEL_1,
        &format!("Policy Types: {}\n", policy_types_to_string(obj)),
    );
    w.finish()
}

/// `describeEndpoints` (describe.go:3074-3128).
pub fn describe_endpoints(obj: &Value, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    let mut w = PrefixWriter::new();
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(obj, "/metadata/name")),
    );
    w.write(
        LEVEL_0,
        &format!("Namespace:\t{}\n", str_at(obj, "/metadata/namespace")),
    );
    print_labels_multiline(&mut w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(
        &mut w,
        "Annotations",
        &string_map(obj, "/metadata/annotations"),
    );
    w.write(LEVEL_0, "Subsets:\n");
    let ips = |subset: &Value, key: &str| {
        let s = arr(subset, key)
            .iter()
            .map(|a| str_at(a, "/ip"))
            .collect::<Vec<_>>()
            .join(",");
        if s.is_empty() {
            "<none>".to_string()
        } else {
            s
        }
    };
    for subset in arr(obj, "/subsets") {
        w.write(
            LEVEL_1,
            &format!("Addresses:\t{}\n", ips(subset, "/addresses")),
        );
        w.write(
            LEVEL_1,
            &format!(
                "NotReadyAddresses:\t{}\n",
                ips(subset, "/notReadyAddresses")
            ),
        );
        let ports = arr(subset, "/ports");
        if !ports.is_empty() {
            w.write(LEVEL_1, "Ports:\n");
            w.write(LEVEL_2, "Name\tPort\tProtocol\n");
            w.write(LEVEL_2, "----\t----\t--------\n");
            for p in ports {
                let name = match str_at(p, "/name") {
                    "" => "<unset>",
                    n => n,
                };
                w.write(
                    LEVEL_2,
                    &format!(
                        "{name}\t{}\t{}\n",
                        p.get("port").and_then(Value::as_i64).unwrap_or(0),
                        str_at(p, "/protocol")
                    ),
                );
            }
        }
        w.write(LEVEL_0, "\n");
    }
    events_block(&mut w, events, now);
    w.finish()
}

/// `describeEndpointSliceV1` (describe.go:3149-3228).
pub fn describe_endpoint_slice(
    obj: &Value,
    events: Option<&[Event]>,
    now: DateTime<Utc>,
) -> String {
    let unset = |v: Option<&str>| v.unwrap_or("<unset>").to_string();
    let mut w = PrefixWriter::new();
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(obj, "/metadata/name")),
    );
    w.write(
        LEVEL_0,
        &format!("Namespace:\t{}\n", str_at(obj, "/metadata/namespace")),
    );
    print_labels_multiline(&mut w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(
        &mut w,
        "Annotations",
        &string_map(obj, "/metadata/annotations"),
    );
    w.write(
        LEVEL_0,
        &format!("AddressType:\t{}\n", str_at(obj, "/addressType")),
    );
    let ports = arr(obj, "/ports");
    if ports.is_empty() {
        w.write(LEVEL_0, "Ports: <unset>\n");
    } else {
        w.write(LEVEL_0, "Ports:\n");
        w.write(LEVEL_1, "Name\tPort\tProtocol\n");
        w.write(LEVEL_1, "----\t----\t--------\n");
        for p in ports {
            let name = match p.get("name").and_then(Value::as_str) {
                Some(n) if !n.is_empty() => n,
                _ => "<unset>",
            };
            let num = p
                .get("port")
                .and_then(Value::as_i64)
                .map_or("<unset>".to_string(), |n| n.to_string());
            w.write(
                LEVEL_1,
                &format!("{name}\t{num}\t{}\n", str_at(p, "/protocol")),
            );
        }
    }
    let endpoints = arr(obj, "/endpoints");
    if endpoints.is_empty() {
        w.write(LEVEL_0, "Endpoints: <none>\n");
    } else {
        w.write(LEVEL_0, "Endpoints:\n");
        for ep in endpoints {
            let addrs = match join_strs(ep, "/addresses", ", ") {
                a if a.is_empty() => "<none>".to_string(),
                a => a,
            };
            w.write(LEVEL_1, &format!("- Addresses:\t{addrs}\n"));
            w.write(LEVEL_2, "Conditions:\n");
            let ready = ep
                .pointer("/conditions/ready")
                .and_then(Value::as_bool)
                .map_or("<unset>".to_string(), |b| b.to_string());
            w.write(LEVEL_3, &format!("Ready:\t{ready}\n"));
            w.write(
                LEVEL_2,
                &format!(
                    "Hostname:\t{}\n",
                    unset(ep.get("hostname").and_then(Value::as_str))
                ),
            );
            if let Some(t) = ep.get("targetRef").filter(|t| !t.is_null()) {
                w.write(
                    LEVEL_2,
                    &format!(
                        "TargetRef:\t{}/{}\n",
                        str_at(t, "/kind"),
                        str_at(t, "/name")
                    ),
                );
            }
            w.write(
                LEVEL_2,
                &format!(
                    "NodeName:\t{}\n",
                    unset(ep.get("nodeName").and_then(Value::as_str))
                ),
            );
            w.write(
                LEVEL_2,
                &format!("Zone:\t{}\n", unset(ep.get("zone").and_then(Value::as_str))),
            );
        }
    }
    events_block(&mut w, events, now);
    w.finish()
}
