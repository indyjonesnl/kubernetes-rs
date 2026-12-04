//! Per-resource field selector support, ported from upstream.
//!
//! Two upstream mechanisms decide what a `fieldSelector` may say and what it
//! is matched against:
//!
//! * [`convert_field_label`] is `Scheme.ConvertFieldLabel`
//!   (`staging/src/k8s.io/apimachinery/pkg/runtime/scheme.go:464`): a per
//!   group/version/kind whitelist registered with `AddFieldLabelConversionFunc`
//!   in `pkg/apis/*/*/conversion.go`. A kind without one falls back to
//!   `DefaultMetaV1FieldSelectorConversion` (`runtime/conversion.go:33`).
//!   Unsupported labels are rejected here, before any matching.
//! * [`selectable_fields`] is each registry strategy's `GetAttrs` /
//!   `ToSelectableFields` (`pkg/registry/*/*/strategy.go`): the flat set the
//!   selector is evaluated against.
//!
//! The Go oracle `conformance/oracle/selectable-fields` pins both.

use serde_json::Value;
use std::collections::BTreeMap;

/// Go `%q` (`strconv.Quote`) for the characters label names can contain.
fn q(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\x07' => o.push_str("\\a"),
            '\x08' => o.push_str("\\b"),
            '\x0c' => o.push_str("\\f"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            '\x0b' => o.push_str("\\v"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                o.push_str(&format!("\\x{:02x}", c as u32))
            }
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

/// `DefaultMetaV1FieldSelectorConversion` (`runtime/conversion.go:33-42`).
fn default_conversion(label: &str) -> Result<String, String> {
    match label {
        "metadata.name" | "metadata.namespace" => Ok(label.to_string()),
        _ => Err(format!(
            "{} is not a known field selector: only {}, {}",
            q(label),
            q("metadata.name"),
            q("metadata.namespace")
        )),
    }
}

/// `field label not supported: <label>`, the message most kinds use.
fn unsupported(label: &str) -> String {
    format!("field label not supported: {label}")
}

fn allow(label: &str, allowed: &[&str]) -> Result<String, String> {
    if allowed.contains(&label) {
        Ok(label.to_string())
    } else {
        Err(unsupported(label))
    }
}

/// `Scheme.ConvertFieldLabel` for `group/version` + `kind`. Returns the label
/// to match (aliases resolved) or upstream's error text.
pub fn convert_field_label(
    group: &str,
    version: &str,
    kind: &str,
    label: &str,
) -> Result<String, String> {
    match (group, version, kind) {
        // pkg/apis/core/v1/conversion.go:36-60
        ("", "v1", "Pod") => match label {
            "metadata.name"
            | "metadata.namespace"
            | "spec.nodeName"
            | "spec.restartPolicy"
            | "spec.schedulerName"
            | "spec.serviceAccountName"
            | "spec.hostNetwork"
            | "status.phase"
            | "status.podIP"
            | "status.podIPs"
            | "status.nominatedNodeName" => Ok(label.to_string()),
            // "backwards compatibility with old v1 clients which send spec.host"
            "spec.host" => Ok("spec.nodeName".to_string()),
            _ => Err(unsupported(label)),
        },
        // conversion.go:62-76
        ("", "v1", "Node") => allow(label, &["metadata.name", "spec.unschedulable"]),
        // conversion.go:77-87
        ("", "v1", "ReplicationController") => allow(
            label,
            &["metadata.name", "metadata.namespace", "status.replicas"],
        ),
        // conversion.go:445-466 (AddFieldLabelConversionsForEvent)
        ("", "v1", "Event") => allow(
            label,
            &[
                "involvedObject.kind",
                "involvedObject.namespace",
                "involvedObject.name",
                "involvedObject.uid",
                "involvedObject.apiVersion",
                "involvedObject.resourceVersion",
                "involvedObject.fieldPath",
                "reason",
                "reportingComponent",
                "source",
                "type",
                "metadata.namespace",
                "metadata.name",
            ],
        ),
        // conversion.go:468-479
        ("", "v1", "Namespace") => allow(label, &["status.phase", "metadata.name"]),
        // conversion.go:481-493
        ("", "v1", "Secret") => allow(label, &["type", "metadata.namespace", "metadata.name"]),
        // conversion.go:495-509
        ("", "v1", "Service") => allow(
            label,
            &[
                "metadata.namespace",
                "metadata.name",
                "spec.clusterIP",
                "spec.type",
            ],
        ),
        // pkg/apis/batch/v1/conversion.go:29-37
        ("batch", "v1", "Job") => match label {
            "metadata.name" | "metadata.namespace" | "status.successful" => Ok(label.to_string()),
            _ => Err(format!("field label {} not supported for Job", q(label))),
        },
        // pkg/apis/batch/v1beta1/conversion.go:27-43
        ("batch", "v1beta1", k @ ("Job" | "JobTemplate" | "CronJob")) => match label {
            "metadata.name" | "metadata.namespace" | "status.successful" => Ok(label.to_string()),
            _ => Err(format!(
                "field label {} not supported for {}",
                q(label),
                q(k)
            )),
        },
        // pkg/apis/apps/v1beta1/conversion.go:35-45, v1beta2 :36-46
        ("apps", v @ ("v1beta1" | "v1beta2"), "StatefulSet") => match label {
            "metadata.name" | "metadata.namespace" | "status.successful" => Ok(label.to_string()),
            _ => Err(format!(
                "field label not supported for apps{v}.StatefulSet: {label}"
            )),
        },
        // pkg/apis/events/{v1,v1beta1}/conversion.go:45-86
        ("events.k8s.io", "v1" | "v1beta1", "Event") => Ok(match label {
            "reason" => "reason",
            "regarding.kind" => "involvedObject.kind",
            "regarding.namespace" => "involvedObject.namespace",
            "regarding.name" => "involvedObject.name",
            "regarding.uid" => "involvedObject.uid",
            "regarding.apiVersion" => "involvedObject.apiVersion",
            "regarding.resourceVersion" => "involvedObject.resourceVersion",
            "regarding.fieldPath" => "involvedObject.fieldPath",
            "reportingController" => "reportingComponent",
            "type" => "type",
            "metadata.namespace" => "metadata.namespace",
            "metadata.name" => "metadata.name",
            _ => return Err(unsupported(label)),
        }
        .to_string()),
        // pkg/apis/certificates/{v1,v1beta1}/conversion.go
        ("certificates.k8s.io", "v1" | "v1beta1", "CertificateSigningRequest")
        | ("certificates.k8s.io", "v1alpha1" | "v1beta1", "ClusterTrustBundle") => {
            allow(label, &["metadata.name", "spec.signerName"])
        }
        ("certificates.k8s.io", "v1alpha1" | "v1beta1", "PodCertificateRequest") => allow(
            label,
            &[
                "metadata.name",
                "spec.signerName",
                "spec.podName",
                "spec.nodeName",
            ],
        ),
        // pkg/apis/resource/{v1,v1beta1,v1beta2}/conversion.go
        ("resource.k8s.io", v @ ("v1" | "v1beta1" | "v1beta2"), "ResourceSlice") => match label {
            "metadata.name" | "spec.nodeName" | "spec.driver" => Ok(label.to_string()),
            _ => Err(format!(
                "field label not supported for resource.k8s.io/{v}, Kind=ResourceSlice: {label}"
            )),
        },
        _ => default_conversion(label),
    }
}

fn s(v: &Value, path: &[&str]) -> String {
    let mut cur = v;
    for p in path {
        match cur.get(p) {
            Some(n) => cur = n,
            None => return String::new(),
        }
    }
    cur.as_str().unwrap_or("").to_string()
}

fn s_at(v: &Value, ptr: &str) -> String {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn n(v: &Value, path: &[&str]) -> i64 {
    let mut cur = v;
    for p in path {
        match cur.get(p) {
            Some(n) => cur = n,
            None => return 0,
        }
    }
    cur.as_i64().unwrap_or(0)
}

/// `generic.ObjectMetaFieldsSet` (`apiserver/pkg/registry/generic/matcher.go:25`).
fn meta(v: &Value, namespaced: bool) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    m.insert("metadata.name".into(), s(v, &["metadata", "name"]));
    if namespaced {
        m.insert(
            "metadata.namespace".into(),
            s(v, &["metadata", "namespace"]),
        );
    }
    m
}

fn with(mut m: BTreeMap<String, String>, extra: &[(&str, String)]) -> BTreeMap<String, String> {
    for (k, val) in extra {
        m.insert((*k).to_string(), val.clone());
    }
    m
}

/// The registry strategy's `GetAttrs` field set for `kind`, or `None` when the
/// kind has none (selectors then only see what its conversion allows).
pub fn selectable_fields(kind: &str, obj: &Value) -> Option<BTreeMap<String, String>> {
    Some(match kind {
        // pkg/registry/core/pod/strategy.go:504-526
        "Pod" => {
            // v1 `spec.hostNetwork` is internal `SecurityContext.HostNetwork`;
            // an absent securityContext defaults to "false" (strategy.go:511-516).
            let host_network = obj
                .pointer("/spec/hostNetwork")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            // ToSelectableFields reads the internal PodIPs[0]. The v1 -> internal
            // conversion makes `status.podIP` authoritative when it is set and
            // otherwise copies `podIPs` (`Convert_v1_PodStatus_To_core_PodStatus`,
            // pkg/apis/core/v1/conversion.go:258-281).
            let pod_ip = match s(obj, &["status", "podIP"]) {
                ip if !ip.is_empty() => ip,
                _ => s_at(obj, "/status/podIPs/0/ip"),
            };
            with(
                meta(obj, true),
                &[
                    ("spec.nodeName", s(obj, &["spec", "nodeName"])),
                    ("spec.restartPolicy", s(obj, &["spec", "restartPolicy"])),
                    ("spec.schedulerName", s(obj, &["spec", "schedulerName"])),
                    (
                        "spec.serviceAccountName",
                        s(obj, &["spec", "serviceAccountName"]),
                    ),
                    ("spec.hostNetwork", host_network.to_string()),
                    ("status.phase", s(obj, &["status", "phase"])),
                    ("status.podIP", pod_ip),
                    (
                        "status.nominatedNodeName",
                        s(obj, &["status", "nominatedNodeName"]),
                    ),
                ],
            )
        }
        // pkg/registry/core/node/strategy.go:219-225
        "Node" => with(
            meta(obj, false),
            &[(
                "spec.unschedulable",
                obj.pointer("/spec/unschedulable")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                    .to_string(),
            )],
        ),
        // pkg/registry/core/replicationcontroller/strategy.go:199-205,
        // pkg/registry/apps/replicaset/strategy.go:164-170
        "ReplicationController" | "ReplicaSet" => with(
            meta(obj, true),
            &[(
                "status.replicas",
                n(obj, &["status", "replicas"]).to_string(),
            )],
        ),
        // pkg/registry/batch/job/strategy.go:437-443
        "Job" => with(
            meta(obj, true),
            &[(
                "status.successful",
                n(obj, &["status", "succeeded"]).to_string(),
            )],
        ),
        // pkg/registry/core/event/strategy.go:113-134
        "Event" => {
            let mut source = s(obj, &["source", "component"]);
            if source.is_empty() {
                source = s(obj, &["reportingComponent"]);
            }
            with(
                meta(obj, true),
                &[
                    ("involvedObject.kind", s(obj, &["involvedObject", "kind"])),
                    (
                        "involvedObject.namespace",
                        s(obj, &["involvedObject", "namespace"]),
                    ),
                    ("involvedObject.name", s(obj, &["involvedObject", "name"])),
                    ("involvedObject.uid", s(obj, &["involvedObject", "uid"])),
                    (
                        "involvedObject.apiVersion",
                        s(obj, &["involvedObject", "apiVersion"]),
                    ),
                    (
                        "involvedObject.resourceVersion",
                        s(obj, &["involvedObject", "resourceVersion"]),
                    ),
                    (
                        "involvedObject.fieldPath",
                        s(obj, &["involvedObject", "fieldPath"]),
                    ),
                    ("reason", s(obj, &["reason"])),
                    ("reportingComponent", s(obj, &["reportingComponent"])),
                    ("source", source),
                    ("type", s(obj, &["type"])),
                ],
            )
        }
        // pkg/registry/core/namespace/strategy.go:234-242. `name` is "a bug,
        // but we need to support it for backward compatibility".
        "Namespace" => with(
            meta(obj, false),
            &[
                ("status.phase", s(obj, &["status", "phase"])),
                ("name", s(obj, &["metadata", "name"])),
            ],
        ),
        // pkg/registry/core/secret/strategy.go:123-129
        "Secret" => with(meta(obj, true), &[("type", s(obj, &["type"]))]),
        // pkg/registry/core/service/strategy.go:206-213
        "Service" => with(
            meta(obj, true),
            &[
                ("spec.clusterIP", s(obj, &["spec", "clusterIP"])),
                ("spec.type", s(obj, &["spec", "type"])),
            ],
        ),
        // pkg/registry/core/persistentvolume/strategy.go:189-196
        "PersistentVolume" => with(meta(obj, false), &[("name", s(obj, &["metadata", "name"]))]),
        // pkg/registry/core/persistentvolumeclaim/strategy.go:194-201
        "PersistentVolumeClaim" => {
            with(meta(obj, true), &[("name", s(obj, &["metadata", "name"]))])
        }
        // pkg/registry/core/configmap/strategy.go:119-121,
        // resource/resourceclaim/strategy.go:225-228,
        // resource/resourceclaimtemplate/strategy.go:108-111
        "ConfigMap" | "ResourceClaim" | "ResourceClaimTemplate" => meta(obj, true),
        // pkg/registry/certificates/certificates/strategy.go:321-327 and
        // certificates/clustertrustbundle/storage/storage.go:74-76
        "CertificateSigningRequest" | "ClusterTrustBundle" => with(
            meta(obj, false),
            &[("spec.signerName", s(obj, &["spec", "signerName"]))],
        ),
        // pkg/registry/certificates/podcertificaterequest/storage/storage.go:91-95
        "PodCertificateRequest" => with(
            meta(obj, true),
            &[
                ("spec.signerName", s(obj, &["spec", "signerName"])),
                ("spec.podName", s(obj, &["spec", "podName"])),
                ("spec.nodeName", s(obj, &["spec", "nodeName"])),
            ],
        ),
        // pkg/registry/coordination/leasecandidate/strategy.go:103-109
        "LeaseCandidate" => with(
            meta(obj, true),
            &[("spec.leaseName", s(obj, &["spec", "leaseName"]))],
        ),
        // pkg/registry/resource/resourceslice/strategy.go:176-190 (a nil
        // nodeName is "")
        "ResourceSlice" => with(
            meta(obj, false),
            &[
                ("spec.nodeName", s(obj, &["spec", "nodeName"])),
                ("spec.driver", s(obj, &["spec", "driver"])),
            ],
        ),
        _ => return None,
    })
}

/// The group/version/kind a request is for: the key of
/// `Scheme.ConvertFieldLabel` and of the registry's `GetAttrs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceType {
    pub group: &'static str,
    pub version: &'static str,
    pub kind: &'static str,
}

impl ResourceType {
    pub const fn new(group: &'static str, version: &'static str, kind: &'static str) -> Self {
        Self {
            group,
            version,
            kind,
        }
    }

    /// Parse a core/group `apiVersion` (`"v1"`, `"apps/v1"`).
    pub const fn from_api_version(api_version: &'static str, kind: &'static str) -> Self {
        // const-friendly split on '/'
        let b = api_version.as_bytes();
        let mut i = 0;
        while i < b.len() && b[i] != b'/' {
            i += 1;
        }
        if i == b.len() {
            return Self::new("", api_version, kind);
        }
        let (g, v) = api_version.split_at(i);
        let (_, v) = v.split_at(1);
        Self::new(g, v, kind)
    }
}

/// The [`ResourceType`] for a `group` + plural `resource` name, for the kinds
/// that have their own field label conversion or `GetAttrs` upstream (served at
/// the version the API server serves). Anything else is the empty
/// `ResourceType`, which `convert_field_label` and `fields_for` treat exactly
/// as upstream treats a kind without them: `metadata.name` and
/// `metadata.namespace` only.
pub fn resource_type_for(group: &str, resource: &str) -> ResourceType {
    match (group, resource) {
        ("", "pods") => ResourceType::new("", "v1", "Pod"),
        ("", "nodes") => ResourceType::new("", "v1", "Node"),
        ("", "replicationcontrollers") => ResourceType::new("", "v1", "ReplicationController"),
        ("", "events") => ResourceType::new("", "v1", "Event"),
        ("", "namespaces") => ResourceType::new("", "v1", "Namespace"),
        ("", "secrets") => ResourceType::new("", "v1", "Secret"),
        ("", "services") => ResourceType::new("", "v1", "Service"),
        ("", "persistentvolumes") => ResourceType::new("", "v1", "PersistentVolume"),
        ("", "persistentvolumeclaims") => ResourceType::new("", "v1", "PersistentVolumeClaim"),
        ("", "configmaps") => ResourceType::new("", "v1", "ConfigMap"),
        ("apps", "replicasets") => ResourceType::new("apps", "v1", "ReplicaSet"),
        ("batch", "jobs") => ResourceType::new("batch", "v1", "Job"),
        ("events.k8s.io", "events") => ResourceType::new("events.k8s.io", "v1", "Event"),
        ("certificates.k8s.io", "certificatesigningrequests") => {
            ResourceType::new("certificates.k8s.io", "v1", "CertificateSigningRequest")
        }
        ("certificates.k8s.io", "clustertrustbundles") => {
            ResourceType::new("certificates.k8s.io", "v1beta1", "ClusterTrustBundle")
        }
        ("certificates.k8s.io", "podcertificaterequests") => {
            ResourceType::new("certificates.k8s.io", "v1beta1", "PodCertificateRequest")
        }
        ("coordination.k8s.io", "leasecandidates") => {
            ResourceType::new("coordination.k8s.io", "v1beta1", "LeaseCandidate")
        }
        ("resource.k8s.io", "resourceslices") => {
            ResourceType::new("resource.k8s.io", "v1", "ResourceSlice")
        }
        ("resource.k8s.io", "resourceclaims") => {
            ResourceType::new("resource.k8s.io", "v1", "ResourceClaim")
        }
        ("resource.k8s.io", "resourceclaimtemplates") => {
            ResourceType::new("resource.k8s.io", "v1", "ResourceClaimTemplate")
        }
        _ => ResourceType::new("", "", ""),
    }
}

/// Transform `selector` for a request on `group/version` + `kind`, exactly as
/// the API server does before listing, watching or deleting a collection
/// (`handlers/get.go:212-224`, `handlers/delete.go:251-262`): every label goes
/// through [`convert_field_label`]; the first unsupported one is a
/// `BadRequest` with upstream's message.
pub fn transform_for(
    selector: &crate::field_selector::FieldSelector,
    group: &str,
    version: &str,
    kind: &str,
) -> Result<crate::field_selector::FieldSelector, String> {
    selector.transform(|label, value| {
        convert_field_label(group, version, kind, label).map(|l| (l, value.to_string()))
    })
}

/// The flat set `selector` is evaluated against for `kind`. Kinds without a
/// dedicated strategy field set use `DefaultNamespaceScopedAttr` /
/// `DefaultClusterScopedAttr` (`apiserver/pkg/storage/selection_predicate.go:37-60`): `metadata.name`
/// and, when namespaced, `metadata.namespace`. An absent namespace reads as
/// `""` either way, so one set serves both scopes.
pub fn fields_for(kind: &str, obj: &Value) -> BTreeMap<String, String> {
    selectable_fields(kind, obj).unwrap_or_else(|| meta(obj, true))
}
