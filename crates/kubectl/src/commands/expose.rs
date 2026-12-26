//! `kubectl expose`: `ExposeServiceOptions` of
//! `staging/src/k8s.io/kubectl/pkg/cmd/expose/expose.go` (release-1.35), with
//! the `polymorphichelpers` it calls.

use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::patch::PatchSchema;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io::Write;

use super::create_common::{self, DryRunStrategy};
use super::get::OutputFormat;
use super::patch::{print_object, printer};
use crate::commands::run::patch_overrides;
use crate::discovery::RestMapper;
use crate::ops::build_path;
use crate::record::Recorder;
use crate::resource_builder::{aggregate, build_targets, file_target, Selection, Target};

/// `validation.DNS1035LabelMaxLength`.
const SERVICE_NAME_MAX_LENGTH: usize = 63;

/// The `expose` command line. An empty string is an unset flag.
#[derive(Debug, Clone)]
pub struct ExposeOptions {
    /// `TYPE NAME` | `TYPE/NAME`.
    pub args: Vec<String>,
    pub namespace: String,
    pub enforce_namespace: bool,
    pub filenames: Vec<String>,
    pub recursive: bool,
    pub kustomize: Option<String>,
    pub port: String,
    /// A port number or the name of a container port.
    pub target_port: String,
    pub protocol: String,
    pub name: String,
    pub service_type: String,
    pub selector: String,
    pub labels: String,
    pub external_ip: String,
    pub load_balancer_ip: String,
    pub session_affinity: String,
    pub cluster_ip: String,
    /// `--overrides` (`OverrideOptions.Overrides`); empty means none.
    pub overrides: String,
    /// `--override-type`; empty is `merge`.
    pub override_type: String,
    pub dry_run: DryRunStrategy,
    pub output: Option<String>,
    pub save_config: bool,
    pub show_managed_fields: bool,
    pub field_manager: String,
    pub recorder: Recorder,
}

impl Default for ExposeOptions {
    fn default() -> Self {
        Self {
            args: Vec::new(),
            namespace: "default".into(),
            enforce_namespace: false,
            filenames: Vec::new(),
            recursive: false,
            kustomize: None,
            port: String::new(),
            target_port: String::new(),
            protocol: String::new(),
            name: String::new(),
            service_type: String::new(),
            selector: String::new(),
            labels: String::new(),
            external_ip: String::new(),
            load_balancer_ip: String::new(),
            session_affinity: String::new(),
            cluster_ip: String::new(),
            overrides: String::new(),
            override_type: String::new(),
            dry_run: DryRunStrategy::None,
            output: None,
            save_config: false,
            show_managed_fields: false,
            field_manager: "kubectl-expose".into(),
            recorder: Recorder::default(),
        }
    }
}

/// `Overrider.Apply`: the patched object is decoded by the universal decoder,
/// so it may be any registered kind, without the fields that kind does not
/// have; a value of the wrong type is an error.
fn overridden(service: &Value, overrides: &str, override_type: &str) -> Result<Value> {
    let mut patched = patch_overrides(service, overrides, override_type)?;
    let Some(schema) = PatchSchema::for_object(&patched) else {
        let field = |k: &str| patched.get(k).and_then(Value::as_str).unwrap_or("");
        bail!(
            "no kind \"{}\" is registered for version \"{}\" in scheme",
            field("kind"),
            field("apiVersion")
        );
    };
    schema.decode(&mut patched).map_err(anyhow::Error::msg)?;
    Ok(patched)
}

/// `canBeExposed` (polymorphichelpers/canbeexposed.go).
fn can_be_exposed(group: &str, kind: &str) -> Result<()> {
    match (group, kind) {
        ("", "ReplicationController" | "Service" | "Pod")
        | ("apps" | "extensions", "Deployment" | "ReplicaSet") => Ok(()),
        ("", _) => bail!("cannot expose a {kind}"),
        _ => bail!("cannot expose a {kind}.{group}"),
    }
}

/// The string entries of the object at `pointer`.
fn string_map(object: &Value, pointer: &str) -> Option<BTreeMap<String, String>> {
    let map: &Map<String, Value> = object.pointer(pointer)?.as_object()?;
    Some(
        map.iter()
            .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_string())))
            .collect(),
    )
}

/// `MakeLabels`: `k=v,k2=v2`.
fn make_labels(labels: &BTreeMap<String, String>) -> String {
    labels
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// `mapBasedSelectorForObject` (polymorphichelpers/mapbasedselectorforobject.go).
fn map_based_selector(group: &str, kind: &str, object: &Value) -> Result<String> {
    Ok(match kind {
        "ReplicationController" => {
            make_labels(&string_map(object, "/spec/selector").unwrap_or_default())
        }
        "Pod" => {
            let labels = string_map(object, "/metadata/labels").unwrap_or_default();
            if labels.is_empty() {
                bail!("the pod has no labels and cannot be exposed");
            }
            make_labels(&labels)
        }
        "Service" => make_labels(
            &string_map(object, "/spec/selector")
                .ok_or_else(|| anyhow!("the service has no pod selector set"))?,
        ),
        // `extensions` Deployment and ReplicaSet use the pod template's
        // labels if the selector is not set.
        _ if group == "extensions" => {
            let labels = match object.pointer("/spec/selector").filter(|s| !s.is_null()) {
                Some(_) => {
                    check_expressions(object)?;
                    string_map(object, "/spec/selector/matchLabels")
                }
                None => string_map(object, "/spec/template/metadata/labels"),
            }
            .unwrap_or_default();
            if labels.is_empty() {
                let noun = match kind {
                    "ReplicaSet" => "replica set",
                    _ => "deployment",
                };
                bail!("the {noun} has no labels or selectors and cannot be exposed");
            }
            make_labels(&labels)
        }
        // `apps` Deployment and ReplicaSet must have the selector set.
        _ => {
            let noun = kind.to_lowercase();
            let labels = string_map(object, "/spec/selector/matchLabels").unwrap_or_default();
            if labels.is_empty() {
                bail!("invalid {noun}: no selectors, therefore cannot be exposed");
            }
            check_expressions(object)?;
            make_labels(&labels)
        }
    })
}

/// A selector with `matchExpressions` has no map-based form.
fn check_expressions(object: &Value) -> Result<()> {
    let expressions = object.pointer("/spec/selector/matchExpressions");
    if let Some(e) = expressions.filter(|e| e.as_array().is_some_and(|e| !e.is_empty())) {
        bail!("couldn't convert expressions - \"{e}\" to map-based selector format");
    }
    Ok(())
}

/// `(port, protocol)` of each container port, or of each Service port
/// (portsforobject.go, multiprotocolsforobject.go).
fn object_port_protocols(kind: &str, object: &Value) -> Vec<(i64, String)> {
    let list = |v: &'_ Value, pointer: &str| -> Vec<Value> {
        v.pointer(pointer)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let (ports, key) = match kind {
        "Service" => (list(object, "/spec/ports"), "port"),
        _ => {
            let spec = match kind {
                "Pod" => "/spec/containers",
                _ => "/spec/template/spec/containers",
            };
            let ports = list(object, spec)
                .iter()
                .flat_map(|c| list(c, "/ports"))
                .collect();
            (ports, "containerPort")
        }
    };
    ports
        .iter()
        .map(|p| {
            // An empty protocol is defaulted (TCP).
            let protocol = p["protocol"].as_str().filter(|p| !p.is_empty());
            (
                p[key].as_i64().unwrap_or(0),
                protocol.unwrap_or("TCP").to_string(),
            )
        })
        .collect()
}

/// `parseLabels`: `k=v,k2=v2`, exactly one `=` per spec and a non-empty key.
pub fn parse_label_spec(spec: &str) -> Result<BTreeMap<String, String>, String> {
    if spec.is_empty() {
        return Err("no label spec passed".into());
    }
    let mut out = BTreeMap::new();
    for part in spec.split(',') {
        let kv: Vec<&str> = part.split('=').collect();
        if kv.len() != 2 {
            return Err(format!("unexpected label spec: {part}"));
        }
        if kv[0].is_empty() {
            return Err("unexpected empty label key".into());
        }
        out.insert(kv[0].to_string(), kv[1].to_string());
    }
    Ok(out)
}

/// The fields `RunExpose` writes back into its options: what the first object
/// provides is kept for the following ones.
struct Introspected {
    selector: String,
    port: String,
    ports: String,
    protocols: BTreeMap<String, Vec<String>>,
    labels: String,
}

impl ExposeOptions {
    /// The body of the `RunExpose` visitor up to `createService`.
    fn introspect(
        &self,
        group: &str,
        kind: &str,
        object: &Value,
        seen: &mut Introspected,
    ) -> Result<()> {
        if seen.selector.is_empty() {
            seen.selector = map_based_selector(group, kind, object).map_err(|e| {
                anyhow!("couldn't retrieve selectors via --selector flag or introspection: {e}")
            })?;
        }
        let port_protocols = object_port_protocols(kind, object);
        if seen.port.is_empty() {
            let mut ports: Vec<String> = Vec::new();
            for (port, _) in &port_protocols {
                // Duplicate ports are removed.
                if !ports.contains(&port.to_string()) {
                    ports.push(port.to_string());
                }
            }
            match ports.len() {
                0 if self.cluster_ip != "None" => {
                    bail!("couldn't find port via --port flag or introspection")
                }
                0 => {}
                1 => seen.port = ports.remove(0),
                _ => seen.ports = ports.join(","),
            }
        }
        let mut protocols: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (port, protocol) in port_protocols {
            protocols
                .entry(port.to_string())
                .or_default()
                .push(protocol);
        }
        if !protocols.is_empty() {
            seen.protocols = protocols;
        }
        if seen.labels.is_empty() {
            seen.labels = make_labels(&string_map(object, "/metadata/labels").unwrap_or_default());
        }
        Ok(())
    }

    /// `createService`.
    fn create_service(&self, default_name: &str, seen: &Introspected) -> Result<Value> {
        if seen.selector.is_empty() {
            bail!("selector must be specified");
        }
        let selector = parse_label_spec(&seen.selector).map_err(anyhow::Error::msg)?;
        let labels = match seen.labels.as_str() {
            "" => None,
            l => Some(parse_label_spec(l).map_err(anyhow::Error::msg)?),
        };
        let name = if self.name.is_empty() {
            default_name
        } else {
            &self.name
        };
        if name.is_empty() {
            bail!("name must be specified");
        }

        // `Ports` is only set when `--port` was not and there are several.
        let port_string = if seen.ports.is_empty() {
            &seen.port
        } else {
            &seen.ports
        };
        let mut ports: Vec<(Option<String>, i32, String)> = Vec::new();
        if !port_string.is_empty() {
            let slice: Vec<&str> = port_string.split(',').collect();
            for (i, text) in slice.iter().enumerate() {
                let port: i32 = text
                    .parse()
                    .map_err(|_| anyhow!("strconv.Atoi: parsing \"{text}\": invalid syntax"))?;
                // Several ports each need a distinct name.
                let name = (slice.len() > 1).then(|| format!("port-{}", i + 1));
                let mut protocol = self.protocol.clone();
                if protocol.is_empty() {
                    protocol = "TCP".into();
                    match seen.protocols.get(*text).map(Vec::as_slice) {
                        Some([only]) => protocol = only.clone(),
                        Some(several) => {
                            for p in several {
                                let name = format!("port-{}-{}", i + 1, p.to_lowercase());
                                ports.push((Some(name), port, p.clone()));
                            }
                            continue;
                        }
                        // A port the object does not name.
                        None => {}
                    }
                }
                ports.push((name, port, protocol));
            }
        }
        // `intstr.Parse`: a number, else the name of a port.
        let target_port = match self.target_port.as_str() {
            "" => None,
            t => Some(t.parse::<i32>().map_or_else(|_| json!(t), |n| json!(n))),
        };
        let ports: Vec<Value> = ports
            .into_iter()
            .map(|(name, port, protocol)| {
                let mut p = json!({
                    "protocol": protocol,
                    "port": port,
                    "targetPort": target_port.clone().unwrap_or_else(|| json!(port)),
                });
                if let Some(name) = name {
                    p["name"] = json!(name);
                }
                p
            })
            .collect();

        let mut service = json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": name},
            "spec": {"selector": selector},
        });
        if !ports.is_empty() {
            service["spec"]["ports"] = Value::Array(ports);
        }
        if let Some(labels) = labels {
            service["metadata"]["labels"] = json!(labels);
        }
        let spec = &mut service["spec"];
        if !self.external_ip.is_empty() {
            spec["externalIPs"] = json!([self.external_ip]);
        }
        if !self.service_type.is_empty() {
            spec["type"] = json!(self.service_type);
        }
        if self.service_type == "LoadBalancer" && !self.load_balancer_ip.is_empty() {
            spec["loadBalancerIP"] = json!(self.load_balancer_ip);
        }
        match self.session_affinity.as_str() {
            "" => {}
            a @ ("None" | "ClientIP") => spec["sessionAffinity"] = json!(a),
            other => bail!("unknown session affinity: {other}"),
        }
        if !self.cluster_ip.is_empty() {
            spec["clusterIP"] = json!(self.cluster_ip);
        }
        Ok(service)
    }

    /// One visit of `RunExpose`: the Service to print.
    async fn expose(
        &self,
        client: &ApiClient,
        target: Target,
        mapper: &mut RestMapper,
        seen: &mut Introspected,
    ) -> Result<Value> {
        // `RetrieveLazy`: a named object is read just before it is visited.
        let object = match target.object {
            Some(object) => object,
            None => {
                let path = build_path(&target.mapping, Some(&target.namespace), Some(&target.name));
                match client.get::<Value>(&path).await {
                    Ok(object) => object,
                    Err(GetError::NotFound(status)) => return Err(status.into()),
                    Err(GetError::Other(e)) => return Err(e),
                }
            }
        };
        let kind = &target.mapping.kind;
        can_be_exposed(&target.mapping.group, kind)?;
        self.introspect(&target.mapping.group, kind, &object, seen)?;

        let default_name: String = target.name.chars().take(SERVICE_NAME_MAX_LENGTH).collect();
        let mut service = self.create_service(&default_name, seen)?;
        // `o.NewOverrider(&corev1.Service{}).Apply(service)`.
        if !self.overrides.is_empty() {
            service = overridden(&service, &self.overrides, &self.override_type)?;
        }
        self.recorder.record(&mut service);
        if self.dry_run == DryRunStrategy::Client {
            if self.enforce_namespace {
                service["metadata"]["namespace"] = json!(self.namespace);
            }
            return Ok(service);
        }
        create_common::create_or_update_annotation(self.save_config, &mut service);
        // `RESTMapping` of the object's own kind: `--overrides` may change it.
        let selection = Selection {
            namespace: &self.namespace,
            ..Selection::default()
        };
        let created = file_target(client, &selection, mapper, service).await?;
        let path = format!(
            "{}{}",
            build_path(&created.mapping, Some(&self.namespace), None),
            create_common::create_query(&self.field_manager, "", self.dry_run)
        );
        client.post(&path, &created.object).await
    }
}

/// `ExposeServiceOptions.RunExpose`.
pub async fn execute(client: &ApiClient, o: &ExposeOptions, out: &mut dyn Write) -> Result<()> {
    let format = printer(o.output.as_deref())?;
    let selection = Selection {
        args: &o.args,
        namespace: &o.namespace,
        enforce_namespace: o.enforce_namespace,
        filenames: &o.filenames,
        recursive: o.recursive,
        kustomize: o.kustomize.as_deref(),
        ..Selection::default()
    };
    let mut mapper = RestMapper::from_server(client).await?;
    let (targets, mut errors) = build_targets(client, &selection, &mut mapper).await?;
    let mut seen = Introspected {
        selector: o.selector.clone(),
        port: o.port.clone(),
        ports: String::new(),
        protocols: BTreeMap::new(),
        labels: o.labels.clone(),
    };
    let dry_run = o.dry_run.name();
    let mut printed = 0;
    for target in targets {
        match o.expose(client, target, &mut mapper, &mut seen).await {
            Ok(service) => {
                // `YAMLPrinter` separates the documents it writes.
                if matches!(format, Some(OutputFormat::Yaml)) && printed > 0 {
                    writeln!(out, "---")?;
                }
                printed += 1;
                print_object(
                    out,
                    format.as_ref(),
                    service,
                    "exposed",
                    dry_run,
                    o.show_managed_fields,
                )?;
            }
            Err(e) => errors.push(e),
        }
    }
    aggregate(errors).map_or(Ok(()), Err)
}
