//! `kubectl autoscale`: `AutoscaleOptions` of
//! `staging/src/k8s.io/kubectl/pkg/cmd/autoscale/autoscale.go` (release-1.35).

use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::quantity::Quantity;
use serde_json::{json, Value};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::io::Write;

use super::create_common::{self, DryRunStrategy};
use super::patch::{print_object, printer};
use crate::discovery::RestMapper;
use crate::record::Recorder;
use crate::resource_builder::{aggregate, build_targets, Selection, Target};

/// The `autoscale` command line.
#[derive(Debug, Clone)]
pub struct AutoscaleOptions {
    /// `TYPE NAME` | `TYPE/NAME`.
    pub args: Vec<String>,
    pub namespace: String,
    pub enforce_namespace: bool,
    pub filenames: Vec<String>,
    pub recursive: bool,
    pub kustomize: Option<String>,
    /// `--min`; negative leaves it to the server.
    pub min: i32,
    pub max: i32,
    /// `--cpu-percent` (deprecated); negative is unset.
    pub cpu_percent: i32,
    /// `--cpu`: a percentage or a quantity.
    pub cpu: String,
    /// `--memory`: a percentage or a quantity.
    pub memory: String,
    /// `--name`; the target's name when empty.
    pub name: String,
    pub dry_run: DryRunStrategy,
    pub output: Option<String>,
    pub save_config: bool,
    pub show_managed_fields: bool,
    pub field_manager: String,
    pub recorder: Recorder,
}

impl Default for AutoscaleOptions {
    fn default() -> Self {
        Self {
            args: Vec::new(),
            namespace: "default".into(),
            enforce_namespace: false,
            filenames: Vec::new(),
            recursive: false,
            kustomize: None,
            min: -1,
            max: -1,
            cpu_percent: -1,
            cpu: String::new(),
            memory: String::new(),
            name: String::new(),
            dry_run: DryRunStrategy::None,
            output: None,
            save_config: false,
            show_managed_fields: false,
            field_manager: "kubectl-autoscale".into(),
            recorder: Recorder::default(),
        }
    }
}

/// The target of one metric, `parseResourceInput`'s result.
#[derive(Debug, Clone, PartialEq)]
pub enum MetricTarget {
    /// `averageUtilization`.
    Utilization(i32),
    /// `averageValue`.
    AverageValue(String),
}

/// `parseResourceInput`: `70%`, a quantity, or a bare number in the default
/// unit of `resource` (`m` for cpu, `Mi` for memory).
pub fn parse_resource_input(input: &str, resource: &str) -> Result<MetricTarget> {
    let input = input.trim();
    if input.is_empty() {
        bail!("empty input");
    }
    if let Some(percent) = input.strip_suffix('%') {
        return match percent.parse::<i32>() {
            Ok(value) if value >= 0 => Ok(MetricTarget::Utilization(value)),
            _ => bail!("invalid percentage value: {percent}"),
        };
    }
    let quantity = match input.parse::<f64>() {
        Ok(value) => {
            let unit = if resource == "cpu" { "m" } else { "Mi" };
            // `%g` writes these with an exponent, which no suffix may follow.
            let number = if value != 0.0 && !(1e-4..1e6).contains(&value.abs()) {
                format!("{value:e}")
            } else {
                value.to_string()
            };
            Quantity::parse(&format!("{number}{unit}")).map_err(|e| anyhow!("{e}"))?
        }
        Err(_) => Quantity::parse(input)
            .map_err(|_| anyhow!("invalid resource {resource} value: {input}"))?,
    };
    Ok(MetricTarget::AverageValue(quantity.to_string()))
}

impl AutoscaleOptions {
    /// `AutoscaleOptions.Validate`.
    fn validate(&self) -> Result<()> {
        if self.max < 1 {
            bail!(
                "--max=MAXPODS is required and must be at least 1, max: {}",
                self.max
            );
        }
        if self.max < self.min {
            bail!(
                "--max=MAXPODS must be larger or equal to --min=MINPODS, max: {}, min: {}",
                self.max,
                self.min
            );
        }
        if self.cpu_percent > 0 && !self.cpu.is_empty() {
            bail!("--cpu-percent and --cpu are mutually exclusive");
        }
        for (value, resource) in [(&self.cpu, "cpu"), (&self.memory, "memory")] {
            if !value.is_empty() {
                parse_resource_input(value, resource)?;
            }
        }
        Ok(())
    }

    /// The fields both API versions share.
    fn hpa(&self, api_version: &str, target: &Target) -> Value {
        let name = if self.name.is_empty() {
            &target.name
        } else {
            &self.name
        };
        let group = &target.mapping.group;
        let version = &target.mapping.version;
        let target_version = if group.is_empty() {
            version.clone()
        } else {
            format!("{group}/{version}")
        };
        let mut hpa = json!({
            "apiVersion": api_version,
            "kind": "HorizontalPodAutoscaler",
            "metadata": {"name": name},
            "spec": {
                "scaleTargetRef": {
                    "apiVersion": target_version,
                    "kind": target.mapping.kind,
                    "name": target.name,
                },
                "maxReplicas": self.max,
            }
        });
        if self.enforce_namespace {
            hpa["metadata"]["namespace"] = json!(self.namespace);
        }
        if self.min > 0 {
            hpa["spec"]["minReplicas"] = json!(self.min);
        }
        hpa
    }

    /// `createHorizontalPodAutoscalerV2`.
    fn hpa_v2(&self, target: &Target) -> Result<Value> {
        let mut metrics = Vec::new();
        let mut add = |resource: &str, to: MetricTarget| {
            let to = match to {
                MetricTarget::Utilization(v) => {
                    json!({"type": "Utilization", "averageUtilization": v})
                }
                MetricTarget::AverageValue(v) => {
                    json!({"type": "AverageValue", "averageValue": v})
                }
            };
            metrics.push(json!({"type": "Resource",
                "resource": {"name": resource, "target": to}}));
        };
        if self.cpu_percent > 0 {
            add("cpu", MetricTarget::Utilization(self.cpu_percent));
        }
        for (value, resource) in [(&self.cpu, "cpu"), (&self.memory, "memory")] {
            if !value.is_empty() {
                add(resource, parse_resource_input(value, resource)?);
            }
        }
        let mut hpa = self.hpa("autoscaling/v2", target);
        if !metrics.is_empty() {
            hpa["spec"]["metrics"] = Value::Array(metrics);
        }
        Ok(hpa)
    }

    /// `createHorizontalPodAutoscalerV1`.
    fn hpa_v1(&self, target: &Target) -> Value {
        let mut hpa = self.hpa("autoscaling/v1", target);
        if self.cpu_percent >= 0 {
            hpa["spec"]["targetCPUUtilizationPercentage"] = json!(self.cpu_percent);
        }
        hpa
    }

    /// `canCreateHPAV1`, and why not.
    fn can_create_v1(&self) -> Result<(), String> {
        let cpu = parse_resource_input(&self.cpu, "cpu").map_err(|e| e.to_string())?;
        let ok = self.memory.is_empty()
            && (self.cpu_percent >= 0 || matches!(cpu, MetricTarget::Utilization(_)));
        // Upstream wraps a nil error here.
        ok.then_some(()).ok_or_else(|| "%!w(<nil>)".to_string())
    }

    /// `handleHPA`: record, print for a client dry run, or create.
    async fn handle(&self, client: &ApiClient, mut hpa: Value, out: &mut dyn Write) -> Result<()> {
        self.recorder.record(&mut hpa);
        let format = printer(self.output.as_deref())?;
        let (operation, dry_run) = match self.dry_run {
            DryRunStrategy::Client => ("created", "client"),
            DryRunStrategy::Server => ("autoscaled", "server"),
            DryRunStrategy::None => ("autoscaled", "none"),
        };
        if self.dry_run != DryRunStrategy::Client {
            create_common::create_or_update_annotation(self.save_config, &mut hpa);
            let version = hpa["apiVersion"].as_str().unwrap_or_default();
            let path = format!(
                "/apis/{version}/namespaces/{}/horizontalpodautoscalers{}",
                self.namespace,
                create_query(self.dry_run, Some(&self.field_manager))
            );
            hpa = client.post(&path, &hpa).await?;
        }
        print_object(
            out,
            format.as_ref(),
            hpa,
            operation,
            dry_run,
            self.show_managed_fields,
        )
    }

    /// One visit of `Run`.
    async fn autoscale(
        &self,
        client: &ApiClient,
        target: &Target,
        discovery: &mut HashMap<String, Value>,
        out: &mut dyn Write,
    ) -> Result<()> {
        scale_for_resource(client, target, discovery).await?;
        let v2 = self.hpa_v2(target)?;
        if let Err(error) = self.handle(client, v2, out).await {
            if let Err(why) = self.can_create_v1() {
                bail!("failed to create autoscaling/v2 HPA and the configuration is incompatible with autoscaling/v1: {why} ({error})");
            }
            self.handle(client, self.hpa_v1(target), out).await?;
        }
        Ok(())
    }
}

/// `discoveryScaleResolver.ScaleForResource` (client-go/scale/util.go): the
/// resource must have a `scale` subresource. `discovery` keeps each
/// group-version's resource list, as the command's cached discovery client does.
async fn scale_for_resource(
    client: &ApiClient,
    target: &Target,
    discovery: &mut HashMap<String, Value>,
) -> Result<()> {
    let mapping = &target.mapping;
    let (path, group_version) = if mapping.group.is_empty() {
        (format!("/api/{}", mapping.version), mapping.version.clone())
    } else {
        let gv = format!("{}/{}", mapping.group, mapping.version);
        (format!("/apis/{gv}"), gv)
    };
    let resource = format!("{group_version}, Resource={}", mapping.plural);
    let list = match discovery.entry(path) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => {
            let list: Value = client.get(entry.key()).await.map_err(|e| {
                anyhow!("unable to fetch discovery information for {resource}: {e}")
            })?;
            entry.insert(list)
        }
    };
    let subresource = format!("{}/scale", mapping.plural);
    let found = list["resources"]
        .as_array()
        .is_some_and(|r| r.iter().any(|r| r["name"] == subresource.as_str()));
    if !found {
        bail!(
            "cannot autoscale a {}: could not find scale subresource for {resource} in discovery information",
            mapping.kind
        );
    }
    Ok(())
}

/// `AutoscaleOptions.Validate` and `Run`.
pub async fn execute(client: &ApiClient, o: &AutoscaleOptions) -> Result<()> {
    o.validate()?;
    printer(o.output.as_deref())?;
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
    let mut out = std::io::stdout();
    let mut discovery = HashMap::new();
    let mut count = 0;
    for target in &targets {
        match o.autoscale(client, target, &mut discovery, &mut out).await {
            Ok(()) => count += 1,
            Err(e) => errors.push(e),
        }
    }
    aggregate(errors).map_or(Ok(()), Err)?;
    if count == 0 {
        bail!("no objects passed to autoscale");
    }
    Ok(())
}

/// `CreateOptions` query: `dryRun=All` for server dry run, `fieldManager`.
pub fn create_query(dry_run: DryRunStrategy, field_manager: Option<&str>) -> String {
    // Shared with create.go's CreateOptions encoding (URL-escapes the manager).
    create_common::create_query(field_manager.unwrap_or(""), "", dry_run)
}
