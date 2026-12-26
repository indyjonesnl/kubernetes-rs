//! `kubectl certificate approve|deny`
//! (`staging/src/k8s.io/kubectl/pkg/cmd/certificates/certificates.go`,
//! release-1.35).

use super::pair_command::{infos, PairArgs};
use super::patch::{print_object, printer};
use crate::resource_builder::aggregate;
use anyhow::{bail, Result};
use kubernetes_rs_client::api_status::is_conflict;
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::{json, Value};
use std::io::Write;

/// `CertificateOptions` and `--force`.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct CertificateArgs {
    /// Names of the CertificateSigningRequests
    pub csr_names: Vec<String>,
    /// Update the CSR even if it already has the condition
    #[arg(long)]
    pub force: bool,
    /// Filename identifying the resource to update
    #[arg(short = 'f', long = "filename", value_delimiter = ',')]
    pub filenames: Vec<String>,
    /// Process the directory used in -f, --filename recursively
    #[arg(short = 'R', long)]
    pub recursive: bool,
    /// Process the kustomization directory
    #[arg(short = 'k', long)]
    pub kustomize: Option<String>,
    /// Output format: json, yaml, kyaml, name, jsonpath, go-template
    #[arg(short = 'o', long)]
    pub output: Option<String>,
    /// Keep the managedFields when printing objects in JSON or YAML
    #[arg(long)]
    pub show_managed_fields: bool,
}

/// The condition one of the two commands adds, and the one that forbids it.
#[derive(Debug, Clone, Copy)]
pub enum Decision {
    Approve,
    Deny,
}

impl Decision {
    /// The condition type, the one it excludes, its reason and message.
    fn condition(self) -> (&'static str, &'static str, &'static str, &'static str) {
        match self {
            Decision::Approve => (
                "Approved",
                "Denied",
                "KubectlApprove",
                "This CSR was approved by kubectl certificate approve.",
            ),
            Decision::Deny => (
                "Denied",
                "Approved",
                "KubectlDeny",
                "This CSR was denied by kubectl certificate deny.",
            ),
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Decision::Approve => "approved",
            Decision::Deny => "denied",
        }
    }
}

/// `addConditionIfNeeded`: add the condition unless `csr` has it, and report
/// whether it had it. `--force` does not undo the opposite decision.
fn add_condition_if_needed(csr: &mut Value, decision: Decision) -> Result<bool> {
    let (kind, excluded, reason, message) = decision.condition();
    let mut present = false;
    for condition in csr
        .pointer("/status/conditions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        match condition["type"].as_str() {
            Some(t) if t == excluded => {
                let name = csr["metadata"]["name"].as_str().unwrap_or_default();
                bail!("certificate signing request \"{name}\" is already {t}");
            }
            Some(t) => present |= t == kind,
            None => {}
        }
    }
    if present {
        return Ok(true);
    }
    let condition = json!({
        "type": kind,
        "status": "True",
        "reason": reason,
        "message": message,
        // `metav1.Now()` as `Time.MarshalJSON` writes it.
        "lastUpdateTime": chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    });
    if !csr["status"].is_object() {
        csr["status"] = json!({});
    }
    let conditions = &mut csr["status"]["conditions"];
    if !conditions.is_array() {
        *conditions = json!([]);
    }
    if let Some(conditions) = conditions.as_array_mut() {
        conditions.push(condition);
    }
    Ok(false)
}

/// `modifyCertificateCondition` for one object of the builder. Returns the
/// object to print: the one the builder read.
async fn modify(
    client: &ApiClient,
    mut object: Value,
    decision: Decision,
    force: bool,
) -> Result<Value> {
    for attempt in 0.. {
        let api_version = object["apiVersion"].as_str().unwrap_or_default();
        let group = api_version.split_once('/').map_or("", |(g, _)| g);
        let kind = object["kind"].as_str().unwrap_or_default();
        if (group, kind) != ("certificates.k8s.io", "CertificateSigningRequest") {
            let dot = if group.is_empty() { "" } else { "." };
            bail!(
                "can only handle CertificateSigningRequest.certificates.k8s.io objects, got {kind}{dot}{group}"
            );
        }
        let name = object["metadata"]["name"].as_str().unwrap_or_default();
        // The typed client: always v1, whatever version was read.
        let path = format!("/apis/certificates.k8s.io/v1/certificatesigningrequests/{name}");
        let mut csr: Value = match client.get(&path).await {
            Ok(csr) => csr,
            Err(GetError::NotFound(status)) => {
                let message = anyhow::Error::from(status);
                bail!("could not find v1 version of {name}: {message}");
            }
            Err(GetError::Other(e)) => return Err(e),
        };
        if add_condition_if_needed(&mut csr, decision)? && !force {
            break;
        }
        match client
            .put::<_, Value>(&format!("{path}/approval"), &csr)
            .await
        {
            Ok(_) => break,
            Err(e) if is_conflict(&e) && attempt < 10 => {
                // `info.Get`.
                object = client.get(&path).await.map_err(|e| match e {
                    GetError::NotFound(status) => status.into(),
                    GetError::Other(e) => e,
                })?;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(object)
}

/// `Validate` and `modifyCertificateCondition`.
pub async fn execute(
    client: &ApiClient,
    decision: Decision,
    a: &CertificateArgs,
    out: &mut dyn Write,
) -> Result<()> {
    let format = printer(a.output.as_deref())?;
    let kustomize = a.kustomize.as_deref().filter(|k| !k.is_empty());
    let from_files = !a.filenames.is_empty() || kustomize.is_some();
    if a.csr_names.is_empty() && !from_files {
        bail!("one or more CSRs must be specified as <name> or -f <filename>");
    }
    // `ResourceNames`: a name may be TYPE/NAME, others are CSR names.
    let resources: Vec<String> = a
        .csr_names
        .iter()
        .map(|n| {
            if n.contains('/') {
                n.clone()
            } else {
                format!("certificatesigningrequests/{n}")
            }
        })
        .collect();
    let selection = PairArgs {
        args: resources.clone(),
        filenames: a.filenames.clone(),
        recursive: a.recursive,
        kustomize: kustomize.map(str::to_string),
        ..Default::default()
    };
    let read = infos(client, &selection, &resources).await?;
    let mut errors = read.errors;
    let mut found = 0;
    for info in read.infos {
        let result = match modify(client, info.object, decision, a.force).await {
            Ok(object) => {
                found += 1;
                print_object(
                    out,
                    format.as_ref(),
                    object,
                    decision.operation(),
                    "none",
                    a.show_managed_fields,
                )
            }
            Err(e) => Err(e),
        };
        errors.extend(result.err());
    }
    match aggregate(errors) {
        Some(e) => Err(e),
        None => {
            if found == 0 {
                writeln!(out, "No resources found")?;
            }
            Ok(())
        }
    }
}
