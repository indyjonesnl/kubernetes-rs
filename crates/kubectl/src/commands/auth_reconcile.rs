//! `kubectl auth reconcile`
//! (`staging/src/k8s.io/kubectl/pkg/cmd/auth/reconcile.go`, release-1.35),
//! with the writes of
//! `staging/src/k8s.io/component-helpers/auth/rbac/reconciliation`.

use super::create_common::{get_dry_run_strategy, DryRunStrategy};
use super::patch::{print_object, printer};
use crate::resource_builder::{aggregate, read_objects, Selection};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::api_status::{
    is_already_exists, is_conflict, is_forbidden, is_not_found,
};
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::rbac_reconciliation::{
    compute_reconciled_role, compute_reconciled_role_binding, ReconcileOperation, ReconcileResult,
};
use kubernetes_rs_common::resources::rbac::{PolicyRule, Subject};
use serde_json::{json, Value};
use std::io::Write;

const RBAC_GROUP: &str = "rbac.authorization.k8s.io";

/// `ReconcileOptions`.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct ReconcileArgs {
    /// Filename identifying the resource to reconcile
    #[arg(short = 'f', long = "filename", value_delimiter = ',')]
    pub filenames: Vec<String>,
    /// Process the directory used in -f, --filename recursively
    #[arg(short = 'R', long)]
    pub recursive: bool,
    /// Process the kustomization directory
    #[arg(short = 'k', long)]
    pub kustomize: Option<String>,
    /// Namespace
    #[arg(short = 'n', long)]
    pub namespace: Option<String>,
    /// Remove extra permissions added to roles
    #[arg(long)]
    pub remove_extra_permissions: bool,
    /// Remove extra subjects added to rolebindings
    #[arg(long)]
    pub remove_extra_subjects: bool,
    /// Must be "none", "server", or "client"
    #[arg(long, default_value = "none", num_args = 0..=1, require_equals = true,
          default_missing_value = "unchanged")]
    pub dry_run: String,
    /// Output format: json, yaml, kyaml, name, jsonpath, go-template
    #[arg(short = 'o', long)]
    pub output: Option<String>,
    /// Keep the managedFields when printing objects in JSON or YAML
    #[arg(long)]
    pub show_managed_fields: bool,
}

/// One object of the manifests and where it lives on the server.
struct Target<'a> {
    expected: &'a Value,
    plural: &'static str,
    /// `Some` for Role and RoleBinding; empty when the manifest names none.
    namespace: Option<String>,
    name: String,
    binding: bool,
}

impl Target<'_> {
    fn collection(&self) -> String {
        let group = format!("/apis/{RBAC_GROUP}/v1");
        match self.namespace.as_deref().filter(|n| !n.is_empty()) {
            Some(ns) => format!("{group}/namespaces/{ns}/{}", self.plural),
            None => format!("{group}/{}", self.plural),
        }
    }

    fn path(&self) -> String {
        format!("{}/{}", self.collection(), self.name)
    }
}

/// What `printResults` prints: the object and the result. `operation` is
/// `None` for `ReconcileCreate`.
struct Outcome {
    result: ReconcileResult,
    create: bool,
}

/// `tryEnsureNamespace` (reconciliation/namespace.go).
async fn try_ensure_namespace(client: &ApiClient, namespace: &str) -> Result<()> {
    if namespace.is_empty() {
        // client-go refuses the GET of a nameless namespace.
        bail!("resource name may not be empty");
    }
    match client
        .get::<Value>(&format!("/api/v1/namespaces/{namespace}"))
        .await
    {
        Ok(_) => return Ok(()),
        Err(GetError::NotFound(_)) => {}
        Err(GetError::Other(e)) if is_forbidden(&e) => {}
        Err(GetError::Other(e)) => return Err(e),
    }
    let ns = json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}});
    match client.post::<_, Value>("/api/v1/namespaces", &ns).await {
        Err(e) if !is_already_exists(&e) && !is_forbidden(&e) => Err(e),
        _ => Ok(()),
    }
}

/// `ReconcileRoleOptions.run` and `ReconcileRoleBindingOptions.run`.
async fn run(
    client: &ApiClient,
    t: &Target<'_>,
    remove_extra: bool,
    confirm: bool,
) -> Result<Outcome> {
    let max_attempts = if t.binding { 3 } else { 2 };
    let path = t.path();
    for _ in 0..=max_attempts {
        let existing = match client.get::<Value>(&path).await {
            Ok(existing) => Some(existing),
            Err(GetError::NotFound(_)) => None,
            Err(GetError::Other(e)) => return Err(e),
        };
        let create = existing.is_none();
        let mut result = match &existing {
            Some(existing) if t.binding => {
                compute_reconciled_role_binding(existing, t.expected, remove_extra)
            }
            Some(existing) => compute_reconciled_role(existing, t.expected, remove_extra),
            None => ReconcileResult::create(t.expected, t.binding),
        };
        if result.protected || !confirm {
            return Ok(Outcome { result, create });
        }
        let recreate = result.operation == ReconcileOperation::Recreate;
        if let (true, Some(existing)) = (recreate, &existing) {
            let options = json!({"apiVersion": "v1", "kind": "DeleteOptions",
                "preconditions": {"uid": existing["metadata"]["uid"]}});
            match client.delete_checked(&path, &options).await {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                // Another object with another UID: look again.
                Err(e) if is_conflict(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        if create || recreate {
            if let Some(namespace) = &t.namespace {
                try_ensure_namespace(client, namespace).await?;
            }
            match client
                .post::<_, Value>(&t.collection(), &result.object)
                .await
            {
                Ok(created) => result.object = created,
                Err(e) if is_already_exists(&e) => continue,
                Err(e) => return Err(e),
            }
        } else if result.operation == ReconcileOperation::Update {
            match client.put::<_, Value>(&path, &result.object).await {
                Ok(updated) => result.object = updated,
                Err(e) if is_not_found(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        return Ok(Outcome { result, create });
    }
    Err(anyhow!("exceeded maximum attempts"))
}

/// `%+v` of a `[]string`.
fn go_list(items: Option<&Vec<String>>) -> String {
    format!("[{}]", items.map(|v| v.join(" ")).unwrap_or_default())
}

fn go_rule(r: &PolicyRule) -> String {
    format!(
        "{{Verbs:{} APIGroups:{} Resources:{} ResourceNames:{} NonResourceURLs:{}}}",
        go_list(Some(&r.verbs)),
        go_list(r.api_groups.as_ref()),
        go_list(r.resources.as_ref()),
        go_list(r.resource_names.as_ref()),
        go_list(r.non_resource_urls.as_ref()),
    )
}

fn go_subject(s: &Subject) -> String {
    format!(
        "{{Kind:{} APIGroup:{} Name:{} Namespace:{}}}",
        s.kind,
        s.api_group.as_deref().unwrap_or_default(),
        s.name,
        s.namespace.as_deref().unwrap_or_default(),
    )
}

/// The stderr part of `printResults`.
fn print_changes(err: &mut dyn Write, o: &Outcome, a: &ReconcileArgs) -> Result<()> {
    let r = &o.result;
    let operation = match r.operation {
        _ if o.create => "create",
        ReconcileOperation::None => return Ok(()),
        ReconcileOperation::Update => "update",
        ReconcileOperation::Recreate => "recreate",
    };
    let caveat = if r.protected {
        ", but object opted out (rbac.authorization.kubernetes.io/autoupdate: false)"
    } else {
        ""
    };
    writeln!(err, "\treconciliation required {operation}{caveat}")?;
    let mut section = |title: &str, lines: Vec<String>| -> Result<()> {
        if !lines.is_empty() {
            writeln!(err, "\t{title}:")?;
            for line in lines {
                writeln!(err, "\t\t{line}")?;
            }
        }
        Ok(())
    };
    let subjects = |s: &[Subject]| s.iter().map(go_subject).collect();
    let rules = |r: &[PolicyRule]| r.iter().map(go_rule).collect();
    section("missing subjects added", subjects(&r.missing_subjects))?;
    if a.remove_extra_subjects {
        section("extra subjects removed", subjects(&r.extra_subjects))?;
    }
    section("missing rules added", rules(&r.missing_rules))?;
    if a.remove_extra_permissions {
        section("extra rules removed", rules(&r.extra_rules))?;
    }
    Ok(())
}

/// The type switch of `RunReconcile`: `None` for the kinds it skips.
fn target<'a>(
    object: &'a Value,
    namespace: &str,
    enforce_namespace: bool,
) -> Result<Option<Target<'a>>> {
    let api_version = object["apiVersion"].as_str().unwrap_or_default();
    let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
    let kind = object["kind"].as_str().unwrap_or_default();
    let (plural, namespaced, binding) = match kind {
        "Role" => ("roles", true, false),
        "ClusterRole" => ("clusterroles", false, false),
        "RoleBinding" => ("rolebindings", true, true),
        "ClusterRoleBinding" => ("clusterrolebindings", false, true),
        _ => return Ok(None),
    };
    if group != RBAC_GROUP {
        return Ok(None);
    }
    if version != "v1" {
        bail!("only rbac.authorization.k8s.io/v1 is supported: not *{version}.{kind}");
    }
    // A local builder has no mapping, so `DefaultNamespace` and
    // `RequireNamespace` leave an object without a namespace as it is
    // (`Info.Namespaced`).
    let own = object["metadata"]["namespace"].as_str().unwrap_or_default();
    if enforce_namespace && !own.is_empty() && own != namespace {
        bail!(
            "the namespace from the provided object \"{own}\" does not match the namespace \
             \"{namespace}\". You must pass '--namespace={own}' to perform this operation."
        );
    }
    Ok(Some(Target {
        expected: object,
        plural,
        namespace: namespaced.then(|| own.to_string()),
        name: object["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        binding,
    }))
}

/// `Complete` and `RunReconcile`.
pub async fn execute(
    client: &ApiClient,
    a: &ReconcileArgs,
    default_namespace: &str,
    enforce_namespace: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<()> {
    let kustomize = a.kustomize.as_deref().filter(|k| !k.is_empty());
    if a.filenames.is_empty() && kustomize.is_none() {
        bail!("must specify one of -f and -k");
    }
    let dry_run = get_dry_run_strategy(&a.dry_run)?;
    if dry_run == DryRunStrategy::Server {
        bail!("--dry-run=server for command reconcile is not supported yet");
    }
    let format = printer(a.output.as_deref())?;
    let namespace = a.namespace.as_deref().unwrap_or(default_namespace);
    let enforce_namespace = enforce_namespace || a.namespace.is_some();
    let selection = Selection {
        args: &[],
        namespace,
        enforce_namespace,
        filenames: &a.filenames,
        recursive: a.recursive,
        kustomize,
        selector: None,
        field_selector: None,
        chunk_size: 0,
        all: false,
        all_namespaces: false,
    };
    let mut errors = Vec::new();
    for object in read_objects(&selection, &mut errors)? {
        let done = async {
            let Some(t) = target(&object, namespace, enforce_namespace)? else {
                return Ok(());
            };
            let remove_extra = if t.binding {
                a.remove_extra_subjects
            } else {
                a.remove_extra_permissions
            };
            // `retry.RetryOnConflict` with three steps and no delay.
            let mut steps = 0;
            let outcome = loop {
                steps += 1;
                match run(client, &t, remove_extra, dry_run == DryRunStrategy::None).await {
                    Err(e) if is_conflict(&e) && steps < 3 => {}
                    done => break done?,
                }
            };
            print_object(
                out,
                format.as_ref(),
                outcome.result.object.clone(),
                "reconciled",
                dry_run.name(),
                a.show_managed_fields,
            )?;
            print_changes(err, &outcome, a)
        }
        .await;
        let done: Result<()> = done;
        errors.extend(done.err());
    }
    match aggregate(errors) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}
