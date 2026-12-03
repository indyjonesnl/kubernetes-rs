use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde::Deserialize;
use std::fs;
use std::io::{self, Read};

/// Compute the API path for a given resource kind, apiVersion, namespace, and name.
/// Returns the full path including the resource name (for PUT requests).
pub fn resource_path(
    api_version: &str,
    kind: &str,
    namespace: Option<&str>,
    name: &str,
) -> Result<String> {
    let (base, resource) = match kind {
        // Core v1 namespaced resources
        "Pod" => ("/api/v1", "pods"),
        "Service" => ("/api/v1", "services"),
        "ConfigMap" => ("/api/v1", "configmaps"),
        "Secret" => ("/api/v1", "secrets"),
        "ServiceAccount" => ("/api/v1", "serviceaccounts"),
        "Endpoints" => ("/api/v1", "endpoints"),
        "PersistentVolumeClaim" => ("/api/v1", "persistentvolumeclaims"),
        "ResourceQuota" => ("/api/v1", "resourcequotas"),
        "LimitRange" => ("/api/v1", "limitranges"),
        "ReplicationController" => ("/api/v1", "replicationcontrollers"),
        "Event" => ("/api/v1", "events"),

        // Core v1 cluster-scoped resources
        "Namespace" => {
            return Ok(format!("/api/v1/namespaces/{}", name));
        }
        "Node" => {
            return Ok(format!("/api/v1/nodes/{}", name));
        }
        "PersistentVolume" => {
            return Ok(format!("/api/v1/persistentvolumes/{}", name));
        }

        // apps/v1
        "Deployment" => ("/apis/apps/v1", "deployments"),
        "StatefulSet" => ("/apis/apps/v1", "statefulsets"),
        "DaemonSet" => ("/apis/apps/v1", "daemonsets"),
        "ReplicaSet" => ("/apis/apps/v1", "replicasets"),

        // batch/v1
        "Job" => ("/apis/batch/v1", "jobs"),
        "CronJob" => ("/apis/batch/v1", "cronjobs"),

        // networking.k8s.io/v1
        "Ingress" => ("/apis/networking.k8s.io/v1", "ingresses"),
        "NetworkPolicy" => ("/apis/networking.k8s.io/v1", "networkpolicies"),

        // rbac.authorization.k8s.io/v1 namespaced
        "Role" => ("/apis/rbac.authorization.k8s.io/v1", "roles"),
        "RoleBinding" => ("/apis/rbac.authorization.k8s.io/v1", "rolebindings"),

        // rbac.authorization.k8s.io/v1 cluster-scoped
        "ClusterRole" => {
            return Ok(format!(
                "/apis/rbac.authorization.k8s.io/v1/clusterroles/{}",
                name
            ));
        }
        "ClusterRoleBinding" => {
            return Ok(format!(
                "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/{}",
                name
            ));
        }

        // storage.k8s.io/v1
        "StorageClass" => {
            return Ok(format!("/apis/storage.k8s.io/v1/storageclasses/{}", name));
        }

        // scheduling.k8s.io/v1
        "PriorityClass" => {
            return Ok(format!(
                "/apis/scheduling.k8s.io/v1/priorityclasses/{}",
                name
            ));
        }

        // apiextensions.k8s.io/v1
        "CustomResourceDefinition" => {
            return Ok(format!(
                "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{}",
                name
            ));
        }

        // snapshot.storage.k8s.io/v1
        "VolumeSnapshot" => ("/apis/snapshot.storage.k8s.io/v1", "volumesnapshots"),
        "VolumeSnapshotClass" => {
            return Ok(format!(
                "/apis/snapshot.storage.k8s.io/v1/volumesnapshotclasses/{}",
                name
            ));
        }

        // autoscaling/v1 or v2
        "HorizontalPodAutoscaler" => {
            let base = format!("/apis/{}", api_version);
            let ns = namespace.unwrap_or("default");
            return Ok(format!(
                "{}/namespaces/{}/horizontalpodautoscalers/{}",
                base, ns, name
            ));
        }

        // policy/v1
        "PodDisruptionBudget" => ("/apis/policy/v1", "poddisruptionbudgets"),

        // For unknown kinds, try to construct the path from apiVersion
        _ => {
            // If apiVersion contains a slash (e.g., "apps/v1"), it's an API group
            if api_version.contains('/') {
                let base = format!("/apis/{}", api_version);
                let plural = kind_to_plural(kind);
                if let Some(ns) = namespace {
                    return Ok(format!("{}/namespaces/{}/{}/{}", base, ns, plural, name));
                } else {
                    return Ok(format!("{}/{}/{}", base, plural, name));
                }
            } else {
                let plural = kind_to_plural(kind);
                if let Some(ns) = namespace {
                    return Ok(format!("/api/v1/namespaces/{}/{}/{}", ns, plural, name));
                } else {
                    return Ok(format!("/api/v1/{}/{}", plural, name));
                }
            }
        }
    };

    // Namespaced resource
    let ns = namespace.unwrap_or("default");
    Ok(format!("{}/namespaces/{}/{}/{}", base, ns, resource, name))
}

/// Simple heuristic to pluralize a Kind name.
pub fn kind_to_plural(kind: &str) -> String {
    let lower = kind.to_lowercase();
    if lower.ends_with("ss")
        || lower.ends_with("ch")
        || lower.ends_with("sh")
        || lower.ends_with('x')
    {
        format!("{}es", lower)
    } else if lower.ends_with('s') {
        lower
    } else if lower.ends_with('y')
        && !lower.ends_with("ey")
        && !lower.ends_with("ay")
        && !lower.ends_with("oy")
    {
        format!("{}ies", &lower[..lower.len() - 1])
    } else {
        format!("{}s", lower)
    }
}

/// Kind to lowercase resource name for output (e.g., "Deployment" -> "deployment.apps")
pub fn kind_to_output_name(kind: &str, api_version: &str) -> String {
    let lower = kind.to_lowercase();
    if api_version == "v1" || api_version.is_empty() {
        lower
    } else if let Some(group) = api_version.split('/').next() {
        if group == "v1" || group == api_version {
            lower
        } else {
            format!("{}.{}", lower, group)
        }
    } else {
        lower
    }
}

/// The `kubectl replace` flags handled here (replace.go:60-110).
#[derive(Debug, Clone, Default)]
pub struct ReplaceOptions {
    /// `--dry-run`: `none` (default), `client` or `server`.
    pub dry_run: String,
    /// `--force`: delete the resource, wait, then create it again.
    pub force: bool,
    /// `--timeout` for the deletion wait (0 = the 5 minute default).
    pub timeout: std::time::Duration,
    /// `--save-config`: write the object's configuration into the
    /// `last-applied-configuration` annotation (`CreateOrUpdateAnnotation`).
    pub save_config: bool,
    /// `--field-manager` (replace.go:104; default `kubectl-replace`).
    pub field_manager: String,
}

/// `cmdutil.AddFieldManagerFlagVar(cmd, &o.fieldManager, "kubectl-replace")`.
pub const DEFAULT_FIELD_MANAGER: &str = "kubectl-replace";

/// `ReplaceOptions.Validate` (replace.go:218-230).
pub fn validate_options(o: &ReplaceOptions, timeout_set: bool) -> Result<(), String> {
    // `cmdutil.GetDryRunStrategy` (cmd/util/helpers.go).
    if !matches!(o.dry_run.as_str(), "" | "none" | "client" | "server") {
        return Err(format!(
            "Invalid dry-run value ({}). Must be \"none\", \"server\", or \"client\".",
            o.dry_run
        ));
    }
    if timeout_set && !o.force {
        return Err("--timeout must have --force specified".into());
    }
    if o.force && !matches!(o.dry_run.as_str(), "" | "none") {
        return Err("--dry-run can not be used when --force is set".into());
    }
    Ok(())
}

pub async fn execute(client: &ApiClient, file: &str) -> Result<()> {
    execute_with(client, file, &ReplaceOptions::default()).await
}

/// `ReplaceOptions.Run` (replace.go:262-300) and `forceReplace` (:303-420).
pub async fn execute_with(client: &ApiClient, file: &str, opts: &ReplaceOptions) -> Result<()> {
    let contents = if file == "-" {
        let mut buffer = String::new();
        io::stdin()
            .read_to_string(&mut buffer)
            .context("Failed to read from stdin")?;
        buffer
    } else {
        fs::read_to_string(file).context("Failed to read file")?
    };

    // Support multi-document YAML files
    let mut count = 0;
    for document in serde_yaml::Deserializer::from_str(&contents) {
        let value = serde_yaml::Value::deserialize(document)?;

        if value.is_null() {
            continue;
        }

        count += 1;
        if opts.force {
            force_replace_resource(client, &value, opts).await?;
        } else {
            replace_resource(client, &value, opts).await?;
        }
    }
    if opts.force && count == 0 {
        anyhow::bail!("no objects passed to replace");
    }

    Ok(())
}

struct Identity<'a> {
    kind: &'a str,
    api_version: &'a str,
    name: &'a str,
    namespace: Option<&'a str>,
}

fn identity(value: &serde_yaml::Value) -> Result<Identity<'_>> {
    let kind = value
        .get("kind")
        .and_then(|k| k.as_str())
        .context("Missing 'kind' field in resource")?;

    let api_version = value
        .get("apiVersion")
        .and_then(|v| v.as_str())
        .context("Missing 'apiVersion' field in resource")?;

    let metadata = value
        .get("metadata")
        .context("Missing 'metadata' field in resource")?;

    let name = metadata
        .get("name")
        .and_then(|n| n.as_str())
        .context("Missing 'metadata.name' field in resource")?;

    let namespace = metadata.get("namespace").and_then(|n| n.as_str());
    Ok(Identity {
        kind,
        api_version,
        name,
        namespace,
    })
}

/// Query string of the replace `UpdateOptions`: `fieldManager` and, for a
/// server dry run, `dryRun=All`.
pub fn replace_query(opts: &ReplaceOptions) -> String {
    let mut q = Vec::new();
    let fm = if opts.field_manager.is_empty() {
        DEFAULT_FIELD_MANAGER
    } else {
        opts.field_manager.as_str()
    };
    q.push(format!("fieldManager={fm}"));
    if opts.dry_run == "server" {
        q.push("dryRun=All".to_string());
    }
    format!("?{}", q.join("&"))
}

async fn replace_resource(
    client: &ApiClient,
    value: &serde_yaml::Value,
    opts: &ReplaceOptions,
) -> Result<()> {
    let dry_run = opts.dry_run.as_str();
    let id = identity(value)?;
    let path = resource_path(id.api_version, id.kind, id.namespace, id.name)?;

    // Convert to JSON for the PUT request
    let mut json_value: serde_json::Value = serde_yaml::from_value(value.clone())?;
    if opts.save_config {
        crate::commands::apply::set_last_applied_annotation(&mut json_value);
    }
    let output_name = kind_to_output_name(id.kind, id.api_version);
    let query = replace_query(opts);

    match dry_run {
        // `o.PrintObj(info.Object)` with the "(dry run)" name-printer suffix.
        "client" => {
            println!("{}/{} replaced (dry run)", output_name, id.name);
            return Ok(());
        }
        "server" => {
            let _: serde_json::Value = client.put(&format!("{path}{query}"), &json_value).await?;
            println!("{}/{} replaced (server dry run)", output_name, id.name);
            return Ok(());
        }
        _ => {}
    }
    let _result: serde_json::Value = client.put(&format!("{path}{query}"), &json_value).await?;

    println!("{}/{} replaced", output_name, id.name);

    Ok(())
}

/// `forceReplace`: delete (grace period 1, ignore not found), poll until the
/// object is gone (1s period, `--timeout` or 5m), then create it again.
async fn force_replace_resource(
    client: &ApiClient,
    value: &serde_yaml::Value,
    opts: &ReplaceOptions,
) -> Result<()> {
    let id = identity(value)?;
    let path = resource_path(id.api_version, id.kind, id.namespace, id.name)?;
    let output_name = kind_to_output_name(id.kind, id.api_version);

    // Complete (replace.go:190-196): grace period 0 becomes 1 and waits.
    let params = [("gracePeriodSeconds".to_string(), "1".to_string())];
    let status = client.delete_with_options(&path, &params, None).await?;
    if status != reqwest::StatusCode::NOT_FOUND {
        println!("{}/{} deleted", output_name, id.name);
    }

    let timeout = if opts.timeout.is_zero() {
        std::time::Duration::from_secs(300)
    } else {
        opts.timeout
    };
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match client.get::<serde_json::Value>(&path).await {
            Err(kubernetes_rs_client::http::GetError::NotFound(_)) => break,
            Err(e) => return Err(anyhow::anyhow!("{e}")),
            Ok(_) => {
                if tokio::time::Instant::now() >= deadline {
                    anyhow::bail!("timed out waiting for the condition");
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }

    // Create: the collection path is the item path without the name.
    let collection = path
        .rsplit_once('/')
        .map(|(c, _)| c.to_string())
        .unwrap_or(path);
    let json_value: serde_json::Value = serde_yaml::from_value(value.clone())?;
    let _: serde_json::Value = client.post(&collection, &json_value).await?;
    println!("{}/{} replaced", output_name, id.name);
    Ok(())
}
