use crate::commands::run_attach::{self, RunOptions};
use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_validation_base::metav1::is_env_var_name;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

/// The `kubectl run` flags consumed by the pod generator
/// (`pkg/cmd/run/run.go` `addRunFlags`).
#[derive(Debug, Default, Clone)]
pub struct RunPodParams {
    pub name: String,
    pub image: String,
    pub port: Option<u16>,
    pub env: Vec<String>,
    pub labels: Option<String>,
    pub annotations: Vec<String>,
    /// `--restart`; empty means unset.
    pub restart: String,
    pub image_pull_policy: String,
    pub stdin: bool,
    pub tty: bool,
    pub leave_stdin_open: bool,
    pub privileged: bool,
    pub requests: String,
    pub limits: String,
    pub serviceaccount: String,
    /// `--overrides` (`OverrideOptions.Overrides`); empty means none.
    pub overrides: String,
    /// `--override-type`; empty means the default, `merge`.
    pub override_type: String,
    /// `--command`: use the extra args as `command` instead of `args`.
    pub command: bool,
    pub args: Vec<String>,
    /// `--record` (run.go `RunOptions.Recorder`).
    pub recorder: crate::record::Recorder,
}

/// `getRestartPolicy` (`pkg/cmd/run/run.go:515`).
pub fn get_restart_policy(restart: &str, interactive: bool) -> Result<String> {
    if restart.is_empty() {
        return Ok(if interactive { "OnFailure" } else { "Always" }.to_string());
    }
    match restart {
        "Always" | "OnFailure" | "Never" => Ok(restart.to_string()),
        _ => anyhow::bail!("invalid restart policy: {}", restart),
    }
}

/// `verifyImagePullPolicy` (`pkg/cmd/run/run.go:534`).
pub fn verify_image_pull_policy(policy: &str) -> Result<()> {
    match policy {
        "Always" | "IfNotPresent" | "Never" | "" => Ok(()),
        _ => anyhow::bail!("invalid image pull policy: {}", policy),
    }
}

/// `generate.ParseLabels` (`pkg/generate/generate.go:178`).
pub fn parse_labels(spec: &str) -> Result<BTreeMap<String, String>> {
    if spec.is_empty() {
        anyhow::bail!("no label spec passed");
    }
    let mut labels = BTreeMap::new();
    for part in spec.split(',') {
        let kv: Vec<&str> = part.split('=').collect();
        if kv.len() != 2 {
            anyhow::bail!("unexpected label spec: {}", part);
        }
        if kv[0].is_empty() {
            anyhow::bail!("unexpected empty label key");
        }
        labels.insert(kv[0].to_string(), kv[1].to_string());
    }
    Ok(labels)
}

/// `cmdutil.ParsePairs` with `supportRemove=false`
/// (`pkg/cmd/util/helpers.go:778`).
pub fn parse_pairs(pairs: &[String], pair_type: &str) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    let mut invalid: Vec<&str> = Vec::new();
    for p in pairs {
        match p.split_once('=') {
            Some((k, v)) if !p.starts_with('=') => {
                out.insert(k.to_string(), v.to_string());
            }
            _ => invalid.push(p),
        }
    }
    if !invalid.is_empty() {
        anyhow::bail!("invalid {} format: {}", pair_type, invalid.join(", "));
    }
    Ok(out)
}

/// `parseEnvs` (`pkg/generate/versioned/run.go`).
pub fn parse_envs(envs: &[String]) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(envs.len());
    for env in envs {
        let Some((name, value)) = env.split_once('=') else {
            anyhow::bail!("invalid env: {}", env);
        };
        if name.is_empty() || !is_env_var_name(name).is_empty() {
            anyhow::bail!("invalid env: {}", env);
        }
        out.push(json!({"name": name, "value": value}));
    }
    Ok(out)
}

/// `populateResourceListV1` (`pkg/generate/versioned/run.go:133`).
pub fn populate_resource_list(spec: &str) -> Result<Option<Map<String, Value>>> {
    if spec.is_empty() {
        return Ok(None);
    }
    let mut result = Map::new();
    for statement in spec.split(',') {
        let parts: Vec<&str> = statement.split('=').collect();
        if parts.len() != 2 {
            anyhow::bail!(
                "Invalid argument syntax {}, expected <resource>=<value>",
                statement
            );
        }
        let q = Quantity::parse(parts[1]).map_err(|e| anyhow::anyhow!("{}", e))?;
        result.insert(parts[0].to_string(), Value::String(q.to_string()));
    }
    Ok(Some(result))
}

/// `BasicPod.Generate` (`pkg/generate/versioned/run.go`): the Pod
/// `kubectl run` creates.
pub fn generate_pod(p: &RunPodParams) -> Result<Value> {
    if p.name.is_empty() {
        anyhow::bail!("'name' is a required parameter");
    }
    let envs = parse_envs(&p.env)?;
    let annotations = parse_pairs(&p.annotations, "annotations")?;
    let labels = match p.labels.as_deref() {
        Some(l) if !l.is_empty() => parse_labels(l)?,
        _ => BTreeMap::from([("run".to_string(), p.name.clone())]),
    };
    let mut resources = Map::new();
    if let Some(l) = populate_resource_list(&p.limits)? {
        resources.insert("limits".into(), Value::Object(l));
    }
    if let Some(r) = populate_resource_list(&p.requests)? {
        resources.insert("requests".into(), Value::Object(r));
    }
    let restart = if p.restart.is_empty() {
        "Always"
    } else {
        p.restart.as_str()
    };

    let mut container = json!({"name": p.name, "image": p.image});
    if p.stdin {
        container["stdin"] = json!(true);
        if !p.leave_stdin_open {
            container["stdinOnce"] = json!(true);
        }
    }
    if p.tty {
        container["tty"] = json!(true);
    }
    if !resources.is_empty() {
        container["resources"] = Value::Object(resources);
    }
    if p.privileged {
        container["securityContext"] = json!({"privileged": true});
    }
    // updatePodContainers
    if !p.args.is_empty() {
        let key = if p.command { "command" } else { "args" };
        container[key] = json!(p.args);
    }
    if !envs.is_empty() {
        container["env"] = json!(envs);
    }
    if !p.image_pull_policy.is_empty() {
        container["imagePullPolicy"] = json!(p.image_pull_policy);
    }
    // updatePodPorts
    if let Some(port) = p.port {
        container["ports"] = json!([{"containerPort": port}]);
    }

    let mut metadata = json!({"name": p.name, "labels": labels});
    if !annotations.is_empty() {
        metadata["annotations"] = json!(annotations);
    }
    let mut spec = json!({
        "containers": [container],
        "dnsPolicy": "ClusterFirst",
        "restartPolicy": restart,
    });
    if !p.serviceaccount.is_empty() {
        spec["serviceAccountName"] = json!(p.serviceaccount);
    }
    Ok(json!({"apiVersion": "v1", "kind": "Pod", "metadata": metadata, "spec": spec}))
}

/// `reference.ReferenceRegexp` (vendor/github.com/distribution/reference/regexp.go).
pub(crate) const REFERENCE_PATTERN: &str = concat!(
    r"^(?:(?:(?:(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9])",
    r"(?:\.(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9]))*|\[(?:[a-fA-F0-9:]+)\])(?::[0-9]+)?/)?",
    r"[a-z0-9]+(?:(?:[._]|__|[-]+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:[._]|__|[-]+)[a-z0-9]+)*)*)",
    r"(?::[0-9A-Za-z_][0-9A-Za-z_.-]{0,127})?",
    r"(?:@[A-Za-z][A-Za-z0-9]*(?:[-_+.][A-Za-z][A-Za-z0-9]*)*:[0-9a-fA-F]{32,})?$",
);

/// `RunOptions.Run` validations that precede generation
/// (`pkg/cmd/run/run.go:244`), minus attach/expose.
pub fn validate_run(p: &RunPodParams) -> Result<String> {
    if p.image.is_empty() {
        anyhow::bail!("--image is required");
    }
    if !regex::Regex::new(REFERENCE_PATTERN)?.is_match(&p.image) {
        anyhow::bail!("Invalid image name {:?}: invalid reference format", p.image);
    }
    if p.tty && !p.stdin {
        anyhow::bail!("-i/--stdin is required for containers with -t/--tty=true");
    }
    let restart = get_restart_policy(&p.restart, p.stdin)?;
    verify_image_pull_policy(&p.image_pull_policy)?;
    Ok(restart)
}

/// `Overrider.Apply` (`staging/src/k8s.io/kubectl/pkg/cmd/util/override_options.go`)
/// over `Merge` / `StrategicMerge` / `JSONPatch` (`cmd/util/helpers.go:572-632`):
/// the generated object is patched with the `--overrides` fragment using the
/// `--override-type` method (default `merge`, RFC 7396). The result must still
/// be an object, as upstream's decode would otherwise fail ("Requires that the
/// object supply a valid apiVersion field").
pub fn apply_overrides(obj: &Value, overrides: &str, override_type: &str) -> Result<Value> {
    if overrides.is_empty() {
        return Ok(obj.clone());
    }
    let patched = patch_overrides(obj, overrides, override_type)?;
    // `runtime.Decode(codec, patched)` (helpers.go:580-586): the result must
    // still be a registered kind. `run` creates a Pod, so only v1/Pod decodes
    // here (upstream's decode would also accept another registered kind, which
    // the pods endpoint then rejects).
    let field = |k: &str| patched.get(k).and_then(Value::as_str).unwrap_or("");
    let (api_version, kind) = (field("apiVersion"), field("kind"));
    if api_version != "v1" || kind != "Pod" {
        anyhow::bail!("no kind \"{kind}\" is registered for version \"{api_version}\" in scheme");
    }
    serde_json::from_value::<kubernetes_rs_common::resources::Pod>(patched.clone())
        .map_err(|e| anyhow::anyhow!("couldn't decode the overridden Pod: {e}"))?;
    Ok(patched)
}

/// The patch itself, before the result is decoded.
pub(crate) fn patch_overrides(obj: &Value, overrides: &str, override_type: &str) -> Result<Value> {
    use kubernetes_rs_common::patch::{apply_patch_with_body, PatchSchema, PatchType};
    let patch_type = match if override_type.is_empty() {
        "merge"
    } else {
        override_type
    } {
        "json" => PatchType::JsonPatch,
        "merge" => PatchType::JsonMergePatch,
        "strategic" => PatchType::StrategicMergePatch,
        other => anyhow::bail!("invalid override type: {}", other),
    };
    let fragment: Value =
        serde_json::from_str(overrides).map_err(|e| anyhow::anyhow!("invalid --overrides: {e}"))?;
    // json-patch.v4 `test` compares scalars by their raw bytes, so the
    // fragment text travels with the decoded patch (`patch.Apply(target)`).
    let schema = PatchSchema::for_object(obj);
    let patched = apply_patch_with_body(
        obj,
        &fragment,
        Some(overrides.as_bytes()),
        patch_type,
        schema.as_ref(),
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(patched)
}

pub async fn execute(
    client: &ApiClient,
    namespace: &str,
    enforce_namespace: bool,
    mut params: RunPodParams,
    dry_run: Option<&str>,
    options: RunOptions,
) -> Result<()> {
    let restart = validate_run(&params)?;
    params.restart = restart;
    let dry = matches!(dry_run, Some("client" | "server"));
    run_attach::validate(&params, &options, dry)?;
    let name = params.name.clone();
    let generated = generate_pod(&params)?;
    // createGeneratedObject: overrides are applied to the generated object.
    let mut pod = apply_overrides(&generated, &params.overrides, &params.override_type)?;

    // run.go:624: after the overrides, before a dry run prints the object.
    params.recorder.record(&mut pod);

    // `--expose` (run.go:322-329): generated after the pod, recorded like it.
    let mut service = match params.port.filter(|_| options.expose) {
        Some(port) => {
            let mut service = run_attach::generate_service(&params, port)?;
            params.recorder.record(&mut service);
            Some(service)
        }
        None => None,
    };

    // Handle dry-run
    if let Some(dr) = dry_run {
        if dr == "client" {
            // `createGeneratedObject` (run.go:645-649): the client dry-run sets
            // the namespace only when `o.EnforceNamespace`. A created object is
            // sent as generated/overridden: the namespace only picks the URL
            // (`Helper.Create(o.Namespace, false, obj)`).
            if enforce_namespace {
                pod["metadata"]["namespace"] = json!(namespace);
            }
            // Service first, as upstream: `createGeneratedObject` prints
            // nothing, `generateService` prints the service itself
            // (run.go:580, then `---`), and the pod is printed only at the end
            // of `Run` (run.go:405-406).
            if let Some(service) = service.as_mut() {
                if enforce_namespace {
                    service["metadata"]["namespace"] = json!(namespace);
                }
                println!("{}---", crate::printers::go_yaml::marshal(service)?);
            }
            // Just print the resource
            let yaml = crate::printers::go_yaml::marshal(&pod)?;
            print!("{}", yaml);
            return Ok(());
        }
    }

    let path = format!("/api/v1/namespaces/{}/pods", namespace);
    let query = if let Some(dr) = dry_run {
        if dr == "server" {
            format!("{}?dryRun=All", path)
        } else {
            path
        }
    } else {
        path
    };

    // The printer's suffix for a server dry run.
    let suffix = if dry { " (server dry run)" } else { "" };
    let _result: serde_json::Value = client
        .post(&query, &pod)
        .await
        .context("Failed to create pod")?;

    // The service is printed as soon as it exists, attached or not, and ahead
    // of the pod: `generateService` calls `o.PrintObj` itself (run.go:580),
    // while the pod is printed at the end of `Run` (run.go:405-406). Its error
    // does not stop the attach (run.go:322-329, 418).
    let mut exposed = Ok(());
    if let Some(service) = &service {
        let mut path = format!("/api/v1/namespaces/{namespace}/services");
        if dry {
            path.push_str("?dryRun=All");
        }
        match client.post::<_, Value>(&path, service).await {
            Ok(_) => println!("service/{name} created{suffix}"),
            Err(e) => exposed = Err(e.context("Failed to create service")),
        }
    }

    if options.attach {
        let result = run_attach::attach(client, namespace, &params, &options).await;
        // `defer o.removeCreatedObjects` (run.go:343): also after a failure,
        // and its error is discarded, never replacing the attach result.
        if options.remove {
            let created_service = service.is_some() && exposed.is_ok();
            let _ =
                run_attach::remove(client, namespace, &name, created_service, options.quiet).await;
        }
        return result;
    }

    println!("pod/{name} created{suffix}");
    exposed
}
