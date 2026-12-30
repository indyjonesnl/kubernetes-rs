use crate::commands::apply::collect_files;
use crate::commands::create_common::{
    create_or_update_annotation, create_printer, create_query, get_dry_run_strategy,
    get_validation_directive, CreateSubcommandOptions, DryRunStrategy,
};
pub use crate::commands::create_sources::parse_file_source;
use crate::commands::create_sources::{self, go_marshal, DataSources};
use crate::commands::debug::random_suffix;
use crate::commands::describe::typed::status_message;
use crate::commands::get::OutputFormat;
use crate::commands::patch::print_object;
use crate::discovery::RestMapper;
use crate::record::Recorder;
use crate::resource_builder::{
    add_source_to_err, aggregate, check_selection, file_target, resource_requests, Selection,
};
use crate::types::{CreateCommands, CreateFlags, SecretCommands, ServiceCommands};
use crate::validation::Validator;
use anyhow::{anyhow, Context, Result};
use base64::Engine;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::go_duration::parse_go_duration;
use kubernetes_rs_common::label_selector::{LabelOperator, LabelSelector};
use kubernetes_rs_validation_base::metav1::{is_dns1123_subdomain, is_valid_port_name};
use serde_json::{json, Value};
use std::fs;
use std::io::{IsTerminal, Write};

// ── Subcommand dispatch ─────────────────────────────────────────────────────

/// `CreateSubcommandOptions.Complete` + `.Run` (create_subcommand.go /
/// create.go:372-460) for a generated object: honour `--dry-run`, `-o`,
/// `--save-config`, `--validate` and `--field-manager`, then print.
///
/// The generators put `namespace` on the object only under
/// `if o.EnforceNamespace` (e.g. create_configmap.go:234-237); otherwise the
/// request path alone names it.
async fn finish(
    client: &ApiClient,
    flags: &CreateFlags,
    namespace: &str,
    enforce_namespace: bool,
    obj: &Value,
) -> Result<()> {
    let mut obj = obj.clone();
    if !enforce_namespace {
        if let Some(m) = obj.get_mut("metadata").and_then(Value::as_object_mut) {
            m.remove("namespace");
        }
    }
    let opts = complete_options(flags, namespace)?;
    // Discovery is only needed to POST; a client dry run never leaves the process.
    let mut mapper = if opts.dry_run == DryRunStrategy::Client {
        RestMapper::new(Vec::new())
    } else {
        RestMapper::from_server(client).await?
    };
    print!("{}", opts.run(client, &mut mapper, obj).await?);
    Ok(())
}

/// The mapper `Validate` and the rule generation read `resources` through.
/// Upstream's is lazy, so nothing is discovered when no resource is named.
async fn rule_mapper(client: &ApiClient, resources: &[String]) -> Result<RestMapper> {
    if resources.iter().all(|r| r == "*") {
        return Ok(RestMapper::new(Vec::new()));
    }
    RestMapper::from_server(client).await
}

pub use crate::commands::create_role::{build_cluster_role, build_role};

/// `CreateSubcommandOptions.Complete` (create.go:372).
pub fn complete_options(flags: &CreateFlags, namespace: &str) -> Result<CreateSubcommandOptions> {
    create_printer(flags.output.as_deref().unwrap_or(""))?;
    Ok(CreateSubcommandOptions {
        dry_run: get_dry_run_strategy(&flags.dry_run)?,
        create_annotation: flags.save_config,
        field_manager: flags.field_manager.clone(),
        validation_directive: get_validation_directive(&flags.validate)?.to_string(),
        output: flags.output.clone().unwrap_or_default(),
        namespace: namespace.to_string(),
        enforce_namespace: false,
    })
}

/// `enforce_namespace`: `--namespace` was given before the subcommand.
pub async fn execute_subcommand(
    client: &ApiClient,
    cmd: &CreateCommands,
    default_namespace: &str,
    enforce_namespace: bool,
) -> Result<()> {
    // `ToRawKubeConfigLoader().Namespace()`'s second return.
    let enforced = |flag: &Option<String>| enforce_namespace || flag.is_some();
    // `Token` is a subresource request, not an object create.
    match cmd {
        CreateCommands::ClusterRole {
            flags,
            name,
            verb,
            resource,
            resource_name,
            non_resource_url,
            aggregation_rule,
        } => {
            let mapper = rule_mapper(client, resource).await?;
            let body = build_cluster_role(
                &mapper,
                name,
                verb,
                resource,
                resource_name,
                non_resource_url,
                aggregation_rule,
            )?;
            finish(client, flags, default_namespace, false, &body).await?;
        }
        CreateCommands::ClusterRoleBinding {
            flags,
            name,
            clusterrole,
            user,
            group,
            serviceaccount,
        } => {
            let body = build_cluster_role_binding(name, clusterrole, user, group, serviceaccount)?;
            finish(client, flags, default_namespace, false, &body).await?;
        }
        CreateCommands::ConfigMap {
            flags,
            name,
            from_literal,
            from_file,
            from_env_file,
            append_hash,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            validate_env_file(from_env_file, from_literal, from_file)?;
            let mut body = build_configmap(name, ns, from_literal, from_file)?;
            if !from_env_file.is_empty() {
                let mut sources = DataSources::new(false);
                sources.add_env_files(from_env_file)?;
                sources.set_on(&mut body);
            }
            if *append_hash {
                create_sources::append_hash(&mut body, None);
            }
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::CronJob {
            flags,
            name,
            image,
            schedule,
            restart,
            namespace,
            command,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let body = build_cronjob(name, ns, image, schedule, restart, command);
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::Ingress {
            flags,
            name,
            ingress_class,
            rule,
            default_backend,
            annotation,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            validate_ingress(rule, default_backend.as_deref(), annotation)?;
            let body = build_ingress(
                name,
                ns,
                ingress_class.as_deref(),
                rule,
                default_backend.as_deref(),
                annotation,
            )?;
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::Job {
            flags,
            name,
            image,
            from,
            namespace,
            command,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            // `CreateJobOptions.Validate` (create_job.go).
            let image = image.as_deref().filter(|i| !i.is_empty());
            let from = from.as_deref().filter(|f| !f.is_empty());
            let body = match (image, from) {
                (Some(image), None) => build_job(name, ns, image, command),
                (None, Some(_)) if !command.is_empty() => {
                    anyhow::bail!("cannot specify --from and command")
                }
                (None, Some(from)) => {
                    job_from_cronjob(name, ns, &get_cronjob(client, from, ns).await?)
                }
                _ => anyhow::bail!("either --image or --from must be specified"),
            };
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::Pdb {
            flags,
            name,
            selector,
            min_available,
            max_unavailable,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let body = build_pdb(
                name,
                ns,
                selector,
                min_available.as_deref(),
                max_unavailable.as_deref(),
            )?;
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::Role {
            flags,
            name,
            verb,
            resource,
            resource_name,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let mapper = rule_mapper(client, resource).await?;
            let body = build_role(&mapper, name, ns, verb, resource, resource_name)?;
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::RoleBinding {
            flags,
            name,
            clusterrole,
            role,
            user,
            group,
            serviceaccount,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let body = build_role_binding(
                name,
                ns,
                clusterrole.as_deref(),
                role.as_deref(),
                user,
                group,
                serviceaccount,
            )?;
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::Secret { subcommand } => {
            execute_secret_subcommand(client, subcommand, default_namespace, enforce_namespace)
                .await?;
        }
        CreateCommands::ServiceAccount {
            flags,
            name,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let body = build_service_account(name, ns);
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::Token {
            name,
            audience,
            duration,
            bound_object_kind,
            bound_object_name,
            bound_object_uid,
            namespace,
            output,
        } => {
            // `ToRawKubeConfigLoader().Namespace()`: an empty `--namespace`
            // is no override (client_config.go).
            let ns = namespace
                .as_deref()
                .filter(|ns| !ns.is_empty())
                .unwrap_or(default_namespace);
            // `TokenOptions.Complete` builds the printer before `Validate`.
            let format = create_printer(output.as_deref().unwrap_or(""))?;
            // `TokenOptions.Validate`.
            if name.is_empty() {
                anyhow::bail!("service account name is required");
            }
            if ns.is_empty() {
                anyhow::bail!("--namespace is required");
            }
            let body = build_token_request(
                audience,
                duration.as_deref(),
                bound_object_kind.as_deref(),
                bound_object_name.as_deref(),
                bound_object_uid.as_deref(),
            )?;
            // `TokenOptions.Run` (create_token.go).
            let mut response: Value = client
                .post(
                    &format!("/api/v1/namespaces/{}/serviceaccounts/{}/token", ns, name),
                    &body,
                )
                .await
                .map_err(|err| {
                    let message = status_message(&format!("{err:#}"));
                    anyhow::anyhow!("failed to create token: {message}")
                })?;
            if let Some(token) = response
                .get("status")
                .and_then(|s| s.get("token"))
                .and_then(|t| t.as_str())
                .filter(|t| !t.is_empty())
            {
                let mut out = std::io::stdout();
                // `PrintFlags.OutputFlagSpecified`
                if output.is_some() {
                    // The typed client's `TypeSetter`.
                    response["apiVersion"] = json!("authentication.k8s.io/v1");
                    response["kind"] = json!("TokenRequest");
                    let format = format.map(OutputFormat::typed);
                    print_object(
                        &mut out,
                        format.as_ref(),
                        response,
                        "created",
                        "none",
                        false,
                    )?;
                } else if out.is_terminal() {
                    // A newline only when printing interactively.
                    writeln!(out, "{token}")?;
                } else {
                    write!(out, "{token}")?;
                }
                out.flush()?;
            } else {
                anyhow::bail!("failed to create token: no token in server response");
            }
        }
        CreateCommands::Namespace { flags, name } => {
            let body = build_namespace(name);
            finish(client, flags, default_namespace, false, &body).await?;
        }
        CreateCommands::Deployment {
            flags,
            name,
            image,
            replicas,
            port,
            command,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            // `CreateDeploymentOptions.Validate` (create_deployment.go).
            if image.len() > 1 && !command.is_empty() {
                anyhow::bail!("cannot specify multiple --image options and command");
            }
            let body = build_deployment(name, ns, image, command, *replicas, *port);
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        CreateCommands::Service { subcommand } => {
            execute_service_subcommand(client, subcommand, default_namespace, enforce_namespace)
                .await?;
        }
        CreateCommands::PriorityClass {
            flags,
            name,
            value,
            global_default,
            preemption_policy,
            description,
        } => {
            let body = build_priority_class(
                name,
                *value,
                *global_default,
                preemption_policy,
                description.as_deref(),
            );
            finish(client, flags, default_namespace, false, &body).await?;
        }
        CreateCommands::Quota {
            flags,
            name,
            hard,
            scopes,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let mut body = build_quota(name, ns, hard.as_deref())?;
            if let Some(scopes) = scopes.as_deref().filter(|s| !s.is_empty()) {
                body["spec"]["scopes"] = json!(parse_scopes(scopes)?);
            }
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
    }
    Ok(())
}

async fn execute_secret_subcommand(
    client: &ApiClient,
    cmd: &SecretCommands,
    default_namespace: &str,
    enforce_namespace: bool,
) -> Result<()> {
    let enforced = |flag: &Option<String>| enforce_namespace || flag.is_some();
    match cmd {
        SecretCommands::Generic {
            flags,
            name,
            from_literal,
            from_file,
            secret_type,
            from_env_file,
            append_hash,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            validate_env_file(from_env_file, from_literal, from_file)?;
            let mut body =
                build_secret_generic(name, ns, from_literal, from_file, secret_type.as_deref())?;
            if !from_env_file.is_empty() {
                let mut sources = DataSources::new(true);
                sources.add_env_files(from_env_file)?;
                sources.set_on(&mut body);
            }
            if *append_hash {
                let hashed_type = secret_type.as_deref().unwrap_or_default();
                create_sources::append_hash(&mut body, Some(hashed_type));
            }
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        SecretCommands::DockerRegistry {
            flags,
            name,
            docker_server,
            docker_username,
            docker_password,
            docker_email,
            from_file,
            append_hash,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let mut body = if from_file.is_empty() {
                build_secret_docker_registry(
                    name,
                    ns,
                    docker_server,
                    docker_username.as_deref(),
                    docker_password.as_deref(),
                    docker_email.as_deref(),
                )?
            } else {
                build_secret_docker_registry_from_files(name, ns, from_file)?
            };
            if *append_hash {
                create_sources::append_hash(&mut body, Some(DOCKER_CONFIG_JSON_TYPE));
            }
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        SecretCommands::Tls {
            flags,
            name,
            cert,
            key,
            append_hash,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let mut body = build_secret_tls(name, ns, cert, key)?;
            if *append_hash {
                create_sources::append_hash(&mut body, Some("kubernetes.io/tls"));
            }
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
    }
    Ok(())
}

// ── JSON builders (public for testing) ──────────────────────────────────────

pub fn build_cluster_role_binding(
    name: &str,
    clusterrole: &str,
    users: &[String],
    groups: &[String],
    service_accounts: &[String],
) -> Result<Value> {
    let subjects = build_subjects(users, groups, service_accounts)?;
    let mut binding = json!({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "ClusterRoleBinding",
        "metadata": { "name": name },
        "roleRef": {
            "apiGroup": "rbac.authorization.k8s.io",
            "kind": "ClusterRole",
            "name": clusterrole,
        },
    });
    set_subjects(&mut binding, subjects);
    Ok(binding)
}

/// Upstream appends each subject to a nil slice, which `omitempty` drops.
fn set_subjects(binding: &mut Value, subjects: Value) {
    if subjects.as_array().is_some_and(|s| !s.is_empty()) {
        binding["subjects"] = subjects;
    }
}

pub fn build_configmap(
    name: &str,
    namespace: &str,
    from_literal: &[String],
    from_file: &[String],
) -> Result<Value> {
    let mut sources = DataSources::new(false);
    sources.add_files(from_file)?;
    sources.add_literals(from_literal)?;

    let mut config_map = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
    });
    sources.set_on(&mut config_map);
    Ok(config_map)
}

pub fn build_cronjob(
    name: &str,
    namespace: &str,
    image: &str,
    schedule: &str,
    restart: &str,
    command: &[String],
) -> Value {
    let mut container = json!({
        "name": name,
        "image": image,
    });
    if !command.is_empty() {
        container["command"] = json!(command);
    }

    json!({
        "apiVersion": "batch/v1",
        "kind": "CronJob",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "spec": {
            "schedule": schedule,
            "jobTemplate": {
                "metadata": { "name": name },
                "spec": {
                    "template": {
                        "spec": {
                            "containers": [container],
                            "restartPolicy": restart,
                        }
                    }
                }
            }
        }
    })
}

/// `ruleRegex` (pkg/cmd/create/create_ingress.go). It is not anchored at the
/// end, and Go's `\w` is ASCII.
const INGRESS_RULE_REGEX: &str =
    r"^[0-9A-Za-z_*\-.]*/.*=[0-9A-Za-z_\-]+:[0-9A-Za-z_\-]+(,tls=?([0-9A-Za-z_\-]+)?)?";

fn invalid_ingress_rule(rule: &str) -> anyhow::Error {
    anyhow!(
        "rule {rule} is invalid and should be in format host/path=svcname:svcport[,tls[=secret]]"
    )
}

/// `CreateIngressOptions.Validate` (create_ingress.go).
pub fn validate_ingress(
    rules: &[String],
    default_backend: Option<&str>,
    annotations: &[String],
) -> Result<()> {
    let default_backend = default_backend.unwrap_or_default();
    if default_backend.is_empty() && rules.is_empty() {
        anyhow::bail!("not enough information provided: every ingress has to either specify a default-backend (which catches all traffic) or a list of rules (which catch specific paths)");
    }
    let rule_regex =
        regex::Regex::new(INGRESS_RULE_REGEX).context("failed to compile the regex")?;
    if let Some(rule) = rules.iter().find(|rule| !rule_regex.is_match(rule)) {
        return Err(invalid_ingress_rule(rule));
    }
    if let Some(annotation) = annotations.iter().find(|a| !a.contains('=')) {
        anyhow::bail!("annotation {annotation} is invalid and should be in format key=[value]");
    }
    if !default_backend.is_empty() && default_backend.split(':').count() != 2 {
        anyhow::bail!("default-backend should be in format servicename:serviceport");
    }
    Ok(())
}

/// `buildIngressBackendSvc`: `service:port`, further `:` fields ignored.
fn ingress_backend_from(service: &str) -> Option<Value> {
    let mut fields = service.split(':');
    Some(build_ingress_backend(fields.next()?, fields.next()?))
}

/// `buildTLSRules`: a host is listed once, and rules naming the same secret
/// share an entry.
fn build_ingress_tls(rules: &[String]) -> Vec<Value> {
    let mut hosts_present = std::collections::HashSet::new();
    let mut entries: Vec<(Vec<&str>, &str)> = Vec::new();
    for rule in rules {
        let fields: Vec<&str> = rule.split(',').collect();
        let [host_path, tls] = fields[..] else {
            continue;
        };
        let host = host_path.split('/').next().unwrap_or_default();
        let secret = tls.split('=').nth(1).unwrap_or_default();
        if !hosts_present.insert(host) {
            continue;
        }
        if let Some((hosts, _)) = entries.iter_mut().find(|(_, s)| *s == secret) {
            hosts.push(host);
            continue;
        }
        let hosts: Vec<&str> = Some(host).filter(|h| !h.is_empty()).into_iter().collect();
        if !secret.is_empty() || !hosts.is_empty() {
            entries.push((hosts, secret));
        }
    }
    entries
        .into_iter()
        .map(|(hosts, secret)| {
            let mut tls = serde_json::Map::new();
            if !hosts.is_empty() {
                tls.insert("hosts".into(), json!(hosts));
            }
            if !secret.is_empty() {
                tls.insert("secretName".into(), json!(secret));
            }
            Value::Object(tls)
        })
        .collect()
}

/// `buildIngressRules` / `buildHTTPIngressPath`: the paths of one host are
/// gathered in one rule.
fn build_ingress_rules(rules: &[String]) -> Result<Vec<Value>> {
    let mut hosts: Vec<(&str, Vec<Value>)> = Vec::new();
    for rule in rules {
        let without_tls = rule.split(',').next().unwrap_or_default();
        // Upstream indexes these splits unchecked and panics on a rule such
        // as `a/b,c=svc:80`, which `ruleRegex` accepts.
        let (host, path_service) = without_tls
            .split_once('/')
            .ok_or_else(|| invalid_ingress_rule(rule))?;
        let mut fields = path_service.split('=');
        let raw_path = fields.next().unwrap_or_default();
        let backend = fields
            .next()
            .and_then(ingress_backend_from)
            .ok_or_else(|| invalid_ingress_rule(rule))?;
        let path = format!("/{raw_path}");
        // A trailing `*` asks for pathType Prefix and is not part of the path.
        let path = match path.strip_suffix('*') {
            Some(prefix) => json!({"path": prefix, "pathType": "Prefix", "backend": backend}),
            None => json!({"path": path, "pathType": "Exact", "backend": backend}),
        };
        match hosts.iter_mut().find(|(h, _)| *h == host) {
            Some((_, paths)) => paths.push(path),
            None => hosts.push((host, vec![path])),
        }
    }
    Ok(hosts
        .into_iter()
        .map(|(host, paths)| {
            let mut rule = json!({"http": {"paths": paths}});
            if !host.is_empty() {
                rule["host"] = json!(host);
            }
            rule
        })
        .collect())
}

/// `createIngress` (create_ingress.go), after [`validate_ingress`].
pub fn build_ingress(
    name: &str,
    namespace: &str,
    ingress_class: Option<&str>,
    rules: &[String],
    default_backend: Option<&str>,
    annotations: &[String],
) -> Result<Value> {
    let mut spec = serde_json::Map::new();

    if let Some(class) = ingress_class.filter(|c| !c.is_empty()) {
        spec.insert("ingressClassName".to_string(), json!(class));
    }

    if let Some(backend) = default_backend.filter(|b| !b.is_empty()) {
        let backend = ingress_backend_from(backend).ok_or_else(|| {
            anyhow!("default-backend should be in format servicename:serviceport")
        })?;
        spec.insert("defaultBackend".to_string(), backend);
    }

    let tls = build_ingress_tls(rules);
    if !tls.is_empty() {
        spec.insert("tls".to_string(), json!(tls));
    }
    let ingress_rules = build_ingress_rules(rules)?;
    if !ingress_rules.is_empty() {
        spec.insert("rules".to_string(), json!(ingress_rules));
    }

    let annot_map: serde_json::Map<String, Value> = annotations
        .iter()
        .filter_map(|a| a.split_once('='))
        .map(|(key, value)| (key.to_string(), json!(value)))
        .collect();

    let mut metadata = json!({
        "name": name,
        "namespace": namespace,
    });
    if !annot_map.is_empty() {
        metadata["annotations"] = json!(annot_map);
    }

    Ok(json!({
        "apiVersion": "networking.k8s.io/v1",
        "kind": "Ingress",
        "metadata": metadata,
        "spec": spec,
    }))
}

pub fn build_job(name: &str, namespace: &str, image: &str, command: &[String]) -> Value {
    let mut container = json!({
        "name": name,
        "image": image,
    });
    if !command.is_empty() {
        container["command"] = json!(command);
    }

    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "spec": {
            "template": {
                "spec": {
                    "containers": [container],
                    "restartPolicy": "Never",
                }
            }
        }
    })
}

/// The object `--from` names, as `CreateJobOptions.Run` (create_job.go) reads
/// it through the resource builder; only a CronJob is accepted.
async fn get_cronjob(client: &ApiClient, from: &str, namespace: &str) -> Result<Value> {
    let requests = resource_requests(std::slice::from_ref(&from.to_string()))?;
    let Some((resource, Some(name))) = requests.into_iter().next() else {
        anyhow::bail!("resource(s) were provided, but no name was specified");
    };
    let mut mapper = RestMapper::from_server(client).await?;
    let mapping = mapper
        .resolve_or_refresh(client, &resource)
        .await
        .ok_or_else(|| anyhow!("the server doesn't have a resource type \"{resource}\""))?;
    let object = crate::ops::get_value(client, mapping, Some(namespace), &name).await?;
    if mapping.group != "batch" || mapping.kind != "CronJob" {
        // `%T` of the typed object.
        anyhow::bail!("unknown object type *{}.{}", mapping.version, mapping.kind);
    }
    Ok(object)
}

/// `createJobFromCronJob` (create_job.go).
pub fn job_from_cronjob(name: &str, namespace: &str, cronjob: &Value) -> Value {
    let template = &cronjob["spec"]["jobTemplate"];
    let mut annotations = serde_json::Map::new();
    annotations.insert("cronjob.kubernetes.io/instantiate".into(), json!("manual"));
    if let Some(own) = template["metadata"]["annotations"].as_object() {
        annotations.extend(own.clone());
    }
    let mut metadata = json!({
        "name": name,
        "namespace": namespace,
        "annotations": annotations,
        // Not `NewControllerRef`: `blockOwnerDeletion` would need the
        // `cronjobs/finalizers` permission.
        "ownerReferences": [{
            "apiVersion": "batch/v1",
            "kind": "CronJob",
            "name": cronjob["metadata"]["name"],
            "uid": cronjob["metadata"]["uid"],
            "controller": true,
        }],
    });
    if let Some(labels) = template["metadata"]["labels"].as_object() {
        metadata["labels"] = json!(labels);
    }

    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": metadata,
        "spec": template["spec"],
    })
}

/// `PodDisruptionBudgetOpts.Validate` and `createPodDisruptionBudgets`
/// (create_pdb.go). An empty value is an unset flag.
pub fn build_pdb(
    name: &str,
    namespace: &str,
    selector: &str,
    min_available: Option<&str>,
    max_unavailable: Option<&str>,
) -> Result<Value> {
    if selector.is_empty() {
        anyhow::bail!("a selector must be specified");
    }
    let min_available = min_available.filter(|v| !v.is_empty());
    let max_unavailable = max_unavailable.filter(|v| !v.is_empty());
    let (field, flag, value) = match (min_available, max_unavailable) {
        (None, None) => anyhow::bail!("one of min-available or max-unavailable must be specified"),
        (Some(_), Some(_)) => {
            anyhow::bail!("min-available and max-unavailable cannot be both specified")
        }
        (Some(v), None) => ("minAvailable", "min-available", v),
        (None, Some(v)) => ("maxUnavailable", "max-unavailable", v),
    };
    // `^[0-9]+%?$`
    let digits = value.strip_suffix('%').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        anyhow::bail!("invalid format specified for {flag}");
    }

    let mut spec = json!({ "selector": parse_to_label_selector(selector)? });
    // `intstr.Parse`: an int32, or else the string.
    spec[field] = value
        .parse::<i32>()
        .map_or_else(|_| json!(value), |n| json!(n));

    Ok(json!({
        "apiVersion": "policy/v1",
        "kind": "PodDisruptionBudget",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "spec": spec,
    }))
}

pub fn build_role_binding(
    name: &str,
    namespace: &str,
    clusterrole: Option<&str>,
    role: Option<&str>,
    users: &[String],
    groups: &[String],
    service_accounts: &[String],
) -> Result<Value> {
    // `RoleBindingOptions.Validate`: an empty value is an unset flag.
    let clusterrole = clusterrole.filter(|r| !r.is_empty());
    let role = role.filter(|r| !r.is_empty());
    let (kind, role) = match (clusterrole, role) {
        (Some(name), None) => ("ClusterRole", name),
        (None, Some(name)) => ("Role", name),
        _ => anyhow::bail!("exactly one of clusterrole or role must be specified"),
    };
    let role_ref = json!({
        "apiGroup": "rbac.authorization.k8s.io",
        "kind": kind,
        "name": role,
    });

    let subjects = build_subjects(users, groups, service_accounts)?;

    let mut binding = json!({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "RoleBinding",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "roleRef": role_ref,
    });
    set_subjects(&mut binding, subjects);
    Ok(binding)
}

pub fn build_secret_generic(
    name: &str,
    namespace: &str,
    from_literal: &[String],
    from_file: &[String],
    secret_type: Option<&str>,
) -> Result<Value> {
    let mut sources = DataSources::new(true);
    sources.add_literals(from_literal)?;
    sources.add_files(from_file)?;

    let mut secret = json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "type": secret_type.unwrap_or("Opaque"),
    });
    sources.set_on(&mut secret);
    Ok(secret)
}

const DOCKER_CONFIG_JSON_TYPE: &str = "kubernetes.io/dockerconfigjson";
const DOCKER_CONFIG_JSON_KEY: &str = ".dockerconfigjson";

/// `DockerConfigEntry` (create_secret_docker.go), in Go's field order.
#[derive(serde::Serialize)]
struct DockerConfigEntry<'a> {
    username: &'a str,
    password: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    email: &'a str,
    auth: String,
}

pub fn build_secret_docker_registry(
    name: &str,
    namespace: &str,
    server: &str,
    username: Option<&str>,
    password: Option<&str>,
    email: Option<&str>,
) -> Result<Value> {
    let username = username.unwrap_or("");
    let password = password.unwrap_or("");

    if username.is_empty() || password.is_empty() || server.is_empty() {
        anyhow::bail!(DOCKER_CREDENTIALS_REQUIRED);
    }

    let entry = DockerConfigEntry {
        username,
        password,
        email: email.unwrap_or(""),
        auth: base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}")),
    };
    // `json.Marshal(DockerConfigJSON{..})`, HTML escapes included: the bytes
    // are what `--append-hash` hashes.
    let config = format!(
        "{{\"auths\":{{{}:{}}}}}",
        go_marshal(&json!(server)),
        serde_json::to_string(&entry)?
            .replace('<', "\\u003c")
            .replace('>', "\\u003e")
            .replace('&', "\\u0026")
    );
    let encoded = base64::engine::general_purpose::STANDARD.encode(config);

    Ok(json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "type": DOCKER_CONFIG_JSON_TYPE,
        "data": {
            DOCKER_CONFIG_JSON_KEY: encoded,
        }
    }))
}

const DOCKER_CREDENTIALS_REQUIRED: &str = "either --from-file or the combination of --docker-username, --docker-password and --docker-server is required";

/// `--from-file` of `create secret docker-registry`: a source without a key is
/// stored as `.dockerconfigjson` (create_secret_docker.go `Complete`).
fn build_secret_docker_registry_from_files(
    name: &str,
    namespace: &str,
    from_file: &[String],
) -> Result<Value> {
    let from_file: Vec<String> = from_file
        .iter()
        .map(|source| {
            if source.contains('=') {
                source.clone()
            } else {
                format!("{DOCKER_CONFIG_JSON_KEY}={source}")
            }
        })
        .collect();
    build_secret_generic(
        name,
        namespace,
        &[],
        &from_file,
        Some(DOCKER_CONFIG_JSON_TYPE),
    )
}

pub fn build_secret_tls(
    name: &str,
    namespace: &str,
    cert_path: &str,
    key_path: &str,
) -> Result<Value> {
    let cert_data =
        fs::read(cert_path).with_context(|| format!("Failed to read cert file: {}", cert_path))?;
    let key_data =
        fs::read(key_path).with_context(|| format!("Failed to read key file: {}", key_path))?;

    let cert_encoded = base64::engine::general_purpose::STANDARD.encode(&cert_data);
    let key_encoded = base64::engine::general_purpose::STANDARD.encode(&key_data);

    Ok(json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "type": "kubernetes.io/tls",
        "data": {
            "tls.crt": cert_encoded,
            "tls.key": key_encoded,
        }
    }))
}

pub fn build_service_account(name: &str, namespace: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "ServiceAccount",
        "metadata": {
            "name": name,
            "namespace": namespace,
        }
    })
}

/// `boundObjectKinds` (create_token.go), all of API version `v1`.
const BOUND_OBJECT_KINDS: [&str; 3] = ["Node", "Pod", "Secret"];

/// The `--duration` flag, `TokenOptions.Validate` and the request
/// `TokenOptions.Run` sends (create_token.go).
pub fn build_token_request(
    audiences: &[String],
    duration: Option<&str>,
    bound_object_kind: Option<&str>,
    bound_object_name: Option<&str>,
    bound_object_uid: Option<&str>,
) -> Result<Value> {
    const SECOND: i64 = 1_000_000_000;
    // `DurationVar`, unset is 0.
    let duration = duration
        .map(|d| {
            parse_go_duration(d)
                .map_err(|e| anyhow!("invalid argument \"{d}\" for \"--duration\" flag: {e}"))
        })
        .transpose()?
        .unwrap_or(0);
    let kind = bound_object_kind.unwrap_or_default();
    let obj_name = bound_object_name.unwrap_or_default();
    let uid = bound_object_uid.unwrap_or_default();

    if duration < 0 {
        anyhow::bail!("--duration must be greater than or equal to 0");
    }
    if duration % SECOND != 0 {
        anyhow::bail!("--duration cannot be expressed in units less than seconds");
    }
    if audiences.iter().any(String::is_empty) {
        anyhow::bail!("--audience must not be an empty string");
    }
    if kind.is_empty() {
        if !obj_name.is_empty() {
            anyhow::bail!("--bound-object-name can only be set if --bound-object-kind is provided");
        }
        if !uid.is_empty() {
            anyhow::bail!("--bound-object-uid can only be set if --bound-object-kind is provided");
        }
    } else {
        if !BOUND_OBJECT_KINDS.contains(&kind) {
            anyhow::bail!(
                "supported --bound-object-kind values are {}",
                BOUND_OBJECT_KINDS.join(", ")
            );
        }
        if obj_name.is_empty() {
            anyhow::bail!("--bound-object-name is required if --bound-object-kind is provided");
        }
    }

    let mut spec = json!({});
    if !audiences.is_empty() {
        spec["audiences"] = json!(audiences);
    }
    if duration > 0 {
        spec["expirationSeconds"] = json!(duration / SECOND);
    }
    if !kind.is_empty() {
        let mut bound_ref = json!({"kind": kind, "apiVersion": "v1", "name": obj_name});
        if !uid.is_empty() {
            bound_ref["uid"] = json!(uid);
        }
        spec["boundObjectRef"] = bound_ref;
    }

    Ok(json!({
        "apiVersion": "authentication.k8s.io/v1",
        "kind": "TokenRequest",
        "spec": spec,
    }))
}

async fn execute_service_subcommand(
    client: &ApiClient,
    cmd: &ServiceCommands,
    default_namespace: &str,
    enforce_namespace: bool,
) -> Result<()> {
    let enforced = |flag: &Option<String>| enforce_namespace || flag.is_some();
    match cmd {
        ServiceCommands::ClusterIP {
            flags,
            name,
            tcp,
            cluster_ip,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let cluster_ip = cluster_ip.as_deref().filter(|ip| !ip.is_empty());
            // A headless service needs no ports (`ServiceOptions.Validate`).
            if cluster_ip != Some("None") {
                require_tcp(tcp)?;
            }
            let body = build_service(name, ns, "ClusterIP", tcp, cluster_ip)?;
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        ServiceCommands::NodePort {
            flags,
            name,
            tcp,
            node_port,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            require_tcp(tcp)?;
            let mut body = build_service(name, ns, "NodePort", tcp, None)?;
            if *node_port != 0 {
                for port in body["spec"]["ports"].as_array_mut().into_iter().flatten() {
                    port["nodePort"] = json!(node_port);
                }
            }
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        ServiceCommands::LoadBalancer {
            flags,
            name,
            tcp,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            require_tcp(tcp)?;
            let body = build_service(name, ns, "LoadBalancer", tcp, None)?;
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
        ServiceCommands::ExternalName {
            flags,
            name,
            external_name,
            namespace,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            if !is_dns1123_subdomain(external_name).is_empty() {
                anyhow::bail!("invalid service external name {external_name}");
            }
            let body = build_service_external_name(name, ns, external_name);
            finish(client, flags, ns, enforced(namespace), &body).await?;
        }
    }
    Ok(())
}

// ── New JSON builders ───────────────────────────────────────────────────────

pub fn build_namespace(name: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": name,
        }
    })
}

/// The container name `buildPodSpec` derives from an image: its last path
/// segment without tag or digest, sanitized by `sanitizeAndUniquify`.
fn container_name(image: &str) -> String {
    let segment = image.rsplit('/').next().unwrap_or_default();
    let segment = segment.split(':').next().unwrap_or_default();
    let name = segment.split('@').next().unwrap_or_default();
    if !name.contains(['_', '.']) {
        return name.to_string();
    }
    format!("{}-{}", name.replace(['_', '.'], "-"), random_suffix())
}

/// `createDeployment` / `buildPodSpec` (create_deployment.go).
pub fn build_deployment(
    name: &str,
    namespace: &str,
    images: &[String],
    command: &[String],
    replicas: i32,
    port: Option<i32>,
) -> Value {
    let mut containers: Vec<Value> = images
        .iter()
        .map(|image| {
            let mut container = json!({"name": container_name(image), "image": image});
            if !command.is_empty() {
                container["command"] = json!(command);
            }
            container
        })
        .collect();
    // `--port` defaults to -1.
    if let (Some(port), Some(first)) = (port.filter(|p| *p >= 0), containers.first_mut()) {
        first["ports"] = json!([{ "containerPort": port }]);
    }

    json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": { "app": name },
        },
        "spec": {
            "replicas": replicas,
            "selector": {
                "matchLabels": { "app": name },
            },
            "template": {
                "metadata": {
                    "labels": { "app": name },
                },
                "spec": {
                    "containers": containers,
                }
            }
        }
    })
}

pub fn build_service(
    name: &str,
    namespace: &str,
    service_type: &str,
    tcp: &[String],
    cluster_ip: Option<&str>,
) -> Result<Value> {
    let mut ports: Vec<Value> = Vec::new();
    for tcp_spec in tcp {
        let (port, target_port) = parse_ports(tcp_spec)?;
        ports.push(json!({
            "name": tcp_spec.replace(':', "-"),
            "port": port,
            "targetPort": target_port,
            "protocol": "TCP",
        }));
    }

    let mut spec = json!({
        "type": service_type,
        "selector": { "app": name },
    });
    if !ports.is_empty() {
        spec["ports"] = json!(ports);
    }
    if let Some(ip) = cluster_ip {
        spec["clusterIP"] = json!(ip);
    }

    Ok(json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": { "app": name },
        },
        "spec": spec,
    }))
}

pub fn build_service_external_name(name: &str, namespace: &str, external_name: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "spec": {
            "type": "ExternalName",
            "externalName": external_name,
        }
    })
}

pub fn build_priority_class(
    name: &str,
    value: i32,
    global_default: bool,
    preemption_policy: &str,
    description: Option<&str>,
) -> Value {
    let mut pc = json!({
        "apiVersion": "scheduling.k8s.io/v1",
        "kind": "PriorityClass",
        "metadata": { "name": name },
        "value": value,
        "globalDefault": global_default,
        "preemptionPolicy": preemption_policy,
    });
    if let Some(desc) = description {
        pc["description"] = json!(desc);
    }
    pc
}

/// `createQuota` (create_quota.go): `--hard` through `populateResourceListV1`;
/// an empty one leaves `spec.hard` unset.
pub fn build_quota(name: &str, namespace: &str, hard: Option<&str>) -> Result<Value> {
    let hard = super::set::parse_resource_spec(hard)?;
    let mut spec = json!({});
    if !hard.is_empty() {
        spec["hard"] = json!(hard);
    }

    Ok(json!({
        "apiVersion": "v1",
        "kind": "ResourceQuota",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "spec": spec,
    }))
}

// ── Helpers ─────────────────────────────────────────────────────────────────

pub fn build_subjects(
    users: &[String],
    groups: &[String],
    service_accounts: &[String],
) -> Result<Value> {
    let mut subjects: Vec<Value> = Vec::new();

    for user in users {
        subjects.push(json!({
            "kind": "User",
            "apiGroup": "rbac.authorization.k8s.io",
            "name": user,
        }));
    }

    for group in groups {
        subjects.push(json!({
            "kind": "Group",
            "apiGroup": "rbac.authorization.k8s.io",
            "name": group,
        }));
    }

    for sa in service_accounts {
        let parts: Vec<&str> = sa.split(':').collect();
        if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
            anyhow::bail!("serviceaccount must be <namespace>:<name>");
        }
        subjects.push(json!({
            "kind": "ServiceAccount",
            "name": parts[1],
            "namespace": parts[0],
        }));
    }

    Ok(json!(subjects))
}

/// `parsePorts` (create_service.go): `port[:targetPort]`, the target a number
/// or a port name.
fn parse_ports(spec: &str) -> Result<(u16, Value)> {
    let mut parts = spec.split(':');
    let port = parts.next().unwrap_or_default();
    let port: u16 = port
        .parse()
        .with_context(|| format!("Invalid port number: {port}"))?;
    let Some(target) = parts.next() else {
        return Ok((port, json!(port)));
    };
    match target.parse::<i64>() {
        Ok(number) if (1..=65535).contains(&number) => Ok((port, json!(number))),
        Ok(_) => anyhow::bail!("must be between 1 and 65535, inclusive"),
        Err(_) => {
            let errs = is_valid_port_name(target);
            if !errs.is_empty() {
                anyhow::bail!(errs.join(","));
            }
            Ok((port, json!(target)))
        }
    }
}

/// `ServiceOptions.Validate`.
fn require_tcp(tcp: &[String]) -> Result<()> {
    if tcp.is_empty() {
        anyhow::bail!("at least one tcp port specifier must be provided");
    }
    Ok(())
}

/// `parseScopes` (create_quota.go:250): the server checks the values.
fn parse_scopes(spec: &str) -> Result<Vec<&str>> {
    spec.split(',')
        .map(|scope| {
            if scope.is_empty() {
                anyhow::bail!("invalid resource quota scope \"\"");
            }
            Ok(scope)
        })
        .collect()
}

/// `Validate` of the configmap and secret generators.
fn validate_env_file(env: &[String], literals: &[String], files: &[String]) -> Result<()> {
    if !env.is_empty() && !(literals.is_empty() && files.is_empty()) {
        anyhow::bail!("from-env-file cannot be combined with from-file or from-literal");
    }
    Ok(())
}

/// `metav1.ParseToLabelSelector` (apimachinery meta/v1/helpers.go:107).
pub fn parse_to_label_selector(selector: &str) -> Result<Value> {
    let parsed = LabelSelector::parse(selector)
        .map_err(|e| anyhow!("couldn't parse the selector string \"{selector}\": {e}"))?;
    let mut match_labels = serde_json::Map::new();
    let mut match_expressions = Vec::new();
    for requirement in parsed.requirements {
        let mut values = requirement.values.unwrap_or_default();
        values.sort();
        values.dedup();
        let operator = match requirement.operator {
            LabelOperator::Equals | LabelOperator::DoubleEquals => {
                let [value] = values.as_slice() else {
                    anyhow::bail!("equals operator must have exactly one value");
                };
                match_labels.insert(requirement.key, json!(value));
                continue;
            }
            LabelOperator::In => "In",
            LabelOperator::NotIn => "NotIn",
            LabelOperator::Exists => "Exists",
            LabelOperator::DoesNotExist => "DoesNotExist",
            LabelOperator::GreaterThan => {
                anyhow::bail!("\"gt\" isn't supported in label selectors")
            }
            LabelOperator::LessThan => anyhow::bail!("\"lt\" isn't supported in label selectors"),
            LabelOperator::NotEquals => {
                anyhow::bail!("\"!=\" is not a valid label selector operator")
            }
        };
        let mut expression = json!({"key": requirement.key, "operator": operator});
        if !values.is_empty() {
            expression["values"] = json!(values);
        }
        match_expressions.push(expression);
    }
    let mut out = json!({});
    if !match_labels.is_empty() {
        out["matchLabels"] = Value::Object(match_labels);
    }
    if !match_expressions.is_empty() {
        out["matchExpressions"] = Value::Array(match_expressions);
    }
    Ok(out)
}

pub fn parse_int_or_string(s: &str) -> Value {
    if s.ends_with('%') {
        json!(s)
    } else if let Ok(n) = s.parse::<i64>() {
        json!(n)
    } else {
        json!(s)
    }
}

pub fn build_ingress_backend(svc_name: &str, svc_port: &str) -> Value {
    // `intstr.Parse` (apimachinery/pkg/util/intstr/intstr.go) takes what fits
    // int32 as a number; `ServiceBackendPort.Number` is `omitempty`.
    let port = match svc_port.parse::<i32>() {
        Ok(0) => json!({}),
        Ok(num) => json!({ "number": num }),
        Err(_) => json!({ "name": svc_port }),
    };

    json!({
        "service": {
            "name": svc_name,
            "port": port,
        }
    })
}

// ── Legacy inline creation ──────────────────────────────────────────────────

/// Map positional `kubectl create <kind> <name>` arguments onto the matching
/// `create` subcommand.
///
/// Upstream has no free-form inline create: every `kubectl create <kind>` is a
/// cobra subcommand registered in `NewCmdCreate`
/// (staging/src/k8s.io/kubectl/pkg/cmd/create/create.go:136-152,
/// `cmd.AddCommand(NewCmdCreateNamespace(f, ioStreams))`). `create` itself has
/// a parent, so cobra's `legacyArgs` (cobra args.go:35, `!cmd.HasParent()`)
/// does not reject unknown words; they fall into `Run` ->
/// `o.Validate()` -> `RequireFilenameOrKustomize`
/// (cli-runtime/pkg/resource/builder.go:161-166), which returns
/// `must specify one of -f and -k`. Anything that is not a known subcommand
/// therefore reports exactly that.
pub fn inline_to_subcommand(args: &[String]) -> Result<CreateCommands> {
    match args.first().map(String::as_str) {
        Some("namespace" | "ns") => {
            // NameFromCommandArgs (kubectl/pkg/cmd/util/helpers.go)
            match &args[1..] {
                [] => anyhow::bail!("NAME is required"),
                [name] => Ok(CreateCommands::Namespace {
                    name: name.clone(),
                    flags: CreateFlags::default(),
                }),
                rest => anyhow::bail!("exactly one NAME is required, got {}", rest.len()),
            }
        }
        _ => anyhow::bail!("must specify one of -f and -k"),
    }
}

/// Execute inline resource creation (e.g., kubectl create namespace foo)
pub async fn execute_inline(
    client: &ApiClient,
    args: &[String],
    namespace: &str,
    enforce_namespace: bool,
) -> Result<()> {
    let cmd = inline_to_subcommand(args)?;
    execute_subcommand(client, &cmd, namespace, enforce_namespace).await
}

/// `CreateOptions` (create.go) for `kubectl create -f/-k`.
#[derive(Debug, Default)]
pub struct CreateFileArgs {
    pub files: Vec<String>,
    pub recursive: bool,
    pub kustomize: Option<String>,
    pub selector: Option<String>,
    pub namespace: String,
    /// `--namespace` was given: manifests must not name another one.
    pub enforce_namespace: bool,
    pub flags: CreateFlags,
    /// `--record`.
    pub recorder: Recorder,
}

/// `CreateOptions.RunCreate` (create.go:238-302).
pub async fn execute(client: &ApiClient, a: &CreateFileArgs, out: &mut dyn Write) -> Result<()> {
    let dry_run = get_dry_run_strategy(&a.flags.dry_run)?;
    let validation = get_validation_directive(&a.flags.validate)?;
    // `Complete`: the printer is built before anything is created.
    let format = create_printer(a.flags.output.as_deref().unwrap_or(""))?;
    let selection = Selection {
        namespace: &a.namespace,
        enforce_namespace: a.enforce_namespace,
        filenames: &a.files,
        recursive: a.recursive,
        kustomize: a.kustomize.as_deref(),
        ..Selection::default()
    };
    // `LabelSelectorParam`.
    let selector = match a.selector.as_deref().map(str::trim) {
        Some(sel) if !sel.is_empty() => Some(
            LabelSelector::parse(sel)
                .map_err(|e| anyhow!("the provided selector \"{sel}\" is not valid: {e}"))?,
        ),
        _ => None,
    };
    let mut errs = Vec::new();
    let mut validator = Validator::new(client, validation);
    let objects = read_sources(a, &mut validator, &mut errs).await?;

    // `--dry-run=client` also maps each object, as the builder does.
    let mut mapper = RestMapper::from_server(client).await?;
    let mut count = 0;
    for (source, object) in objects {
        if selector
            .as_ref()
            .is_some_and(|s| !s.matches_resource(&object))
        {
            continue;
        }
        let request = CreateRequest {
            dry_run,
            validation,
            args: a,
        };
        match create_one(client, &request, &selection, &mut mapper, object).await {
            Ok(created) => {
                count += 1;
                print_object(
                    out,
                    format.as_ref(),
                    created,
                    "created",
                    dry_run.name(),
                    false,
                )?;
            }
            Err(e) => errs.push(add_source_to_err("creating", &source, e)),
        }
    }
    if count == 0 && errs.is_empty() {
        anyhow::bail!("no objects passed to create");
    }
    aggregate(errs).map_or(Ok(()), Err)
}

/// The objects of `-f`/`-k`, each with the source it came from: one source at
/// a time, so that a failure can name it (`cmdutil.AddSourceToErr`). `-k` is a
/// single source.
pub(crate) async fn read_sources(
    a: &CreateFileArgs,
    validator: &mut Validator,
    errs: &mut Vec<anyhow::Error>,
) -> Result<Vec<(String, Value)>> {
    let sources = match &a.kustomize {
        Some(dir) => vec![dir.clone()],
        None => collect_files(&a.files, a.recursive)?,
    };
    let mut objects = Vec::new();
    for source in sources {
        let one = [source.clone()];
        let selection = Selection {
            namespace: &a.namespace,
            enforce_namespace: a.enforce_namespace,
            filenames: if a.kustomize.is_some() {
                &a.files
            } else {
                &one
            },
            recursive: a.recursive,
            kustomize: a.kustomize.as_deref(),
            ..Selection::default()
        };
        check_selection(&selection)?;
        let read = match &a.kustomize {
            Some(dir) => Ok(crate::commands::kustomize::build_yaml_preferring_external(
                dir.as_ref(),
            )?),
            None => crate::manifest::read_source(&source),
        };
        let (documents, parse_error) = match read {
            Ok(text) => crate::manifest::stream_documents(&text),
            Err(e) => (Vec::new(), Some(e)),
        };
        // `StreamVisitor.Visit`: a source stops at its first document that does
        // not parse or fails the builder's `Schema`; what came before is kept.
        let mut invalid = None;
        for document in documents {
            if let Err(e) = validator.validate(&source, &document).await {
                invalid = Some(e);
                break;
            }
            let read = crate::manifest::flatten(document);
            objects.extend(read.into_iter().map(|o| (source.clone(), o)));
        }
        match (invalid, parse_error) {
            (Some(e), _) => errs.push(e),
            (None, Some(e)) if a.kustomize.is_none() => {
                errs.push(anyhow!("error parsing {source}: {e:#}"))
            }
            (None, Some(e)) => return Err(e),
            (None, None) => {}
        }
    }
    Ok(objects)
}

/// The completed options one object is created with.
struct CreateRequest<'a> {
    dry_run: DryRunStrategy,
    validation: &'a str,
    args: &'a CreateFileArgs,
}

/// The visit function of `RunCreate`.
async fn create_one(
    client: &ApiClient,
    request: &CreateRequest<'_>,
    selection: &Selection<'_>,
    mapper: &mut RestMapper,
    object: Value,
) -> Result<Value> {
    let a = request.args;
    let target = file_target(client, selection, mapper, object).await?;
    let mut object = target.object.context("missing object")?;
    // `SetNamespace` (visitor.go).
    let namespace = target
        .mapping
        .namespaced
        .then_some(target.namespace.as_str());
    if let Some(m) = object.get_mut("metadata").and_then(Value::as_object_mut) {
        match namespace {
            Some(ns) => {
                m.insert("namespace".into(), ns.into());
            }
            // `FilterNamespace`: cluster-scoped objects carry none.
            None => {
                m.remove("namespace");
            }
        }
    }
    create_or_update_annotation(a.flags.save_config, &mut object);
    a.recorder.record(&mut object);
    if request.dry_run == DryRunStrategy::Client {
        return Ok(object);
    }
    let path = format!(
        "{}{}",
        crate::ops::build_path(&target.mapping, namespace, None),
        create_query(&a.flags.field_manager, request.validation, request.dry_run)
    );
    client.post(&path, &object).await
}
