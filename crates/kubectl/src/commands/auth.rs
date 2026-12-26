use crate::commands::describe::rbac_hpa::{
    breakdown_rule, combine_resource_group, compact_rules, policy_rules, PolicyRule,
};
use crate::commands::get::OutputFormat;
use crate::discovery::RestMapper;
use crate::printers::table::tab_format;
use crate::types::AuthCommands;
use anyhow::Result;
use kubernetes_rs_client::api_status::{is_forbidden, is_not_found};
use kubernetes_rs_client::http::ApiClient;
use serde::Serialize;
use serde_json::{json, Value};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelfSubjectAccessReview {
    pub api_version: String,
    pub kind: String,
    pub spec: SelfSubjectAccessReviewSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelfSubjectAccessReviewSpec {
    pub resource_attributes: Option<ResourceAttributes>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceAttributes {
    pub namespace: Option<String>,
    pub verb: String,
    pub resource: String,
    pub name: Option<String>,
}

/// Verbs known for resource requests, upstream `resourceVerbs`
/// (kubectl/pkg/cmd/auth/cani.go).
const RESOURCE_VERBS: &[&str] = &[
    "get",
    "list",
    "watch",
    "create",
    "update",
    "patch",
    "delete",
    "deletecollection",
    "use",
    "bind",
    "impersonate",
    "*",
    "approve",
    "sign",
    "escalate",
    "attest",
];

/// Verbs known for non-resource URLs, upstream `nonResourceURLVerbs`.
const NON_RESOURCE_URL_VERBS: &[&str] = &[
    "get", "put", "post", "head", "options", "delete", "patch", "*",
];

/// Resources the server supports but discovery cannot list, upstream
/// `nonStandardResourceNames`.
const NON_STANDARD_RESOURCE_NAMES: &[&str] = &["users", "groups"];

/// Group/version/resource triple, upstream `schema.GroupVersionResource`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Gvr {
    pub group: String,
    pub version: String,
    pub resource: String,
}

impl Gvr {
    /// Whether the GVR is the zero value (`gvr == GroupVersionResource{}`).
    pub fn is_zero(&self) -> bool {
        self.group.is_empty() && self.version.is_empty() && self.resource.is_empty()
    }
}

/// Options of `kubectl auth can-i`, upstream `CanIOptions` (cani.go).
#[derive(Debug, Default)]
pub struct CanIOptions {
    pub all_namespaces: bool,
    pub quiet: bool,
    pub no_headers: bool,
    pub list: bool,
    pub namespace: String,
    pub verb: String,
    pub resource: Gvr,
    pub non_resource_url: String,
    pub subresource: String,
    pub resource_name: String,
    /// Warnings collected for stderr, each printed as `Warning: <msg>`.
    pub warnings: Vec<String>,
}

/// `o.resourceFor` (cani.go): resolve a resource argument through the REST
/// mapper, warning when the server does not know it.
pub fn resource_for(mapper: &RestMapper, arg: &str, warnings: &mut Vec<String>) -> Gvr {
    if arg == "*" {
        return Gvr {
            resource: arg.to_string(),
            ..Default::default()
        };
    }
    // schema.ParseResourceArg: "resource.version.group" or "resource.group".
    let lower = arg.to_lowercase();
    let (resource, group) = match lower.split_once('.') {
        Some((r, g)) => (r.to_string(), g.to_string()),
        None => (lower.clone(), String::new()),
    };
    let fully_specified = lower.splitn(3, '.').collect::<Vec<_>>();
    let mut found = None;
    if fully_specified.len() == 3 {
        let (r, v, g) = (fully_specified[0], fully_specified[1], fully_specified[2]);
        found = mapper
            .resolve(r)
            .filter(|m| m.group == g && (m.version == v))
            .cloned();
    }
    if found.is_none() {
        found = mapper
            .resolve(&resource)
            .filter(|m| group.is_empty() || m.group == group)
            .cloned();
    }
    match found {
        Some(m) => Gvr {
            group: m.group,
            version: m.version,
            resource: m.plural,
        },
        None => {
            let group_resource = if group.is_empty() {
                resource.clone()
            } else {
                format!("{resource}.{group}")
            };
            if !NON_STANDARD_RESOURCE_NAMES.contains(&group_resource.as_str()) {
                if group.is_empty() {
                    warnings.push(format!(
                        "the server doesn't have a resource type '{resource}'\n"
                    ));
                } else {
                    warnings.push(format!(
                        "the server doesn't have a resource type '{resource}' in group '{group}'\n"
                    ));
                }
            }
            Gvr {
                resource: arg.to_string(),
                ..Default::default()
            }
        }
    }
}

impl CanIOptions {
    /// `Complete` (cani.go) for the argument handling.
    pub fn complete(
        &mut self,
        args: &[String],
        default_namespace: &str,
        mapper: Option<&RestMapper>,
    ) -> Result<()> {
        if self.list {
            if !args.is_empty() {
                anyhow::bail!("list option must be specified with no arguments");
            }
        } else {
            if args.len() != 2 {
                anyhow::bail!(
                    "you must specify two arguments: verb resource or verb resource/resourceName.\nSee 'kubectl auth can-i -h' for help and examples."
                );
            }
            self.verb = args[0].clone();
            if args[1].starts_with('/') {
                self.non_resource_url = args[1].clone();
            } else {
                let (resource, name) = match args[1].split_once('/') {
                    Some((r, n)) => (r, Some(n)),
                    None => (args[1].as_str(), None),
                };
                let empty = RestMapper::new(Vec::new());
                self.resource =
                    resource_for(mapper.unwrap_or(&empty), resource, &mut self.warnings);
                if let Some(n) = name {
                    self.resource_name = n.to_string();
                }
            }
        }
        self.namespace = if self.all_namespaces {
            String::new()
        } else {
            default_namespace.to_string()
        };
        Ok(())
    }

    /// `Validate` (cani.go).
    pub fn validate(&mut self, mapper: Option<&RestMapper>) -> Result<()> {
        if self.list {
            if self.quiet || self.all_namespaces || !self.subresource.is_empty() {
                anyhow::bail!(
                    "list option can't be specified with neither quiet, all-namespaces nor subresource options"
                );
            }
            return Ok(());
        }

        if !self.non_resource_url.is_empty() {
            if !self.subresource.is_empty() {
                anyhow::bail!("--subresource can not be used with NonResourceURL");
            }
            if !self.resource.is_zero() || !self.resource_name.is_empty() {
                anyhow::bail!("NonResourceURL and ResourceName can not specified together");
            }
            if !NON_RESOURCE_URL_VERBS.contains(&self.verb.as_str()) {
                self.warnings
                    .push(format!("verb '{}' is not a known verb\n", self.verb));
            }
        } else if !self.resource.is_zero() && !self.all_namespaces && mapper.is_some() {
            // isNamespaced: "*" is namespaced; an unknown resource yields an
            // error, which upstream ignores.
            let namespaced = if self.resource.resource == "*" {
                Some(true)
            } else {
                mapper
                    .and_then(|m| m.resolve(&self.resource.resource))
                    .filter(|m| m.group == self.resource.group)
                    .map(|m| m.namespaced)
            };
            if namespaced == Some(false) {
                if self.resource.group.is_empty() {
                    self.warnings.push(format!(
                        "resource '{}' is not namespace scoped\n",
                        self.resource.resource
                    ));
                } else {
                    self.warnings.push(format!(
                        "resource '{}' is not namespace scoped in group '{}'\n",
                        self.resource.resource, self.resource.group
                    ));
                }
            }
            if !RESOURCE_VERBS.contains(&self.verb.as_str()) {
                self.warnings
                    .push(format!("verb '{}' is not a known verb\n", self.verb));
            }
        }

        if self.no_headers {
            anyhow::bail!("--no-headers cannot be set without --list specified");
        }
        Ok(())
    }

    /// The `SelfSubjectAccessReview` that `RunAccessCheck` (cani.go) posts.
    pub fn access_review(&self) -> Value {
        let spec = if self.non_resource_url.is_empty() {
            let mut attrs = serde_json::Map::new();
            if !self.namespace.is_empty() {
                attrs.insert("namespace".into(), json!(self.namespace));
            }
            attrs.insert("verb".into(), json!(self.verb));
            for (k, v) in [
                ("group", &self.resource.group),
                ("resource", &self.resource.resource),
                ("subresource", &self.subresource),
                ("name", &self.resource_name),
            ] {
                if !v.is_empty() {
                    attrs.insert(k.into(), json!(v));
                }
            }
            json!({ "resourceAttributes": attrs })
        } else {
            json!({ "nonResourceAttributes": {
                "verb": self.verb,
                "path": self.non_resource_url,
            }})
        };
        json!({
            "apiVersion": "authorization.k8s.io/v1",
            "kind": "SelfSubjectAccessReview",
            "spec": spec,
        })
    }
}

/// Text printed by `RunAccessCheck` (cani.go) for a review result.
pub fn format_access_result(status: &Value) -> String {
    if status
        .get("allowed")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return "yes\n".to_string();
    }
    let mut out = String::from("no");
    for key in ["reason", "evaluationError"] {
        if let Some(v) = status.get(key).and_then(Value::as_str) {
            if !v.is_empty() {
                out.push_str(&format!(" - {v}"));
            }
        }
    }
    out.push('\n');
    out
}

/// `printStatus` (cani.go): the rules of a `SubjectRulesReviewStatus` as
/// `convertToPolicyRule`, `BreakdownRule`, `CompactRules` and
/// `SortableRuleSlice` leave them, under `printAccessHeaders`.
fn format_rules(status: &Value, no_headers: bool) -> String {
    // The two rule kinds share the field names of a `PolicyRule`.
    let rules: Vec<&Value> = ["resourceRules", "nonResourceRules"]
        .iter()
        .filter_map(|key| status.get(key).and_then(Value::as_array))
        .flatten()
        .collect();
    let breakdown: Vec<PolicyRule> = policy_rules(&json!({ "rules": rules }))
        .iter()
        .flat_map(breakdown_rule)
        .collect();
    let mut compact = compact_rules(&breakdown);
    compact.sort_by_cached_key(PolicyRule::sort_key);
    let mut out = String::new();
    if !no_headers {
        out.push_str("Resources\tNon-Resource URLs\tResource Names\tVerbs\n");
    }
    for r in compact {
        out.push_str(&format!(
            "{}\t[{}]\t[{}]\t[{}]\n",
            combine_resource_group(&r.resources, &r.api_groups),
            r.non_resource_urls.join(" "),
            r.resource_names.join(" "),
            r.verbs.join(" "),
        ));
    }
    tab_format(&out)
}

/// `RunAccessList` (cani.go).
async fn run_access_list(client: &ApiClient, o: &CanIOptions) -> Result<()> {
    let mut spec = serde_json::Map::new();
    if !o.namespace.is_empty() {
        spec.insert("namespace".into(), json!(o.namespace));
    }
    let response: Value = client
        .post(
            "/apis/authorization.k8s.io/v1/selfsubjectrulesreviews",
            &json!({
                "apiVersion": "authorization.k8s.io/v1",
                "kind": "SelfSubjectRulesReview",
                "spec": spec,
            }),
        )
        .await?;
    let status = response.get("status").cloned().unwrap_or(Value::Null);
    if status.get("incomplete").and_then(Value::as_bool) == Some(true) {
        let error = status.get("evaluationError").and_then(Value::as_str);
        eprintln!(
            "Warning: the list may be incomplete: {}",
            error.unwrap_or_default()
        );
    }
    print!("{}", format_rules(&status, o.no_headers));
    Ok(())
}

/// `WhoAmIOptions.Run` (whoami.go): `v1`, then the older versions while the
/// server does not have the newer one.
async fn self_subject_review(client: &ApiClient) -> Result<Value> {
    let create = |version: &'static str| async move {
        client
            .post::<_, Value>(
                &format!("/apis/authentication.k8s.io/{version}/selfsubjectreviews"),
                &json!({
                    "apiVersion": format!("authentication.k8s.io/{version}"),
                    "kind": "SelfSubjectReview",
                }),
            )
            .await
    };
    let mut result = create("v1").await;
    for version in ["v1beta1", "v1alpha1"] {
        if !result.as_ref().is_err_and(is_not_found) {
            break;
        }
        result = create(version).await;
    }
    result.map_err(|e| {
        if is_forbidden(&e) {
            anyhow::anyhow!("the selfsubjectreviews API is not enabled in the cluster or you do not have permission to call it")
        } else if is_not_found(&e) {
            anyhow::anyhow!("the selfsubjectreviews API is not enabled in the cluster")
        } else {
            e
        }
    })
}

/// `printTableSelfSubjectAccessReview` (whoami.go).
fn format_user_info(review: &Value) -> String {
    let user = review.pointer("/status/userInfo");
    let text = |key: &str| {
        user.and_then(|u| u.get(key))
            .and_then(Value::as_str)
            .unwrap_or_default()
    };
    // Go's `%v` of a `[]string`.
    let list = |v: &Value| {
        let items: Vec<&str> = v
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        format!("[{}]", items.join(" "))
    };
    let mut out = String::from("ATTRIBUTE\tVALUE\n");
    for (label, key) in [("Username", "username"), ("UID", "uid")] {
        if !text(key).is_empty() {
            out.push_str(&format!("{label}\t{}\n", text(key)));
        }
    }
    if let Some(groups) = user
        .and_then(|u| u.get("groups"))
        .filter(|g| g.as_array().is_some_and(|g| !g.is_empty()))
    {
        out.push_str(&format!("Groups\t{}\n", list(groups)));
    }
    if let Some(extra) = user.and_then(|u| u.get("extra")).and_then(Value::as_object) {
        let mut keys: Vec<&String> = extra.keys().collect();
        keys.sort();
        for key in keys {
            out.push_str(&format!("Extra: {key}\t{}\n", list(&extra[key])));
        }
    }
    tab_format(&out)
}

/// Execute auth commands
pub async fn execute(
    client: &ApiClient,
    command: AuthCommands,
    default_namespace: &str,
    // `Namespace()`'s second return: true when `--namespace` was passed.
    enforce_namespace: bool,
) -> Result<()> {
    match command {
        AuthCommands::CanI {
            args,
            namespace,
            all_namespaces,
            quiet,
            subresource,
            list,
            no_headers,
        } => {
            let mut o = CanIOptions {
                all_namespaces,
                quiet,
                no_headers,
                list,
                subresource,
                ..Default::default()
            };
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let mut mapper = if list {
                None
            } else {
                RestMapper::from_server(client).await.ok()
            };
            // The factory's deferred mapper (cani.go `ResourceFor`): a miss on a
            // stale cache-backed mapper resets it and retries.
            if let (Some(m), false, 2, Some(arg)) = (mapper.as_mut(), list, args.len(), args.get(1))
            {
                if !arg.starts_with('/') {
                    let resource = arg.split('/').next().unwrap_or_default();
                    m.retry_on_miss(client, |mm| {
                        let mut w = Vec::new();
                        resource_for(mm, resource, &mut w);
                        w.is_empty().then_some(())
                    })
                    .await;
                }
            }
            o.complete(&args, ns, mapper.as_ref())?;
            o.validate(mapper.as_ref())?;
            for w in &o.warnings {
                eprintln!("Warning: {w}");
            }
            if o.list {
                return run_access_list(client, &o).await;
            }
            let response: Value = client
                .post(
                    "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
                    &o.access_review(),
                )
                .await?;
            let status = response.get("status").cloned().unwrap_or(Value::Null);
            if !o.quiet {
                print!("{}", format_access_result(&status));
            }
            if !status
                .get("allowed")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                std::process::exit(1);
            }
        }
        AuthCommands::Whoami { output } => {
            // `PrintFlags.ToPrinter` runs before the request; the flags are
            // those of `NewPrintFlags`, without the human-readable printers.
            let format = output
                .as_deref()
                .map(|o| {
                    let format = OutputFormat::from_str(o)?.typed();
                    if matches!(
                        format,
                        OutputFormat::Table
                            | OutputFormat::Wide
                            | OutputFormat::CustomColumns(_)
                            | OutputFormat::CustomColumnsFile(_)
                    ) {
                        anyhow::bail!(
                            "unable to match a printer suitable for the output format \"{o}\", allowed formats are: go-template,go-template-file,json,jsonpath,jsonpath-as-json,jsonpath-file,kyaml,name,template,templatefile,yaml"
                        );
                    }
                    Ok(format)
                })
                .transpose()?;
            let review = self_subject_review(client).await?;
            match format {
                Some(format) => super::get::format_output(&review, &format)?,
                None => print!("{}", format_user_info(&review)),
            }
        }
        AuthCommands::Reconcile(a) => {
            super::auth_reconcile::execute(
                client,
                &a,
                default_namespace,
                enforce_namespace,
                &mut std::io::stdout(),
                &mut std::io::stderr(),
            )
            .await?;
        }
    }

    Ok(())
}
