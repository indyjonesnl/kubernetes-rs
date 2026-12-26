//! `kubectl create role` / `clusterrole`: `Complete`, `Validate` and
//! `generateResourcePolicyRules` of
//! `staging/src/k8s.io/kubectl/pkg/cmd/create/create_role.go` and
//! `create_clusterrole.go` (release-1.35).

use crate::check_err::NoResourceMatchError;
use crate::discovery::RestMapper;
use anyhow::{bail, Result};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

const VALID_RESOURCE_VERBS: &[&str] = &[
    "*",
    "get",
    "delete",
    "list",
    "create",
    "update",
    "patch",
    "watch",
    "proxy",
    "deletecollection",
    "use",
    "bind",
    "escalate",
    "impersonate",
];

const VALID_NON_RESOURCE_VERBS: &[&str] = &[
    "*", "get", "post", "put", "delete", "patch", "head", "options",
];

/// `specialVerbs`: the `(group, resource)`s a verb is restricted to.
fn special_verb_resources(verb: &str) -> Option<&'static [(&'static str, &'static str)]> {
    const RBAC: &str = "rbac.authorization.k8s.io";
    match verb {
        "use" => Some(&[
            ("policy", "podsecuritypolicies"),
            ("extensions", "podsecuritypolicies"),
        ]),
        "bind" | "escalate" => Some(&[(RBAC, "roles"), (RBAC, "clusterroles")]),
        "impersonate" => Some(&[
            ("", "users"),
            ("", "serviceaccounts"),
            ("", "groups"),
            ("authentication.k8s.io", "userextras"),
        ]),
        _ => None,
    }
}

/// `ResourceOptions`: one `--resource resource[.group][/subresource]`.
#[derive(Clone)]
struct ResourceOptions {
    group: String,
    resource: String,
    sub_resource: String,
}

fn unique(items: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for item in items {
        if !out.contains(item) {
            out.push(item.clone());
        }
    }
    out
}

/// `Complete`: `*` swallows the other verbs.
fn complete_verbs(verbs: &[String]) -> Vec<String> {
    if verbs.iter().any(|v| v == "*") {
        return vec!["*".to_string()];
    }
    unique(verbs)
}

/// `Complete`: a bare `*` swallows the other resources.
fn complete_resources(resources: &[String]) -> Vec<ResourceOptions> {
    let mut out = Vec::new();
    for r in resources {
        let (name, sub) = r
            .split_once('/')
            .map_or((r.as_str(), None), |(n, s)| (n, Some(s)));
        let (resource, group) = name
            .split_once('.')
            .map_or((name, None), |(r, g)| (r, Some(g)));
        let options = ResourceOptions {
            group: group.unwrap_or_default().to_string(),
            resource: resource.to_string(),
            sub_resource: sub.unwrap_or_default().to_string(),
        };
        if resource == "*" && group.is_none() && sub.is_none() {
            return vec![options];
        }
        out.push(options);
    }
    out
}

/// `RESTMapper.ResourceFor` of a partial group resource: `(group, plural)`.
/// A group matches exactly, or failing that as a prefix
/// (`DefaultRESTMapper.ResourcesFor`, apimachinery api/meta/restmapper.go).
fn resource_for(mapper: &RestMapper, r: &ResourceOptions) -> Result<(String, String)> {
    let resource = r.resource.to_lowercase();
    let found = if r.group.is_empty() {
        match mapper.resource_for(&resource) {
            Ok(mapping) => Some(mapping),
            Err(all) if all.is_empty() => None,
            Err(all) => {
                let matches: Vec<String> = all
                    .iter()
                    .map(|m| format!("{}/{}, Resource={}", m.group, m.version, m.plural))
                    .collect();
                bail!(
                    "/, Resource={resource} matches multiple resources [{}]",
                    matches.join(" ")
                );
            }
        }
    } else {
        // In priority order, so the first match is the preferred one.
        let all = mapper.resources_for(&resource);
        all.iter()
            .find(|m| m.group == r.group)
            .or_else(|| all.iter().find(|m| m.group.starts_with(&r.group)))
            .copied()
    };
    match found {
        Some(m) => Ok((m.group.clone(), m.plural.clone())),
        None => Err(NoResourceMatchError {
            resource,
            group: r.group.clone(),
        }
        .into()),
    }
}

/// `validateResource`.
fn validate_resources(
    mapper: &RestMapper,
    verbs: &[String],
    resources: &[ResourceOptions],
) -> Result<()> {
    for r in resources {
        if r.resource.is_empty() {
            bail!("resource must be specified if apiGroup/subresource specified");
        }
        if r.resource == "*" {
            return Ok(());
        }
        let mapped = resource_for(mapper, r);
        let (group, resource) = match &mapped {
            Ok((group, resource)) => (group.as_str(), resource.as_str()),
            Err(_) => (r.group.as_str(), r.resource.as_str()),
        };
        let mut allowed = false;
        for verb in verbs {
            if let Some(special) = special_verb_resources(verb) {
                if !special.contains(&(group, resource)) {
                    bail!("can not perform '{verb}' on '{resource}' in group '{group}'");
                }
                // A special verb's resource need not be served.
                allowed = true;
            }
        }
        if !allowed {
            mapped?;
        }
    }
    Ok(())
}

fn warn_non_standard_verbs(verbs: &[String]) {
    for v in verbs {
        if !VALID_RESOURCE_VERBS.contains(&v.as_str()) {
            eprintln!("Warning: '{v}' is not a standard resource verb");
        }
    }
}

/// `generateResourcePolicyRules`: one rule per API group, sorted.
fn policy_rules(
    mapper: &RestMapper,
    verbs: &[String],
    resources: &[ResourceOptions],
    resource_names: &[String],
    non_resource_urls: &[String],
) -> Vec<Value> {
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for r in resources {
        let (group, mut resource) =
            resource_for(mapper, r).unwrap_or_else(|_| (r.group.clone(), r.resource.clone()));
        if !r.sub_resource.is_empty() {
            resource = format!("{resource}/{}", r.sub_resource);
        }
        let names = groups.entry(group).or_default();
        if !names.contains(&resource) {
            names.push(resource);
        }
    }
    let resource_names = unique(resource_names);
    let mut rules: Vec<Value> = groups
        .into_iter()
        .map(|(group, resources)| {
            let mut rule = json!({"apiGroups": [group], "resources": resources, "verbs": verbs});
            if !resource_names.is_empty() {
                rule["resourceNames"] = json!(resource_names);
            }
            rule
        })
        .collect();
    if !non_resource_urls.is_empty() {
        rules.push(json!({"nonResourceURLs": non_resource_urls, "verbs": verbs}));
    }
    rules
}

pub fn build_role(
    mapper: &RestMapper,
    name: &str,
    namespace: &str,
    verbs: &[String],
    resources: &[String],
    resource_names: &[String],
) -> Result<Value> {
    let verbs = complete_verbs(verbs);
    let resources = complete_resources(resources);
    if name.is_empty() {
        bail!("name must be specified");
    }
    if verbs.is_empty() {
        bail!("at least one verb must be specified");
    }
    warn_non_standard_verbs(&verbs);
    if resources.is_empty() {
        bail!("at least one resource must be specified");
    }
    validate_resources(mapper, &verbs, &resources)?;
    Ok(json!({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "Role",
        "metadata": { "name": name, "namespace": namespace },
        "rules": policy_rules(mapper, &verbs, &resources, resource_names, &[]),
    }))
}

/// `--aggregation-rule` (component-base `MapStringString.Set`).
fn match_labels(pairs: &[String]) -> Result<Map<String, Value>> {
    let mut labels = Map::new();
    for pair in pairs.iter().filter(|p| !p.is_empty()) {
        let Some((key, value)) = pair.split_once('=') else {
            bail!("malformed pair, expect string=string");
        };
        labels.insert(key.trim().to_string(), json!(value.trim()));
    }
    Ok(labels)
}

pub fn build_cluster_role(
    mapper: &RestMapper,
    name: &str,
    verbs: &[String],
    resources: &[String],
    resource_names: &[String],
    non_resource_urls: &[String],
    aggregation_rule: &[String],
) -> Result<Value> {
    let labels = match_labels(aggregation_rule)?;
    let verbs = complete_verbs(verbs);
    let resources = complete_resources(resources);
    let urls = unique(non_resource_urls);
    if name.is_empty() {
        bail!("name must be specified");
    }
    let mut role = json!({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "ClusterRole",
        "metadata": { "name": name },
    });
    if !labels.is_empty() {
        if !(urls.is_empty()
            && verbs.is_empty()
            && resources.is_empty()
            && resource_names.is_empty())
        {
            bail!("aggregation rule must be specified without nonResourceURLs, verbs, resources or resourceNames");
        }
        role["aggregationRule"] = json!({"clusterRoleSelectors": [{"matchLabels": labels}]});
        return Ok(role);
    }
    if verbs.is_empty() {
        bail!("at least one verb must be specified");
    }
    if resources.is_empty() && urls.is_empty() {
        bail!("one of resource or nonResourceURL must be specified");
    }
    if !resources.is_empty() {
        warn_non_standard_verbs(&verbs);
        validate_resources(mapper, &verbs, &resources)?;
    }
    if !urls.is_empty() {
        for v in &verbs {
            if !VALID_NON_RESOURCE_VERBS.contains(&v.as_str()) {
                bail!("invalid verb: '{v}' for nonResourceURL");
            }
        }
        for url in urls.iter().filter(|u| *u != "*") {
            if !url.starts_with('/') {
                bail!("nonResourceURL should start with /");
            }
            if url.find('*').is_some_and(|i| i + 1 < url.len()) {
                bail!("nonResourceURL only supports wildcard matches when '*' is at the end");
            }
        }
    }
    role["rules"] = json!(policy_rules(
        mapper,
        &verbs,
        &resources,
        resource_names,
        &urls
    ));
    Ok(role)
}
