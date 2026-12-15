#[path = "explain_openapi.rs"]
pub mod openapi;

use anyhow::Result;
use kubernetes_rs_client::http::ApiClient;
use std::collections::HashMap;

use crate::discovery::RestMapper;
use crate::discovery_cache::OpenApiV3Client;
use openapi::Gvr;

/// A node of the `{.<in>}` JSONPath expression `jsonPathParse` builds
/// (client-go/util/jsonpath/parser.go); only fields matter to explain.
#[derive(Debug, PartialEq, Eq)]
enum JsonPathNode {
    Field(String),
    Recursive,
    /// Anything else (wildcard, array index, filter, number, ...).
    Other,
}

fn is_terminator(c: Option<char>) -> bool {
    match c {
        None => true,
        Some(c) => c.is_whitespace() || matches!(c, '.' | ',' | '[' | ']' | '$' | '@' | '{' | '}'),
    }
}

/// `parseInsideAction` (parser.go:147-182) for the node kinds explain accepts,
/// including `parseField`/`advance` (escapes, :424-447), `parseRecursive`
/// (:218-229) and the quoted-key form of `parseArray` (:259-300,
/// `['a.b']` -> field `a.b`).
fn parse_action(input: &str) -> Result<Vec<JsonPathNode>> {
    let chars: Vec<char> = input.chars().collect();
    let mut pos = 0;
    let mut nodes: Vec<JsonPathNode> = Vec::new();
    // parseField: read to the next unescaped terminator, dropping backslashes.
    let field = |pos: &mut usize| -> String {
        let mut value = String::new();
        while *pos < chars.len() {
            let r = chars[*pos];
            if r == '\\' {
                // `advance`: the escaped character is part of the field.
                *pos += 1;
                if *pos < chars.len() {
                    value.push(chars[*pos]);
                    *pos += 1;
                }
                continue;
            }
            if is_terminator(Some(r)) {
                break;
            }
            value.push(r);
            *pos += 1;
        }
        value
    };
    while pos < chars.len() {
        let rest: String = chars[pos..].iter().collect();
        if rest.starts_with("..") {
            if nodes.last() == Some(&JsonPathNode::Recursive) {
                anyhow::bail!("invalid multiple recursive descent");
            }
            pos += 2;
            nodes.push(JsonPathNode::Recursive);
            if chars
                .get(pos)
                .is_some_and(|c| c.is_alphanumeric() || *c == '_')
            {
                nodes.push(JsonPathNode::Field(field(&mut pos)));
            }
            continue;
        }
        let r = chars[pos];
        pos += 1;
        match r {
            ' ' | '@' | '$' => {}
            '.' => {
                let v = field(&mut pos);
                nodes.push(if v == "*" {
                    JsonPathNode::Other
                } else {
                    JsonPathNode::Field(v)
                });
            }
            '[' => {
                let start = pos;
                while pos < chars.len() && chars[pos] != ']' {
                    pos += 1;
                }
                if pos >= chars.len() {
                    anyhow::bail!("unterminated array");
                }
                let text: String = chars[start..pos].iter().collect();
                pos += 1;
                // dictKeyRex `^'([^']*)'$`
                if text.len() >= 2
                    && text.starts_with('\'')
                    && text.ends_with('\'')
                    && !text[1..text.len() - 1].contains('\'')
                {
                    nodes.extend(parse_action(&format!(".{}", &text[1..text.len() - 1]))?);
                } else {
                    nodes.push(JsonPathNode::Other);
                }
            }
            '"' | '\'' => nodes.push(JsonPathNode::Other),
            c if c == '+' || c == '-' || c.is_alphanumeric() || c == '_' => {
                while pos < chars.len() && !is_terminator(chars.get(pos).copied()) {
                    pos += 1;
                }
                nodes.push(JsonPathNode::Other);
            }
            c => anyhow::bail!("unrecognized character in action: {c:?}"),
        }
    }
    Ok(nodes)
}

/// `jsonPathParse` (explain/explain.go:35-55): one trailing period is dropped,
/// then `{.<in>}` is parsed.
fn json_path_parse(input: &str) -> Result<Vec<JsonPathNode>> {
    let input = input.strip_suffix('.').unwrap_or(input);
    parse_action(&format!(".{input}"))
}

fn field_values(nodes: &[JsonPathNode], msg: &str) -> Result<Vec<String>> {
    nodes
        .iter()
        .map(|n| match n {
            JsonPathNode::Field(v) => Ok(v.clone()),
            _ => Err(anyhow::anyhow!("{msg}")),
        })
        .collect()
}

fn gvr_of(m: &crate::discovery::ResourceMapping) -> Gvr {
    Gvr {
        group: m.group.clone(),
        version: m.version.clone(),
        resource: m.plural.clone(),
    }
}

fn no_resource(name: &str) -> anyhow::Error {
    anyhow::anyhow!("the server doesn't have a resource type \"{name}\"")
}

/// The first node of a resource request must be a field naming the resource.
fn first_resource(nodes: &[JsonPathNode]) -> Result<&str> {
    match nodes.first() {
        Some(JsonPathNode::Field(v)) => Ok(v),
        _ => anyhow::bail!("invalid jsonpath syntax, first node must be field node"),
    }
}

/// `SplitAndParseResourceRequest` (explain/explain.go:57-84).
pub fn split_and_parse_resource_request(
    in_resource: &str,
    mapper: &RestMapper,
) -> Result<(Gvr, Vec<String>)> {
    let nodes = json_path_parse(in_resource)?;
    let resource = first_resource(&nodes)?;
    // `mapper.ResourceFor` (PriorityRESTMapper): narrowed by resource priority.
    let m = match mapper.resource_for(resource) {
        Ok(m) => m,
        Err(all) if all.is_empty() => return Err(no_resource(resource)),
        Err(all) => anyhow::bail!(
            "{resource} matches multiple resources {}",
            all.iter()
                .map(|m| format!("{}/{}, Resource={}", m.group, m.version, m.plural))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    let fields = field_values(
        &nodes[1..],
        "invalid jsonpath syntax, all nodes must be field nodes",
    )?;
    Ok((gvr_of(m), fields))
}

/// `SplitAndParseResourceRequestWithMatchingPrefix` (explain/explain.go:86-146):
/// among ALL `ResourcesFor` mappings the first whose `resource.group` prefixes
/// the request wins; otherwise the highest-priority one.
pub fn split_and_parse_resource_request_with_matching_prefix(
    in_resource: &str,
    mapper: &RestMapper,
) -> Result<(Gvr, Vec<String>)> {
    let nodes = json_path_parse(in_resource)?;
    let resource = first_resource(&nodes)?;
    let gvrs = mapper.resources_for(resource);
    for m in &gvrs {
        // `gvrItem.GroupResource().String()`
        let group_resource = if m.group.is_empty() {
            m.plural.clone()
        } else {
            format!("{}.{}", m.plural, m.group)
        };
        if let Some(suffix) = in_resource.strip_prefix(group_resource.as_str()) {
            let mut fields = Vec::new();
            if !suffix.is_empty() {
                let suffix_nodes = json_path_parse(suffix)?;
                if !suffix_nodes.is_empty() {
                    fields = field_values(
                        &suffix_nodes[1..],
                        "invalid jsonpath syntax, first node must be field node",
                    )?;
                }
            }
            return Ok((gvr_of(m), fields));
        }
    }
    // If no match, take the first (the highest priority) gvr.
    let first = gvrs.first().ok_or_else(|| no_resource(resource))?;
    let fields = field_values(
        &nodes[1..],
        "invalid jsonpath syntax, first node must be field node",
    )?;
    Ok((gvr_of(first), fields))
}

/// `ExplainOptions.Run` (kubectl/pkg/cmd/explain/explain.go:180-228) for the
/// default `plaintext` output: parse the resource request through the mapper,
/// then render from the factory's cached `OpenAPIV3Client()`
/// (`cached.NewClient(discovery.OpenAPIV3())`, factory_client_access.go:211-218).
pub async fn run_explain(
    client: &ApiClient,
    resource: &str,
    api_version: Option<&str>,
    recursive: bool,
) -> Result<()> {
    let openapi = crate::discovery_cache::global_openapi_v3();
    match explain_with(client, &openapi, resource, api_version, recursive).await? {
        Some(out) => {
            print!("{out}");
            Ok(())
        }
        // `o.OpenAPIV3Client.Paths()` failed: upstream falls back to the
        // openapi v2 renderer (not ported here); keep the built-in docs.
        None => execute(resource, api_version, recursive).await,
    }
}

/// [`run_explain`] with an explicit OpenAPI client; `None` when the server has
/// no OpenAPI v3 (the caller falls back to v2).
pub async fn explain_with(
    client: &ApiClient,
    openapi: &OpenApiV3Client,
    resource: &str,
    api_version: Option<&str>,
    recursive: bool,
) -> Result<Option<String>> {
    let mut mapper = RestMapper::from_server(client).await?;
    // The factory's deferred mapper: a miss on a stale cache resets and retries.
    let first = json_path_parse(resource)
        .ok()
        .and_then(|n| match n.first() {
            Some(JsonPathNode::Field(v)) => Some(v.clone()),
            _ => None,
        });
    if let Some(f) = first {
        mapper
            .retry_on_miss(client, |m| (!m.resources_for(&f).is_empty()).then_some(()))
            .await;
    }
    let (mut gvr, fields) = match api_version {
        Some(_) => split_and_parse_resource_request(resource, &mapper)?,
        None => split_and_parse_resource_request_with_matching_prefix(resource, &mapper)?,
    };
    // `o.OpenAPIV3Client.Paths()`: no v3 => the v2 renderer.
    let discovery = crate::discovery::discovery_client(client);
    if openapi.paths(&discovery).await.is_err() {
        return Ok(None);
    }
    if let Some(av) = api_version {
        let (g, v) = av.rsplit_once('/').unwrap_or(("", av));
        gvr.group = g.to_string();
        gvr.version = v.to_string();
    }
    openapi::print_model_description(client, openapi, &fields, &gvr, recursive)
        .await
        .map(Some)
        .map_err(anyhow::Error::msg)
}

/// Explain Kubernetes resource documentation
pub async fn execute(resource: &str, api_version: Option<&str>, recursive: bool) -> Result<()> {
    // Parse resource path (e.g., "pod", "pod.spec", "pod.spec.containers")
    let parts: Vec<&str> = resource.split('.').collect();
    let resource_type = parts[0];

    // Hardcoded resource documentation
    let docs = get_resource_docs();

    if let Some(doc) = docs.get(resource_type) {
        println!("KIND:     {}", doc.kind);
        println!("VERSION:  {}", api_version.unwrap_or(&doc.version));
        println!();
        println!("DESCRIPTION:");
        println!("{}", doc.description);
        println!();

        if parts.len() == 1 {
            // Show top-level fields
            println!("FIELDS:");
            for (field_name, field_doc) in &doc.fields {
                println!("   {}   <{}>", field_name, field_doc.type_info);
                if !field_doc.required {
                    println!("      (optional)");
                }
                println!("      {}", field_doc.description);
                println!();
            }
        } else {
            // Show nested field
            let field_path = parts[1..].join(".");
            if let Some(field_doc) = doc.fields.get(field_path.as_str()) {
                println!("FIELD:    {}", field_path);
                println!("TYPE:     {}", field_doc.type_info);
                println!();
                println!("DESCRIPTION:");
                println!("{}", field_doc.description);
            } else {
                anyhow::bail!("Field '{}' not found in {}", field_path, resource_type);
            }
        }

        if recursive && parts.len() == 1 {
            println!(
                "\nNote: Recursive display is limited. Use '{}.<field>' to explore nested fields.",
                resource_type
            );
        }
    } else {
        anyhow::bail!(
            "Resource type '{}' not found. Common types: pod, service, deployment, node",
            resource_type
        );
    }

    Ok(())
}

pub struct ResourceDoc {
    pub kind: String,
    pub version: String,
    pub description: String,
    pub fields: HashMap<String, FieldDoc>,
}

pub struct FieldDoc {
    pub type_info: String,
    pub description: String,
    pub required: bool,
}

pub fn get_resource_docs() -> HashMap<&'static str, ResourceDoc> {
    let mut docs = HashMap::new();

    // Pod documentation
    let mut pod_fields = HashMap::new();
    pod_fields.insert(
        "apiVersion".to_string(),
        FieldDoc {
            type_info: "string".to_string(),
            description:
                "APIVersion defines the versioned schema of this representation of an object."
                    .to_string(),
            required: false,
        },
    );
    pod_fields.insert(
        "kind".to_string(),
        FieldDoc {
            type_info: "string".to_string(),
            description:
                "Kind is a string value representing the REST resource this object represents."
                    .to_string(),
            required: false,
        },
    );
    pod_fields.insert("metadata".to_string(), FieldDoc {
        type_info: "ObjectMeta".to_string(),
        description: "Standard object's metadata. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#metadata".to_string(),
        required: false,
    });
    pod_fields.insert("spec".to_string(), FieldDoc {
        type_info: "PodSpec".to_string(),
        description: "Specification of the desired behavior of the pod. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#spec-and-status".to_string(),
        required: false,
    });
    pod_fields.insert("status".to_string(), FieldDoc {
        type_info: "PodStatus".to_string(),
        description: "Most recently observed status of the pod. This data may not be up to date. Populated by the system. Read-only.".to_string(),
        required: false,
    });

    docs.insert("pod", ResourceDoc {
        kind: "Pod".to_string(),
        version: "v1".to_string(),
        description: "Pod is a collection of containers that can run on a host. This resource is created by clients and scheduled onto hosts.".to_string(),
        fields: pod_fields,
    });

    // Service documentation
    let mut service_fields = HashMap::new();
    service_fields.insert(
        "apiVersion".to_string(),
        FieldDoc {
            type_info: "string".to_string(),
            description:
                "APIVersion defines the versioned schema of this representation of an object."
                    .to_string(),
            required: false,
        },
    );
    service_fields.insert(
        "kind".to_string(),
        FieldDoc {
            type_info: "string".to_string(),
            description:
                "Kind is a string value representing the REST resource this object represents."
                    .to_string(),
            required: false,
        },
    );
    service_fields.insert(
        "metadata".to_string(),
        FieldDoc {
            type_info: "ObjectMeta".to_string(),
            description: "Standard object's metadata.".to_string(),
            required: false,
        },
    );
    service_fields.insert(
        "spec".to_string(),
        FieldDoc {
            type_info: "ServiceSpec".to_string(),
            description: "Spec defines the behavior of a service.".to_string(),
            required: false,
        },
    );
    service_fields.insert(
        "status".to_string(),
        FieldDoc {
            type_info: "ServiceStatus".to_string(),
            description: "Most recently observed status of the service.".to_string(),
            required: false,
        },
    );

    docs.insert("service", ResourceDoc {
        kind: "Service".to_string(),
        version: "v1".to_string(),
        description: "Service is a named abstraction of software service (for example, mysql) consisting of local port (for example 3306) that the proxy listens on, and the selector that determines which pods will answer requests sent through the proxy.".to_string(),
        fields: service_fields,
    });

    // Deployment documentation
    let mut deployment_fields = HashMap::new();
    deployment_fields.insert(
        "apiVersion".to_string(),
        FieldDoc {
            type_info: "string".to_string(),
            description:
                "APIVersion defines the versioned schema of this representation of an object."
                    .to_string(),
            required: false,
        },
    );
    deployment_fields.insert(
        "kind".to_string(),
        FieldDoc {
            type_info: "string".to_string(),
            description:
                "Kind is a string value representing the REST resource this object represents."
                    .to_string(),
            required: false,
        },
    );
    deployment_fields.insert(
        "metadata".to_string(),
        FieldDoc {
            type_info: "ObjectMeta".to_string(),
            description: "Standard object metadata.".to_string(),
            required: false,
        },
    );
    deployment_fields.insert(
        "spec".to_string(),
        FieldDoc {
            type_info: "DeploymentSpec".to_string(),
            description: "Specification of the desired behavior of the Deployment.".to_string(),
            required: false,
        },
    );
    deployment_fields.insert(
        "status".to_string(),
        FieldDoc {
            type_info: "DeploymentStatus".to_string(),
            description: "Most recently observed status of the Deployment.".to_string(),
            required: false,
        },
    );

    docs.insert(
        "deployment",
        ResourceDoc {
            kind: "Deployment".to_string(),
            version: "apps/v1".to_string(),
            description: "Deployment enables declarative updates for Pods and ReplicaSets."
                .to_string(),
            fields: deployment_fields,
        },
    );

    docs
}
