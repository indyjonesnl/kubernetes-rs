#[path = "explain_openapi.rs"]
pub mod openapi;
#[path = "explain_openapiv2.rs"]
pub mod openapiv2;

use anyhow::Result;
use kubernetes_rs_client::http::ApiClient;

use crate::discovery::{ResourceMapping, RestMapper};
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

/// `plaintextTemplateName` and `plaintextOpenAPIV2TemplateName`.
const PLAINTEXT: &str = "plaintext";
const PLAINTEXT_OPENAPIV2: &str = "plaintext-openapiv2";

/// `ExplainOptions.Validate` (kubectl/pkg/cmd/explain/explain.go:165): exactly
/// one argument, which is returned.
pub fn validate(args: &[String]) -> std::result::Result<&str, &'static str> {
    match args {
        [resource] => Ok(resource),
        [] => Err("You must specify the type of resource to explain. Use \"kubectl api-resources\" for a complete list of supported resources."),
        _ => Err("We accept only this format: explain RESOURCE"),
    }
}

/// `ExplainOptions.Run` (kubectl/pkg/cmd/explain/explain.go:180-228): render
/// from the factory's cached `OpenAPIV3Client()`
/// (factory_client_access.go:211-218), or from OpenAPI v2 when asked for or
/// when the server has no v3.
pub async fn run_explain(
    client: &ApiClient,
    resource: &str,
    api_version: Option<&str>,
    recursive: bool,
    output: &str,
) -> Result<()> {
    // `len(o.APIVersion) == 0`: an empty value is no value.
    let api_version = api_version.filter(|v| !v.is_empty());
    // Any other name goes to the v3 generator, which knows no such template.
    if output != PLAINTEXT_OPENAPIV2 {
        let openapi = crate::discovery_cache::global_openapi_v3();
        if let Some(out) =
            explain_v3(client, &openapi, resource, api_version, recursive, output).await?
        {
            print!("{out}");
            return Ok(());
        }
    }
    render_openapi_v2(client, resource, api_version, recursive).await
}

/// `schema.ParseGroupVersion` (apimachinery/pkg/runtime/schema/group_version.go).
fn parse_group_version(gv: &str) -> Result<(&str, &str)> {
    if gv == "/" {
        return Ok(("", ""));
    }
    match gv.split_once('/') {
        None => Ok(("", gv)),
        Some((group, version)) if !version.contains('/') => Ok((group, version)),
        Some(_) => anyhow::bail!("unexpected GroupVersion string: {gv}"),
    }
}

/// `renderOpenAPIV2` (explain.go:236-272).
async fn render_openapi_v2(
    client: &ApiClient,
    resource: &str,
    api_version: Option<&str>,
    recursive: bool,
) -> Result<()> {
    let (mapper, gvr, fields) = resolve_request(client, resource, api_version).await?;
    // `Mapper.KindFor` of the full resource, else without the version, where
    // the mappings come preferred version first.
    let mappings = mapper.all();
    let same_resource = |m: &&ResourceMapping| m.group == gvr.group && m.plural == gvr.resource;
    let kind = mappings
        .iter()
        .find(|m| same_resource(m) && m.version == gvr.version)
        .or_else(|| mappings.iter().find(same_resource))
        .map(|m| m.kind.clone())
        .ok_or_else(|| no_resource(&gvr.resource))?;
    let group_version = api_version.map(parse_group_version).transpose()?;
    let gvk = openapiv2::gvk_for(&gvr, &kind, group_version);
    let document: serde_json::Value = client
        .get("/openapi/v2")
        .await
        .map_err(|e| anyhow::anyhow!("failed to fetch openapi v2: {e}"))?;
    let out = openapiv2::print_model_description(&document, &gvk, &fields, recursive)
        .map_err(anyhow::Error::msg)?;
    print!("{out}");
    Ok(())
}

/// The mapper, resource and field path of a request.
async fn resolve_request(
    client: &ApiClient,
    resource: &str,
    api_version: Option<&str>,
) -> Result<(RestMapper, Gvr, Vec<String>)> {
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
    let (gvr, fields) = match api_version {
        Some(_) => split_and_parse_resource_request(resource, &mapper)?,
        None => split_and_parse_resource_request_with_matching_prefix(resource, &mapper)?,
    };
    Ok((mapper, gvr, fields))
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
    explain_v3(client, openapi, resource, api_version, recursive, PLAINTEXT).await
}

/// The v3 arm of `Run`: only `plaintext` falls back to v2; any other format
/// fails in `Generator.Render` (v2/generator.go), after the schema is fetched.
async fn explain_v3(
    client: &ApiClient,
    openapi: &OpenApiV3Client,
    resource: &str,
    api_version: Option<&str>,
    recursive: bool,
    output: &str,
) -> Result<Option<String>> {
    let (_, mut gvr, fields) = resolve_request(client, resource, api_version).await?;
    // `o.OpenAPIV3Client.Paths()`: no v3 => the v2 renderer.
    let discovery = crate::discovery::discovery_client(client);
    if output == PLAINTEXT && openapi.paths(&discovery).await.is_err() {
        return Ok(None);
    }
    if let Some(av) = api_version {
        let (g, v) = parse_group_version(av)?;
        gvr.group = g.to_string();
        gvr.version = v.to_string();
    }
    let out = openapi::print_model_description(client, openapi, &fields, &gvr, recursive).await;
    if output != PLAINTEXT {
        // The fetch errors come first; a render error is the plaintext
        // template's, which was not asked for.
        match out {
            Err(e) if e.starts_with("failed to fetch") || e.starts_with("couldn't find") => {
                anyhow::bail!(e)
            }
            _ => anyhow::bail!("unrecognized format: {output}"),
        }
    }
    out.map(Some).map_err(anyhow::Error::msg)
}
