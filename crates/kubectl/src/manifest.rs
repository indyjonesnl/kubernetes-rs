//! Shared helpers for reading Kubernetes manifests from a file (or stdin) and
//! splitting them into individual YAML documents.
//!
//! `apply`, `create -f`, `diff -f`, and `delete -f` all need the same
//! "read the source, then parse the multi-document YAML into a list of
//! documents" step. This module centralises that so the four commands cannot
//! drift apart.

use anyhow::{Context, Result};
use serde::Deserialize;

/// `FilenameParam` takes these as URLs, by prefix
/// (staging/src/k8s.io/cli-runtime/pkg/resource/builder.go:266).
pub fn is_url(source: &str) -> bool {
    source.starts_with("http://") || source.starts_with("https://")
}

/// `defaultHttpGetAttempts` (builder.go:47).
const HTTP_GET_ATTEMPTS: u32 = 3;

/// `readHttpWithRetries` (visitor.go:286-315): transport errors and 5xx are
/// tried again a second apart, any other status is final.
async fn get_with_retries(source: &str) -> Result<String> {
    let url = reqwest::Url::parse(source)
        .map_err(|e| anyhow::anyhow!("the URL passed to filename {source:?} is not valid: {e}"))?;
    let client = reqwest::Client::builder().build()?;
    let mut attempt = 1;
    loop {
        let error = match client.get(url.clone()).send().await {
            Ok(response) if response.status() == reqwest::StatusCode::OK => {
                return Ok(response.text().await?);
            }
            Ok(response) => {
                let status = response.status();
                let error = anyhow::anyhow!(
                    "unable to read URL {source:?}, server reported {status}, status code={}",
                    status.as_u16()
                );
                if !status.is_server_error() {
                    return Err(error);
                }
                error
            }
            Err(e) => e.into(),
        };
        if attempt == HTTP_GET_ATTEMPTS {
            return Err(error);
        }
        attempt += 1;
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

/// Fetch `source`. The readers of manifests are synchronous and may already run
/// on a runtime, so the request gets a thread and a runtime of its own.
fn read_url(source: &str) -> Result<String> {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(get_with_retries(source))
            })
            .join()
            .map_err(|_| anyhow::anyhow!("reading URL {source:?} panicked"))?
    })
}

/// The text of a manifest source (a file path, `-` for stdin, or an http(s)
/// URL).
pub fn read_source(source: &str) -> Result<String> {
    Ok(if source == "-" {
        let mut buf = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut buf)
            .context("failed to read manifest from stdin")?;
        buf
    } else if is_url(source) {
        read_url(source)?
    } else {
        std::fs::read_to_string(source)
            .with_context(|| format!("failed to read manifest file {source}"))?
    })
}

/// Read a manifest source (a file path, `-` for stdin, or an http(s) URL) and
/// parse it into its YAML documents.
///
/// Multi-document YAML (documents separated by `---`) is supported. Empty
/// documents — including a trailing `---` with nothing after it — are skipped,
/// matching the behaviour each command previously implemented inline.
pub fn read_documents(source: &str) -> Result<Vec<serde_yaml::Value>> {
    let contents = read_source(source)?;

    let mut docs = Vec::new();
    for de in serde_yaml::Deserializer::from_str(&contents) {
        let value = serde_yaml::Value::deserialize(de)?;
        // Skip empty documents / trailing `---`.
        if !value.is_null() {
            docs.push(value);
        }
    }
    Ok(docs)
}

/// The documents of manifest text up to the first that does not parse, and
/// that error; lists are left as they are. Upstream visits each document as it
/// is read (`StreamVisitor.Visit`, cli-runtime/pkg/resource/visitor.go), so
/// the ones before a bad one are already handled.
pub fn stream_documents(contents: &str) -> (Vec<serde_json::Value>, Option<anyhow::Error>) {
    // `NewYAMLOrJSONDecoder` (apimachinery pkg/util/yaml/decoder.go): a source
    // starting with `{` is a stream of JSON values, which need no `---`.
    if contents.trim_start().starts_with('{') {
        let json: Result<Vec<serde_json::Value>, _> = serde_json::Deserializer::from_str(contents)
            .into_iter()
            .collect();
        if let Ok(mut documents) = json {
            documents.retain(|d| !d.is_null());
            return (documents, None);
        }
    }
    let mut out = Vec::new();
    for de in serde_yaml::Deserializer::from_str(contents) {
        let value = serde_yaml::Value::deserialize(de)
            .map_err(anyhow::Error::from)
            .and_then(|v| Ok(serde_json::to_value(&v)?));
        match value {
            Ok(value) if value.is_null() => {}
            Ok(value) => out.push(value),
            Err(e) => return (out, Some(e)),
        }
    }
    (out, None)
}

/// Parse manifest text into its objects, `resource.Builder.Flatten()` applied:
/// every `List`-kind object (`kind: List`, `kind: PodList`, ... with an
/// `items` array) is replaced by its items (staging/src/k8s.io/cli-runtime/pkg/
/// resource/visitor.go `FlattenListVisitor`). Items without their own
/// `kind`/`apiVersion` inherit them from a typed list (`PodList` -> `Pod`),
/// as the unstructured list decoder does.
pub fn parse_objects(contents: &str) -> Result<Vec<serde_json::Value>> {
    let mut out = Vec::new();
    for de in serde_yaml::Deserializer::from_str(contents) {
        let value = serde_yaml::Value::deserialize(de)?;
        if value.is_null() {
            continue;
        }
        flatten_into(serde_json::to_value(&value)?, &mut out);
    }
    Ok(out)
}

/// `resource.Builder.Flatten()` of one document.
pub fn flatten(document: serde_json::Value) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    flatten_into(document, &mut out);
    out
}

fn flatten_into(obj: serde_json::Value, out: &mut Vec<serde_json::Value>) {
    let kind = obj
        .get("kind")
        .and_then(|k| k.as_str())
        .unwrap_or("")
        .to_string();
    if kind.ends_with("List") && obj.get("items").is_some_and(|i| i.is_array()) {
        let item_kind = kind.strip_suffix("List").filter(|k| !k.is_empty());
        let api_version = obj.get("apiVersion").cloned();
        let items = match obj {
            serde_json::Value::Object(mut m) => m.remove("items"),
            _ => None,
        };
        for mut item in items
            .and_then(|i| match i {
                serde_json::Value::Array(a) => Some(a),
                _ => None,
            })
            .unwrap_or_default()
        {
            if let (Some(m), Some(k)) = (item.as_object_mut(), item_kind) {
                if !m.contains_key("kind") {
                    m.insert("kind".into(), k.into());
                    if let Some(av) = &api_version {
                        m.entry("apiVersion").or_insert(av.clone());
                    }
                }
            }
            flatten_into(item, out);
        }
    } else {
        out.push(obj);
    }
}
