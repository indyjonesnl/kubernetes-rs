//! Shared helpers for reading Kubernetes manifests from a file (or stdin) and
//! splitting them into individual YAML documents.
//!
//! `apply`, `create -f`, `diff -f`, and `delete -f` all need the same
//! "read the source, then parse the multi-document YAML into a list of
//! documents" step. This module centralises that so the four commands cannot
//! drift apart.

use anyhow::{Context, Result};
use serde::Deserialize;

/// The text of a manifest source (a file path, or `-` for stdin).
pub fn read_source(source: &str) -> Result<String> {
    if source == "-" {
        let mut buf = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut buf)
            .context("failed to read manifest from stdin")?;
        Ok(buf)
    } else {
        std::fs::read_to_string(source)
            .with_context(|| format!("failed to read manifest file {source}"))
    }
}

/// Read a manifest source (a file path, or `-` for stdin) and parse it into its
/// YAML documents.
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
