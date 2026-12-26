//! Where `kubectl create`'s generators take their data from, and the
//! `--append-hash` suffix (staging/src/k8s.io/kubectl/pkg/util/util.go,
//! cmd/util/env_file.go, util/hash/hash.go).

use anyhow::{anyhow, bail, Result};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use kubernetes_rs_validation_base::metav1::{config_map_key_errors, is_env_var_name};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::path::Path;

/// `ParseFileSource` (util.go:50-65): `[key=]path`.
pub fn parse_file_source(source: &str) -> Result<(String, String)> {
    match source.split_once('=') {
        None => {
            let key = Path::new(source)
                .file_name()
                .map_or_else(|| source.to_string(), |n| n.to_string_lossy().into_owned());
            Ok((key, source.to_string()))
        }
        Some((_, path)) if path.contains('=') => {
            bail!("key names or file paths cannot contain '='")
        }
        Some(("", path)) => bail!("key name for file path {path} missing"),
        Some((key, "")) => bail!("file path for key name {key} missing"),
        Some((key, path)) => Ok((key.to_string(), path.to_string())),
    }
}

/// `ParseLiteralSource` (util.go:70-82): `key=value`, split at the first `=`.
fn parse_literal_source(source: &str) -> Result<(&str, &str)> {
    source
        .split_once('=')
        .filter(|(key, _)| !key.is_empty())
        .ok_or_else(|| anyhow!("invalid literal source {source}, expected key=value"))
}

/// The ConfigMap or Secret being filled: a Secret's data is base64, a
/// ConfigMap's is text, with `binaryData` for what is not UTF-8.
pub struct DataSources {
    secret: bool,
    data: Map<String, Value>,
    binary_data: Map<String, Value>,
}

impl DataSources {
    pub fn new(secret: bool) -> Self {
        Self {
            secret,
            data: Map::new(),
            binary_data: Map::new(),
        }
    }

    /// `addKeyFromLiteralTo{ConfigMap,Secret}` / `addKeyFromFileTo..`.
    fn add(&mut self, key: &str, value: &[u8]) -> Result<()> {
        let errs = config_map_key_errors(key);
        if !errs.is_empty() {
            let kind = if self.secret { "Secret" } else { "ConfigMap" };
            bail!(
                "{key:?} is not a valid key name for a {kind}: {}",
                errs.join(",")
            );
        }
        if self.data.contains_key(key) || self.binary_data.contains_key(key) {
            bail!("cannot add key {key:?}, another key by that name already exists");
        }
        let key = key.to_string();
        match std::str::from_utf8(value) {
            _ if self.secret => self.data.insert(key, json!(STANDARD.encode(value))),
            Ok(text) => self.data.insert(key, json!(text)),
            Err(_) => self.binary_data.insert(key, json!(STANDARD.encode(value))),
        };
        Ok(())
    }

    pub fn add_literals(&mut self, sources: &[String]) -> Result<()> {
        for source in sources {
            let (key, value) = parse_literal_source(source)?;
            self.add(key, value.as_bytes())?;
        }
        Ok(())
    }

    /// `handle{ConfigMap,Secret}FromFileSources`: a directory contributes its
    /// regular files, under their own names.
    pub fn add_files(&mut self, sources: &[String]) -> Result<()> {
        for source in sources {
            let (key, path) = parse_file_source(source)?;
            let read_error = |e: std::io::Error| anyhow!("error reading {path}: {e}");
            if !std::fs::metadata(&path).map_err(read_error)?.is_dir() {
                self.add(&key, &std::fs::read(&path).map_err(read_error)?)?;
                continue;
            }
            if source.contains('=') {
                bail!("cannot give a key name for a directory path");
            }
            let list_error = |e: std::io::Error| anyhow!("error listing files in {path}: {e}");
            let mut entries = std::fs::read_dir(&path)
                .and_then(Iterator::collect::<std::io::Result<Vec<_>>>)
                .map_err(list_error)?;
            entries.sort_by_key(std::fs::DirEntry::file_name);
            for entry in entries {
                if entry.file_type().map_err(list_error)?.is_file() {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    self.add(&name, &std::fs::read(entry.path())?)?;
                }
            }
        }
        Ok(())
    }

    /// `AddFromEnvFile` / `processEnvFileLine` (cmd/util/env_file.go): one
    /// `key=value` per line; a bare key takes its value from the environment.
    pub fn add_env_files(&mut self, paths: &[String]) -> Result<()> {
        for path in paths {
            let read_error = |e: std::io::Error| anyhow!("error reading {path}: {e}");
            if std::fs::metadata(path).map_err(read_error)?.is_dir() {
                let kind = if self.secret { "secret" } else { "config" };
                bail!("env {kind} file cannot be a directory");
            }
            let contents = std::fs::read(path).map_err(read_error)?;
            for (number, line) in contents.split(|b| *b == b'\n').enumerate() {
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                let mut line = std::str::from_utf8(line).map_err(|_| {
                    anyhow!(
                        "env file {path} contains invalid utf8 bytes at line {}",
                        number + 1
                    )
                })?;
                if number == 0 {
                    line = line.strip_prefix('\u{feff}').unwrap_or(line);
                }
                let line = line.trim_start();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                let (key, value) = match line.split_once('=') {
                    Some((key, value)) => (key, Some(value.to_string())),
                    None => (line, None),
                };
                let errs = is_env_var_name(key);
                if !errs.is_empty() {
                    bail!("{key:?} is not a valid key name: {}", errs.join(";"));
                }
                let value = value.unwrap_or_else(|| std::env::var(key).unwrap_or_default());
                self.add(key, value.as_bytes())?;
            }
        }
        Ok(())
    }

    /// Put the collected data on the object.
    pub fn set_on(self, object: &mut Value) {
        object["data"] = Value::Object(self.data);
        if !self.binary_data.is_empty() {
            object["binaryData"] = Value::Object(self.binary_data);
        }
    }
}

/// `json.Marshal` of generic JSON: map keys sorted, HTML characters escaped.
pub fn go_marshal(value: &Value) -> String {
    fn sorted(value: &Value) -> String {
        match value {
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                let fields: Vec<String> = keys
                    .into_iter()
                    .map(|k| format!("{}:{}", json!(k), sorted(&map[k])))
                    .collect();
                format!("{{{}}}", fields.join(","))
            }
            Value::Array(items) => {
                let items: Vec<String> = items.iter().map(sorted).collect();
                format!("[{}]", items.join(","))
            }
            scalar => scalar.to_string(),
        }
    }
    sorted(value)
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

/// `encodeHash(hash(..))` (hash.go): ten hex digits of the sha256, with the
/// vowel-like ones replaced.
pub(crate) fn encode_hash(data: &str) -> String {
    Sha256::digest(data.as_bytes())
        .iter()
        .take(5)
        .flat_map(|b| [b >> 4, b & 0xf])
        .map(|nibble| match nibble {
            0x0 => 'g',
            0x1 => 'h',
            0x3 => 'k',
            0xa => 'm',
            0xe => 't',
            n => char::from_digit(u32::from(n), 16).expect("a nibble is a hex digit"),
        })
        .collect()
}

/// `ConfigMapHash` / `SecretHash` (hash.go). `secret_type` is the type the
/// generator set, empty when none was asked for; `None` hashes a ConfigMap.
pub fn object_hash(object: &Value, secret_type: Option<&str>) -> String {
    let mut hashed = json!({
        "kind": "ConfigMap",
        "name": object["metadata"]["name"].as_str().unwrap_or_default(),
        "data": object["data"],
    });
    if let Some(secret_type) = secret_type {
        hashed["kind"] = json!("Secret");
        hashed["type"] = json!(secret_type);
    } else if object["binaryData"]
        .as_object()
        .is_some_and(|m| !m.is_empty())
    {
        hashed["binaryData"] = object["binaryData"].clone();
    }
    if let Some(immutable) = object["immutable"].as_bool() {
        hashed["immutable"] = json!(immutable);
    }
    encode_hash(&go_marshal(&hashed))
}

/// `--append-hash`: `<name>-<hash>`.
pub fn append_hash(object: &mut Value, secret_type: Option<&str>) {
    let hash = object_hash(object, secret_type);
    let name = object["metadata"]["name"].as_str().unwrap_or_default();
    object["metadata"]["name"] = json!(format!("{name}-{hash}"));
}
