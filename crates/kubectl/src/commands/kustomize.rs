use anyhow::{Context, Result};
use serde_yaml::Value;
use std::path::Path;
use std::process::Command;

/// `konfig.RecognizedKustomizationFileNames()`
/// (vendor/sigs.k8s.io/kustomize/api/konfig/general.go).
pub const KUSTOMIZATION_FILE_NAMES: [&str; 3] =
    ["kustomization.yaml", "kustomization.yml", "Kustomization"];

/// Native `kustomize build` for the `resources:` aggregation subset of
/// `krusty.Kustomizer.Run` (vendor/sigs.k8s.io/kustomize/api/krusty): files and
/// nested kustomization directories are loaded in order. Any transformer field
/// (`namePrefix`, `commonLabels`, `patches`, generators, ...) is rejected
/// instead of being silently ignored, because applying a half-transformed
/// result would be wrong; use an external `kustomize` for those.
pub fn build(dir: &Path) -> Result<Vec<Value>> {
    let file = KUSTOMIZATION_FILE_NAMES
        .iter()
        .map(|n| dir.join(n))
        .find(|p| p.is_file())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "unable to find one of 'kustomization.yaml', 'kustomization.yml' or 'Kustomization' in directory '{}'",
                dir.display()
            )
        })?;
    let text = std::fs::read_to_string(&file)
        .with_context(|| format!("failed to read {}", file.display()))?;
    let k: Value = serde_yaml::from_str(&text)
        .with_context(|| format!("failed to parse {}", file.display()))?;
    let map = k.as_mapping().cloned().unwrap_or_default();
    let mut out = Vec::new();
    for (key, val) in &map {
        let key = key.as_str().unwrap_or_default();
        match key {
            "apiVersion" | "kind" | "metadata" | "resources" => {}
            _ if val.is_null() => {}
            _ => anyhow::bail!("kustomization field {key:?} is not supported"),
        }
    }
    let resources = map
        .get("resources")
        .and_then(|r| r.as_sequence())
        .cloned()
        .unwrap_or_default();
    for r in resources {
        let rel = r.as_str().unwrap_or_default();
        if rel.contains("://") {
            anyhow::bail!("remote kustomization resource {rel:?} is not supported");
        }
        let path = dir.join(rel);
        if path.is_dir() {
            out.extend(build(&path)?);
        } else {
            let p = path.to_string_lossy();
            out.extend(
                crate::manifest::read_documents(&p)
                    .with_context(|| format!("accumulating resources: accumulateFile {rel:?}"))?,
            );
        }
    }
    Ok(out)
}

/// `build` serialised as one multi-document YAML stream.
pub fn build_yaml(dir: &Path) -> Result<String> {
    let mut s = String::new();
    for (i, d) in build(dir)?.iter().enumerate() {
        if i > 0 {
            s.push_str("---\n");
        }
        s.push_str(&serde_yaml::to_string(d)?);
    }
    Ok(s)
}

/// Build a set of KRM resources using a kustomization.yaml file.
///
/// Equivalent to:
///   kubectl kustomize <dir>
///   kubectl kustomize <url>
pub fn execute(dir: &str) -> Result<()> {
    // Check if the kustomize binary is available
    let kustomize_result = Command::new("kustomize").arg("build").arg(dir).output();

    match kustomize_result {
        Ok(output) => {
            if output.status.success() {
                print!("{}", String::from_utf8_lossy(&output.stdout));
            } else {
                let stderr = String::from_utf8_lossy(&output.stderr);
                eprintln!("{}", stderr);
                std::process::exit(output.status.code().unwrap_or(1));
            }
        }
        Err(_) => {
            // No external kustomize: use the native resources-only builder.
            match build_yaml(Path::new(dir)) {
                Ok(y) => print!("{y}"),
                Err(e) => {
                    eprintln!("error: {e:#}");
                    eprintln!(
                        "(install kustomize for full support: https://kubectl.docs.kubernetes.io/installation/kustomize/)"
                    );
                    std::process::exit(1);
                }
            }
        }
    }

    Ok(())
}
