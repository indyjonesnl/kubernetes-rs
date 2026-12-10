use anyhow::{Context, Result};
use serde_yaml::Value;
use std::path::{Path, PathBuf};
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
    let root = std::fs::canonicalize(dir)
        .with_context(|| format!("accumulating resources: '{}'", dir.display()))?;
    build_at(&root, &mut vec![root.clone()])
}

/// `KustTarget.accumulateResources` for one kustomization root.
/// `visited` is the loader root history used by
/// `FileLoader.errIfArgEqualOrHigher` (fileloader.go).
fn build_at(root: &Path, visited: &mut Vec<PathBuf>) -> Result<Vec<Value>> {
    let dir = root;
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
    // `types.Kustomization.Unmarshal` decodes into a struct: a non-mapping
    // document is "invalid Kustomization" (api/types/kustomization.go:340).
    let map = match &k {
        Value::Mapping(m) => m.clone(),
        Value::Null => Default::default(),
        _ => anyhow::bail!(
            "invalid Kustomization: cannot unmarshal a non-mapping document into Kustomization"
        ),
    };
    let mut out = Vec::new();
    for (key, val) in &map {
        let key = key.as_str().unwrap_or_default();
        match key {
            "apiVersion" | "kind" | "metadata" | "resources" => {}
            _ if val.is_null() => {}
            _ => anyhow::bail!("kustomization field {key:?} is not supported"),
        }
    }
    let resources: Vec<String> = match map.get("resources") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Sequence(seq)) => seq
            .iter()
            .map(|e| match e {
                Value::String(s) => Ok(s.clone()),
                _ => Err(anyhow::anyhow!(
                    "invalid Kustomization: cannot unmarshal non-string entry into Kustomization.resources of type []string"
                )),
            })
            .collect::<Result<_>>()?,
        Some(_) => anyhow::bail!(
            "invalid Kustomization: cannot unmarshal non-sequence into Kustomization.resources of type []string"
        ),
    };
    for rel in resources {
        let rel = rel.as_str();
        if rel.contains("://") {
            anyhow::bail!("remote kustomization resource {rel:?} is not supported");
        }
        let joined = if Path::new(rel).is_absolute() {
            PathBuf::from(rel)
        } else {
            root.join(rel)
        };
        // Resolve symlinks like filesys.CleanedAbs / ConfirmDir.
        let resolved = std::fs::canonicalize(&joined);
        if let Some(p) = resolved.as_ref().ok().filter(|p| p.is_dir()) {
            // `KustTarget.accumulateResources`: not a file, so load as a base
            // via `FileLoader.New`.
            if Path::new(rel).is_absolute() {
                anyhow::bail!("new root '{rel}' cannot be absolute");
            }
            // errIfArgEqualOrHigher (fileloader.go:258)
            if let Some(v) = visited.iter().find(|v| v.starts_with(p)) {
                anyhow::bail!(
                    "cycle detected: candidate root '{}' contains visited root '{}'",
                    p.display(),
                    v.display()
                );
            }
            visited.push(p.clone());
            let r = build_at(p, visited);
            visited.pop();
            out.extend(r?);
            continue;
        }
        let p = resolved.with_context(|| {
            format!("accumulating resources: accumulateFile {rel:?}: no such file")
        })?;
        // RestrictionRootOnly (api/internal/loader/loadrestrictions.go:15):
        // the default; files must be in or below the loader root, after
        // symlink resolution.
        if !p.starts_with(root) {
            anyhow::bail!(
                "accumulating resources: accumulateFile {rel:?}: security; file '{}' is not in or below '{}'",
                joined.display(),
                root.display()
            );
        }
        out.extend(
            crate::manifest::read_documents(&p.to_string_lossy())
                .with_context(|| format!("accumulating resources: accumulateFile {rel:?}"))?,
        );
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
