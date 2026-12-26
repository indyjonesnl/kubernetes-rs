//! The `namespace` field and the name references that carry a namespace.
//! Paths below are under vendor/sigs.k8s.io/kustomize/api/.

use super::output;
use super::transformers::{apply_spec, matches_gvk, spec, str_of, CreateKind, FieldSpec};
use anyhow::{bail, Result};
use serde_yaml::{Mapping, Value};

fn set_scalar(node: &mut Value, namespace: &str) -> Result<()> {
    if matches!(node, Value::Mapping(_) | Value::Sequence(_)) {
        bail!("namespace field specs must target scalar nodes");
    }
    *node = Value::String(namespace.to_string());
    Ok(())
}

fn name_of(doc: &Value) -> &str {
    doc.get("metadata").map_or("", |m| str_of(m, "name"))
}

/// `filters/namespace.Filter.run` with `namespaceFieldSpecs`
/// (internal/konfig/builtinpluginconsts/namespace.go).
fn set_one(doc: &mut Value, namespace: &str) -> Result<()> {
    let set = &mut |node: &mut Value| set_scalar(node, namespace);
    // `metaNamespaceHack`.
    if !output::is_cluster_scoped(doc) {
        let metadata = spec("", "", "", "metadata/namespace", true);
        apply_spec(doc, &metadata, CreateKind::Scalar, set)?;
    }
    // `roleBindingHack`, `DefaultSubjectsOnly`.
    if matches!(str_of(doc, "kind"), "RoleBinding" | "ClusterRoleBinding") {
        match doc.get_mut("subjects") {
            None | Some(Value::Null) => {}
            Some(Value::Sequence(subjects)) => {
                for subject in subjects {
                    if str_of(subject, "name") != "default" {
                        continue;
                    }
                    if let Value::Mapping(map) = subject {
                        map.insert("namespace".into(), namespace.into());
                    }
                }
            }
            Some(_) => bail!("setting namespace on (cluster)role binding subjects"),
        }
    }
    let mut specs = vec![
        spec(
            "apiregistration.k8s.io",
            "",
            "APIService",
            "spec/service/namespace",
            true,
        ),
        spec(
            "apiextensions.k8s.io",
            "",
            "CustomResourceDefinition",
            "spec/conversion/webhook/clientConfig/service/namespace",
            false,
        ),
    ];
    // `removeUnneededMetaFieldSpecs`: only a core Namespace is renamed.
    if str_of(doc, "apiVersion") == "v1" {
        specs.push(spec("", "", "Namespace", "metadata/name", true));
    }
    for field in &specs {
        apply_spec(doc, field, CreateKind::Scalar, set)?;
    }
    Ok(())
}

/// `NamespaceTransformerPlugin.Transform`.
pub(super) fn transform(docs: &mut [Value], namespace: &str) -> Result<()> {
    if namespace.is_empty() {
        return Ok(());
    }
    for i in 0..docs.len() {
        set_one(&mut docs[i], namespace)?;
        if docs.iter().filter(|d| output::same_id(d, &docs[i])).count() != 1 {
            bail!(
                "namespace transformation produces ID conflict: {} {}",
                str_of(&docs[i], "kind"),
                name_of(&docs[i])
            );
        }
    }
    Ok(())
}

/// What the name reference transformer reads of an object that may be referred
/// to.
struct Target {
    kind: String,
    /// The `ServiceAccount` and `Service` entries of namereference.go give a
    /// version and no group, and `Gvk.IsSelected` (kyaml/resid/gvk.go) matches
    /// any group when the selector has none.
    version_v1: bool,
    name: String,
    namespace: String,
    /// `OrgId().EffectiveNamespace()`, `None` if cluster-scoped.
    original: Option<String>,
    /// `CurId().EffectiveNamespace()`, `None` if cluster-scoped.
    current: Option<String>,
}

/// The `nameReference` field specs whose node is a map with `name` and
/// `namespace` (internal/konfig/builtinpluginconsts/namereference.go). The
/// others only copy a name, which nothing here changes.
fn mapping_references() -> [(&'static str, FieldSpec); 4] {
    let rbac = "rbac.authorization.k8s.io";
    let admission = "admissionregistration.k8s.io";
    let service = "webhooks/clientConfig/service";
    [
        (
            "ServiceAccount",
            spec(rbac, "", "RoleBinding", "subjects", false),
        ),
        (
            "ServiceAccount",
            spec(rbac, "", "ClusterRoleBinding", "subjects", false),
        ),
        (
            "Service",
            spec(
                admission,
                "",
                "ValidatingWebhookConfiguration",
                service,
                false,
            ),
        ),
        (
            "Service",
            spec(
                admission,
                "",
                "MutatingWebhookConfiguration",
                service,
                false,
            ),
        ),
    ]
}

/// The namespaces of the ServiceAccount subjects of a RoleBinding
/// (`getNamespacesForRoleBinding`, resmap/reswrangler.go).
fn subject_namespaces(doc: &Value) -> Vec<String> {
    if str_of(doc, "kind") != "RoleBinding" {
        return Vec::new();
    }
    doc.get("subjects")
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter(|s| str_of(s, "kind") == "ServiceAccount")
        .filter_map(|s| s.get("namespace").and_then(Value::as_str))
        .map(String::from)
        .collect()
}

/// `nameref.Filter.setMapping`: take the namespace of the object `map` names.
/// `candidates` are those the referrer can reach.
fn set_reference(
    map: &mut Mapping,
    kind: &str,
    referrer: Option<&str>,
    candidates: &[&Target],
) -> Result<()> {
    let Some(name) = map.get("name").and_then(Value::as_str) else {
        bail!("path config error; no 'name' field in node");
    };
    // `filterMapCandidatesByNamespace`: by original namespace, and only if no
    // candidate came from that one, by current namespace.
    let filtered: Vec<&Target> = match map.get("namespace") {
        None => candidates.to_vec(),
        Some(v) => {
            let namespace = v.as_str().unwrap_or_default();
            let by = |of: fn(&Target) -> Option<&str>| -> Vec<&Target> {
                candidates
                    .iter()
                    .copied()
                    .filter(|t| of(t) == Some(namespace))
                    .collect()
            };
            let original = by(|t| t.original.as_deref());
            if original.is_empty() {
                by(|t| t.current.as_deref())
            } else {
                original
            }
        }
    };
    // `selectReferral`.
    let found: Vec<&Target> = filtered
        .into_iter()
        .filter(|t| t.name == name && t.kind == kind && t.version_v1)
        // `sameCurrentNamespaceAsReferrer`: ServiceAccounts may be anywhere.
        .filter(|t| {
            referrer.is_none()
                || t.current.is_none()
                || t.kind == "ServiceAccount"
                || t.current.as_deref() == referrer
        })
        .collect();
    let Some(first) = found.first() else {
        return Ok(());
    };
    if found.iter().any(|t| t.namespace != first.namespace) {
        bail!("found multiple possible referrals: {kind} {name}");
    }
    if !first.namespace.is_empty() {
        map.insert("namespace".into(), first.namespace.clone().into());
    }
    Ok(())
}

/// `ResAccumulator.FixBackReferences`, run once on the root's objects, for the
/// references that carry a namespace. `original` holds, per object, its
/// effective namespace as loaded (`None` if cluster-scoped).
pub(super) fn fix_references(docs: &mut [Value], original: &[Option<String>]) -> Result<()> {
    let targets: Vec<Target> = docs
        .iter()
        .zip(original)
        .map(|(doc, original)| Target {
            kind: str_of(doc, "kind").to_string(),
            version_v1: str_of(doc, "apiVersion").rsplit('/').next() == Some("v1"),
            name: name_of(doc).to_string(),
            namespace: doc
                .get("metadata")
                .map_or("", |m| str_of(m, "namespace"))
                .to_string(),
            original: original.clone(),
            current: output::namespace_of(doc),
        })
        .collect();
    for doc in docs.iter_mut() {
        for (kind, field) in mapping_references() {
            if !matches_gvk(&field, doc) {
                continue;
            }
            // `SubsetThatCouldBeReferencedByResource`.
            let referrer = output::namespace_of(doc);
            let allowed = subject_namespaces(doc);
            let candidates: Vec<&Target> = targets
                .iter()
                .filter(|t| {
                    referrer.is_none()
                        || t.current.is_none()
                        || t.current == referrer
                        || allowed.contains(&t.namespace)
                })
                .collect();
            apply_spec(doc, &field, CreateKind::None, &mut |node| match node {
                Value::Mapping(map) => set_reference(map, kind, referrer.as_deref(), &candidates),
                Value::Sequence(elements) => {
                    for element in elements {
                        let Value::Mapping(map) = element else {
                            bail!("expected a map in {}", field.path);
                        };
                        set_reference(map, kind, referrer.as_deref(), &candidates)?;
                    }
                    Ok(())
                }
                _ => Ok(()),
            })?;
        }
    }
    Ok(())
}
