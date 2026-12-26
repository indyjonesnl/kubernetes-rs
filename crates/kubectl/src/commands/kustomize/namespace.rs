//! The `namespace` field.
//! Paths below are under vendor/sigs.k8s.io/kustomize/api/.

use super::nameref::{name_of, History};
use super::output;
use super::transformers::{apply_spec, spec, str_of, CreateKind};
use anyhow::{bail, Result};
use serde_yaml::Value;

fn set_scalar(node: &mut Value, namespace: &str) -> Result<()> {
    if matches!(node, Value::Mapping(_) | Value::Sequence(_)) {
        bail!("namespace field specs must target scalar nodes");
    }
    *node = Value::String(namespace.to_string());
    Ok(())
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
pub(super) fn transform(
    docs: &mut [Value],
    histories: &mut [History],
    namespace: &str,
) -> Result<()> {
    if namespace.is_empty() {
        return Ok(());
    }
    for i in 0..docs.len() {
        histories[i].store_previous_id(&docs[i]);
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

/// The namespaces of the ServiceAccount subjects of a RoleBinding
/// (`getNamespacesForRoleBinding`, resmap/reswrangler.go).
pub(super) fn subject_namespaces(doc: &Value) -> Result<Vec<String>> {
    if str_of(doc, "kind") != "RoleBinding" {
        return Ok(Vec::new());
    }
    doc.get("subjects")
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter(|s| str_of(s, "kind") == "ServiceAccount")
        .filter_map(|s| s.get("namespace"))
        .map(|namespace| match namespace.as_str() {
            Some(n) => Ok(n.to_string()),
            None => bail!(
                "Invalid Input: namespace is blank for resource \"{}\"",
                output::id_string(doc)
            ),
        })
        .collect()
}
