//! `ResAccumulator.FixBackReferences`: rewrite the references to objects whose
//! name or namespace a transformer changed. Paths below are under
//! vendor/sigs.k8s.io/kustomize/api/.

use super::output;
use super::transformers::{apply_spec, matches_gvk, spec, str_of, CreateKind, FieldSpec};
use anyhow::{bail, Result};
use serde_yaml::{Mapping, Value};

/// The build annotations `resource.Resource` keeps about an object's earlier
/// names (resource/resource.go).
#[derive(Clone, Debug, Default)]
pub(super) struct History {
    /// `PrevIds`, oldest first. The kind is not kept: only a patch with
    /// `allowKindChange` changes one.
    previous: Vec<PreviousId>,
    prefixes: Vec<String>,
    suffixes: Vec<String>,
    /// `needsHashSuffix`: a generated object whose name gets its content hash.
    pub(super) needs_hash: bool,
}

#[derive(Clone, Debug)]
struct PreviousId {
    name: String,
    /// `EffectiveNamespace()`, `None` if cluster-scoped.
    namespace: Option<String>,
}

impl History {
    /// `Resource.StorePreviousId`, before a change to `doc`.
    pub(super) fn store_previous_id(&mut self, doc: &Value) {
        self.previous.push(PreviousId {
            name: name_of(doc).to_string(),
            namespace: output::namespace_of(doc),
        });
    }

    /// The name and effective namespace of `Resource.OrgId`, if it changed.
    pub(super) fn original_id(&self) -> Option<(&str, Option<&str>)> {
        let first = self.previous.first()?;
        Some((&first.name, first.namespace.as_deref()))
    }

    /// `Resource.AddNamePrefix`.
    pub(super) fn add_prefix(&mut self, prefix: &str) {
        self.prefixes.push(prefix.to_string());
    }

    /// `Resource.AddNameSuffix`.
    pub(super) fn add_suffix(&mut self, suffix: &str) {
        self.suffixes.push(suffix.to_string());
    }

    /// The name and effective namespace of each earlier id.
    pub(super) fn previous_ids(&self) -> impl Iterator<Item = (String, Option<String>)> + '_ {
        self.previous
            .iter()
            .map(|p| (p.name.clone(), p.namespace.clone()))
    }

    /// Whether `doc` is or was called `name`
    /// (`resWrangler.GetMatchingResourcesByAnyId`).
    pub(super) fn any_name_is(&self, doc: &Value, name: &str) -> bool {
        name_of(doc) == name || self.previous.iter().any(|p| p.name == name)
    }

    /// Whether `doc` is or was what `other` is: same group, version, kind,
    /// name and effective namespace (`ResId.Equals` over any id).
    pub(super) fn any_id_is(&self, doc: &Value, other: &Value) -> bool {
        let namespace = output::namespace_of(other);
        ["apiVersion", "kind"]
            .iter()
            .all(|k| str_of(doc, k) == str_of(other, k))
            && (output::same_id(doc, other)
                || self
                    .previous
                    .iter()
                    .any(|p| p.name == name_of(other) && p.namespace == namespace))
    }

    /// `utils.SameEndingSubSlice` of the prefixes and of the suffixes
    /// (`Resource.PrefixesSuffixesEquals`).
    fn same_affixes(&self, other: &History, allow_empty: bool) -> bool {
        let same = |a: &[String], b: &[String]| {
            if a.is_empty() || b.is_empty() {
                return allow_empty || a.len() == b.len();
            }
            let n = a.len().min(b.len());
            a[a.len() - n..] == b[b.len() - n..]
        };
        same(&self.prefixes, &other.prefixes) && same(&self.suffixes, &other.suffixes)
    }
}

pub(super) fn name_of(doc: &Value) -> &str {
    doc.get("metadata").map_or("", |m| str_of(m, "name"))
}

/// One `NameBackReferences`: the kind referred to, and the fields naming it.
struct BackReference {
    target: FieldSpec,
    referrers: Vec<FieldSpec>,
}

/// The pod templates the field specs of namereference.go spell out per kind:
/// (kind, version of the referrer, path to the pod spec).
const POD_SPECS: [(&str, &str, &str); 7] = [
    ("Pod", "v1", "spec"),
    ("PodTemplate", "", "template/spec"),
    ("Deployment", "", "spec/template/spec"),
    ("ReplicaSet", "", "spec/template/spec"),
    ("DaemonSet", "", "spec/template/spec"),
    ("StatefulSet", "", "spec/template/spec"),
    ("Job", "", "spec/template/spec"),
];
const CRON_JOB_POD_SPEC: &str = "spec/jobTemplate/spec/template/spec";

/// The `fields` of every pod spec.
fn pod_references(fields: &[&str]) -> Vec<FieldSpec> {
    POD_SPECS
        .into_iter()
        .chain([("CronJob", "", CRON_JOB_POD_SPEC)])
        .flat_map(|(kind, version, root)| {
            fields
                .iter()
                .map(move |f| spec("", version, kind, &format!("{root}/{f}"), false))
        })
        .collect()
}

/// `(kind, path)` pairs under the pod spec of `kinds` (`serviceAccountName`,
/// `persistentVolumeClaim`, `priorityClassName`).
fn workload_references(field: &str) -> Vec<FieldSpec> {
    [
        ("Pod", "spec"),
        ("StatefulSet", "spec/template/spec"),
        ("Deployment", "spec/template/spec"),
        ("ReplicationController", "spec/template/spec"),
        ("CronJob", CRON_JOB_POD_SPEC),
        ("Job", "spec/template/spec"),
        ("DaemonSet", "spec/template/spec"),
    ]
    .into_iter()
    .map(|(kind, root)| spec("", "", kind, &format!("{root}/{field}"), false))
    .collect()
}

/// `nameReferenceFieldSpecs`
/// (internal/konfig/builtinpluginconsts/namereference.go).
fn back_references() -> Vec<BackReference> {
    let field = |kind: &str, path: &str| spec("", "", kind, path, false);
    let grouped = |group: &str, kind: &str, path: &str| spec(group, "", kind, path, false);
    let rbac = "rbac.authorization.k8s.io";
    let admission = "admissionregistration.k8s.io";
    let back = |group: &str, version: &str, kind: &str, referrers: Vec<FieldSpec>| BackReference {
        target: spec(group, version, kind, "", false),
        referrers,
    };
    let mut out = Vec::new();
    for kind in [
        "Deployment",
        "ReplicationController",
        "ReplicaSet",
        "StatefulSet",
    ] {
        let hpa = field("HorizontalPodAutoscaler", "spec/scaleTargetRef/name");
        out.push(back("", "", kind, vec![hpa]));
    }

    let mut config_map = pod_references(&[
        "volumes/configMap/name",
        "containers/env/valueFrom/configMapKeyRef/name",
        "initContainers/env/valueFrom/configMapKeyRef/name",
        "containers/envFrom/configMapRef/name",
        "initContainers/envFrom/configMapRef/name",
        "volumes/projected/sources/configMap/name",
    ]);
    config_map.extend([
        field("Node", "spec/configSource/configMap"),
        field("Role", "rules/resourceNames"),
        field("ClusterRole", "rules/resourceNames"),
        field(
            "Ingress",
            r"metadata/annotations/nginx.ingress.kubernetes.io\/fastcgi-params-configmap",
        ),
    ]);
    out.push(back("", "v1", "ConfigMap", config_map));

    let mut secret = pod_references(&[
        "volumes/secret/secretName",
        "containers/env/valueFrom/secretKeyRef/name",
        "initContainers/env/valueFrom/secretKeyRef/name",
        "containers/envFrom/secretRef/name",
        "initContainers/envFrom/secretRef/name",
        "imagePullSecrets/name",
        "volumes/projected/sources/secret/name",
    ]);
    secret.push(field("Ingress", "spec/tls/secretName"));
    for annotation in [
        r"ingress.kubernetes.io\/auth-secret",
        r"nginx.ingress.kubernetes.io\/auth-secret",
        r"nginx.ingress.kubernetes.io\/auth-tls-secret",
    ] {
        secret.push(field(
            "Ingress",
            &format!("metadata/annotations/{annotation}"),
        ));
    }
    secret.push(field("ServiceAccount", "imagePullSecrets/name"));
    for parameter in [
        "secretName",
        "adminSecretName",
        "userSecretName",
        "secretRef",
    ] {
        secret.push(field("StorageClass", &format!("parameters/{parameter}")));
    }
    secret.extend([
        field("Role", "rules/resourceNames"),
        field("ClusterRole", "rules/resourceNames"),
        spec(
            "serving.knative.dev",
            "v1",
            "Service",
            "spec/template/spec/containers/env/valueFrom/secretKeyRef/name",
            false,
        ),
        field("PersistentVolume", "spec/azureFile/secretName"),
    ]);
    out.push(back("", "v1", "Secret", secret));

    let webhook = "webhooks/clientConfig/service";
    out.push(back(
        "",
        "v1",
        "Service",
        vec![
            grouped("apps", "StatefulSet", "spec/serviceName"),
            field("Ingress", "spec/rules/http/paths/backend/serviceName"),
            field("Ingress", "spec/backend/serviceName"),
            field("Ingress", "spec/rules/http/paths/backend/service/name"),
            field("Ingress", "spec/defaultBackend/service/name"),
            grouped("apiregistration.k8s.io", "APIService", "spec/service/name"),
            grouped(admission, "ValidatingWebhookConfiguration", webhook),
            grouped(admission, "MutatingWebhookConfiguration", webhook),
        ],
    ));
    out.push(back(
        rbac,
        "",
        "Role",
        vec![grouped(rbac, "RoleBinding", "roleRef/name")],
    ));
    out.push(back(
        rbac,
        "",
        "ClusterRole",
        vec![
            grouped(rbac, "RoleBinding", "roleRef/name"),
            grouped(rbac, "ClusterRoleBinding", "roleRef/name"),
        ],
    ));

    let mut service_account = vec![
        grouped(rbac, "RoleBinding", "subjects"),
        grouped(rbac, "ClusterRoleBinding", "subjects"),
    ];
    service_account.extend(workload_references("serviceAccountName"));
    out.push(back("", "v1", "ServiceAccount", service_account));
    out.push(back(
        "",
        "v1",
        "PersistentVolumeClaim",
        workload_references("volumes/persistentVolumeClaim/claimName"),
    ));
    out.push(back(
        "",
        "v1",
        "PersistentVolume",
        vec![
            field("PersistentVolumeClaim", "spec/volumeName"),
            field("ClusterRole", "rules/resourceNames"),
        ],
    ));
    out.push(back(
        "storage.k8s.io",
        "v1",
        "StorageClass",
        vec![
            field("PersistentVolume", "spec/storageClassName"),
            field("PersistentVolumeClaim", "spec/storageClassName"),
            field(
                "StatefulSet",
                "spec/volumeClaimTemplates/spec/storageClassName",
            ),
        ],
    ));
    out.push(back(
        "scheduling.k8s.io",
        "v1",
        "PriorityClass",
        workload_references("priorityClassName"),
    ));
    // Upstream gives this group as `networking.k8s.io/v1`, which no object's
    // group is, so the reference is never rewritten.
    out.push(back(
        "networking.k8s.io/v1",
        "v1",
        "IngressClass",
        vec![field("Ingress", "spec/ingressClassName")],
    ));
    out.push(back(
        admission,
        "",
        "ValidatingAdmissionPolicy",
        vec![grouped(
            admission,
            "ValidatingAdmissionPolicyBinding",
            "spec/policyName",
        )],
    ));
    out
}

/// What the name reference filter reads of an object that may be referred to.
struct Candidate {
    /// The object with only its `apiVersion` and `kind`.
    gvk: Value,
    name: String,
    namespace: String,
    /// `CurId().EffectiveNamespace()`, `None` if cluster-scoped.
    current: Option<String>,
    history: History,
}

impl Candidate {
    /// `OrgId().EffectiveNamespace()`.
    fn original(&self) -> Option<&str> {
        match self.history.previous.first() {
            Some(first) => first.namespace.as_deref(),
            None => self.current.as_deref(),
        }
    }
}

/// `nameref.Filter` for one referrer and one `NameBackReferences`.
struct Filter<'a> {
    target: &'a FieldSpec,
    history: &'a History,
    /// `CurId().EffectiveNamespace()` of the referrer.
    namespace: Option<&'a str>,
    /// `previousIdSelectedByGvk` of the `roleRef`, for a `roleRef/name` field.
    role_ref: Option<&'a FieldSpec>,
    candidates: &'a [&'a Candidate],
}

impl Filter<'_> {
    /// `selectReferral`: the object `old_name` meant.
    fn select<'c>(
        &self,
        old_name: &str,
        candidates: &[&'c Candidate],
        identical: fn(&Candidate, &Candidate) -> bool,
    ) -> Result<Option<&'c Candidate>> {
        let mut found: Vec<&Candidate> = candidates
            .iter()
            .copied()
            // Only an object some transformer touched has previous ids.
            .filter(|c| c.history.previous.iter().any(|p| p.name == old_name))
            .filter(|c| matches_gvk(self.target, &c.gvk))
            .filter(|c| self.role_ref.is_none_or(|r| matches_gvk(r, &c.gvk)))
            // `sameCurrentNamespaceAsReferrer`: ServiceAccounts may be
            // anywhere.
            .filter(|c| {
                self.namespace.is_none()
                    || c.current.is_none()
                    || str_of(&c.gvk, "kind") == "ServiceAccount"
                    || c.current.as_deref() == self.namespace
            })
            .collect();
        for allow_empty in [true, false] {
            if found.len() > 1 {
                found.retain(|c| c.history.same_affixes(self.history, allow_empty));
            }
        }
        let Some(first) = found.first().copied() else {
            return Ok(None);
        };
        if found.iter().any(|c| !identical(first, c)) {
            let names: Vec<String> = found
                .iter()
                .map(|c| format!("{} {}", str_of(&c.gvk, "kind"), c.name))
                .collect();
            bail!("found multiple possible referrals: {}", names.join(", "));
        }
        Ok(Some(first))
    }

    /// `set`: a name, a map with `name` and `namespace`, or a list of either.
    fn set(&self, node: &mut Value) -> Result<()> {
        match node {
            Value::Sequence(elements) => {
                for element in elements {
                    match element {
                        Value::Mapping(map) => self.set_mapping(map)?,
                        Value::Sequence(_) => bail!("node must be a scalar, sequence or map"),
                        _ => self.set_scalar(element)?,
                    }
                }
                Ok(())
            }
            Value::Mapping(map) => self.set_mapping(map),
            _ => self.set_scalar(node),
        }
    }

    fn set_scalar(&self, node: &mut Value) -> Result<()> {
        let Value::String(name) = node else {
            return Ok(());
        };
        let same_name = |a: &Candidate, b: &Candidate| a.name == b.name;
        if let Some(referral) = self.select(name, self.candidates, same_name)? {
            name.clone_from(&referral.name);
        }
        Ok(())
    }

    fn set_mapping(&self, map: &mut Mapping) -> Result<()> {
        let Some(name) = map.get("name") else {
            bail!("path config error; no 'name' field in node");
        };
        let name = name.as_str().unwrap_or_default().to_string();
        // `filterMapCandidatesByNamespace`: by original namespace, and only
        // if no candidate came from that one, by current namespace.
        let candidates: Vec<&Candidate> = match map.get("namespace") {
            None => self.candidates.to_vec(),
            Some(v) => {
                let namespace = v.as_str().unwrap_or_default();
                let by = |of: fn(&Candidate) -> Option<&str>| -> Vec<&Candidate> {
                    self.candidates
                        .iter()
                        .copied()
                        .filter(|c| of(c) == Some(namespace))
                        .collect()
                };
                let original = by(Candidate::original);
                if original.is_empty() {
                    by(|c| c.current.as_deref())
                } else {
                    original
                }
            }
        };
        let same_id = |a: &Candidate, b: &Candidate| a.name == b.name && a.namespace == b.namespace;
        let Some(referral) = self.select(&name, &candidates, same_id)? else {
            return Ok(());
        };
        if referral.name == name && referral.namespace.is_empty() {
            return Ok(());
        }
        map.insert("name".into(), referral.name.clone().into());
        if !referral.namespace.is_empty() {
            map.insert("namespace".into(), referral.namespace.clone().into());
        }
        Ok(())
    }
}

/// `getRoleRefGvk`, as a selector; `None` accepts any object.
fn role_ref_of(doc: &Value) -> Option<FieldSpec> {
    let role_ref = doc.get("roleRef")?;
    let group = role_ref.get("apiGroup")?.as_str()?;
    let kind = role_ref.get("kind")?.as_str()?;
    Some(spec(group, "", kind, "", false))
}

/// `nameReferenceTransformer.Transform`, run once on the root's objects.
pub(super) fn fix_references(docs: &mut [Value], histories: &[History]) -> Result<()> {
    let candidates: Vec<Candidate> = docs
        .iter()
        .zip(histories)
        .map(|(doc, history)| {
            let mut gvk = Mapping::new();
            for key in ["apiVersion", "kind"] {
                gvk.insert(key.into(), str_of(doc, key).into());
            }
            Candidate {
                gvk: Value::Mapping(gvk),
                name: name_of(doc).to_string(),
                namespace: doc
                    .get("metadata")
                    .map_or("", |m| str_of(m, "namespace"))
                    .to_string(),
                current: output::namespace_of(doc),
                history: history.clone(),
            }
        })
        .collect();
    let back_references = back_references();
    for (doc, history) in docs.iter_mut().zip(histories) {
        // `SubsetThatCouldBeReferencedByResource`.
        let namespace = output::namespace_of(doc);
        let allowed = super::namespace::subject_namespaces(doc)?;
        let reachable: Vec<&Candidate> = candidates
            .iter()
            .filter(|c| {
                namespace.is_none()
                    || c.current.is_none()
                    || c.current == namespace
                    || allowed.contains(&c.namespace)
            })
            .collect();
        let role_ref = role_ref_of(doc);
        for back in &back_references {
            for field in &back.referrers {
                if !matches_gvk(field, doc) {
                    continue;
                }
                let filter = Filter {
                    target: &back.target,
                    history,
                    namespace: namespace.as_deref(),
                    role_ref: role_ref
                        .as_ref()
                        .filter(|_| field.path.ends_with("roleRef/name")),
                    candidates: &reachable,
                };
                apply_spec(doc, field, CreateKind::None, &mut |node| filter.set(node))?;
            }
        }
    }
    Ok(())
}
