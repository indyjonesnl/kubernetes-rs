//! The admission chain as the handlers and the Store see it.
//!
//! Upstream's chain is ordered by `pkg/kubeapiserver/options/plugins.go:106-110`:
//! MutatingAdmissionPolicy, MutatingAdmissionWebhook, ValidatingAdmissionPolicy,
//! ValidatingAdmissionWebhook, ResourceQuota. The mutating half runs in the
//! handler (create.go:202-206) or as a `TransformFunc` inside `Store.Update`
//! (update.go:170-189, patch.go:631-651); the validating half is handed to the
//! Store as `rest.AdmissionToValidateObjectFunc` /
//! `AdmissionToValidateObjectUpdateFunc` / `AdmissionToValidateObjectDeleteFunc`
//! (registry/rest/rest.go) and runs on the fully formed object.
//!
//! Of those plugins kubernetes-rs implements the two webhook plugins,
//! ValidatingAdmissionPolicy and ResourceQuota
//! ([`kubernetes_rs_apiserver_admission::resourcequota`]). MutatingAdmissionPolicy is wired
//! ahead of the mutating webhooks behind `Feature::MutatingAdmissionPolicy`
//! ([`kubernetes_rs_apiserver_admission::policy_plugin`]); the server installs it at startup
//! when the gate is on ([`kubernetes_rs_apiserver_admission::policy_install::new_mutating_policy_plugin`]),
//! and it does nothing otherwise.
//!
//! The in-tree plugins ahead of them run first, in `AllOrderedPlugins` order
//! (plugins.go:70-101), for the resources on this path that they handle:
//! LimitRanger and DefaultStorageClass, for PersistentVolumeClaims, and
//! Priority, for PriorityClasses. For Pods, [`Admission::admit_pod`] runs
//! NodeRestriction, LimitRanger, ServiceAccount, Priority,
//! DefaultTolerationSeconds and RuntimeClass, and
//! [`Admission::validate_pod`] runs PodSecurity and the pod ResourceQuota.

use async_trait::async_trait;
use kubernetes_rs_common::admission::{
    self, AdmissionResponse, GroupVersionKind, GroupVersionResource, Operation,
};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::fieldmanager::Managed;
use kubernetes_rs_common::resources::autoscaling_v1::{hpa_v1_to_v2, hpa_v2_to_v1};
use kubernetes_rs_common::resources::podcertificaterequest::PodCertificateRequest;
use kubernetes_rs_common::resources::{
    CertificateSigningRequest, ClusterTrustBundle, PersistentVolumeClaim, Pod, PriorityClass,
};
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_storage::Storage;

use super::rest::{authorize, RequestScope};
use crate::state::ApiServerState;
use kubernetes_rs_admission_webhook::cel_evaluators::VapAuthorizer;
use kubernetes_rs_apiserver_admission::caching_authorizer::new_caching_authorizer;
use kubernetes_rs_apiserver_admission::plugins::enabled as plugin_enabled;
use kubernetes_rs_apiserver_admission::{
    builtin_plugins, resourcequota, storage_object_in_use_protection,
};
use kubernetes_rs_apiserver_registry::metadata::HasMetadata;
use kubernetes_rs_apiserver_registry::rest::{
    GroupResource, Object, RequestContext, TransformFunc, ValidateObject, ValidateObjectUpdate,
};
use std::sync::Arc;

/// One request's view of the admission chain: upstream's `admission.Interface`
/// plus the static parts of `admission.NewAttributesRecord`.
pub struct Admission<'a> {
    pub state: &'a ApiServerState,
    pub kind: &'a GroupVersionKind,
    pub resource: &'a GroupVersionResource,
    pub subresource: Option<&'a str>,
    pub namespace: Option<&'a str>,
    /// The request name (`NewAttributesRecord`'s `name`): from the URL, or on
    /// a create of a whole object the decoded object's (create.go:151-154).
    /// Empty under `generateName` and on DELETECOLLECTION (delete.go:327). Read it through
    /// [`Admission::request_name`].
    pub name: &'a str,
    pub user: &'a UserInfo,
    pub dry_run: bool,
    /// `forbidCreateAdmission` (customresource_handler.go:1523-1554) wraps the
    /// chain: `Handles(Create)` is true and both `Admit` and `Validate` refuse
    /// an `admission.Create`.
    pub forbid_create: bool,
    /// The operation options the handler decoded: `NewAttributesRecord`'s
    /// `operationOptions` (admission/attributes.go:57-65).
    pub options: OperationOptions,
}

/// The decoded options a handler passes to `admission.NewAttributesRecord`.
/// The write verbs share one set of fields and the options *kind* follows the
/// admitted operation: an update (or patch) that creates sends `CreateOptions`
/// (`updateToCreateOptions`, update.go:176,214,285-296; `patchToCreateOptions`,
/// patch.go:826-835), an update or patch sends `UpdateOptions`
/// (`patchToUpdateOptions`, patch.go:811-822). CONNECT carries none
/// (rest.go:203,210), which is `None`.
#[derive(Debug, Clone, Default)]
pub enum OperationOptions {
    #[default]
    None,
    /// `CreateOptions` / `UpdateOptions` / `PatchOptions` fields.
    Write(WriteOptions),
    /// The decoded `DeleteOptions` as JSON (TypeMeta added on use).
    Delete(serde_json::Value),
}

/// `DryRun`, `FieldManager` and `FieldValidation`: the fields `CreateOptions`,
/// `UpdateOptions` and `PatchOptions` have in common (and the only ones the
/// patch conversions copy).
#[derive(Debug, Clone, Default)]
pub struct WriteOptions {
    pub dry_run: Option<Vec<String>>,
    pub field_manager: Option<String>,
    pub field_validation: Option<String>,
}

impl OperationOptions {
    pub fn write(
        dry_run: Option<Vec<String>>,
        field_manager: Option<String>,
        field_validation: Option<String>,
    ) -> Self {
        Self::Write(WriteOptions {
            dry_run,
            field_manager,
            field_validation,
        })
    }

    pub fn delete(options: &kubernetes_rs_common::deletion::DeleteOptions) -> Self {
        Self::Delete(serde_json::to_value(options).unwrap_or_default())
    }

    /// `attr.GetOperationOptions()` for `op`, with the TypeMeta the handlers
    /// set (`options.TypeMeta.SetGroupVersionKind(metav1.SchemeGroupVersion.
    /// WithKind(...))`, create.go:114, update.go:97, delete.go:136).
    pub fn for_operation(&self, op: &Operation) -> Option<serde_json::Value> {
        let (kind, mut value) = match (self, op) {
            (Self::Write(w), Operation::Create | Operation::Update) => {
                let kind = if *op == Operation::Create {
                    "CreateOptions"
                } else {
                    "UpdateOptions"
                };
                let mut m = serde_json::Map::new();
                if let Some(d) = w.dry_run.as_ref().filter(|d| !d.is_empty()) {
                    m.insert("dryRun".into(), serde_json::json!(d));
                }
                if let Some(f) = w.field_manager.as_ref().filter(|f| !f.is_empty()) {
                    m.insert("fieldManager".into(), f.clone().into());
                }
                if let Some(f) = w.field_validation.as_ref().filter(|f| !f.is_empty()) {
                    m.insert("fieldValidation".into(), f.clone().into());
                }
                (kind, serde_json::Value::Object(m))
            }
            (Self::Delete(v), Operation::Delete) => ("DeleteOptions", v.clone()),
            _ => return None,
        };
        if let Some(m) = value.as_object_mut() {
            m.insert("kind".into(), kind.into());
            m.insert("apiVersion".into(), "meta.k8s.io/v1".into());
        }
        Some(value)
    }
}

/// The Update half of `Priority.admitPod`: the values admitted on create are
/// preserved when the new object omits them (validation forbids changing them).
fn keep_admitted_priority(pod: &mut Pod, old: &Pod) {
    let (Some(spec), Some(old)) = (pod.spec.as_mut(), old.spec.as_ref()) else {
        return;
    };
    if spec.priority.is_none() {
        spec.priority = old.priority;
    }
    if spec.preemption_policy.is_none() {
        spec.preemption_policy = old.preemption_policy.clone();
    }
}

fn denied(reason: &str) -> Error {
    // The webhook dispatchers already built the `ToStatusErr` message
    // (`admission webhook "<name>" denied the request: ...`).
    Error::Forbidden(reason.to_string())
}

/// The object the admission chain works on, type-erased. The chain runs for
/// every resource type, so keeping it generic over `T: Object` monomorphised
/// ~5k lines of plugin code once per type; the plugins only ever look at the
/// object's metadata or a JSON view of it, which is all this exposes. The
/// public entry points stay generic and are thin wrappers over it.
pub trait AdmissionObject: Send + Sync {
    fn meta(&self) -> &kubernetes_rs_common::types::ObjectMeta;
    fn meta_mut(&mut self) -> &mut kubernetes_rs_common::types::ObjectMeta;
    fn to_json(&self) -> serde_json::Result<serde_json::Value>;
    /// Replace the object with `value` decoded as its own type; on error the
    /// object is left as it was.
    fn replace_from_value(&mut self, value: serde_json::Value) -> serde_json::Result<()>;
    /// The last defaulting pass of a patched object decided whether a Job's
    /// labels alias its template labels (`SetDefaults_Job`,
    /// batch/v1/defaults.go:51-54): set the in-process alias the JSON round
    /// trip cannot carry, or clear it. No-op for every other kind.
    fn set_template_labels_alias(&mut self, _aliased: bool) {}
}

impl<T: Object> AdmissionObject for T {
    fn meta(&self) -> &kubernetes_rs_common::types::ObjectMeta {
        HasMetadata::metadata(self)
    }
    fn meta_mut(&mut self) -> &mut kubernetes_rs_common::types::ObjectMeta {
        HasMetadata::metadata_mut(self)
    }
    fn to_json(&self) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(self)
    }
    fn replace_from_value(&mut self, value: serde_json::Value) -> serde_json::Result<()> {
        *self = serde_json::from_value(value)?;
        Ok(())
    }
    fn set_template_labels_alias(&mut self, aliased: bool) {
        if let Some(job) =
            (self as &mut dyn std::any::Any).downcast_mut::<kubernetes_rs_common::resources::Job>()
        {
            job.template_labels_alias = aliased;
        }
    }
}

fn to_value(obj: &dyn AdmissionObject) -> Result<serde_json::Value> {
    obj.to_json().map_err(|e| Error::Internal(e.to_string()))
}

/// The object as another type — the typed view an in-tree plugin works on,
/// as upstream's plugins type-assert `a.GetObject()`.
fn recast_obj<B: serde::de::DeserializeOwned>(obj: &dyn AdmissionObject) -> Result<B> {
    obj.to_json()
        .and_then(serde_json::from_value)
        .map_err(|e| Error::Internal(e.to_string()))
}

/// Write the typed view `a` back into `obj`.
fn assign<A: serde::Serialize>(obj: &mut dyn AdmissionObject, a: &A) -> Result<()> {
    serde_json::to_value(a)
        .and_then(|v| obj.replace_from_value(v))
        .map_err(|e| Error::Internal(e.to_string()))
}

impl Admission<'_> {
    /// `attr.GetName()`. A create of a whole object has no name in the URL and
    /// takes the object's (create.go:151-154), or once generated, the one the
    /// validating chain sees (`AdmissionToValidateObjectFunc`,
    /// registry/rest/create.go:197-203).
    fn request_name<'s>(&'s self, op: &Operation, obj: Option<&'s dyn AdmissionObject>) -> &'s str {
        if !self.name.is_empty() || *op != Operation::Create {
            return self.name;
        }
        obj.map(|o| o.meta().name.as_str()).unwrap_or_default()
    }

    /// The resource the plugins match against: `<resource>/<subresource>` on
    /// a subresource, as the webhook rules spell it (rules.go:95-115).
    /// `autoscaling/v1` is the one served version whose schema is not the
    /// stored one.
    fn is_hpa_v1(&self) -> bool {
        self.kind.group == "autoscaling"
            && self.kind.version == "v1"
            && self.kind.kind == "HorizontalPodAutoscaler"
    }

    /// The object in the request's version, as the webhooks and policies see
    /// it (`NewVersionedAttributes`,
    /// admission/plugin/webhook/generic/conversion.go).
    fn versioned_value(&self, obj: &dyn AdmissionObject) -> Result<serde_json::Value> {
        let value = to_value(obj)?;
        Ok(if self.is_hpa_v1() {
            hpa_v2_to_v1(&value)
        } else {
            value
        })
    }

    /// Decode what a plugin patched in the request's version back into `obj`.
    fn replace_from_versioned(
        &self,
        obj: &mut dyn AdmissionObject,
        value: serde_json::Value,
    ) -> Result<()> {
        let value = if self.is_hpa_v1() {
            let mut internal = hpa_v1_to_v2(&value);
            internal["apiVersion"] = to_value(obj)?["apiVersion"].clone();
            internal
        } else {
            value
        };
        obj.replace_from_value(value).map_err(|e| {
            Error::Internal(format!(
                "failed to decode the object mutated by admission: {e}"
            ))
        })
    }

    fn request_resource(&self) -> GroupVersionResource {
        let mut gvr = self.resource.clone();
        if let Some(subresource) = self.subresource {
            gvr.resource = format!("{}/{subresource}", gvr.resource);
        }
        gvr
    }

    fn user_info(&self) -> admission::UserInfo {
        admission::UserInfo::from(self.user)
    }

    /// `LimitRanger.GetLimitRanges` for this request; a storage error is a
    /// `NewForbidden` (limitranger/admission.go:160-176), never an empty list.
    async fn limit_ranges(
        &self,
        op: &Operation,
        namespace: &str,
        name: &str,
    ) -> Result<Vec<kubernetes_rs_common::resources::LimitRange>> {
        let gvr = format!(
            "{}/{}, Resource={}",
            self.resource.group, self.resource.version, self.resource.resource
        );
        kubernetes_rs_apiserver_admission::get_limit_ranges(
            &self.state.storage,
            namespace,
            &format!("{op:?}").to_uppercase(),
            &gvr,
        )
        .await
        .map_err(|m| self.forbidden(name, m))
    }

    /// Whether the request is for the `resize` subresource of a Pod.
    fn is_pod_resize(&self) -> bool {
        self.resource.group.is_empty()
            && self.resource.resource == "pods"
            && self.subresource == Some("resize")
    }

    /// PodSecurity evaluates every pod subresource not in
    /// `ignoredPodSubresources` (admission.go:316), `ephemeralcontainers`
    /// being the one that adds containers.
    fn is_pod_ephemeralcontainers(&self) -> bool {
        self.resource.group.is_empty()
            && self.resource.resource == "pods"
            && self.subresource == Some("ephemeralcontainers")
    }

    /// Whether the request is for the core-group `resource` itself, not a
    /// subresource of it.
    fn is_core(&self, resource: &str) -> bool {
        self.resource.group.is_empty()
            && self.resource.resource == resource
            && self.subresource.is_none()
    }

    /// `admission.NewForbidden` (apiserver/pkg/admission/errors.go):
    /// `<resource> "<name>" is forbidden: <err>`, the resource being
    /// `a.GetResource().GroupResource()`.
    /// `admission.NewForbidden`: the request name, else `name`, the object's
    /// (`extractResourceName`, admission/errors.go:26-52).
    fn forbidden(&self, name: &str, err: impl std::fmt::Display) -> Error {
        let name = if self.name.is_empty() {
            name
        } else {
            self.name
        };
        Error::Forbidden(format!(
            "{} \"{name}\" is forbidden: {err}",
            GroupResource::new(&self.resource.group, &self.resource.resource)
        ))
    }

    /// `forbidCreateAdmission.Admit`/`Validate`:
    /// `apierrors.NewForbidden(a.GetResource().GroupResource(), a.GetName(),
    /// errors.New("create not allowed while custom resource definition is terminating"))`
    /// (customresource_handler.go:1541-1543).
    fn forbid_create_error(&self, name: &str) -> Error {
        self.forbidden(
            name,
            "create not allowed while custom resource definition is terminating",
        )
    }

    /// `prepareObjects` (runtimeclass/admission.go:142-164): the pod's
    /// RuntimeClass, `None` when it names none. A class that does not exist
    /// is `NewForbidden`; any other lookup error is returned as is. The
    /// informer-then-live-client fallback of upstream is one storage read.
    async fn runtime_class_for(
        &self,
        pod: &Pod,
    ) -> Result<Option<kubernetes_rs_common::resources::RuntimeClass>> {
        let Some(name) = pod
            .spec
            .as_ref()
            .and_then(|s| s.runtime_class_name.as_deref())
        else {
            return Ok(None);
        };
        let key = kubernetes_rs_storage::build_key("runtimeclasses", None, name);
        match self
            .state
            .storage
            .get::<kubernetes_rs_common::resources::RuntimeClass>(&key)
            .await
        {
            Ok(rc) => Ok(Some(rc)),
            Err(Error::NotFound(_)) => Err(self.forbidden(
                &pod.metadata.name,
                kubernetes_rs_apiserver_admission::runtime_class::not_found(name),
            )),
            Err(e) => Err(e),
        }
    }

    /// One in-tree plugin as `NewFromPlugins` runs it
    /// (apiserver/pkg/admission/plugins.go:142-144): skipped when it is not in
    /// the enabled set, or when the chain would not call it for this
    /// operation and step (`chain.go:33-35`, `:49-51`); otherwise `work` is
    /// decorated by `WithControllerMetrics` (metrics.go:63-66, :89-113), so the
    /// plugin is observed whatever the resource, `rejected` being `err != nil`.
    /// See [`kubernetes_rs_apiserver_admission::plugin_metrics`].
    async fn plugin(
        &self,
        name: &'static str,
        op: &Operation,
        step_type: &str,
        work: impl std::future::Future<Output = Result<()>>,
    ) -> Result<()> {
        if !plugin_enabled(name)
            || !kubernetes_rs_apiserver_admission::plugin_metrics::observed(name, op, step_type)
        {
            return Ok(());
        }
        // Boxed: this chain runs 30 plugin bodies in one async fn, and held
        // inline their futures sum into one state machine (each plugin's
        // storage/recast frames), overflowing the stack of an unoptimised
        // build. Upstream's decorator is a plain call frame per plugin
        // (metrics.go:89-113), never part of the chain's own frame.
        kubernetes_rs_admission_webhook::admission_metrics::with_controller_metrics(
            name,
            op,
            step_type,
            Box::pin(work),
        )
        .await
    }

    /// `admitNode` (noderestriction/admission.go:501-566). `obj` is absent on
    /// DELETE.
    fn admit_node_restriction(
        &self,
        op: &Operation,
        obj: Option<&dyn AdmissionObject>,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        type Node = kubernetes_rs_common::resources::Node;
        let name = self.request_name(op, obj);
        let node: Option<Node> = obj.map(recast_obj).transpose()?;
        let old: Option<Node> = old.map(recast_obj).transpose()?;
        kubernetes_rs_apiserver_core::node_restriction::admit_node(
            &kubernetes_rs_middleware::AuthContext {
                user: self.user.clone(),
            },
            name,
            node.as_ref(),
            old.as_ref(),
        )
        .map_err(|e| match e {
            Error::Forbidden(m) => self.forbidden(name, m),
            other => other,
        })
    }

    /// The pod and PVC cases of NodeRestriction's `Admit` for a create or an
    /// update (noderestriction/admission.go:201-223).
    async fn admit_node_restriction_pods_and_pvcs(
        &self,
        op: &Operation,
        obj: &dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_apiserver_core::node_restriction as nr;
        type Pvc = kubernetes_rs_common::resources::PersistentVolumeClaim;
        let auth = kubernetes_rs_middleware::AuthContext {
            user: self.user.clone(),
        };
        let storage = &*self.state.storage;
        let namespace = self.namespace.unwrap_or("");
        let name = self.request_name(op, Some(obj));
        // `admission.Operation` as upstream prints it.
        let operation = &format!("{op:?}").to_uppercase();
        let result = match (self.resource.resource.as_str(), self.subresource) {
            ("pods", None) if *op == Operation::Create => {
                let pod: Pod = recast_obj(obj)?;
                kubernetes_rs_apiserver_core::node_restriction::admit_pod_create(
                    storage, &auth, &pod,
                )
                .await
            }
            ("pods", None) => nr::admit_pod_update(&auth),
            // Status handles UPDATE only and eviction CREATE only.
            ("pods", Some("status")) => match (op, old) {
                (Operation::Update, Some(old)) => {
                    nr::admit_pod_status(&auth, &recast_obj(old)?, &recast_obj(obj)?)
                }
                _ => nr::admit_unexpected_operation(&auth, operation, true),
            },
            ("pods", Some("eviction")) if *op == Operation::Create => {
                nr::admit_pod_eviction(storage, &auth, namespace, name).await
            }
            ("pods", Some("eviction")) => nr::admit_unexpected_operation(&auth, operation, false),
            ("pods", Some(other)) => nr::admit_pod_other_subresource(&auth, other),
            ("persistentvolumeclaims", Some("status")) => match (op, old) {
                (Operation::Update, Some(old)) => {
                    nr::admit_pvc_status(&auth, &recast_obj::<Pvc>(old)?, &recast_obj(obj)?)
                }
                _ => nr::admit_unexpected_operation(&auth, operation, true),
            },
            ("persistentvolumeclaims", _) => nr::admit_pvc_non_status(&auth),
            _ => Ok(()),
        };
        result.map_err(|e| match e {
            Error::Forbidden(m) => self.forbidden(name, m),
            other => other,
        })
    }

    /// The Lease, CSINode, ResourceSlice and CertificateSigningRequest cases
    /// of NodeRestriction's `Admit` (noderestriction/admission.go:231-244).
    /// `obj` is absent on DELETE, `old` on CREATE.
    fn admit_node_restriction_node_objects(
        &self,
        op: &Operation,
        obj: Option<&dyn AdmissionObject>,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_apiserver_core::node_restriction as nr;
        type Slice = kubernetes_rs_common::resources::ResourceSlice;
        type Csr = kubernetes_rs_common::resources::CertificateSigningRequest;
        let Some(target) = obj.or(old) else {
            return Ok(());
        };
        let auth = kubernetes_rs_middleware::AuthContext {
            user: self.user.clone(),
        };
        let name = self.request_name(op, Some(target));
        let result = match (
            self.resource.group.as_str(),
            self.resource.resource.as_str(),
        ) {
            ("coordination.k8s.io", "leases") => {
                nr::admit_lease(&auth, self.namespace.unwrap_or(""), name)
            }
            ("storage.k8s.io", "csinodes") => nr::admit_csi_node(&auth, name),
            ("resource.k8s.io", "resourceslices") => {
                let verb = match op {
                    Operation::Create => "create",
                    Operation::Delete => "delete",
                    _ => return Ok(()),
                };
                let slice: Slice = recast_obj(target)?;
                nr::admit_resource_slice(&auth, verb, slice.spec.node_name.as_deref())
            }
            ("certificates.k8s.io", "certificatesigningrequests") if *op == Operation::Create => {
                let csr: Csr = recast_obj(target)?;
                nr::admit_csr(&auth, &csr.spec.signer_name, || {
                    kubernetes_rs_apiserver_admission::certificates::parse_csr_common_name(
                        &csr.spec.request,
                    )
                })
            }
            _ => Ok(()),
        };
        result.map_err(|e| match e {
            Error::Forbidden(m) => self.forbidden(name, m),
            other => other,
        })
    }

    /// The in-tree mutating plugins, each run through [`Self::plugin`]. For a
    /// Pod they are NodeRestriction, LimitRanger, ServiceAccount, Priority,
    /// DefaultTolerationSeconds, RuntimeClass and PodTopologyLabels;
    /// `DefaultStorageClass` (plugin/pkg/admission/storage/storageclass/
    /// setdefault/admission.go) handles only CREATE of a PersistentVolumeClaim
    /// and NodeRestriction's `Admit` a node's request on a
    /// PodCertificateRequest. NodeRestriction runs first, as it did before the
    /// pod handlers moved onto this chain: it only narrows a node's requests
    /// and reads the pod as sent.
    async fn admit_in_tree(
        &self,
        op: &Operation,
        obj: &mut dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_admission_webhook::admission_metrics::STEP_ADMIT as ADMIT;
        let mut pod: Option<Pod> = if self.is_core("pods") {
            Some(recast_obj(&*obj)?)
        } else {
            None
        };
        let storage = &self.state.storage;
        let namespace = self.namespace;
        let create = *op == Operation::Create;

        // NamespaceAutoProvision.Admit (autoprovision/admission.go:55-95) is
        // second in `AllOrderedPlugins`, ahead of every other in-tree plugin;
        // `NewProvision` handles Create only.
        self.plugin("NamespaceAutoProvision", op, ADMIT, async {
            kubernetes_rs_apiserver_admission::namespace_plugins::auto_provision_admit(
                &self.state.storage,
                self.kind,
                &GroupResource::new(&self.resource.group, &self.resource.resource),
                self.namespace,
                &builtin_plugins::attr_name(obj.meta()),
                self.dry_run,
            )
            .await
        })
        .await?;

        // NodeRestriction.Admit (admission.go:183-250): a node's request on
        // pods and PVCs, its ServiceAccount token requests, on any operation or subresource of a
        // PodCertificateRequest, and its writes of Node objects.
        self.plugin("NodeRestriction", op, ADMIT, async {
            if self.resource.group.is_empty()
                && matches!(
                    self.resource.resource.as_str(),
                    "pods" | "persistentvolumeclaims"
                )
            {
                self.admit_node_restriction_pods_and_pvcs(op, &*obj, old)
                    .await?;
            } else if self.resource.group.is_empty()
                && self.resource.resource == "serviceaccounts"
                && self.subresource == Some("token")
            {
                // `admitServiceAccount` (admission.go:623-674), on the request
                // as sent: ahead of `TokenREST.Create`'s defaulting.
                if create {
                    let tr: kubernetes_rs_common::resources::TokenRequest = recast_obj(&*obj)?;
                    kubernetes_rs_apiserver_core::node_restriction::admit_service_account_token(
                        &**storage,
                        &*self.state.authorizer,
                        &kubernetes_rs_middleware::AuthContext {
                            user: self.user.clone(),
                        },
                        namespace.unwrap_or(""),
                        self.name,
                        &tr,
                        kubernetes_rs_common::feature_gates::enabled(
                            kubernetes_rs_common::feature_gates::Feature::ServiceAccountNodeAudienceRestriction,
                        ),
                    )
                    .await
                    .map_err(|e| match e {
                        Error::Forbidden(m) => self.forbidden(self.name, m),
                        other => other,
                    })?;
                }
            } else if self.is_core("nodes") {
                self.admit_node_restriction(op, Some(&*obj), old)?;
            } else if self.resource.group == "certificates.k8s.io"
                && self.resource.resource == "podcertificaterequests"
            {
                let pcr: kubernetes_rs_common::resources::podcertificaterequest::PodCertificateRequest =
                    recast_obj(&*obj)?;
                kubernetes_rs_apiserver_core::node_restriction::admit_pod_certificate_request(
                    &**storage,
                    &kubernetes_rs_middleware::AuthContext {
                        user: self.user.clone(),
                    },
                    create,
                    self.subresource,
                    namespace.unwrap_or(""),
                    &pcr,
                )
                .await
                .map_err(|e| match e {
                    Error::Forbidden(m) => self.forbidden(&pcr.metadata.name, m),
                    other => other,
                })?;
            } else {
                self.admit_node_restriction_node_objects(op, Some(&*obj), old)?;
            }
            Ok(())
        })
        .await?;

        // TaintNodesByCondition.Admit (nodetaint/admission.go:45, :61-77):
        // `NewHandler(Create)`, nodes without a subresource only. It follows
        // NodeRestriction in `AllOrderedPlugins`.
        self.plugin("TaintNodesByCondition", op, ADMIT, async {
            if self.is_core("nodes") {
                let mut node: kubernetes_rs_common::resources::Node = recast_obj(&*obj)?;
                builtin_plugins::node_taint_admit(&mut node);
                assign(&mut *obj, &node)?;
            }
            Ok(())
        })
        .await?;

        // LimitRanger.Admit (plugin/pkg/admission/limitranger/admission.go):
        // `runLimitFunc` -> `SupportsAttributes` -> `PodMutateLimitFunc`. The
        // kind is read without regard to the subresource, which
        // `supports_attributes` then judges (the pod `resize` UPDATE is
        // supported; `pod` above is the main resource only).
        self.plugin("LimitRanger", op, ADMIT, async {
            let Some(namespace) = namespace else {
                return Ok(());
            };
            let is_pod = self.resource.group.is_empty() && self.resource.resource == "pods";
            let supported = kubernetes_rs_apiserver_admission::limitranger::supports_attributes(
                is_pod,
                false,
                self.subresource,
                *op == Operation::Update,
            ) && !old.is_some_and(|o| o.meta().deletion_timestamp.is_some());
            if !supported {
                return Ok(());
            }
            let limit_ranges = self.limit_ranges(op, namespace, &obj.meta().name).await?;
            // Admit only defaults (:95-98 `MutateLimit`); the constraints are
            // enforced by Validate below.
            if let Some(pod) = pod.as_mut() {
                kubernetes_rs_apiserver_admission::limitranger::limit_ranger_admit(
                    pod,
                    &limit_ranges,
                );
            } else {
                let mut resized: Pod = recast_obj(&*obj)?;
                kubernetes_rs_apiserver_admission::limitranger::limit_ranger_admit(
                    &mut resized,
                    &limit_ranges,
                );
                assign(&mut *obj, &resized)?;
            }
            Ok(())
        })
        .await?;

        // ServiceAccount.Admit (serviceaccount/admission.go:138-176): CREATE
        // of a pod; a missing ServiceAccount is `NewForbidden`.
        self.plugin("ServiceAccount", op, ADMIT, async {
            if let (Some(pod), Some(namespace), true) = (pod.as_mut(), namespace, create) {
                let name = pod.metadata.name.clone();
                kubernetes_rs_apiserver_admission::inject_service_account_token(
                    storage, namespace, pod,
                )
                .await
                .map_err(|e| self.forbidden(&name, e))?;
            }
            Ok(())
        })
        .await?;

        // PodNodeSelector.Admit (podnodeselector/admission.go): CREATE only; it
        // precedes Priority in `AllOrderedPlugins`.
        self.plugin("PodNodeSelector", op, ADMIT, async {
            if let (Some(pod), Some(namespace), true) = (pod.as_mut(), namespace, create) {
                kubernetes_rs_apiserver_admission::pod_plugins::pod_node_selector_admit(
                    storage, namespace, pod,
                )
                .await?;
            }
            Ok(())
        })
        .await?;

        // `admitPod` runs on Create and Update (priority/admission.go `Admit`).
        self.plugin("Priority", op, ADMIT, async {
            if let Some(pod) = pod.as_mut() {
                if create {
                    self.admit_pod_priority(pod).await?;
                } else if let (Operation::Update, Some(old)) = (op, old) {
                    keep_admitted_priority(pod, &recast_obj(old)?);
                }
            }
            Ok(())
        })
        .await?;

        // DefaultTolerationSeconds registers for Create AND Update
        // (plugin/pkg/admission/defaulttolerationseconds/admission.go:86): the
        // NotReady/Unreachable NoExecute tolerations (tolerationSeconds: 300),
        // unless the pod has them.
        self.plugin("DefaultTolerationSeconds", op, ADMIT, async {
            if let Some(pod) = pod.as_mut() {
                if *op == Operation::Update || (create && namespace.is_some()) {
                    if let Some(spec) = pod.spec.as_mut() {
                        kubernetes_rs_common::tolerations::add_default_tolerations(spec);
                    }
                }
            }
            Ok(())
        })
        .await?;

        // PodTolerationRestriction.Admit registers for Create and Update
        // (podtolerationrestriction/admission.go:Admit); it follows
        // DefaultTolerationSeconds in `AllOrderedPlugins`: the namespace/cluster
        // default tolerations. An Update never targets a subresource.
        self.plugin("PodTolerationRestriction", op, ADMIT, async {
            if let (Some(pod), Some(namespace)) = (pod.as_mut(), namespace) {
                if create || self.subresource.is_none() {
                    kubernetes_rs_apiserver_admission::pod_plugins::toleration_restriction_admit(
                        storage, namespace, create, pod,
                    )
                    .await?;
                }
            }
            Ok(())
        })
        .await?;

        // ExtendedResourceToleration.Admit registers for Create and Update
        // (extendedresourcetoleration/admission.go:44); it follows
        // PodTolerationRestriction in `AllOrderedPlugins`. An Update never
        // targets a subresource.
        self.plugin("ExtendedResourceToleration", op, ADMIT, async {
            if let Some(pod) = pod.as_mut() {
                if create || self.subresource.is_none() {
                    kubernetes_rs_apiserver_admission::pod_plugins::extended_resource_toleration_admit(pod);
                }
            }
            Ok(())
        })
        .await?;

        // RuntimeClass.Admit (plugin/pkg/admission/runtimeclass/admission.go:
        // 95-114): the class must exist, then `setOverhead` and
        // `setScheduling`. CREATE only, no subresource.
        self.plugin("RuntimeClass", op, ADMIT, async {
            let (Some(pod), true) = (pod.as_mut(), self.is_core("pods")) else {
                return Ok(());
            };
            let rc = self.runtime_class_for(pod).await?;
            let name = pod.metadata.name.clone();
            kubernetes_rs_apiserver_admission::runtime_class::set_overhead(pod, rc.as_ref())
                .and_then(|()| {
                    kubernetes_rs_apiserver_admission::runtime_class::set_scheduling(
                        pod,
                        rc.as_ref(),
                    )
                })
                .map_err(|e| self.forbidden(&name, e))
        })
        .await?;

        self.plugin("DefaultStorageClass", op, ADMIT, async {
            if self.is_core("persistentvolumeclaims") {
                let mut pvc: PersistentVolumeClaim = recast_obj(&*obj)?;
                kubernetes_rs_apiserver_admission::set_default_storage_class(storage, &mut pvc)
                    .await
                    .map_err(|e| self.forbidden(&pvc.metadata.name, e))?;
                assign(&mut *obj, &pvc)?;
            }
            Ok(())
        })
        .await?;

        // `StorageObjectInUseProtection` follows `DefaultStorageClass` in
        // `AllOrderedPlugins` (plugins.go:70-101); it acts on the resource
        // itself, never a subresource (admission.go `admitPV`/`admitPVC`).
        self.plugin("StorageObjectInUseProtection", op, ADMIT, async {
            if self.subresource.is_none() {
                if let Some(finalizer) = storage_object_in_use_protection::finalizer_for(
                    &self.resource.group,
                    &self.resource.resource,
                    kubernetes_rs_common::feature_gates::gate_enabled("VolumeAttributesClass")
                        .unwrap_or(false),
                ) {
                    storage_object_in_use_protection::add_protection_finalizer(
                        obj.meta_mut(),
                        finalizer,
                    );
                }
            }
            Ok(())
        })
        .await?;

        // PodTopologyLabels.admitPod (plugin/pkg/admission/podtopologylabels/
        // admission.go:123-148; after RuntimeClass in plugins.go:93, listed at :100): a pod
        // created with `spec.nodeName` gets the node's topology labels,
        // overwriting its own.
        self.plugin("PodTopologyLabels", op, ADMIT, async {
            let (Some(pod), Some(_), true) = (pod.as_mut(), namespace, create) else {
                return Ok(());
            };
            if !kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::PodTopologyLabelsAdmission,
            ) {
                return Ok(());
            }
            let node_name = pod
                .spec
                .as_ref()
                .and_then(|s| s.node_name.clone())
                .filter(|n| !n.is_empty());
            if let Some(node_name) = node_name {
                let labels = topology_labels_for_node_name(&**storage, &node_name).await?;
                if !labels.is_empty() {
                    pod.metadata
                        .labels
                        .get_or_insert_with(Default::default)
                        .extend(labels);
                }
            }
            Ok(())
        })
        .await?;

        // AlwaysPullImages.Admit (alwayspullimages/admission.go:53-76):
        // Create and Update, skipping `shouldIgnore` (:161-171).
        self.plugin("AlwaysPullImages", op, ADMIT, async {
            if let Some(pod) = pod.as_mut() {
                let old: Option<Pod> = old.map(recast_obj).transpose()?;
                if !builtin_plugins::is_update_with_no_new_images(pod, old.as_ref()) {
                    builtin_plugins::always_pull_images_admit(pod);
                }
            }
            Ok(())
        })
        .await?;

        // DefaultIngressClass.Admit (defaultingressclass/admission.go:84-129):
        // CREATE of an `ingresses` in networking.k8s.io, no subresource.
        self.plugin("DefaultIngressClass", op, ADMIT, async {
            if self.resource.group == "networking.k8s.io"
                && self.resource.resource == "ingresses"
                && self.subresource.is_none()
            {
                let mut ingress: kubernetes_rs_common::resources::Ingress = recast_obj(&*obj)?;
                builtin_plugins::default_ingress_class(storage, &mut ingress).await?;
                assign(&mut *obj, &ingress)?;
            }
            Ok(())
        })
        .await?;

        if let Some(pod) = pod {
            assign(&mut *obj, &pod)?;
        }
        Ok(())
    }

    /// The in-tree validating plugins, each run through [`Self::plugin`].
    /// `LimitRanger.Validate` (plugin/pkg/admission/limitranger/admission.go:
    /// 116-156) checks a PersistentVolumeClaim's requests on CREATE and
    /// UPDATE, except when the old object is being deleted.
    async fn validate_in_tree(
        &self,
        ctx: &RequestContext,
        op: &Operation,
        obj: Option<&dyn AdmissionObject>,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_admission_webhook::admission_metrics::STEP_VALIDATE as VALIDATE;
        // NamespaceExists.Validate (exists/admission.go:55-86), registered for
        // Create, Update and Delete; it follows NamespaceLifecycle in
        // `AllOrderedPlugins` (plugins.go:69-72), ahead of the other
        // validating plugins.
        self.plugin("NamespaceExists", op, VALIDATE, async {
            kubernetes_rs_apiserver_admission::namespace_plugins::exists_validate(
                &self.state.storage,
                self.kind,
                self.namespace,
            )
            .await
        })
        .await?;
        // OwnerReferencesPermissionEnforcement: `NewHandler(Create, Update)` and
        // `var _ admission.ValidationInterface`
        // (plugin/pkg/admission/gc/gc_admission.go:51, :71).
        self.plugin(
            "OwnerReferencesPermissionEnforcement",
            op,
            VALIDATE,
            async {
                if let Some(obj) = obj {
                    self.validate_owner_references(op, obj, old).await?;
                }
                Ok(())
            },
        )
        .await?;
        // RuntimeClass.Validate (runtimeclass/admission.go:117-133): the pod's
        // overhead must match the class's. CREATE only, no subresource.
        self.plugin("RuntimeClass", op, VALIDATE, async {
            let (Some(obj), true) = (obj, self.is_core("pods")) else {
                return Ok(());
            };
            let pod: Pod = recast_obj(obj)?;
            let rc = self.runtime_class_for(&pod).await?;
            kubernetes_rs_apiserver_admission::runtime_class::validate_overhead(&pod, rc.as_ref())
                .map_err(|e| self.forbidden(&pod.metadata.name, e))
        })
        .await?;
        // `approval` is CertificateApproval's, `status` CertificateSigning's.
        let approval = self.subresource == Some("approval");
        self.plugin("CertificateApproval", op, VALIDATE, async {
            if let (true, Some(obj), Some(old)) = (approval, obj, old) {
                self.validate_csr_signer(obj, old).await?;
            }
            Ok(())
        })
        .await?;
        self.plugin("CertificateSigning", op, VALIDATE, async {
            if let (false, Some(obj), Some(old)) = (approval, obj, old) {
                self.validate_csr_signer(obj, old).await?;
            }
            Ok(())
        })
        .await?;
        if let (Operation::Update, Some(obj), Some(old)) = (op, obj, old) {
            self.validate_pcr_signer(obj, old).await?;
        }
        self.plugin("CertificateSubjectRestriction", op, VALIDATE, async {
            if let Some(obj) = obj {
                self.validate_csr_subject(obj)?;
            }
            Ok(())
        })
        .await?;
        self.plugin("ClusterTrustBundleAttest", op, VALIDATE, async {
            if let Some(obj) = obj {
                self.validate_ctb_attest(obj, old).await?;
            }
            Ok(())
        })
        .await?;
        // ImagePolicyWebhook.Validate: `NewHandler(Create, Update)` and
        // `var _ admission.ValidationInterface` (plugin/pkg/admission/
        // imagepolicy/admission.go:91, :284); ahead of PodSecurity as in
        // `AllOrderedPlugins`.
        self.plugin("ImagePolicyWebhook", op, VALIDATE, async {
            if let (true, Some(obj), Some(namespace)) = (
                self.resource.group.is_empty() && self.resource.resource == "pods",
                obj,
                self.namespace,
            ) {
                let pod: Pod = recast_obj(obj)?;
                self.validate_image_policy(&pod, namespace).await?;
            }
            Ok(())
        })
        .await?;
        self.plugin("PodSecurity", op, VALIDATE, async {
            self.validate_pod_security(ctx, op, obj, old).await
        })
        .await?;
        self.validate_builtin_plugins(op, obj, old).await?;
        // EventRateLimit: `NewHandler(Create, Update)` and
        // `var _ admission.ValidationInterface`
        // (plugin/pkg/admission/eventratelimit/admission.go:64, :78).
        self.plugin("EventRateLimit", op, VALIDATE, async {
            self.validate_event_rate_limit(op, obj)
        })
        .await?;
        // NodeDeclaredFeatureValidator: `NewHandler(Update)`, core `pods` and
        // `pods/resize` (nodedeclaredfeatures/admission.go:110-135).
        self.plugin("NodeDeclaredFeatureValidator", op, VALIDATE, async {
            if let (true, Some(obj), Some(old)) =
                (self.is_core("pods") || self.is_pod_resize(), obj, old)
            {
                let pod: Pod = recast_obj(obj)?;
                let old: Pod = recast_obj(old)?;
                kubernetes_rs_apiserver_admission::node_declared_features::validate(
                    self.state.storage.as_ref(),
                    &old,
                    &pod,
                )
                .await
                .map_err(|e| self.forbidden(&pod.metadata.name, e))?;
            }
            Ok(())
        })
        .await?;
        // PodNodeSelector.Validate (Create) and PodTolerationRestriction.Validate
        // (Create, Update): pods proper, never a subresource.
        self.plugin("PodNodeSelector", op, VALIDATE, async {
            if let (Some(obj), true) = (obj, self.is_core("pods") && self.subresource.is_none()) {
                let pod: Pod = recast_obj(obj)?;
                kubernetes_rs_apiserver_admission::pod_plugins::pod_node_selector_validate(
                    &self.state.storage,
                    self.namespace.unwrap_or(""),
                    &pod,
                )
                .await?;
            }
            Ok(())
        })
        .await?;
        self.plugin("PodTolerationRestriction", op, VALIDATE, async {
            if let (Some(obj), true) = (obj, self.is_core("pods") && self.subresource.is_none()) {
                let pod: Pod = recast_obj(obj)?;
                kubernetes_rs_apiserver_admission::pod_plugins::toleration_restriction_validate(
                    &self.state.storage,
                    self.namespace.unwrap_or(""),
                    &pod,
                )
                .await?;
            }
            Ok(())
        })
        .await?;
        // `Priority` sits ahead of `LimitRanger` in `AllOrderedPlugins`
        // (plugins.go:70-101).
        self.plugin("Priority", op, VALIDATE, async {
            self.validate_priority(op, obj).await
        })
        .await?;
        self.plugin("LimitRanger", op, VALIDATE, async {
            let (Some(obj), Some(namespace)) = (obj, self.namespace) else {
                return Ok(());
            };
            if old.is_some_and(|o| o.meta().deletion_timestamp.is_some()) {
                return Ok(());
            }
            // `DefaultLimitRangerActions.SupportsAttributes` (admission.go:418-440)
            // for both kinds.
            // The kinds are read without regard to the subresource, which
            // `supports_attributes` judges (pod `resize` is supported).
            let is_pod = self.resource.group.is_empty() && self.resource.resource == "pods";
            let is_pvc =
                self.resource.group.is_empty() && self.resource.resource == "persistentvolumeclaims";
            if !kubernetes_rs_apiserver_admission::limitranger::supports_attributes(
                is_pod,
                is_pvc,
                self.subresource,
                *op == Operation::Update,
            ) {
                return Ok(());
            }
            if is_pod {
                let pod: Pod = recast_obj(obj)?;
                let limit_ranges = self
                    .limit_ranges(op, namespace, &pod.metadata.name)
                    .await?;
                return match kubernetes_rs_apiserver_admission::limitranger::limit_ranger_validate(
                    &pod,
                    &limit_ranges,
                ) {
                    None => Ok(()),
                    Some(err) => Err(self.forbidden(&pod.metadata.name, err)),
                };
            }
            let pvc: PersistentVolumeClaim = recast_obj(obj)?;
            match kubernetes_rs_apiserver_admission::limit_ranger_validate_pvc(
                &self.state.storage,
                namespace,
                &pvc,
            )
            .await
            {
                Ok(None) => Ok(()),
                Ok(Some(err)) => Err(self.forbidden(&pvc.metadata.name, err)),
                Err(_) => {
                    // GetLimitRanges' failure (admission.go:160-176).
                    let gvr = format!(
                        "{}/{}, Resource={}",
                        self.resource.group, self.resource.version, self.resource.resource
                    );
                    Err(self.forbidden(
                        &pvc.metadata.name,
                        format!(
                            "unable to {} {gvr} at this time because there was an error enforcing limit ranges",
                            format!("{op:?}").to_uppercase()
                        ),
                    ))
                }
            }
        })
        .await?;
        // ServiceAccount.Validate (serviceaccount/admission.go:178-236); it
        // follows LimitRanger in `AllOrderedPlugins`.
        self.plugin("ServiceAccount", op, VALIDATE, async {
            self.validate_service_account(op, obj).await
        })
        .await?;
        Ok(())
    }

    /// `Plugin.Validate` of ServiceAccount (admission.go:178-236) for core
    /// `pods` on CREATE or UPDATE of `ephemeralcontainers`
    /// (`shouldIgnore`, :238-252).
    async fn validate_service_account(
        &self,
        op: &Operation,
        obj: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_apiserver_admission::service_account::{self, ValidateError};
        let Some(obj) = obj else {
            return Ok(());
        };
        if service_account::should_ignore(
            &self.resource.group,
            &self.resource.resource,
            self.subresource,
        ) {
            return Ok(());
        }
        let pod: Pod = recast_obj(obj)?;
        service_account::validate(
            &self.state.storage,
            *op == Operation::Create,
            *op == Operation::Update,
            self.subresource,
            self.namespace.unwrap_or(""),
            &pod,
        )
        .await
        .map_err(|e| match e {
            ValidateError::Forbidden(m) => self.forbidden(&pod.metadata.name, m),
            ValidateError::Plain(m) => Error::Internal(m),
        })
    }

    /// The validating half of the small in-tree plugins of
    /// [`kubernetes_rs_apiserver_admission::builtin_plugins`], in `AllOrderedPlugins` order
    /// (plugins.go:69-111): LimitPodHardAntiAffinityTopology,
    /// AlwaysPullImages, PersistentVolumeClaimResize,
    /// DenyServiceExternalIPs. Each registers for Create and Update (the
    /// resize plugin for Update only) and ignores subresources.
    async fn validate_builtin_plugins(
        &self,
        op: &Operation,
        obj: Option<&dyn AdmissionObject>,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_admission_webhook::admission_metrics::STEP_VALIDATE as VALIDATE;
        let Some(obj) = obj else {
            return Ok(());
        };
        self.plugin("LimitPodHardAntiAffinityTopology", op, VALIDATE, async {
            if self.is_core("pods") {
                let pod: Pod = recast_obj(obj)?;
                builtin_plugins::limit_pod_hard_anti_affinity_topology(&pod)?;
            }
            Ok(())
        })
        .await?;
        self.plugin("AlwaysPullImages", op, VALIDATE, async {
            if self.is_core("pods") {
                let pod: Pod = recast_obj(obj)?;
                let old: Option<Pod> = old.map(recast_obj).transpose()?;
                if !builtin_plugins::is_update_with_no_new_images(&pod, old.as_ref()) {
                    builtin_plugins::always_pull_images_validate("pods", &pod)?;
                }
            }
            Ok(())
        })
        .await?;
        self.plugin("PersistentVolumeClaimResize", op, VALIDATE, async {
            if self.is_core("persistentvolumeclaims") {
                if let Some(old) = old {
                    let pvc: PersistentVolumeClaim = recast_obj(obj)?;
                    let old: PersistentVolumeClaim = recast_obj(old)?;
                    builtin_plugins::pvc_resize_validate(&self.state.storage, &pvc, &old).await?;
                }
            }
            Ok(())
        })
        .await?;
        self.plugin("DenyServiceExternalIPs", op, VALIDATE, async {
            if self.is_core("services") {
                let svc: kubernetes_rs_common::resources::Service = recast_obj(obj)?;
                let old: Option<kubernetes_rs_common::resources::Service> =
                    old.map(recast_obj).transpose()?;
                builtin_plugins::deny_service_external_ips(&svc, old.as_ref())?;
            }
            Ok(())
        })
        .await
    }

    /// The `EventRateLimit` plugin (eventratelimit/admission.go:91-120): for
    /// CREATE and UPDATE of a core Event, when it is configured. The enabled
    /// and operation checks are made by [`Self::plugin`].
    fn validate_event_rate_limit(
        &self,
        _op: &Operation,
        obj: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_apiserver_admission::event_rate_limit as erl;
        let Some(plugin) = erl::installed() else {
            return Ok(());
        };
        let event: Option<kubernetes_rs_common::resources::Event> = if self.is_core("events") {
            obj.map(recast_obj).transpose()?
        } else {
            None
        };
        plugin.validate(&erl::Attributes {
            group: &self.kind.group,
            kind: &self.kind.kind,
            namespace: self.namespace.unwrap_or_default(),
            user: &self.user.username,
            dry_run: self.dry_run,
            object: event.as_ref(),
        })
    }

    /// `OwnerReferencesPermissionEnforcement.Validate`
    /// ([`kubernetes_rs_apiserver_admission::owner_references_permission_enforcement`]).
    async fn validate_owner_references(
        &self,
        op: &Operation,
        obj: &dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        use kubernetes_rs_apiserver_admission::owner_references_permission_enforcement::{
            Attributes, OwnerReferencesPermissionEnforcement,
        };
        let plugin = OwnerReferencesPermissionEnforcement::new(
            self.state.authorizer.clone(),
            self.state.served_rest_mapper.clone(),
        );
        let attributes = Attributes {
            user: self.user,
            group: &self.resource.group,
            version: &self.resource.version,
            resource: &self.resource.resource,
            subresource: self.subresource,
            namespace: self.namespace,
            name: self.request_name(op, Some(obj)),
            create: *op == Operation::Create,
        };
        plugin
            .validate(&attributes, obj.meta(), old.map(|o| o.meta()))
            .await
            .map_err(|e| self.forbidden(&obj.meta().name, e))
    }

    /// The `certificates/approval` and `certificates/signing` plugins, for an
    /// UPDATE of a CertificateSigningRequest's `approval` or `status`
    /// ([`kubernetes_rs_apiserver_admission::certificates`]).
    async fn validate_csr_signer(
        &self,
        obj: &dyn AdmissionObject,
        old: &dyn AdmissionObject,
    ) -> Result<()> {
        if self.resource.group != "certificates.k8s.io"
            || self.resource.resource != "certificatesigningrequests"
        {
            return Ok(());
        }
        let new: CertificateSigningRequest = recast_obj(obj)?;
        let old: CertificateSigningRequest = recast_obj(old)?;
        match kubernetes_rs_apiserver_admission::certificates::validate_update(
            self.state.authorizer.as_ref(),
            self.user,
            self.subresource,
            &new,
            &old,
        )
        .await
        {
            Some(err) => Err(self.forbidden(&old.metadata.name, err)),
            None => Ok(()),
        }
    }

    /// The `certificates/ctbattest` plugin (`ClusterTrustBundleAttest`), for
    /// CREATE and UPDATE of a ClusterTrustBundle
    /// ([`kubernetes_rs_apiserver_admission::certificates::validate_cluster_trust_bundle_attest`]).
    async fn validate_ctb_attest(
        &self,
        obj: &dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        if self.resource.group != "certificates.k8s.io"
            || self.resource.resource != "clustertrustbundles"
            || self.subresource.is_some()
        {
            return Ok(());
        }
        let new: ClusterTrustBundle = recast_obj(obj)?;
        let old: Option<ClusterTrustBundle> = old.map(recast_obj).transpose()?;
        match kubernetes_rs_apiserver_admission::certificates::validate_cluster_trust_bundle_attest(
            self.state.authorizer.as_ref(),
            self.user,
            &new,
            old.as_ref(),
        )
        .await
        {
            Some(err) => Err(self.forbidden(&new.metadata.name, err)),
            None => Ok(()),
        }
    }

    /// The `"sign"` authorization of a PodCertificateRequest `/status` update
    /// ([`kubernetes_rs_apiserver_admission::certificates::validate_pod_certificate_request_sign`]).
    async fn validate_pcr_signer(
        &self,
        obj: &dyn AdmissionObject,
        old: &dyn AdmissionObject,
    ) -> Result<()> {
        if self.resource.group != "certificates.k8s.io"
            || self.resource.resource != "podcertificaterequests"
            || self.subresource != Some("status")
        {
            return Ok(());
        }
        let new: PodCertificateRequest = recast_obj(obj)?;
        let old: PodCertificateRequest = recast_obj(old)?;
        match kubernetes_rs_apiserver_admission::certificates::validate_pod_certificate_request_sign(
            self.state.authorizer.as_ref(),
            self.user,
            &new,
            &old,
        )
        .await
        {
            Some(err) => Err(self.forbidden(&old.metadata.name, err)),
            None => Ok(()),
        }
    }

    /// The `certificates/subjectrestriction` plugin, for CREATE of a
    /// CertificateSigningRequest (subjectrestriction/admission.go:64-93).
    fn validate_csr_subject(&self, obj: &dyn AdmissionObject) -> Result<()> {
        if self.resource.group != "certificates.k8s.io"
            || self.resource.resource != "certificatesigningrequests"
            || self.subresource.is_some()
        {
            return Ok(());
        }
        let csr: CertificateSigningRequest = recast_obj(obj)?;
        match kubernetes_rs_apiserver_admission::certificates::subject_restriction_error(&csr) {
            Some(err) => Err(self.forbidden(&csr.metadata.name, err)),
            None => Ok(()),
        }
    }

    /// `Priority.Validate` (plugin/pkg/admission/priority/admission.go:116-133)
    /// for PriorityClasses:`validatePriorityClass` (:156-176) lets at most
    /// one class be `globalDefault`.
    async fn validate_priority(
        &self,
        op: &Operation,
        obj: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        let Some(obj) = obj else {
            return Ok(());
        };
        if self.subresource.is_some()
            || self.resource.group != "scheduling.k8s.io"
            || self.resource.resource != "priorityclasses"
            || !matches!(op, Operation::Create | Operation::Update)
        {
            return Ok(());
        }
        let pc: PriorityClass = recast_obj(obj)?;
        if pc.global_default != Some(true) {
            return Ok(());
        }
        let Some(dpc) =
            kubernetes_rs_apiserver_admission::get_default_priority_class(&self.state.storage)
                .await?
        else {
            return Ok(());
        };
        if *op == Operation::Create || dpc.metadata.name != pc.metadata.name {
            return Err(self.forbidden(
                &pc.metadata.name,
                format!(
                    "PriorityClass {} is already marked as default. Only one default can exist",
                    dpc.metadata.name
                ),
            ));
        }
        Ok(())
    }

    /// The Create half of `Priority.admitPod`
    /// (plugin/pkg/admission/priority/admission.go): `spec.priority` and
    /// `spec.preemptionPolicy` are what the PriorityClass names, and a request
    /// that sets different ones is refused.
    async fn admit_pod_priority(&self, pod: &mut Pod) -> Result<()> {
        let name = pod.metadata.name.clone();
        let storage = &self.state.storage;
        let Some(spec) = pod.spec.as_mut() else {
            return Ok(());
        };
        let (priority, preemption_policy) = match spec.priority_class_name.as_deref() {
            Some(pc_name) if !pc_name.is_empty() => {
                let pc_key = kubernetes_rs_storage::build_key("priorityclasses", None, pc_name);
                match storage.get::<PriorityClass>(&pc_key).await {
                    Ok(pc) => (pc.value, pc.preemption_policy),
                    Err(Error::NotFound(_)) => {
                        return Err(self.forbidden(
                            &name,
                            format!("no PriorityClass with name {pc_name} was found"),
                        ));
                    }
                    Err(e) => {
                        return Err(Error::Internal(format!(
                            "failed to get PriorityClass with name {pc_name}: {e}"
                        )));
                    }
                }
            }
            // `getDefaultPriority`: the globalDefault class, else priority 0
            // (`DefaultPriorityWhenNoDefaultClassExists`) and
            // `PreemptLowerPriority`.
            _ => match kubernetes_rs_apiserver_admission::get_default_priority_class(storage)
                .await
                .map_err(|e| {
                    Error::Internal(format!("failed to get default priority class: {e}"))
                })? {
                Some(pc) => {
                    spec.priority_class_name = Some(pc.metadata.name);
                    (pc.value, pc.preemption_policy)
                }
                None => (0, Some("PreemptLowerPriority".to_string())),
            },
        };
        if let Some(existing) = spec.priority {
            if existing != priority {
                return Err(self.forbidden(
                    &name,
                    format!(
                        "the integer value of priority ({existing}) must not be provided in pod spec; priority admission controller computed {priority} from the given PriorityClass name"
                    ),
                ));
            }
        }
        spec.priority = Some(priority);
        if let Some(computed) = preemption_policy {
            if let Some(existing) = spec.preemption_policy.as_ref().filter(|p| **p != computed) {
                return Err(self.forbidden(
                    &name,
                    format!(
                        "the string value of PreemptionPolicy ({existing}) must not be provided in pod spec; priority admission controller computed {computed} from the given PriorityClass name"
                    ),
                ));
            }
            spec.preemption_policy = Some(computed);
        }
        Ok(())
    }

    /// `ImagePolicyWebhook.Validate`
    /// (plugin/pkg/admission/imagepolicy/admission.go:126-179). The backend's
    /// audit annotations are recorded on the request's audit event whether or
    /// not it is denied.
    async fn validate_image_policy(&self, pod: &Pod, namespace: &str) -> Result<()> {
        let Some(plugin) = kubernetes_rs_apiserver_admission::image_policy::installed() else {
            return Ok(());
        };
        let decision = plugin.validate(pod, namespace, self.subresource).await;
        if !decision.audit_annotations.is_empty() {
            kubernetes_rs_apiserver_core::audit::add_audit_annotations(&decision.audit_annotations);
        }
        decision.into_result()
    }

    /// The PodSecurity plugin's `Validate` (podsecurity/admission.go), one call
    /// per request: `ValidateNamespace` (pod-security-admission/admission/
    /// admission.go:229-327), `ValidatePodController` (:393-453) and
    /// `ValidatePod` (:370-388). The pod ResourceQuota evaluator runs last, on
    /// the generic path (`validate_quota`).
    async fn validate_pod_security(
        &self,
        ctx: &RequestContext,
        op: &Operation,
        obj: Option<&dyn AdmissionObject>,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        // `ValidateNamespace`: label validation, and the existing pods
        // checked against a tightened enforce level.
        if let (Operation::Create | Operation::Update, Some(obj), true) =
            (op, obj, self.is_core("namespaces"))
        {
            let ns: kubernetes_rs_common::resources::Namespace = recast_obj(obj)?;
            let old_ns: Option<kubernetes_rs_common::resources::Namespace> =
                if *op == Operation::Update {
                    old.map(recast_obj).transpose()?
                } else {
                    None
                };
            for w in kubernetes_rs_apiserver_admission::PodSecurityAdmission::new()
                .validate_namespace(&self.state.storage, &ns, old_ns.as_ref())
                .await?
            {
                ctx.add_warning(w);
            }
        }
        // `ValidatePodController`: the warn/audit evaluation of a controller's
        // pod template. The plugin runs it for resources with `HasPodSpec`
        // (podsecurity/admission.go:195).
        if let (Operation::Create | Operation::Update, Some(obj), Some(namespace)) =
            (op, obj, self.namespace)
        {
            let r = &self.resource;
            if !(r.group.is_empty() && r.resource == "pods")
                && kubernetes_rs_apiserver_admission::pod_security_controller::has_pod_spec(
                    &r.group,
                    &r.resource,
                )
            {
                let value = obj
                    .to_json()
                    .map_err(|e| Error::Internal(format!("failed to encode object: {e}")))?;
                for w in kubernetes_rs_apiserver_admission::PodSecurityAdmission::new()
                    .with_request(&format!("{op:?}"), self.subresource)
                    .validate_pod_controller(
                        &self.state.storage,
                        namespace,
                        self.subresource,
                        &r.group,
                        &r.resource,
                        &value,
                        &self.user.username,
                    )
                    .await
                    .warnings
                {
                    ctx.add_warning(w);
                }
            }
        }
        // `ValidatePod`, on CREATE and on UPDATE.
        if self.is_core("pods") || self.is_pod_resize() || self.is_pod_ephemeralcontainers() {
            let pod: Option<Pod> = obj.map(recast_obj).transpose()?;
            let old: Option<Pod> = old.map(recast_obj).transpose()?;
            let storage = &self.state.storage;
            let target = match (op, pod.as_ref(), old.as_ref(), self.namespace) {
                (Operation::Create, Some(pod), _, Some(namespace)) => Some((pod, None, namespace)),
                (Operation::Update, Some(pod), Some(old), Some(namespace)) => {
                    Some((pod, Some(old), namespace))
                }
                _ => None,
            };
            if let Some((pod, old, namespace)) = target {
                if kubernetes_rs_apiserver_admission::PodSecurityAdmission::should_evaluate(
                    self.subresource,
                    old,
                    pod,
                ) {
                    // Warn mode: the request is admitted with warnings
                    // (AdmissionResponse.Warnings -> warning.AddWarning).
                    let outcome = kubernetes_rs_apiserver_admission::PodSecurityAdmission::new()
                        .with_request(&format!("{op:?}"), self.subresource)
                        .admit_outcome(storage, namespace, pod, &self.user.username)
                        .await?;
                    kubernetes_rs_apiserver_admission::record_pod_security_audit(&outcome);
                    for w in outcome.warnings {
                        ctx.add_warning(w);
                    }
                }
            }
        }
        Ok(())
    }

    /// `mutatingadmissionpolicy.Plugin.Admit` (policy/mutating/plugin.go).
    /// A no-op unless `Feature::MutatingAdmissionPolicy` is on and a policy
    /// source is installed in the state: nothing changes (not even a
    /// round-trip through JSON) otherwise.
    ///
    /// `reinvocation` is the request's `a.GetReinvocationContext()`, shared
    /// by both passes of [`Self::admit`].
    async fn admit_mutating_policy(
        &self,
        op: &Operation,
        obj: &mut dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
        reinvocation: &std::sync::Arc<
            kubernetes_rs_apiserver_admission::policy_mutating::ReinvocationContext,
        >,
    ) -> Result<()> {
        use kubernetes_rs_apiserver_admission::policy_plugin::MutatingPolicyPlugin;

        if !plugin_enabled("MutatingAdmissionPolicy")
            || !MutatingPolicyPlugin::handles(op)
            || !MutatingPolicyPlugin::enabled()
        {
            return Ok(());
        }
        let Some(plugin) = self.state.mutating_admission_policy.as_ref() else {
            return Ok(());
        };
        let before = self.versioned_value(&*obj)?;
        let mut attr = kubernetes_rs_apiserver_admission::policy_matching::Attributes {
            kind: self.kind.clone(),
            resource: self.resource.clone(),
            subresource: self.subresource.unwrap_or("").to_string(),
            namespace: self.namespace.unwrap_or("").to_string(),
            name: self.request_name(op, Some(&*obj)).to_string(),
            operation: op.clone(),
            object: Some(before.clone()),
            old_object: old.map(|o| self.versioned_value(o)).transpose()?,
            user_info: Some(self.user.clone()),
            dry_run: self.dry_run,
            operation_options: self.options.for_operation(op),
        };
        // `WithControllerMetrics(plugin, "MutatingAdmissionPolicy")`
        // (metrics.go:63-66, :89-100).
        kubernetes_rs_admission_webhook::admission_metrics::with_controller_metrics(
            "MutatingAdmissionPolicy",
            op,
            kubernetes_rs_admission_webhook::admission_metrics::STEP_ADMIT,
            plugin.admit(&mut attr, reinvocation.clone()),
        )
        .await?;
        match attr.object {
            Some(mut after) if after != before => {
                // policy/mutating/dispatcher.go:274: the patched object is
                // defaulted (a custom resource by `unstructuredDefaulter`,
                // customresource_handler.go:1240-1249), where the patch is
                // applied rather than by the final conversion.
                if !self.resource.group.is_empty() {
                    let key = kubernetes_rs_storage::build_key(
                        "customresourcedefinitions",
                        None,
                        &format!("{}.{}", self.resource.resource, self.resource.group),
                    );
                    if let Ok(crd) = self
                        .state
                        .storage
                        .get::<kubernetes_rs_common::resources::CustomResourceDefinition>(&key)
                        .await
                    {
                        kubernetes_rs_validation::structural::defaulting::default_custom_resource_value(
                            &crd,
                            &self.resource.version,
                            &mut after,
                        );
                    }
                }
                self.replace_from_versioned(obj, after)
            }
            _ => Ok(()),
        }
    }

    /// The mutating plugins behind the reinvoker: `reinvoker.Admit`
    /// (staging/src/k8s.io/apiserver/pkg/admission/reinvocation.go:34-50).
    /// The chain runs once; when a plugin asked for reinvocation
    /// (`a.GetReinvocationContext().ShouldReinvoke()`) it runs a second time
    /// after `SetIsReinvoke`, and each plugin decides from its own
    /// reinvocation context what to rerun.
    ///
    /// The mutating webhooks keep their `webhookReinvokeContext` in the
    /// shared context (webhook/mutating/dispatcher.go:106-121), so an
    /// `IfNeeded` webhook is rerun on the second pass when a policy or
    /// in-tree plugin changed the object after it (#3041).
    pub async fn admit<T: Object>(&self, op: Operation, obj: T, old: Option<&T>) -> Result<T> {
        let mut obj = obj;
        self.admit_dyn(op, &mut obj, old.map(|o| o as &dyn AdmissionObject))
            .await?;
        Ok(obj)
    }

    async fn admit_dyn(
        &self,
        op: Operation,
        obj: &mut dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        // `c.AdmissionControl = admissionmetrics.WithStepMetrics(admissionChain)`
        // (apiserver/pkg/server/options/admission.go:179): the whole admit
        // phase, both reinvoker passes included, is one `step` observation.
        let step_op = op.clone();
        let managed_fields = obj.meta().managed_fields.clone();
        // The webhook and policy dispatchers default each patched object as
        // JSON (dispatcher.go:390, policy dispatcher.go:274); the label alias
        // their last defaulting pass decided is restored on the typed object
        // here, since upstream's typed object carries it through the chain.
        // Boxed: the chain's state machine is large, and an unoptimised build
        // must not hold it inline in this frame as well as in the wrappers
        // (pod_chain_fits_a_small_stack, #3644).
        let (result, alias) =
            kubernetes_rs_admission_webhook::post_patch_defaulting::track(Box::pin(
                kubernetes_rs_admission_webhook::admission_metrics::with_step_metrics(
                    &step_op,
                    kubernetes_rs_admission_webhook::admission_metrics::STEP_ADMIT,
                    self.admit_reinvoking(op, &mut *obj, old),
                ),
            ))
            .await;
        result?;
        // `managedFieldsValidatingAdmissionController`
        // (handlers/fieldmanager/admission.go), which create, update and patch
        // wrap the chain in: an invalid result is put back, with a warning.
        if matches!(step_op, Operation::Create | Operation::Update) {
            if let Some(Err(e)) = obj.meta().managed_fields.as_deref().map(Managed::decode) {
                obj.meta_mut().managed_fields = managed_fields;
                kubernetes_rs_middleware::warning::add_warning_to_current_request(
                    "",
                    &format!(".metadata.managedFields was in an invalid state after admission; this could be caused by an outdated mutating admission controller; please fix your requests: {e}"),
                );
            }
        }
        // `Some` means a patch was applied and defaulted (a successful patch
        // replaces the typed object, `Dirty`, whatever it did to the JSON:
        // policy dispatcher.go:272-273, webhook dispatcher.go:388-390), so the
        // original marker no longer describes the object: the last pass's
        // decision replaces it. `None`: nothing was patched.
        if let (Operation::Create, Some(aliased)) = (&step_op, alias) {
            obj.set_template_labels_alias(aliased);
        }
        Ok(())
    }

    async fn admit_reinvoking(
        &self,
        op: Operation,
        obj: &mut dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        if self.forbid_create && op == Operation::Create {
            return Err(self.forbid_create_error(&obj.meta().name));
        }
        use kubernetes_rs_apiserver_admission::policy_mutating::ReinvocationContext;
        let reinvocation = std::sync::Arc::new(ReinvocationContext::new(false));
        self.admit_chain(&op, &mut *obj, old, &reinvocation).await?;
        // AlwaysDeny is last in `AllOrderedPlugins` (plugins.go:69-111),
        // after the webhooks.
        if plugin_enabled("AlwaysDeny") {
            return Err(self.always_deny(obj.meta()));
        }
        if !reinvocation.should_reinvoke() {
            return Ok(());
        }
        reinvocation.set_is_reinvoke();
        self.admit_chain(&op, obj, old, &reinvocation).await
    }

    /// One pass of the mutating chain (`mutator.Admit`).
    async fn admit_chain(
        &self,
        op: &Operation,
        obj: &mut dyn AdmissionObject,
        old: Option<&dyn AdmissionObject>,
        reinvocation: &std::sync::Arc<
            kubernetes_rs_apiserver_admission::policy_mutating::ReinvocationContext,
        >,
    ) -> Result<()> {
        // MutatingAdmissionPolicy is first (plugins.go:106-110), ahead of
        // the webhooks; the in-tree plugins in `AllOrderedPlugins` precede
        // all four, and they are kept ahead of it here as before.
        self.admit_in_tree(op, &mut *obj, old).await?;
        self.admit_mutating_policy(op, &mut *obj, old, reinvocation)
            .await?;
        if !plugin_enabled("MutatingAdmissionWebhook") {
            return Ok(());
        }
        let name = self.request_name(op, Some(&*obj)).to_string();
        let before_webhooks = self.versioned_value(&*obj)?;
        // dispatcher.go:106-113: this plugin's context lives in the shared
        // reinvocation context, so it survives into the second pass.
        let mut webhook_ctx = reinvocation.take_webhook_context();
        let old_value = old.map(|o| self.versioned_value(o)).transpose()?;
        let (result, side_effects) = kubernetes_rs_admission_webhook::side_effects::collect(
            Box::pin(kubernetes_rs_admission_webhook::operation_options::scope(
                self.options.for_operation(op),
                self.state.webhook_manager.run_mutating_webhooks_pass(
                    op,
                    self.kind,
                    &self.request_resource(),
                    self.namespace,
                    &name,
                    Some(before_webhooks.clone()),
                    old_value,
                    &self.user_info(),
                    self.dry_run,
                    reinvocation.is_reinvoke(),
                    &mut webhook_ctx,
                ),
            )),
        )
        .await;
        forward_webhook_side_effects(side_effects);
        let (response, mutated, changed) = match result {
            Ok(r) => r,
            Err(e) => {
                reinvocation.restore_webhook_context(webhook_ctx);
                return Err(e);
            }
        };
        if changed {
            // dispatcher.go:197: `reinvokeCtx.SetShouldReinvoke()`.
            reinvocation.set_should_reinvoke();
        }
        if let AdmissionResponse::Deny(reason) = &response {
            reinvocation.restore_webhook_context(webhook_ctx);
            return Err(denied(reason));
        }
        // `versionedAttr.Dirty` (dispatcher.go:388): set once a webhook's
        // non-empty patch was applied, whether or not it changed the object
        // (two webhooks that cancel out still leave it set). The dispatcher
        // answers `AllowWithPatch` exactly when it applied one; a webhook that
        // allowed without a patch, an empty patch, or one failing open leaves
        // the object as it was.
        let dirty = matches!(response, AdmissionResponse::AllowWithPatch(_));
        // The typed object is replaced only when a webhook patched it (`dirty`;
        // webhook/mutating/dispatcher.go:235-237, set at :388): the patched JSON
        // decodes into fresh maps, so a Job's `SetDefaults_Job` label alias
        // (batch/v1/defaults.go:51-54) is broken by a webhook patch, and kept
        // when no webhook patched. Echoing the object back through JSON would
        // break it for every create. The defaulting after a patch (:390) is the
        // handler's `convert`, which re-aliases a Job whose labels the patch removed.
        let decoded = match mutated {
            Some(value) if dirty => self.replace_from_versioned(obj, value),
            _ => Ok(()),
        };
        // The next pass compares the typed object (what the plugins hand on),
        // not the raw webhook output, against the last webhook output: a
        // serde round trip that normalises a field is not a mutation.
        if decoded.is_ok() {
            webhook_ctx.set_last_webhook_invocation_output(Some(self.versioned_value(&*obj)?));
        }
        reinvocation.restore_webhook_context(webhook_ctx);
        decoded
    }

    /// The mutating chain for a DELETE, which `AdmissionToValidateObjectDeleteFunc`
    /// runs before the validating one (registry/rest/delete.go:177-218):
    /// `Admit` with a nil object and the stored one as `old`, when the chain
    /// `Handles(DELETE)`. The same `WithStepMetrics` as any admit phase wraps
    /// it (server/options/admission.go:179).
    ///
    /// Nothing is mutated: the in-tree plugins that handle DELETE
    /// (NodeRestriction, Priority, NamespaceLifecycle, NamespaceExists) only
    /// reject or do nothing, mutating webhooks see no object to patch
    /// (webhook/mutating/dispatcher.go:346), and the mutating admission policy
    /// plugin does not handle DELETE (`policy_plugin.rs`).
    pub async fn admit_delete<T: Object>(&self, old: &T) -> Result<()> {
        self.admit_delete_dyn(old).await
    }

    async fn admit_delete_dyn(&self, old: &dyn AdmissionObject) -> Result<()> {
        use kubernetes_rs_admission_webhook::admission_metrics::{with_step_metrics, STEP_ADMIT};
        with_step_metrics(&Operation::Delete, STEP_ADMIT, self.admit_delete_chain(old)).await
    }

    async fn admit_delete_chain(&self, old: &dyn AdmissionObject) -> Result<()> {
        use kubernetes_rs_admission_webhook::admission_metrics::STEP_ADMIT as ADMIT;
        let op = Operation::Delete;
        // NodeRestriction.Admit on a pod DELETE (admission.go:257-270), a PVC
        // one (:217-223) or a Node one (:501-506); it is an Admit-only plugin.
        self.plugin("NodeRestriction", &op, ADMIT, async {
            if self.is_core("pods") {
                let pod: Pod = recast_obj(old)?;
                kubernetes_rs_apiserver_core::node_restriction::admit_pod_delete(
                    &kubernetes_rs_middleware::AuthContext {
                        user: self.user.clone(),
                    },
                    self.name,
                    &pod,
                )?;
            } else if self.is_core("persistentvolumeclaims") {
                kubernetes_rs_apiserver_core::node_restriction::admit_pvc_non_status(
                    &kubernetes_rs_middleware::AuthContext {
                        user: self.user.clone(),
                    },
                )
                .map_err(|e| match e {
                    Error::Forbidden(m) => self.forbidden(&old.meta().name, m),
                    other => other,
                })?;
            } else if self.is_core("nodes") {
                self.admit_node_restriction(&op, None, Some(old))?;
            } else {
                self.admit_node_restriction_node_objects(&op, None, Some(old))?;
            }
            Ok(())
        })
        .await?;
        // Priority.Admit handles DELETE but acts only on a Pod CREATE
        // (priority/admission.go:64-66, :112).
        self.plugin("Priority", &op, ADMIT, async { Ok(()) })
            .await?;
        if !plugin_enabled("MutatingAdmissionWebhook") {
            return self.admit_delete_deny(old.meta());
        }
        let mut webhook_ctx = kubernetes_rs_admission_webhook::WebhookReinvokeContext::default();
        let old_value = Some(self.versioned_value(old)?);
        let (result, side_effects) = kubernetes_rs_admission_webhook::side_effects::collect(
            Box::pin(kubernetes_rs_admission_webhook::operation_options::scope(
                self.options.for_operation(&op),
                self.state.webhook_manager.run_mutating_webhooks_pass(
                    &op,
                    self.kind,
                    &self.request_resource(),
                    self.namespace,
                    self.name,
                    None,
                    old_value,
                    &self.user_info(),
                    self.dry_run,
                    false,
                    &mut webhook_ctx,
                ),
            )),
        )
        .await;
        forward_webhook_side_effects(side_effects);
        let (response, _, _) = result?;
        if let AdmissionResponse::Deny(reason) = &response {
            return Err(denied(reason));
        }
        self.admit_delete_deny(old.meta())
    }

    /// AlwaysDeny is last in `AllOrderedPlugins`, after the webhooks.
    fn admit_delete_deny(&self, meta: &kubernetes_rs_common::types::ObjectMeta) -> Result<()> {
        if plugin_enabled("AlwaysDeny") {
            return Err(self.always_deny(meta));
        }
        Ok(())
    }

    /// The validating plugins: `ValidationInterface.Validate`. `obj` is `None`
    /// on DELETE, `old` is `None` on CREATE.
    pub async fn validate<T: Object>(
        &self,
        ctx: &RequestContext,
        op: Operation,
        obj: Option<&T>,
        old: Option<&T>,
    ) -> Result<()> {
        self.validate_dyn(
            ctx,
            op,
            obj.map(|o| o as &dyn AdmissionObject),
            old.map(|o| o as &dyn AdmissionObject),
        )
        .await
    }

    async fn validate_dyn(
        &self,
        ctx: &RequestContext,
        op: Operation,
        obj: Option<&dyn AdmissionObject>,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        // `WithStepMetrics` (admission.go:179), the validate phase.
        let step_op = op.clone();
        kubernetes_rs_admission_webhook::admission_metrics::with_step_metrics(
            &step_op,
            kubernetes_rs_admission_webhook::admission_metrics::STEP_VALIDATE,
            self.validate_chain(ctx, op, obj, old),
        )
        .await
    }

    async fn validate_chain(
        &self,
        ctx: &RequestContext,
        op: Operation,
        obj: Option<&dyn AdmissionObject>,
        old: Option<&dyn AdmissionObject>,
    ) -> Result<()> {
        if self.forbid_create && op == Operation::Create {
            let name = obj.map(|o| o.meta().name.as_str()).unwrap_or_default();
            return Err(self.forbid_create_error(name));
        }
        self.validate_in_tree(ctx, &op, obj, old).await?;
        let name = self.request_name(&op, obj).to_string();
        let deny = plugin_enabled("AlwaysDeny").then(|| {
            let default = kubernetes_rs_common::types::ObjectMeta::default();
            self.always_deny(obj.or(old).map(|o| o.meta()).unwrap_or(&default))
        });
        let obj = obj.map(|o| self.versioned_value(o)).transpose()?;
        let old = old.map(|o| self.versioned_value(o)).transpose()?;

        if plugin_enabled("ValidatingAdmissionPolicy") {
            // `Warn` and `Audit` actions report through the same collector as
            // the webhooks.
            let (result, side_effects) =
                kubernetes_rs_admission_webhook::side_effects::collect(Box::pin(
                    // `attr.GetOperationOptions()`, which `request.options`
                    // reads.
                    kubernetes_rs_admission_webhook::operation_options::scope(
                        self.options.for_operation(&op),
                        self.state
                            .webhook_manager
                            .run_validating_admission_policies_authz(
                                &op,
                                self.kind,
                                obj.as_ref(),
                                old.as_ref(),
                                Some(&self.request_resource().resource),
                                self.namespace,
                                &name,
                                // The policy plugin's `SetAuthorizer` (WantsAuthorizer) value,
                                // wrapped per dispatch (validating/dispatcher.go:117).
                                Some(&VapAuthorizer {
                                    user: self.user.clone(),
                                    authorizer: Arc::new(new_caching_authorizer(
                                        self.state.unfiltered_authorizer.clone(),
                                    )),
                                    subresource: self.subresource.unwrap_or_default().to_string(),
                                    resource: self.request_resource(),
                                    dry_run: self.dry_run,
                                }),
                            ),
                    ),
                ))
                .await;
            forward_webhook_side_effects(side_effects);
            result?;
        }

        if plugin_enabled("ValidatingAdmissionWebhook") {
            let (response, side_effects) = kubernetes_rs_admission_webhook::side_effects::collect(
                Box::pin(kubernetes_rs_admission_webhook::operation_options::scope(
                    self.options.for_operation(&op),
                    self.state
                        .webhook_manager
                        .run_validating_webhooks_with_dryrun(
                            &op,
                            self.kind,
                            &self.request_resource(),
                            self.namespace,
                            &name,
                            obj.clone(),
                            old.clone(),
                            &self.user_info(),
                            self.dry_run,
                        ),
                )),
            )
            .await;
            forward_webhook_side_effects(side_effects);
            if let AdmissionResponse::Deny(reason) = response? {
                return Err(denied(&reason));
            }
        }

        if plugin_enabled("ResourceQuota") {
            self.validate_quota(op.clone(), &name, obj.as_ref(), old.as_ref())
                .await?;
        }
        // AlwaysDeny is last in `AllOrderedPlugins` (plugins.go:69-111) and
        // handles every operation (deny/admission.go:57-60).
        deny.map_or(Ok(()), Err)
    }

    /// `alwaysDeny`'s `NewForbidden` (deny/admission.go:46-54).
    fn always_deny(&self, meta: &kubernetes_rs_common::types::ObjectMeta) -> Error {
        builtin_plugins::always_deny(
            &GroupResource::new(&self.resource.group, &self.resource.resource).to_string(),
            &builtin_plugins::attr_name(meta),
        )
    }

    /// `QuotaAdmission.Validate` (apiserver/pkg/admission/plugin/
    /// resourcequota/admission.go:158-165), last in the chain.
    async fn validate_quota(
        &self,
        op: Operation,
        name: &str,
        obj: Option<&serde_json::Value>,
        old: Option<&serde_json::Value>,
    ) -> Result<()> {
        // The plugin is decorated by `WithControllerMetrics`
        // (metrics.go:63-66); `NewHandler(Create, Update)`
        // (resourcequota/admission.go:97) keeps other operations out of the
        // chain, so they are not observed.
        if !matches!(op, Operation::Create | Operation::Update) {
            return self.evaluate_quota(op, name, obj, old).await;
        }
        let observed_op = op.clone();
        kubernetes_rs_admission_webhook::admission_metrics::with_controller_metrics(
            "ResourceQuota",
            &observed_op,
            kubernetes_rs_admission_webhook::admission_metrics::STEP_VALIDATE,
            self.evaluate_quota(op, name, obj, old),
        )
        .await
    }

    async fn evaluate_quota(
        &self,
        op: Operation,
        name: &str,
        obj: Option<&serde_json::Value>,
        old: Option<&serde_json::Value>,
    ) -> Result<()> {
        let (Some(namespace), Some(obj)) = (self.namespace, obj) else {
            return Ok(());
        };
        if resourcequota::is_namespace_creation(&op, &self.kind.group, &self.kind.kind) {
            return Ok(());
        }
        let gr = GroupResource::new(&self.resource.group, &self.resource.resource);
        let objects: Vec<&serde_json::Value> = std::iter::once(obj).chain(old).collect();
        let evaluator = resourcequota::evaluator::evaluator_for_request(
            &*self.state.storage,
            &gr,
            namespace,
            &objects,
        )
        .await?;
        let Some(evaluator) = evaluator else {
            return Ok(());
        };
        let attrs = resourcequota::Attributes {
            operation: op,
            namespace,
            subresource: self.subresource,
            object: obj,
            old_object: old,
            dry_run: self.dry_run,
        };
        resourcequota::evaluate(&*self.state.storage, &*evaluator, &attrs)
            .await
            .map_err(|e| resourcequota::to_api_error(e, &gr, name))
    }
}

/// `rest.AdmissionToValidateObjectFunc` for CREATE. With `authorize_create`
/// it is also `withAuthorization` (update.go:258-283): an update or patch
/// that turns into a create must be allowed to `create`.
pub struct CreateValidation<'a> {
    pub admission: &'a Admission<'a>,
    pub authorize_create: bool,
}

#[async_trait]
impl<T: Object> ValidateObject<T> for CreateValidation<'_> {
    async fn validate(&self, ctx: &RequestContext, obj: &T) -> Result<()> {
        if self.authorize_create {
            let a = self.admission;
            authorize(
                a.state,
                a.user,
                "create",
                a.resource,
                a.subresource,
                a.namespace,
                Some(&obj.metadata().name),
            )
            .await?;
        }
        self.admission
            .validate(ctx, Operation::Create, Some(obj), None)
            .await
    }
}

/// `rest.AdmissionToValidateObjectUpdateFunc`.
pub struct UpdateValidation<'a> {
    pub admission: &'a Admission<'a>,
}

#[async_trait]
impl<T: Object> ValidateObjectUpdate<T> for UpdateValidation<'_> {
    async fn validate(&self, ctx: &RequestContext, obj: &T, old: &T) -> Result<()> {
        self.admission
            .validate(ctx, Operation::Update, Some(obj), Some(old))
            .await
    }
}

/// `rest.AdmissionToValidateObjectDeleteFunc`: the object is nil and the
/// stored object is the old one.
pub struct DeleteValidation<'a> {
    pub admission: &'a Admission<'a>,
}

#[async_trait]
impl<T: Object> ValidateObject<T> for DeleteValidation<'_> {
    async fn validate(&self, ctx: &RequestContext, obj: &T) -> Result<()> {
        self.admission.admit_delete(obj).await?;
        self.admission
            .validate::<T>(ctx, Operation::Delete, None, Some(obj))
            .await
    }
}

/// The mutating-admission `TransformFunc` of `UpdateResource`
/// (update.go:170-189) and the patcher's `applyAdmission` (patch.go:631-651):
/// CREATE when there is no live object (`hasUID(old)` is false), UPDATE
/// otherwise.
pub struct MutatingAdmission<'a, T: Object> {
    pub admission: &'a Admission<'a>,
    /// The mutating-webhook dispatcher defaults a webhook's patched object
    /// where it is applied; here it is converted to the storage version, which
    /// coerces it without defaulting again.
    pub scope: &'a RequestScope<T>,
}

#[async_trait]
impl<T: Object> TransformFunc<T> for MutatingAdmission<'_, T> {
    async fn transform(&self, ctx: &RequestContext, new: Option<T>, old: Option<&T>) -> Result<T> {
        let new = new.ok_or_else(|| {
            Error::Internal("mutating admission ran before an object was built".to_string())
        })?;
        let mut obj = match old.filter(|o| !o.metadata().uid.is_empty()) {
            None => self.admission.admit(Operation::Create, new, None).await?,
            Some(old) => {
                self.admission
                    .admit(Operation::Update, new, Some(old))
                    .await?
            }
        };
        self.scope.convert_admitted(&mut obj)?;
        // Dedup owner references again after mutating admission:
        // update.go:185-189 and patch.go:691-697 (`patch` only dedups here).
        super::rest::dedup_owner_references_and_add_warning(&mut obj, ctx, true);
        Ok(obj)
    }
}

/// Hands the warnings and audit annotations a webhook dispatch recorded to the
/// request: `warning.AddWarning(ctx, "", w)` and `attr.AddAnnotation`
/// (validating/dispatcher.go:233-244, mutating/dispatcher.go:333-345).
fn forward_webhook_side_effects(fx: kubernetes_rs_admission_webhook::side_effects::SideEffects) {
    for w in &fx.warnings {
        kubernetes_rs_middleware::warning::add_warning_to_current_request("", w);
    }
    if !fx.audit_annotations.is_empty() {
        kubernetes_rs_apiserver_core::audit::add_audit_annotations(&fx.audit_annotations);
    }
    if !fx.request_level_annotations.is_empty() {
        kubernetes_rs_apiserver_core::audit::add_audit_annotations_at_request_level(
            &fx.request_level_annotations,
        );
    }
}

/// `Plugin.topologyLabelsForNodeName`
/// (plugin/pkg/admission/podtopologylabels/admission.go:150-169): the node's
/// labels the plugin is configured to copy. A node that is not there is
/// ignored, "to avoid risking breaking compatibility/behaviour".
pub async fn topology_labels_for_node_name<S: Storage + ?Sized>(
    storage: &S,
    node_name: &str,
) -> Result<std::collections::HashMap<String, String>> {
    // The plugin's default `Config.Labels` (admission.go:41-43).
    const TOPOLOGY_LABELS: [&str; 2] = [
        "topology.kubernetes.io/zone",
        "topology.kubernetes.io/region",
    ];
    let node_key = kubernetes_rs_storage::build_key("nodes", None::<&str>, node_name);
    let node: kubernetes_rs_common::resources::Node = match storage.get(&node_key).await {
        Ok(node) => node,
        Err(kubernetes_rs_common::Error::NotFound(_)) => {
            return Ok(std::collections::HashMap::new())
        }
        Err(e) => return Err(e),
    };
    let node_labels = node.metadata.labels.unwrap_or_default();
    Ok(TOPOLOGY_LABELS
        .into_iter()
        .filter_map(|k| node_labels.get(k).map(|v| (k.to_string(), v.clone())))
        .collect())
}
