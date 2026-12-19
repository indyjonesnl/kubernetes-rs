//! The Job labels alias, end to end through the real create paths.
//!
//! `SetDefaults_Job` (pkg/apis/batch/v1/defaults.go:51-54) makes `Job.Labels` and
//! `Spec.Template.Labels` the same map; `generateSelector`
//! (pkg/registry/batch/job/strategy.go:230-262) then writes the job-name and
//! controller-uid labels through the template map, so they show up on the Job
//! too. Only in-process typed mutation keeps the alias: a JSON round trip
//! (mutating webhook, MutatingAdmissionPolicy, patch.go) decodes into fresh
//! maps (policy/mutating/dispatcher.go:260-274, then `Default` sees labels already
//! set and does not re-alias).
//!
//! The in-tree mutating plugins that run for a Job create are
//! NamespaceAutoProvision, TaintNodesByCondition, LimitRanger, ServiceAccount,
//! ... and all of them act on pods, nodes, PVCs or namespaces only; none writes
//! a Job's labels, and `admit_in_tree` never swaps the object.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use kubernetes_rs_api_server::admission::policy_dispatch::{ParamScope, PolicyHook};
use kubernetes_rs_api_server::admission::policy_matching::{
    EquivalentResourceMapper, NamespaceLister,
};
use kubernetes_rs_api_server::admission::policy_mutating::{
    MutatingEvaluator, NamespaceObjects, PatchError, PatchRequest, Patcher, TypeConverters,
};
use kubernetes_rs_api_server::admission::policy_plugin::{HookSource, MutatingPolicyPlugin};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::mutating_admission_policy::{
    MutatingAdmissionPolicyBindingSpec, MutatingAdmissionPolicySpec, Mutation, PatchType,
};
use kubernetes_rs_common::resources::validating_admission_policy::{
    MatchPolicyType, NamedRuleWithOperations, OperationType, RuleWithOperations,
};
use kubernetes_rs_common::resources::{
    FailurePolicy, MutatingWebhook, MutatingWebhookConfiguration,
    OperationType as WebhookOperation, Rule, RuleWithOperations as WebhookRule, SideEffectClass,
    WebhookClientConfig,
};
use kubernetes_rs_common::resources::{
    LabelSelector, MatchResources, MutatingAdmissionPolicy, MutatingAdmissionPolicyBinding,
};
use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage, StorageBackend};
use kubernetes_rs_test_support::harness::TestApiServer;
use kubernetes_rs_test_support::mock_http::{mock_post, reply_json, serve_graceful};
use serde_json::{json, Value};
use serial_test::serial;

const NS: &str = "job-alias-ns";

fn server(plugin: Option<Arc<MutatingPolicyPlugin>>) -> TestApiServer {
    let mem = Arc::new(MemoryStorage::new());
    let backend = Arc::new(StorageBackend::Memory(mem.clone()));
    let mut state = ApiServerState::new(
        backend,
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    if let Some(p) = plugin {
        state = state.with_mutating_admission_policy(p);
    }
    TestApiServer {
        storage: mem,
        router: build_router(Arc::new(state)),
        seed_namespaces: true,
    }
}

fn jobs() -> String {
    format!("/apis/batch/v1/namespaces/{NS}/jobs")
}

fn job(name: &str, job_labels: Option<Value>, template_labels: Value) -> Value {
    let mut metadata = json!({"name": name, "namespace": NS});
    if let Some(l) = job_labels {
        metadata["labels"] = l;
    }
    json!({
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": metadata,
        "spec": {"template": {
            "metadata": {"labels": template_labels},
            "spec": {"restartPolicy": "Never",
                     "containers": [{"name": "c", "image": "busybox"}]}}}
    })
}

/// The four labels `generateSelector` adds (strategy.go:240-262).
fn generated(name: &str, uid: &str) -> Value {
    json!({
        "job-name": name,
        "batch.kubernetes.io/job-name": name,
        "controller-uid": uid,
        "batch.kubernetes.io/controller-uid": uid,
    })
}

fn with(base: Value, extra: Value) -> Value {
    let mut m = base.as_object().unwrap().clone();
    m.extend(extra.as_object().unwrap().clone());
    Value::Object(m)
}

fn uid(obj: &Value) -> String {
    obj["metadata"]["uid"].as_str().expect("uid").to_string()
}

fn job_labels(obj: &Value) -> Value {
    obj["metadata"]["labels"].clone()
}

fn template_labels(obj: &Value) -> Value {
    obj["spec"]["template"]["metadata"]["labels"].clone()
}

/// The stored object (a GET), not only the create response.
async fn stored(api: &TestApiServer, name: &str) -> Value {
    let (status, obj) = api.get(&format!("{}/{name}", jobs())).await;
    assert_eq!(status, 200, "{obj}");
    obj
}

fn assert_aliased(obj: &Value, name: &str, user: Value) {
    let want = with(user, generated(name, &uid(obj)));
    assert_eq!(template_labels(obj), want, "template labels");
    assert_eq!(job_labels(obj), want, "Job labels follow the template map");
}

// ---------------------------------------------------------------------------
// Policy plumbing: a MutatingAdmissionPolicy hook that patches Jobs.
// ---------------------------------------------------------------------------

struct Source(
    Arc<
        Vec<PolicyHook<MutatingAdmissionPolicy, MutatingAdmissionPolicyBinding, MutatingEvaluator>>,
    >,
);
impl HookSource for Source {
    fn has_synced(&self) -> bool {
        true
    }
    fn hooks(
        &self,
    ) -> Option<
        Arc<
            Vec<
                PolicyHook<
                    MutatingAdmissionPolicy,
                    MutatingAdmissionPolicyBinding,
                    MutatingEvaluator,
                >,
            >,
        >,
    > {
        Some(self.0.clone())
    }
}

struct Fakes;
#[async_trait]
impl NamespaceLister for Fakes {
    async fn namespace_labels(
        &self,
        _: &str,
    ) -> kubernetes_rs_common::Result<HashMap<String, String>> {
        Ok(HashMap::new())
    }
}
#[async_trait]
impl NamespaceObjects for Fakes {
    async fn get_namespace(&self, name: &str) -> kubernetes_rs_common::Result<Value> {
        Ok(json!({"kind": "Namespace", "metadata": {"name": name}}))
    }
}
impl EquivalentResourceMapper for Fakes {
    fn equivalent_resources_for(
        &self,
        r: &GroupVersionResource,
        _: &str,
    ) -> Vec<GroupVersionResource> {
        vec![r.clone()]
    }
    fn kind_for(&self, _: &GroupVersionResource, _: &str) -> GroupVersionKind {
        GroupVersionKind {
            group: String::new(),
            version: String::new(),
            kind: String::new(),
        }
    }
}
impl TypeConverters for Fakes {
    fn has_type_converter(&self, _: &GroupVersionKind) -> bool {
        true
    }
}
/// Removes the Job's labels, leaving the template labels alone.
struct RemoveJobLabels;
#[async_trait]
impl Patcher for RemoveJobLabels {
    async fn patch(&self, r: &PatchRequest<'_>, _: i64) -> Result<Value, PatchError> {
        let mut o = r.versioned_attributes.versioned_object.clone().unwrap();
        o["metadata"].as_object_mut().unwrap().remove("labels");
        Ok(o)
    }
}

/// Sets the Job's labels to an explicit JSON null.
struct NullJobLabels;
#[async_trait]
impl Patcher for NullJobLabels {
    async fn patch(&self, r: &PatchRequest<'_>, _: i64) -> Result<Value, PatchError> {
        let mut o = r.versioned_attributes.versioned_object.clone().unwrap();
        o["metadata"]["labels"] = Value::Null;
        Ok(o)
    }
}

/// A successful patch that leaves the object exactly as it was.
struct Identity;
#[async_trait]
impl Patcher for Identity {
    async fn patch(&self, r: &PatchRequest<'_>, _: i64) -> Result<Value, PatchError> {
        Ok(r.versioned_attributes.versioned_object.clone().unwrap())
    }
}

/// Records the Job labels it is shown in an annotation, then patches.
struct Observe;
#[async_trait]
impl Patcher for Observe {
    async fn patch(&self, r: &PatchRequest<'_>, _: i64) -> Result<Value, PatchError> {
        let mut o = r.versioned_attributes.versioned_object.clone().unwrap();
        let saw = o["metadata"]
            .get("labels")
            .map_or("none".to_string(), |l| l.to_string());
        o["metadata"]["annotations"] = json!({"saw-labels": saw});
        Ok(o)
    }
}

/// Adds an annotation: a patch that touches no label.
struct Annotate;
#[async_trait]
impl Patcher for Annotate {
    async fn patch(&self, r: &PatchRequest<'_>, _: i64) -> Result<Value, PatchError> {
        let mut o = r.versioned_attributes.versioned_object.clone().unwrap();
        o["metadata"]["annotations"] = json!({"patched": "yes"});
        Ok(o)
    }
}

fn job_policy() -> Arc<MutatingPolicyPlugin> {
    job_policy_with(Arc::new(Annotate))
}

fn job_policy_with(patcher: Arc<dyn Patcher>) -> Arc<MutatingPolicyPlugin> {
    job_policies(vec![patcher])
}

/// One policy per patcher, in order, each matching Job creates.
fn job_policies(patchers: Vec<Arc<dyn Patcher>>) -> Arc<MutatingPolicyPlugin> {
    let hooks = patchers
        .into_iter()
        .enumerate()
        .map(|(i, patcher)| job_hook(&format!("job-policy-{i}"), patcher))
        .collect();
    Arc::new(MutatingPolicyPlugin {
        source: Arc::new(Source(Arc::new(hooks))),
        namespaces: Arc::new(Fakes),
        mapper: Arc::new(Fakes),
        namespace_objects: Arc::new(Fakes),
        type_converters: Arc::new(Fakes),
        // The real defaulting func registry (`SchemeObjectDefaulter`), as the
        // api-server installs it.
        defaulter: Arc::new(
            kubernetes_rs_api_server::admission::policy_install::SchemeObjectDefaulter,
        ),
        authorizer: Arc::new(AlwaysAllowAuthorizer),
    })
}

type JobHook =
    PolicyHook<MutatingAdmissionPolicy, MutatingAdmissionPolicyBinding, MutatingEvaluator>;

fn job_hook(name: &str, patcher: Arc<dyn Patcher>) -> JobHook {
    let mut p = MutatingAdmissionPolicy::new(name);
    p.spec = Some(MutatingAdmissionPolicySpec {
        match_constraints: Some(MatchResources {
            namespace_selector: Some(LabelSelector::default()),
            object_selector: Some(LabelSelector::default()),
            resource_rules: Some(vec![NamedRuleWithOperations {
                resource_names: None,
                rule: RuleWithOperations {
                    operations: Some(vec![OperationType::All]),
                    api_groups: Some(vec!["batch".into()]),
                    api_versions: Some(vec!["*".into()]),
                    resources: Some(vec!["jobs".into()]),
                    scope: None,
                },
            }]),
            exclude_resource_rules: None,
            match_policy: Some(MatchPolicyType::Exact),
        }),
        mutations: Some(vec![Mutation {
            patch_type: Some(PatchType::ApplyConfiguration),
            apply_configuration: None,
            json_patch: None,
        }]),
        ..Default::default()
    });
    let mut b = MutatingAdmissionPolicyBinding::new(&format!("{name}-b"));
    b.spec = Some(MutatingAdmissionPolicyBindingSpec {
        policy_name: Some(name.into()),
        ..Default::default()
    });
    PolicyHook {
        policy: p,
        bindings: vec![b],
        param_store: None,
        param_scope: ParamScope::Root,
        evaluator: MutatingEvaluator {
            matcher: None,
            mutators: vec![Some(patcher)],
        },
        configuration_error: None,
    }
}

// ---------------------------------------------------------------------------
// (a) A plain POST: nothing mutates, so the alias survives to the store.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn post_without_admission_aliases_job_and_template_labels() {
    let api = server(None);
    let (status, created) = api
        .post(&jobs(), &job("plain", None, json!({"app": "x"})))
        .await;
    assert_eq!(status, 201, "{created}");
    assert_aliased(&created, "plain", json!({"app": "x"}));
    assert_aliased(&stored(&api, "plain").await, "plain", json!({"app": "x"}));
}

#[tokio::test]
async fn post_with_an_empty_template_label_map_aliases_too() {
    // An empty (non-nil) template map counts (defaults.go:51-54).
    let api = server(None);
    let (status, created) = api.post(&jobs(), &job("empty", None, json!({}))).await;
    assert_eq!(status, 201, "{created}");
    assert_aliased(&stored(&api, "empty").await, "empty", json!({}));
}

#[tokio::test]
async fn post_with_job_labels_of_its_own_is_not_aliased() {
    let api = server(None);
    let (status, created) = api
        .post(
            &jobs(),
            &job("own", Some(json!({"team": "t"})), json!({"app": "x"})),
        )
        .await;
    assert_eq!(status, 201, "{created}");
    let obj = stored(&api, "own").await;
    assert_eq!(job_labels(&obj), json!({"team": "t"}));
    assert_eq!(
        template_labels(&obj),
        with(json!({"app": "x"}), generated("own", &uid(&obj)))
    );
}

// ---------------------------------------------------------------------------
// (b) A mutating admission policy patches the Job: the patched object is
// decoded into fresh maps, so only the template gets the generated labels.
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial]
async fn post_patched_by_a_mutating_policy_breaks_the_alias() {
    let _g = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = server(Some(job_policy()));
    let (status, created) = api
        .post(&jobs(), &job("patched", None, json!({"app": "x"})))
        .await;
    assert_eq!(status, 201, "{created}");
    for obj in [created, stored(&api, "patched").await] {
        assert_eq!(obj["metadata"]["annotations"]["patched"], "yes");
        assert_eq!(job_labels(&obj), json!({"app": "x"}));
        assert_eq!(
            template_labels(&obj),
            with(json!({"app": "x"}), generated("patched", &uid(&obj)))
        );
    }
}

#[tokio::test]
#[serial]
async fn a_policy_that_does_not_match_leaves_the_alias_alone() {
    // The plugin runs for ConfigMaps only here: a no-op pass for a Job.
    let _g = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = server(Some(job_policy()));
    let (status, created) = api
        .post(
            &format!("/api/v1/namespaces/{NS}/configmaps"),
            &json!({"apiVersion": "v1", "kind": "ConfigMap",
                    "metadata": {"name": "cm", "namespace": NS}}),
        )
        .await;
    assert_eq!(status, 201, "{created}");
    let (status, created) = api
        .post(&jobs(), &job("other", None, json!({"app": "x"})))
        .await;
    assert_eq!(status, 201, "{created}");
}

// ---------------------------------------------------------------------------
// (c) dry-run and PUT.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dry_run_create_returns_the_aliased_labels_and_stores_nothing() {
    let api = server(None);
    let (status, created) = api
        .post(
            &format!("{}?dryRun=All", jobs()),
            &job("dry", None, json!({"app": "x"})),
        )
        .await;
    assert_eq!(status, 201, "{created}");
    assert_aliased(&created, "dry", json!({"app": "x"}));
    let (status, _) = api.get(&format!("{}/dry", jobs())).await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn put_does_not_create_a_job() {
    // AllowCreateOnUpdate is false for Jobs (strategy.go:291-294), so there
    // is no PUT-as-create path to alias through.
    let api = server(None);
    let (status, body) = api
        .put(
            &format!("{}/absent", jobs()),
            &job("absent", None, json!({"app": "x"})),
        )
        .await;
    assert_eq!(status, 404, "{body}");
}

#[tokio::test]
async fn put_update_keeps_job_labels_apart_from_the_template() {
    // The update path generates no selector (strategy.go PrepareForUpdate), and
    // the decoded body has separate maps, so labels edited on one stay there.
    let api = server(None);
    let (status, created) = api
        .post(&jobs(), &job("upd", None, json!({"app": "x"})))
        .await;
    assert_eq!(status, 201, "{created}");
    let mut next = created.clone();
    next["metadata"]["labels"]["extra"] = json!("only-on-job");
    let (status, updated) = api.put(&format!("{}/upd", jobs()), &next).await;
    assert_eq!(status, 200, "{updated}");
    assert_eq!(job_labels(&updated)["extra"], "only-on-job");
    assert!(template_labels(&updated).get("extra").is_none());
}

// ---------------------------------------------------------------------------
// (d) Server-side apply creating the Job (structuredmerge.go:175 defaults the
// typed result, so the alias exists there too).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn server_side_apply_create_aliases_job_and_template_labels() {
    let api = server(None);
    let (status, _, _, created) = api
        .send_with_headers(
            "PATCH",
            &format!("{}/applied?fieldManager=m", jobs()),
            &[("content-type", "application/apply-patch+yaml")],
            Some(serde_json::to_vec(&job("applied", None, json!({"app": "x"}))).unwrap()),
        )
        .await;
    assert_eq!(status, 201, "{created}");
    assert_aliased(
        &stored(&api, "applied").await,
        "applied",
        json!({"app": "x"}),
    );
}

// ---------------------------------------------------------------------------
// A mutating policy that removes the Job's labels: upstream defaults the
// patched object again (policy/mutating/dispatcher.go:274) and SetDefaults_Job
// re-aliases, so the persisted Job carries the generated labels.
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial]
async fn policy_removing_job_labels_is_realiased_by_defaulting() {
    let _g = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = server(Some(job_policy_with(Arc::new(RemoveJobLabels))));
    let (status, created) = api
        .post(&jobs(), &job("rm-policy", None, json!({"app": "x"})))
        .await;
    assert_eq!(status, 201, "{created}");
    assert_aliased(&created, "rm-policy", json!({"app": "x"}));
    assert_aliased(
        &stored(&api, "rm-policy").await,
        "rm-policy",
        json!({"app": "x"}),
    );
}

// ---------------------------------------------------------------------------
// Real mutating webhooks (a mock server answering AdmissionReview).
// `versionedAttr.Dirty` (webhook/mutating/dispatcher.go:388) is set by any applied
// non-empty patch, so the typed object is replaced by the decoded JSON (fresh
// maps, alias broken) iff such a patch was applied, whatever it did to the JSON.
// ---------------------------------------------------------------------------

/// What the mock webhook answers.
#[derive(Clone)]
enum Reply {
    /// allowed, no patch.
    Allow,
    /// allowed with this JSON patch (an empty array is an empty patch).
    Patch(Value),
    /// allowed with a patch that is not base64: ErrCallingWebhook.
    BadPatch,
}

async fn webhook_server(reply: Reply) -> String {
    let route = mock_post(move |review: Value| {
        let mut response = json!({
            "uid": review["request"]["uid"],
            "allowed": true,
        });
        match &reply {
            Reply::Allow => {}
            Reply::Patch(ops) => {
                use base64::Engine;
                response["patch"] = json!(base64::engine::general_purpose::STANDARD
                    .encode(serde_json::to_vec(ops).unwrap()));
                response["patchType"] = json!("JSONPatch");
            }
            Reply::BadPatch => {
                response["patch"] = json!("!!not base64!!");
                response["patchType"] = json!("JSONPatch");
            }
        }
        reply_json(&json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "response": response,
        }))
    });
    let addr = serve_graceful(route, std::future::pending());
    format!("http://{addr}")
}

/// Installs one MutatingWebhookConfiguration (name orders the dispatch)
/// calling the given server for Job creates.
async fn install(api: &TestApiServer, name: &str, url: String, failure: FailurePolicy) {
    install_selecting(api, name, url, failure, None).await
}

/// As [`install`], with the webhook's `objectSelector`.
async fn install_selecting(
    api: &TestApiServer,
    name: &str,
    url: String,
    failure: FailurePolicy,
    object_selector: Option<LabelSelector>,
) {
    let config = MutatingWebhookConfiguration {
        api_version: "admissionregistration.k8s.io/v1".to_string(),
        kind: "MutatingWebhookConfiguration".to_string(),
        metadata: ObjectMeta::new(name),
        webhooks: Some(vec![MutatingWebhook {
            name: format!("{name}.example.com"),
            client_config: WebhookClientConfig {
                url: Some(url),
                service: None,
                ca_bundle: None,
            },
            rules: vec![WebhookRule {
                operations: vec![WebhookOperation::Create],
                rule: Rule {
                    api_groups: vec!["batch".to_string()],
                    api_versions: vec!["v1".to_string()],
                    resources: vec!["jobs".to_string()],
                    scope: None,
                },
            }],
            failure_policy: Some(failure),
            match_policy: None,
            namespace_selector: None,
            object_selector,
            side_effects: SideEffectClass::None,
            timeout_seconds: None,
            admission_review_versions: vec!["v1".to_string()],
            reinvocation_policy: None,
            match_conditions: None,
        }]),
    };
    api.storage
        .create(
            &build_key("mutatingwebhookconfigurations", None, name),
            &config,
        )
        .await
        .unwrap();
}

/// POST a Job named `name` with template labels {app: x}; returns the stored one.
async fn post_job(api: &TestApiServer, name: &str) -> Value {
    let (status, created) = api
        .post(&jobs(), &job(name, None, json!({"app": "x"})))
        .await;
    assert_eq!(status, 201, "{created}");
    let obj = stored(api, name).await;
    assert_eq!(job_labels(&created), job_labels(&obj), "response == stored");
    obj
}

fn assert_broken(obj: &Value, name: &str) {
    assert_eq!(job_labels(obj), json!({"app": "x"}), "Job labels");
    assert_eq!(
        template_labels(obj),
        with(json!({"app": "x"}), generated(name, &uid(obj))),
        "template labels"
    );
}

#[tokio::test]
async fn webhook_allowing_without_a_patch_keeps_the_alias() {
    let api = server(None);
    install(
        &api,
        "w-allow",
        webhook_server(Reply::Allow).await,
        FailurePolicy::Fail,
    )
    .await;
    assert_aliased(
        &post_job(&api, "wh-allow").await,
        "wh-allow",
        json!({"app": "x"}),
    );
}

#[tokio::test]
async fn webhook_with_an_empty_patch_keeps_the_alias() {
    let api = server(None);
    install(
        &api,
        "w-empty",
        webhook_server(Reply::Patch(json!([]))).await,
        FailurePolicy::Fail,
    )
    .await;
    assert_aliased(
        &post_job(&api, "wh-empty").await,
        "wh-empty",
        json!({"app": "x"}),
    );
}

#[tokio::test]
async fn webhook_patch_that_leaves_the_json_identical_breaks_the_alias() {
    let api = server(None);
    let patch = json!([{"op": "replace", "path": "/metadata/name", "value": "wh-same"}]);
    install(
        &api,
        "w-same",
        webhook_server(Reply::Patch(patch)).await,
        FailurePolicy::Fail,
    )
    .await;
    assert_broken(&post_job(&api, "wh-same").await, "wh-same");
}

#[tokio::test]
async fn webhook_patch_that_changes_something_breaks_the_alias() {
    let api = server(None);
    let patch = json!([{"op": "add", "path": "/metadata/annotations", "value": {"a": "b"}}]);
    install(
        &api,
        "w-change",
        webhook_server(Reply::Patch(patch)).await,
        FailurePolicy::Fail,
    )
    .await;
    let obj = post_job(&api, "wh-change").await;
    assert_eq!(obj["metadata"]["annotations"]["a"], "b");
    assert_broken(&obj, "wh-change");
}

#[tokio::test]
async fn two_webhooks_whose_changes_cancel_still_break_the_alias() {
    let api = server(None);
    let add = json!([{"op": "add", "path": "/metadata/annotations", "value": {"a": "b"}}]);
    let remove = json!([{"op": "remove", "path": "/metadata/annotations"}]);
    install(
        &api,
        "w-a-add",
        webhook_server(Reply::Patch(add)).await,
        FailurePolicy::Fail,
    )
    .await;
    install(
        &api,
        "w-b-remove",
        webhook_server(Reply::Patch(remove)).await,
        FailurePolicy::Fail,
    )
    .await;
    let obj = post_job(&api, "wh-cancel").await;
    assert!(obj["metadata"].get("annotations").is_none());
    assert_broken(&obj, "wh-cancel");
}

#[tokio::test]
async fn webhook_failing_open_on_a_bad_patch_keeps_the_alias() {
    // failurePolicy Ignore: the undecodable patch is an ErrCallingWebhook that
    // fails open (dispatcher.go:207-212); nothing was applied, so not Dirty.
    let api = server(None);
    install(
        &api,
        "w-ignore",
        webhook_server(Reply::BadPatch).await,
        FailurePolicy::Ignore,
    )
    .await;
    assert_aliased(
        &post_job(&api, "wh-ignore").await,
        "wh-ignore",
        json!({"app": "x"}),
    );
}

#[tokio::test]
async fn webhook_removing_job_labels_is_realiased_by_defaulting() {
    // Dirty converts the patched object back and :390 defaults it again, so
    // SetDefaults_Job re-aliases the now label-less Job.
    let api = server(None);
    let patch = json!([{"op": "remove", "path": "/metadata/labels"}]);
    install(
        &api,
        "w-rm",
        webhook_server(Reply::Patch(patch)).await,
        FailurePolicy::Fail,
    )
    .await;
    assert_aliased(&post_job(&api, "wh-rm").await, "wh-rm", json!({"app": "x"}));
}

// ---------------------------------------------------------------------------
// Chained plugins: upstream defaults the patched object BEFORE the next plugin
// runs (webhook dispatcher.go:388-390, policy dispatcher.go:274), so what the
// next plugin sees already has the labels SetDefaults_Job re-aliased.
// ---------------------------------------------------------------------------

fn app_x() -> LabelSelector {
    LabelSelector {
        match_labels: Some(HashMap::from([("app".to_string(), "x".to_string())])),
        ..Default::default()
    }
}

/// A webhook server that records the labels it is sent and allows.
async fn observing_webhook(
    seen: Arc<std::sync::Mutex<Vec<Value>>>,
    patch: Option<Value>,
) -> String {
    let route = mock_post(move |review: Value| {
        seen.lock()
            .unwrap()
            .push(review["request"]["object"]["metadata"]["labels"].clone());
        let mut response = json!({"uid": review["request"]["uid"], "allowed": true});
        if let Some(ops) = &patch {
            use base64::Engine;
            response["patch"] =
                json!(base64::engine::general_purpose::STANDARD
                    .encode(serde_json::to_vec(ops).unwrap()));
            response["patchType"] = json!("JSONPatch");
        }
        reply_json(&json!({
            "apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview",
            "response": response,
        }))
    });
    format!("http://{}", serve_graceful(route, std::future::pending()))
}

#[tokio::test]
async fn webhook_after_a_label_removal_sees_the_defaulted_labels() {
    // A removes the Job's labels; B only runs for objects labelled app=x, which
    // is true once A's patch has been defaulted (labels re-aliased).
    let api = server(None);
    let remove = json!([{"op": "remove", "path": "/metadata/labels"}]);
    install(
        &api,
        "w-a-remove",
        webhook_server(Reply::Patch(remove)).await,
        FailurePolicy::Fail,
    )
    .await;
    let seen = Arc::default();
    install_selecting(
        &api,
        "w-b-selector",
        observing_webhook(Arc::clone(&seen), None).await,
        FailurePolicy::Fail,
        Some(app_x()),
    )
    .await;
    let obj = post_job(&api, "chain-wh").await;
    assert_eq!(
        *seen.lock().unwrap(),
        vec![json!({"app": "x"})],
        "B ran once, on the defaulted labels"
    );
    // B patched nothing, so A's re-alias is still in place.
    assert_aliased(&obj, "chain-wh", json!({"app": "x"}));
}

#[tokio::test]
async fn webhook_patching_after_a_label_removal_breaks_the_realias() {
    let api = server(None);
    let remove = json!([{"op": "remove", "path": "/metadata/labels"}]);
    install(
        &api,
        "w-a-remove",
        webhook_server(Reply::Patch(remove)).await,
        FailurePolicy::Fail,
    )
    .await;
    let seen = Arc::default();
    let annotate = json!([{"op": "add", "path": "/metadata/annotations", "value": {"b": "ran"}}]);
    install_selecting(
        &api,
        "w-b-selector",
        observing_webhook(Arc::clone(&seen), Some(annotate)).await,
        FailurePolicy::Fail,
        Some(app_x()),
    )
    .await;
    let obj = post_job(&api, "chain-wh2").await;
    assert_eq!(*seen.lock().unwrap(), vec![json!({"app": "x"})]);
    assert_eq!(obj["metadata"]["annotations"]["b"], "ran");
    // B's patch decoded into fresh maps and its defaulting found the labels set.
    assert_broken(&obj, "chain-wh2");
}

#[tokio::test]
#[serial]
async fn policy_after_a_label_removal_sees_the_defaulted_labels() {
    let _g = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = server(Some(job_policies(vec![
        Arc::new(RemoveJobLabels),
        Arc::new(Observe),
    ])));
    let obj = post_job(&api, "chain-map").await;
    assert_eq!(
        obj["metadata"]["annotations"]["saw-labels"], r#"{"app":"x"}"#,
        "policy 2 saw the labels re-aliased by the defaulting after policy 1"
    );
    // Policy 2 patched, so the alias is gone.
    assert_broken(&obj, "chain-map");
}

#[tokio::test]
#[serial]
async fn policy_patch_leaving_the_json_identical_still_breaks_the_alias() {
    // A successful patch makes the object `Dirty` and replaces the typed one
    // whatever it did to the JSON (policy/mutating/dispatcher.go:272-273), so
    // the generated labels reach only the template. Every patch type
    // (ApplyConfiguration, JSONPatch) ends in the same dispatchOne.
    let _g = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = server(Some(job_policy_with(Arc::new(Identity))));
    let obj = post_job(&api, "map-identity").await;
    assert_broken(&obj, "map-identity");
}

// ---------------------------------------------------------------------------
// An explicit null is a nil field once decoded, so the defaulting after the
// patch re-aliases it like an absent one (a JSON patch can replace with null).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn webhook_after_a_null_labels_patch_sees_the_defaulted_labels() {
    let api = server(None);
    let null = json!([{"op": "replace", "path": "/metadata/labels", "value": null}]);
    install(
        &api,
        "w-a-null",
        webhook_server(Reply::Patch(null)).await,
        FailurePolicy::Fail,
    )
    .await;
    let seen = Arc::default();
    install_selecting(
        &api,
        "w-b-selector",
        observing_webhook(Arc::clone(&seen), None).await,
        FailurePolicy::Fail,
        Some(app_x()),
    )
    .await;
    let obj = post_job(&api, "null-wh").await;
    assert_eq!(*seen.lock().unwrap(), vec![json!({"app": "x"})]);
    assert_aliased(&obj, "null-wh", json!({"app": "x"}));
}

#[tokio::test]
#[serial]
async fn policy_after_a_null_labels_patch_sees_the_defaulted_labels() {
    let _g = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = server(Some(job_policies(vec![
        Arc::new(NullJobLabels),
        Arc::new(Observe),
    ])));
    let obj = post_job(&api, "null-map").await;
    assert_eq!(
        obj["metadata"]["annotations"]["saw-labels"],
        r#"{"app":"x"}"#
    );
    assert_broken(&obj, "null-map");
}

#[tokio::test]
#[serial]
async fn policy_setting_null_labels_is_realiased_by_defaulting() {
    let _g = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = server(Some(job_policy_with(Arc::new(NullJobLabels))));
    let obj = post_job(&api, "null-map2").await;
    assert_aliased(&obj, "null-map2", json!({"app": "x"}));
}
