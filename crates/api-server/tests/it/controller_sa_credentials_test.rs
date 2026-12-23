//! The controller-manager with `--use-service-account-credentials` against a
//! real RBAC authorizer and the bootstrap policy: every controller runs as its
//! own `kube-system` ServiceAccount (port of
//! `cmd/kube-controller-manager/app/controllermanager.go`
//! `createClientBuilders`; cf. upstream `test/e2e/auth` which runs the
//! whole cluster this way).

use axum::http::StatusCode;
use clap::Parser;
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{Authorizer, Decision, RequestAttributes, UserRulesOutcome};
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SECRET: &[u8] = b"controller-sa-credentials-secret";

type Seen = Arc<Mutex<BTreeSet<(String, String)>>>;

/// Records who was allowed and who was refused what.
struct Recorder {
    inner: Arc<dyn Authorizer>,
    allowed: Seen,
    denied: Seen,
}

#[async_trait::async_trait]
impl Authorizer for Recorder {
    async fn authorize(&self, a: &RequestAttributes) -> kubernetes_rs_common::Result<Decision> {
        let decision = self.inner.authorize(a).await?;
        let user = a.user.username.clone();
        if user.starts_with("system:serviceaccount:kube-system:")
            || user == "system:kube-controller-manager"
        {
            let what = format!(
                "{} {}/{}/{}",
                a.verb,
                a.api_group,
                a.resource,
                a.subresource.as_deref().unwrap_or("")
            );
            let log = match decision {
                Decision::Allow => &self.allowed,
                Decision::Deny(_) => &self.denied,
            };
            log.lock().unwrap().insert((user, what));
        }
        Ok(decision)
    }

    async fn get_user_rules_outcome(
        &self,
        user: &UserInfo,
        namespace: &str,
    ) -> kubernetes_rs_common::Result<UserRulesOutcome> {
        self.inner.get_user_rules_outcome(user, namespace).await
    }
}

fn sa_token(name: &str, uid: &str) -> String {
    let now = chrono::Utc::now();
    let claims = kubernetes_rs_common::auth::ServiceAccountClaims {
        sub: format!("system:serviceaccount:kube-system:{name}"),
        namespace: "kube-system".into(),
        uid: uid.into(),
        iat: now.timestamp(),
        exp: (now + chrono::Duration::hours(1)).timestamp(),
        iss: "https://kubernetes.default.svc.cluster.local".into(),
        aud: vec!["https://kubernetes.default.svc".into()],
        kubernetes: Some(kubernetes_rs_common::auth::KubernetesClaims {
            namespace: "kube-system".into(),
            svcacct: kubernetes_rs_common::auth::KubeRef {
                name: name.into(),
                uid: uid.into(),
            },
            pod: None,
            node: None,
            secret: None,
            warnafter: None,
        }),
        pod_name: None,
        pod_uid: None,
        node_name: None,
        node_uid: None,
        jti: String::new(),
    };
    kubernetes_rs_common::auth::TokenManager::new(SECRET)
        .generate_token(claims)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controllers_work_with_their_own_service_accounts() {
    let allowed: Seen = Default::default();
    let denied: Seen = Default::default();
    let (a, d) = (allowed.clone(), denied.clone());
    let server = TestApiServer::builder()
        .secret(SECRET)
        .rbac()
        .wrap_authorizer(move |inner| {
            Arc::new(Recorder {
                inner,
                allowed: a,
                denied: d,
            })
        })
        .build();
    let storage = server.storage.clone();
    let backend = Arc::new(StorageBackend::Memory(storage.clone()));
    kubernetes_rs_apiserver_bootstrap::bootstrap_default_rbac(backend)
        .await
        .unwrap();
    for ns in ["default", "kube-system"] {
        let _ = storage
            .create(
                &build_key("namespaces", None, ns),
                &json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns, "uid": ns},
                        "spec": {"finalizers": ["kubernetes"]}, "status": {"phase": "Active"}}),
            )
            .await;
    }
    storage
        .create(
            &build_key("serviceaccounts", Some("kube-system"), "test-admin"),
            &json!({"apiVersion": "v1", "kind": "ServiceAccount",
                    "metadata": {"name": "test-admin", "namespace": "kube-system", "uid": "admin-uid"}}),
        )
        .await
        .unwrap();
    storage
        .create(
            &build_key("clusterrolebindings", None, "test-admin"),
            &json!({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
                    "metadata": {"name": "test-admin"},
                    "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "cluster-admin"},
                    "subjects": [{"kind": "ServiceAccount", "name": "test-admin", "namespace": "kube-system"}]}),
        )
        .await
        .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = server.router.clone();
    let serve = tokio::spawn(async move { axum::serve(listener, router).await });

    let token = sa_token("test-admin", "admin-uid");
    // The controller-manager's own identity, as its client certificate would
    // give it.
    let root = kubernetes_rs_client::http::ApiClient::new(&url, false, Some(token.clone()))
        .unwrap()
        .with_extra_headers(vec![(
            "Impersonate-User".into(),
            "system:kube-controller-manager".into(),
        )])
        .with_default_user_agent("test");
    let args = kubernetes_rs_controller_manager::cli::Args::parse_from([
        "controller-manager",
        "--api-server-url",
        &url,
        "--sync-interval",
        "1",
        "--use-service-account-credentials=true",
    ]);
    let config =
        kubernetes_rs_controller_manager::cli::api_mode_config(&args, None, None, false).unwrap();
    let manager = tokio::spawn(kubernetes_rs_controller_manager::run_with_api(
        Arc::new(root),
        config,
    ));

    let admin = kubernetes_rs_client::http::ApiClient::new(&url, false, Some(token)).unwrap();
    let template = |app: &str| {
        json!({"metadata": {"labels": {"app": app}},
               "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10"}]}})
    };
    // The default ServiceAccount comes first: pod admission needs it.
    wait_for(
        &admin,
        "/api/v1/namespaces/default/serviceaccounts/default",
        |_| true,
    )
    .await;
    let mut job_template = template("j");
    job_template["spec"]["restartPolicy"] = json!("Never");
    for (path, body) in [
        (
            "/apis/apps/v1/namespaces/default/deployments",
            json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "d"},
                   "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "d"}}, "template": template("d")}}),
        ),
        (
            "/apis/batch/v1/namespaces/default/jobs",
            json!({"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "j"},
                   "spec": {"template": job_template}}),
        ),
        (
            "/api/v1/namespaces/default/services",
            json!({"apiVersion": "v1", "kind": "Service", "metadata": {"name": "s"},
                   "spec": {"selector": {"app": "d"}, "ports": [{"port": 80}]}}),
        ),
        (
            "/api/v1/namespaces",
            json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "gone"}}),
        ),
    ] {
        let _: Value = admin.post(path, &body).await.unwrap();
    }
    wait_for(&admin, "/api/v1/namespaces/default/pods", |l| {
        let names = |p: &str| {
            l["items"].as_array().is_some_and(|i| {
                i.iter().any(|o| {
                    o["metadata"]["name"]
                        .as_str()
                        .is_some_and(|n| n.starts_with(p))
                })
            })
        };
        names("d-") && names("j-")
    })
    .await;
    wait_for(
        &admin,
        "/apis/discovery.k8s.io/v1/namespaces/default/endpointslices",
        |l| l["items"].as_array().is_some_and(|i| !i.is_empty()),
    )
    .await;
    wait_for(
        &admin,
        "/api/v1/namespaces/gone/serviceaccounts/default",
        |_| true,
    )
    .await;
    let (status, body) = {
        let r = admin
            .delete_with_options("/api/v1/namespaces/gone", &[], None)
            .await;
        (r.as_ref().map(|s| s.as_u16()).ok(), format!("{r:?}"))
    };
    assert_eq!(status, Some(StatusCode::OK.as_u16()), "{body}");
    for _ in 0..300 {
        if admin.get::<Value>("/api/v1/namespaces/gone").await.is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(admin.get::<Value>("/api/v1/namespaces/gone").await.is_err());
    // Give the other controllers something to write.
    let spec = json!({"replicas": 1, "selector": {"matchLabels": {"app": "x"}}, "template": template("x")});
    for (path, body) in [
        (
            "/api/v1/nodes",
            json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"}}),
        ),
        (
            "/apis/apps/v1/namespaces/default/statefulsets",
            json!({"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": {"name": "x"}, "spec": spec}),
        ),
        (
            "/apis/apps/v1/namespaces/default/daemonsets",
            json!({"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": {"name": "ds"},
                   "spec": {"selector": {"matchLabels": {"app": "ds"}}, "template": template("ds")}}),
        ),
        (
            "/api/v1/namespaces/default/replicationcontrollers",
            json!({"apiVersion": "v1", "kind": "ReplicationController", "metadata": {"name": "rc"},
                   "spec": {"replicas": 1, "selector": {"app": "rc"}, "template": template("rc")}}),
        ),
        (
            "/apis/policy/v1/namespaces/default/poddisruptionbudgets",
            json!({"apiVersion": "policy/v1", "kind": "PodDisruptionBudget", "metadata": {"name": "pdb"},
                   "spec": {"minAvailable": 1, "selector": {"matchLabels": {"app": "d"}}}}),
        ),
        (
            "/api/v1/namespaces/default/resourcequotas",
            json!({"apiVersion": "v1", "kind": "ResourceQuota", "metadata": {"name": "q"},
                   "spec": {"hard": {"services": "10"}}}),
        ),
        (
            "/apis/storage.k8s.io/v1/storageclasses",
            json!({"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
                   "metadata": {"name": "sc", "annotations": {"storageclass.kubernetes.io/is-default-class": "true"}},
                   "provisioner": "kubernetes.io/no-provisioner"}),
        ),
        (
            "/api/v1/persistentvolumes",
            json!({"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": "pv"},
                   "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"], "hostPath": {"path": "/tmp/pv"}}}),
        ),
        (
            "/api/v1/namespaces/default/persistentvolumeclaims",
            json!({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "pvc"},
                   "spec": {"storageClassName": "", "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}}),
        ),
        (
            "/apis/autoscaling/v2/namespaces/default/horizontalpodautoscalers",
            json!({"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler", "metadata": {"name": "h"},
                   "spec": {"maxReplicas": 2, "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "d"}}}),
        ),
        (
            "/apis/networking.k8s.io/v1/namespaces/default/ingresses",
            json!({"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "metadata": {"name": "i"},
                   "spec": {"defaultBackend": {"service": {"name": "s", "port": {"number": 80}}}}}),
        ),
        (
            "/apis/rbac.authorization.k8s.io/v1/clusterroles",
            json!({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
                   "metadata": {"name": "extra", "labels": {"rbac.authorization.k8s.io/aggregate-to-view": "true"}},
                   "rules": [{"apiGroups": ["x.example"], "resources": ["y"], "verbs": ["get"]}]}),
        ),
    ] {
        let _: Value = admin
            .post(path, &body)
            .await
            .unwrap_or_else(|e| panic!("{path}: {e:#}"));
    }
    wait_for(&admin, "/api/v1/persistentvolumes/pv", |v| {
        v["status"]["phase"] == "Bound"
    })
    .await;
    wait_for(
        &admin,
        "/apis/apps/v1/namespaces/default/statefulsets/x",
        |v| v["status"]["replicas"] == 1,
    )
    .await;
    // A rollout and a scale-down.
    let mut d: Value = admin
        .get("/apis/apps/v1/namespaces/default/deployments/d")
        .await
        .unwrap();
    d["spec"]["replicas"] = json!(0);
    let _: Value = admin
        .put("/apis/apps/v1/namespaces/default/deployments/d", &d)
        .await
        .unwrap();
    // Let every controller sync a few times.
    tokio::time::sleep(Duration::from_secs(10)).await;

    manager.abort();
    serve.abort();
    let allowed = allowed.lock().unwrap();
    assert!(
        allowed.iter().any(
            |(u, w)| u == "system:serviceaccount:kube-system:replicaset-controller"
                && w.starts_with("create /pods")
        ),
        "{allowed:#?}"
    );
    let denied = denied.lock().unwrap();
    assert!(denied.is_empty(), "refused:\n{denied:#?}");
}

/// The HPA's role may write `*/scale` and no workload object
/// (rbac/bootstrappolicy/controller_policy.go), so it has to scale through the
/// subresource, as `Scales(ns).Update` does
/// (pkg/controller/podautoscaler/horizontal.go:903).
#[tokio::test(flavor = "multi_thread")]
async fn hpa_scales_its_target_with_its_own_service_account() {
    let server = TestApiServer::builder().secret(SECRET).rbac().build();
    let storage = server.storage.clone();
    kubernetes_rs_apiserver_bootstrap::bootstrap_default_rbac(Arc::new(StorageBackend::Memory(
        storage.clone(),
    )))
    .await
    .unwrap();
    let name = "horizontal-pod-autoscaler";
    storage
        .create(
            &build_key("serviceaccounts", Some("kube-system"), name),
            &json!({"apiVersion": "v1", "kind": "ServiceAccount",
                    "metadata": {"name": name, "namespace": "kube-system", "uid": "hpa-uid"}}),
        )
        .await
        .unwrap();
    let template = json!({"metadata": {"labels": {"app": "d"}},
                          "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10"}]}});
    let targets = [
        ("Deployment", "deployments"),
        ("ReplicaSet", "replicasets"),
        ("StatefulSet", "statefulsets"),
    ];
    for (kind, resource) in targets {
        storage
            .create(
                &build_key(resource, Some("default"), "d"),
                &json!({"apiVersion": "apps/v1", "kind": kind,
                        "metadata": {"name": "d", "namespace": "default", "uid": resource},
                        "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "d"}},
                                 "template": template}}),
            )
            .await
            .unwrap();
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = server.router.clone();
    let serve = tokio::spawn(async move { axum::serve(listener, router).await });
    let client =
        kubernetes_rs_client::http::ApiClient::new(&url, false, Some(sa_token(name, "hpa-uid")))
            .unwrap();
    let hpa =
        kubernetes_rs_controller_manager::controllers::hpa::HorizontalPodAutoscalerController::new(
            Arc::new(kubernetes_rs_storage::api_storage::ApiStorage::new(
                Arc::new(client),
            )),
        );
    for (kind, resource) in targets {
        let target =
            serde_json::from_value(json!({"apiVersion": "apps/v1", "kind": kind, "name": "d"}))
                .unwrap();
        hpa.scale_target("default", &target, 3)
            .await
            .unwrap_or_else(|e| panic!("{kind}: {e:#}"));
        let got: Value = storage
            .get(&build_key(resource, Some("default"), "d"))
            .await
            .unwrap();
        assert_eq!(got["spec"]["replicas"], 3, "{kind}");
    }
    serve.abort();
}

async fn wait_for(
    client: &kubernetes_rs_client::http::ApiClient,
    path: &str,
    done: impl Fn(&Value) -> bool,
) {
    for _ in 0..600 {
        if client.get::<Value>(path).await.is_ok_and(|v| done(&v)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {path}");
}
