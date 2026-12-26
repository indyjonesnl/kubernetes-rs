//! A worker whose read of its object fails must requeue the key: upstream's
//! sync functions treat only `IsNotFound` as deletion and return every other
//! error, which `AddRateLimited` retries (`deployment_controller.go`
//! `syncDeployment`, `cronjob_controllerv2.go` `sync` and their siblings).
//!
//! Each test stores the object, makes the first reads of it fail, and runs the
//! controller. Nothing else wakes the key, so it must be the retry that syncs.
//! The HPA is not covered: its informer resyncs every sync period (as
//! upstream), which re-adds a dropped key.

use kubernetes_rs_controller_manager::controllers::{
    certificate_signing_request::CertificateSigningRequestController, cronjob::CronJobController,
    csr_sar_approver::SubjectAccessReviewer, daemonset::DaemonSetController,
    deployment::DeploymentController, endpoints::EndpointsController,
    endpointslice::EndpointSliceController, replicaset::ReplicaSetController,
    resource_quota::ResourceQuotaController, statefulset::StatefulSetController,
};
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Store `object` under its key and fail the next reads of that key: more than
/// one, so that a second startup wake cannot stand in for the retry.
async fn seed(resource: &str, namespace: Option<&str>, object: Value) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let name = object["metadata"]["name"].as_str().unwrap().to_string();
    let key = build_key(resource, namespace, &name);
    let _: Value = storage.create(&key, &object).await.unwrap();
    storage.inject_get_errors(&key, 3);
    storage
}

/// Run the controller until `done` holds; panic if it never does.
async fn run_until<F, Fut>(run: impl Future + Send + 'static, done: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    let task = tokio::spawn(async move {
        run.await;
    });
    // The EndpointSlice queue backs off 1s, 2s, 4s.
    let synced = tokio::time::timeout(Duration::from_secs(20), async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    task.abort();
    synced.expect("the key was dropped after a failed read");
}

async fn count(storage: &MemoryStorage, resource: &str) -> usize {
    storage
        .list::<Value>(&format!("/registry/{resource}/ns/"))
        .await
        .unwrap()
        .len()
}

async fn read(
    storage: &MemoryStorage,
    resource: &str,
    namespace: Option<&str>,
    name: &str,
) -> Value {
    storage
        .get(&build_key(resource, namespace, name))
        .await
        .unwrap_or_default()
}

fn workload(api_version: &str, kind: &str) -> Value {
    json!({
        "apiVersion": api_version,
        "kind": kind,
        "metadata": {"name": "web", "namespace": "ns", "uid": "web-uid", "generation": 1},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"app": "web"}},
            "template": {
                "metadata": {"labels": {"app": "web"}},
                "spec": {"containers": [{"name": "c", "image": "img"}]}
            }
        }
    })
}

fn service() -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": "web", "namespace": "ns", "uid": "svc-uid"},
        "spec": {
            "selector": {"app": "web"},
            "clusterIP": "10.96.0.9",
            "clusterIPs": ["10.96.0.9"],
            "ipFamilies": ["IPv4"],
            "ports": [{"port": 80, "protocol": "TCP"}]
        }
    })
}

#[tokio::test]
async fn deployment_requeues_after_a_failed_read() {
    let s = seed("deployments", Some("ns"), workload("apps/v1", "Deployment")).await;
    let c = Arc::new(DeploymentController::new(s.clone(), 3600));
    run_until(c.run(), || async { count(&s, "replicasets").await == 1 }).await;
}

#[tokio::test]
async fn replicaset_requeues_after_a_failed_read() {
    let s = seed("replicasets", Some("ns"), workload("apps/v1", "ReplicaSet")).await;
    let c = Arc::new(ReplicaSetController::new(s.clone(), 3600));
    run_until(c.run(), || async { count(&s, "pods").await == 1 }).await;
}

#[tokio::test]
async fn statefulset_requeues_after_a_failed_read() {
    let s = seed(
        "statefulsets",
        Some("ns"),
        workload("apps/v1", "StatefulSet"),
    )
    .await;
    let c = Arc::new(StatefulSetController::new(s.clone()));
    run_until(c.run(), || async { count(&s, "pods").await == 1 }).await;
}

#[tokio::test]
async fn daemonset_requeues_after_a_failed_read() {
    let mut ds = workload("apps/v1", "DaemonSet");
    ds["spec"].as_object_mut().unwrap().remove("replicas");
    let s = seed("daemonsets", Some("ns"), ds).await;
    let c = Arc::new(DaemonSetController::new(s.clone()));
    run_until(c.run(), || async {
        read(&s, "daemonsets", Some("ns"), "web").await["status"]["observedGeneration"] == 1
    })
    .await;
}

#[tokio::test]
async fn cronjob_requeues_after_a_failed_read() {
    let created = chrono::Utc::now() - chrono::Duration::minutes(5);
    let s = seed(
        "cronjobs",
        Some("ns"),
        json!({
            "apiVersion": "batch/v1",
            "kind": "CronJob",
            "metadata": {"name": "tick", "namespace": "ns", "uid": "cj-uid",
                         "creationTimestamp": created},
            "spec": {
                "schedule": "* * * * *",
                "jobTemplate": {"spec": {"template": {"spec": {
                    "restartPolicy": "Never",
                    "containers": [{"name": "c", "image": "img"}]
                }}}}
            }
        }),
    )
    .await;
    let c = Arc::new(CronJobController::new(s.clone()));
    run_until(c.run(), || async { count(&s, "jobs").await == 1 }).await;
}

struct Allow;

#[async_trait::async_trait]
impl SubjectAccessReviewer for Allow {
    async fn review(
        &self,
        _: kubernetes_rs_common::resources::authorization::SubjectAccessReview,
    ) -> Result<bool, String> {
        Ok(true)
    }
}

#[tokio::test]
async fn csr_requeues_after_a_failed_read() {
    use base64::Engine as _;
    let mut params = rcgen::CertificateParams::default();
    let mut dn = rcgen::DistinguishedName::new();
    dn.push(rcgen::DnType::CommonName, "system:node:foo");
    dn.push(rcgen::DnType::OrganizationName, "system:nodes");
    params.distinguished_name = dn;
    let pem = params
        .serialize_request(&rcgen::KeyPair::generate().unwrap())
        .unwrap()
        .pem()
        .unwrap();
    let s = seed(
        "certificatesigningrequests",
        None,
        json!({
            "apiVersion": "certificates.k8s.io/v1",
            "kind": "CertificateSigningRequest",
            "metadata": {"name": "n1", "uid": "csr-uid"},
            "spec": {
                "request": base64::engine::general_purpose::STANDARD.encode(pem),
                "signerName": "kubernetes.io/kube-apiserver-client-kubelet",
                "usages": ["digital signature", "client auth"],
                "username": "system:serviceaccount:kube-system:bootstrapper"
            }
        }),
    )
    .await;
    let c = Arc::new(
        CertificateSigningRequestController::new(s.clone()).with_sar_reviewer(Arc::new(Allow)),
    );
    run_until(c.run(), || async {
        read(&s, "certificatesigningrequests", None, "n1").await["status"]["conditions"][0]["type"]
            == "Approved"
    })
    .await;
}

#[tokio::test]
async fn endpoints_requeues_after_a_failed_read() {
    let s = seed("services", Some("ns"), service()).await;
    let c = Arc::new(EndpointsController::new(s.clone()));
    run_until(c.run(), || async { count(&s, "endpoints").await == 1 }).await;
}

#[tokio::test]
async fn endpointslice_requeues_after_a_failed_read() {
    let s = seed("services", Some("ns"), service()).await;
    let c = Arc::new(EndpointSliceController::new(s.clone()));
    run_until(c.run(), || async { count(&s, "endpointslices").await == 1 }).await;
}

#[tokio::test]
async fn resourcequota_requeues_after_a_failed_read() {
    let s = seed(
        "resourcequotas",
        Some("ns"),
        json!({
            "apiVersion": "v1",
            "kind": "ResourceQuota",
            "metadata": {"name": "q", "namespace": "ns", "uid": "rq-uid"},
            "spec": {"hard": {"pods": "5"}}
        }),
    )
    .await;
    let c = Arc::new(ResourceQuotaController::new(s.clone()));
    run_until(c.run(), || async {
        read(&s, "resourcequotas", Some("ns"), "q").await["status"]["hard"]["pods"] == "5"
    })
    .await;
}
