//! `Test_countCSRDurationMetric`
//! (pkg/registry/certificates/certificates/storage/metrics_test.go).

use std::sync::Arc;

use base64::Engine as _;
use kubernetes_rs_apiserver_handlers_auth::registry::certificates::certificatesigningrequest::new_stores;
use kubernetes_rs_apiserver_handlers_auth::registry::certificates::certificatesigningrequest_metrics::{
    CountCsrDuration, CSR_HONORED_DURATION, CSR_REQUESTED_DURATION,
};
use kubernetes_rs_apiserver_registry::generic::store::{BeginUpdate, UpdateOptions};
use kubernetes_rs_apiserver_registry::rest::{DefaultUpdatedObjectInfo, RequestContext};
use kubernetes_rs_common::resources::CertificateSigningRequest;
use kubernetes_rs_storage::{memory::MemoryStorage, StorageBackend};
use prometheus::{IntCounterVec, Opts};

const HOUR: i64 = 3600;

/// `createCert` (metrics_test.go:420-434), as `status.certificate` carries it.
fn certificate(seconds: i64) -> String {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params.not_before = time::OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    params.not_after = params.not_before + time::Duration::seconds(seconds);
    base64::engine::general_purpose::STANDARD.encode(params.self_signed(&key).unwrap().pem())
}

/// A PKCS#10 request, as `spec.request` carries it.
fn request() -> String {
    let key = rcgen::KeyPair::generate().unwrap();
    let params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    let pem = params.serialize_request(&key).unwrap().pem().unwrap();
    base64::engine::general_purpose::STANDARD.encode(pem)
}

fn csr(signer: &str, expiration: Option<i32>, cert: Option<String>) -> CertificateSigningRequest {
    let mut spec = serde_json::json!({"request": "", "signerName": signer});
    if let Some(seconds) = expiration {
        spec["expirationSeconds"] = seconds.into();
    }
    let mut obj: CertificateSigningRequest = serde_json::from_value(serde_json::json!({
        "apiVersion": "certificates.k8s.io/v1",
        "kind": "CertificateSigningRequest",
        "metadata": {"name": "panda"},
        "spec": spec,
        "status": {},
    }))
    .unwrap();
    obj.status.as_mut().unwrap().certificate = cert;
    obj
}

fn counters() -> CountCsrDuration {
    let vec = |name: &str| IntCounterVec::new(Opts::new(name, "test"), &["signerName"]).unwrap();
    CountCsrDuration {
        requested: vec("requested"),
        honored: vec("honored"),
    }
}

/// The signers counted, with their counts.
fn counted(vec: &IntCounterVec) -> Vec<(String, f64)> {
    use prometheus::core::Collector as _;
    vec.collect()
        .iter()
        .flat_map(|family| family.get_metric())
        .map(|m| {
            (
                m.get_label()[0].value().to_string(),
                m.get_counter().value(),
            )
        })
        .collect()
}

#[tokio::test]
async fn count_csr_duration_metric() {
    let hour = Some(HOUR as i32);
    let kube = "kubernetes.io/educate-dolphins";
    let junk = || Some("junk".to_string());
    // (name, success, dry_run, new certificate, old CSR, requested, honored)
    let cases = [
        (
            "cert parse failure",
            (true, false),
            junk(),
            csr("fancy", Some(77), None),
            Some("other"),
            None,
        ),
        (
            "kube signer honors duration exactly",
            (true, false),
            Some(certificate(HOUR)),
            csr(kube, hour, None),
            Some(kube),
            Some(kube),
        ),
        (
            "signer honors duration exactly",
            (true, false),
            Some(certificate(HOUR)),
            csr("pandas", hour, None),
            Some("other"),
            Some("other"),
        ),
        (
            "signer honors duration but just a little bit less",
            (true, false),
            Some(certificate(HOUR - 360)),
            csr("pandas", hour, None),
            Some("other"),
            Some("other"),
        ),
        (
            "signer honors duration but just a little bit more",
            (true, false),
            Some(certificate(HOUR + 360)),
            csr("pandas", hour, None),
            Some("other"),
            Some("other"),
        ),
        (
            "honors duration lower bound",
            (true, false),
            Some(certificate(651)),
            csr(kube, Some(1000), None),
            Some(kube),
            Some(kube),
        ),
        (
            "does not honor duration just outside of lower bound",
            (true, false),
            Some(certificate(650)),
            csr(kube, Some(1000), None),
            Some(kube),
            None,
        ),
        (
            "honors duration upper bound",
            (true, false),
            Some(certificate(1349)),
            csr(kube, Some(1000), None),
            Some(kube),
            Some(kube),
        ),
        (
            "does not honor duration just outside of upper bound",
            (true, false),
            Some(certificate(1350)),
            csr(kube, Some(1000), None),
            Some(kube),
            None,
        ),
        (
            "failed update is ignored",
            (false, false),
            Some(certificate(HOUR)),
            csr("pandas", hour, None),
            None,
            None,
        ),
        (
            "dry run is ignored",
            (true, true),
            Some(certificate(HOUR)),
            csr("pandas", hour, None),
            None,
            None,
        ),
        (
            "old CSR already has a cert so it is ignored",
            (true, false),
            Some(certificate(HOUR)),
            csr("pandas", hour, junk()),
            None,
            None,
        ),
        (
            "CSRs with no duration are ignored",
            (true, false),
            Some(certificate(HOUR)),
            csr("pandas", None, None),
            None,
            None,
        ),
        (
            "unissued CSRs are ignored",
            (true, false),
            None,
            csr("pandas", hour, None),
            None,
            None,
        ),
    ];

    for (name, (success, dry_run), cert, mut old, requested, honored) in cases {
        let hook = counters();
        let mut new = csr("", None, cert);
        let finish = hook
            .begin_update(
                &RequestContext::new(None),
                &mut new,
                &mut old,
                &UpdateOptions { dry_run },
            )
            .await
            .unwrap();
        finish.finish(success).await;

        let want = |signer: Option<&str>| -> Vec<(String, f64)> {
            signer.map(|s| (s.to_string(), 1.0)).into_iter().collect()
        };
        assert_eq!(counted(&hook.requested), want(requested), "{name}");
        assert_eq!(counted(&hook.honored), want(honored), "{name}");
    }
}

/// `NewREST` sets the hook on the status store only (storage.go:63-66).
#[tokio::test]
async fn status_update_counts_the_issued_certificate() {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let (store, status, approval) = new_stores(storage);
    assert!(store.begin_update.is_none());
    assert!(approval.begin_update.is_none());

    let signer = "kubernetes.io/status-update-test";
    let ctx = RequestContext::new(None);
    let mut obj = csr(signer, Some(HOUR as i32), None);
    obj.spec.request = request();
    obj.spec.usages = vec![serde_json::from_value("client auth".into()).unwrap()];
    obj.status = None;
    let created = store.create(&ctx, obj, None, &Default::default()).await;
    let mut obj = match created {
        Ok(created) => created,
        Err(e) => panic!("create: {e}"),
    };
    obj.status = Some(serde_json::from_value(serde_json::json!({})).unwrap());
    obj.status.as_mut().unwrap().certificate = Some(certificate(HOUR));
    status
        .update(
            &ctx,
            "panda",
            &DefaultUpdatedObjectInfo::new(Some(obj), vec![]),
            None,
            None,
            false,
            &UpdateOptions::default(),
        )
        .await
        .unwrap();

    assert_eq!(CSR_REQUESTED_DURATION.with_label_values(&[signer]).get(), 1);
    assert_eq!(CSR_HONORED_DURATION.with_label_values(&[signer]).get(), 1);
}
