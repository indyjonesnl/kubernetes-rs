//! Cases for `RealPodControl`, after `pkg/controller/controller_utils_test.go`
//! (`TestCreatePods`, `TestDeletePodsAllowsMissing`, `validateControllerRef`).

use async_trait::async_trait;
use kubernetes_rs_common::resources::{Pod, PodTemplateSpec};
use kubernetes_rs_common::types::{ObjectMeta, OwnerReference};
use kubernetes_rs_controller_manager::controllers::pod_control::*;
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Default)]
struct Fake {
    created: Mutex<Vec<Pod>>,
    fail_create: Mutex<Option<PodApiError>>,
    fail_delete: Mutex<Option<PodApiError>>,
}

#[async_trait]
impl PodApi for &Fake {
    async fn create(&self, _ns: &str, pod: &Pod) -> Result<Pod, PodApiError> {
        if let Some(e) = self.fail_create.lock().unwrap().take() {
            return Err(e);
        }
        let mut p = pod.clone();
        p.metadata.name = "p-abcde".into();
        self.created.lock().unwrap().push(p.clone());
        Ok(p)
    }
    async fn delete(&self, _ns: &str, _name: &str) -> Result<(), PodApiError> {
        match self.fail_delete.lock().unwrap().take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[derive(Default)]
struct Rec(Mutex<Vec<(bool, String, String)>>, Mutex<Vec<String>>);
impl EventRecorder for &Rec {
    fn event(&self, object: &ControllerObject, warning: bool, reason: &str, message: String) {
        let m = object.metadata.as_ref().unwrap();
        self.1
            .lock()
            .unwrap()
            .push(format!("{}/{}", object.kind, m.name));
        self.0
            .lock()
            .unwrap()
            .push((warning, reason.into(), message));
    }
}

fn template(labels: &[(&str, &str)]) -> PodTemplateSpec {
    let mut meta = ObjectMeta::new("");
    meta.labels = Some(
        labels
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect::<HashMap<_, _>>(),
    );
    PodTemplateSpec {
        metadata: Some(meta),
        ..Default::default()
    }
}

fn obj() -> ControllerObject {
    ControllerObject::new("apps/v1", "ReplicaSet", ObjectMeta::new("rs"))
}

fn cref() -> OwnerReference {
    OwnerReference::new("apps/v1", "ReplicaSet", "rs", "uid")
        .with_controller(true)
        .with_block_owner_deletion(true)
}

#[test]
fn controller_ref_validation_messages() {
    assert_eq!(
        validate_controller_ref(None).unwrap_err(),
        "controllerRef is nil"
    );
    let mut r = cref();
    assert!(validate_controller_ref(Some(&r)).is_ok());
    r.api_version.clear();
    assert_eq!(
        validate_controller_ref(Some(&r)).unwrap_err(),
        "controllerRef has empty APIVersion"
    );
    let mut r = cref();
    r.kind.clear();
    assert_eq!(
        validate_controller_ref(Some(&r)).unwrap_err(),
        "controllerRef has empty Kind"
    );
    let r = cref().with_controller(false);
    assert_eq!(
        validate_controller_ref(Some(&r)).unwrap_err(),
        "controllerRef.Controller is not set to true"
    );
    let r = cref().with_block_owner_deletion(false);
    assert_eq!(
        validate_controller_ref(Some(&r)).unwrap_err(),
        "controllerRef.BlockOwnerDeletion is not set"
    );
}

#[tokio::test]
async fn create_pods_records_success_event_and_owner() {
    let (f, rec) = (Fake::default(), Rec::default());
    let pc = RealPodControl::new(&f, &rec);
    pc.create_pods("ns", &template(&[("a", "b")]), &obj(), Some(&cref()))
        .await
        .unwrap();
    let pod = f.created.lock().unwrap()[0].clone();
    assert_eq!(pod.metadata.generate_name.as_deref(), Some("rs-"));
    assert_eq!(pod.metadata.owner_references.unwrap()[0].name, "rs");
    let ev = rec.0.lock().unwrap();
    assert_eq!(
        ev[0],
        (
            false,
            "SuccessfulCreate".into(),
            "Created pod: p-abcde".into()
        )
    );
}

#[tokio::test]
async fn create_pods_with_generate_name_overrides_prefix() {
    let (f, rec) = (Fake::default(), Rec::default());
    let pc = RealPodControl::new(&f, &rec);
    pc.create_pods_with_generate_name(
        "ns",
        &template(&[("a", "b")]),
        &obj(),
        Some(&cref()),
        "custom-",
    )
    .await
    .unwrap();
    assert_eq!(
        f.created.lock().unwrap()[0]
            .metadata
            .generate_name
            .as_deref(),
        Some("custom-")
    );
}

#[tokio::test]
async fn create_pods_rejects_missing_labels_and_bad_ref() {
    let (f, rec) = (Fake::default(), Rec::default());
    let pc = RealPodControl::new(&f, &rec);
    let e = pc
        .create_pods("ns", &template(&[]), &obj(), Some(&cref()))
        .await
        .unwrap_err();
    assert_eq!(e, "unable to create pods, no labels");
    assert!(pc
        .create_pods("ns", &template(&[("a", "b")]), &obj(), None)
        .await
        .is_err());
    assert!(rec.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn failed_create_emits_warning_except_when_namespace_terminating() {
    let (f, rec) = (Fake::default(), Rec::default());
    let pc = RealPodControl::new(&f, &rec);
    *f.fail_create.lock().unwrap() = Some(PodApiError::Other("boom".into()));
    assert!(pc
        .create_pods("ns", &template(&[("a", "b")]), &obj(), Some(&cref()))
        .await
        .is_err());
    assert_eq!(
        rec.0.lock().unwrap()[0],
        (true, "FailedCreate".into(), "Error creating: boom".into())
    );
    *f.fail_create.lock().unwrap() = Some(PodApiError::NamespaceTerminating("gone".into()));
    assert!(pc
        .create_pods("ns", &template(&[("a", "b")]), &obj(), Some(&cref()))
        .await
        .is_err());
    assert_eq!(rec.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn delete_pod_events() {
    let (f, rec) = (Fake::default(), Rec::default());
    let pc = RealPodControl::new(&f, &rec);
    pc.delete_pod("ns", "p", &obj()).await.unwrap();
    assert_eq!(
        rec.0.lock().unwrap()[0],
        (false, "SuccessfulDelete".into(), "Deleted pod: p".into())
    );
    // NotFound: error, no event.
    *f.fail_delete.lock().unwrap() = Some(PodApiError::NotFound);
    assert!(pc.delete_pod("ns", "p", &obj()).await.is_err());
    assert_eq!(rec.0.lock().unwrap().len(), 1);
    *f.fail_delete.lock().unwrap() = Some(PodApiError::Other("x".into()));
    assert_eq!(
        pc.delete_pod("ns", "p", &obj()).await.unwrap_err(),
        "unable to delete pods: x"
    );
    assert_eq!(rec.0.lock().unwrap()[1].1, "FailedDelete");
}

/// `Eventf(object, ...)`: every event is recorded against the controller object.
#[tokio::test]
async fn events_are_associated_with_the_controller_object() {
    let (f, rec) = (Fake::default(), Rec::default());
    let pc = RealPodControl::new(&f, &rec);
    pc.create_pods("ns", &template(&[("a", "b")]), &obj(), Some(&cref()))
        .await
        .unwrap();
    pc.delete_pod("ns", "p", &obj()).await.unwrap();
    *f.fail_create.lock().unwrap() = Some(PodApiError::Other("boom".into()));
    let _ = pc
        .create_pods("ns", &template(&[("a", "b")]), &obj(), Some(&cref()))
        .await;
    assert_eq!(rec.1.lock().unwrap().as_slice(), ["ReplicaSet/rs"; 3]);
}

/// `DeletePod`: `meta.Accessor(object)` fails before any API deletion.
#[tokio::test]
async fn delete_pod_requires_object_meta_before_deleting() {
    let (f, rec) = (Fake::default(), Rec::default());
    let pc = RealPodControl::new(&f, &rec);
    let bad = ControllerObject {
        api_version: "v1".into(),
        kind: "Thing".into(),
        metadata: None,
    };
    *f.fail_delete.lock().unwrap() = Some(PodApiError::Other("must not be called".into()));
    let e = pc.delete_pod("ns", "p", &bad).await.unwrap_err();
    assert!(e.starts_with("object does not have ObjectMeta, "), "{e}");
    // The pending delete failure was never consumed: no API call was made.
    assert!(f.fail_delete.lock().unwrap().is_some());
    assert!(rec.0.lock().unwrap().is_empty());
}
