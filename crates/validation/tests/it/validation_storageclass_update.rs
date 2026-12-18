//! Tests for StorageClass update validation (upstream ValidateStorageClassUpdate).

use kubernetes_rs_common::resources::volume::{
    PersistentVolumeReclaimPolicy, StorageClass, VolumeBindingMode,
};
use kubernetes_rs_validation::field::ErrorType;
use kubernetes_rs_validation::storageclass::validate_storage_class_update;
use std::collections::HashMap;

fn sc() -> StorageClass {
    StorageClass {
        type_meta: Default::default(),
        metadata: {
            let mut m = kubernetes_rs_common::types::ObjectMeta::new("sc");
            m.resource_version = Some("1".to_string());
            m.creation_timestamp = None;
            m.uid = "uid".to_string();
            m
        },
        provisioner: "kubernetes.io/aws-ebs".to_string(),
        parameters: Some(HashMap::from([("type".to_string(), "gp3".to_string())])),
        reclaim_policy: Some(PersistentVolumeReclaimPolicy::Delete),
        volume_binding_mode: Some(VolumeBindingMode::Immediate),
        allowed_topologies: None,
        allow_volume_expansion: Some(false),
        mount_options: None,
    }
}

fn has(errs: &[kubernetes_rs_validation::field::Error], field: &str) -> bool {
    errs.iter()
        .any(|e| e.field == field && e.error_type == ErrorType::Forbidden)
}

#[test]
fn identical_update_ok() {
    let e = validate_storage_class_update(&sc(), &sc());
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn allow_volume_expansion_change_ok() {
    let old = sc();
    let mut new = sc();
    new.allow_volume_expansion = Some(true);
    assert!(validate_storage_class_update(&new, &old).is_empty());
}

#[test]
fn provisioner_change_rejected() {
    let old = sc();
    let mut new = sc();
    new.provisioner = "kubernetes.io/gce-pd".to_string();
    assert!(has(
        &validate_storage_class_update(&new, &old),
        "provisioner"
    ));
}

#[test]
fn parameters_change_rejected() {
    let old = sc();
    let mut new = sc();
    new.parameters = Some(HashMap::from([("type".to_string(), "io2".to_string())]));
    assert!(has(
        &validate_storage_class_update(&new, &old),
        "parameters"
    ));
}

#[test]
fn reclaim_policy_change_rejected() {
    let old = sc();
    let mut new = sc();
    new.reclaim_policy = Some(PersistentVolumeReclaimPolicy::Retain);
    assert!(has(
        &validate_storage_class_update(&new, &old),
        "reclaimPolicy"
    ));
}

#[test]
fn volume_binding_mode_change_rejected() {
    let old = sc();
    let mut new = sc();
    new.volume_binding_mode = Some(VolumeBindingMode::WaitForFirstConsumer);
    // ValidateImmutableField: Invalid, not Forbidden (validation.go:84).
    let errs = validate_storage_class_update(&new, &old);
    assert!(
        errs.iter().any(|e| e.field == "volumeBindingMode"
            && e.error_type == ErrorType::Invalid
            && e.detail == "field is immutable"),
        "{errs:?}"
    );
}
