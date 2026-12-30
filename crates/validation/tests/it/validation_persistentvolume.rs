//! Tests for PersistentVolume field validation.
//!
//! Mirrors the core of upstream `ValidatePersistentVolume`
//! (`pkg/apis/core/validation/validation.go`, release-1.35).

use kubernetes_rs_common::resources::volume::PersistentVolume;
use kubernetes_rs_validation::field::{Error, ErrorType};
use kubernetes_rs_validation::persistentvolume::validate_persistent_volume;
use serde_json::json;

fn pv(spec: serde_json::Value) -> PersistentVolume {
    serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "PersistentVolume",
        "metadata": {"name": "pv"},
        "spec": spec
    }))
    .unwrap()
}

fn has(errs: &[Error], field: &str, ty: ErrorType) -> bool {
    errs.iter().any(|e| e.field == field && e.error_type == ty)
}

#[test]
fn valid_pv_passes() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "10Gi"},
        "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"}
    })));
    assert!(errs.is_empty(), "unexpected errors: {errs:?}");
}

#[test]
fn missing_storage_capacity_required() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {},
        "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"}
    })));
    // Upstream (core/validation/validation.go ~2001-2007) reports the missing
    // capacity at the `capacity` level: Required when empty, plus NotSupported
    // because the `storage` resource is absent — not a `capacity.storage` path.
    assert!(
        has(&errs, "spec.capacity", ErrorType::Required),
        "got: {errs:?}"
    );
    assert!(
        has(&errs, "spec.capacity", ErrorType::NotSupported),
        "got: {errs:?}"
    );
}

#[test]
fn empty_access_modes_required() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "10Gi"},
        "accessModes": [],
        "hostPath": {"path": "/data"}
    })));
    assert!(
        has(&errs, "spec.accessModes", ErrorType::Required),
        "got: {errs:?}"
    );
}

#[test]
fn rwoncepod_with_others_forbidden() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "10Gi"},
        "accessModes": ["ReadWriteOncePod", "ReadWriteOnce"],
        "hostPath": {"path": "/data"}
    })));
    assert!(
        has(&errs, "spec.accessModes", ErrorType::Forbidden),
        "got: {errs:?}"
    );
}

#[test]
fn no_volume_source_required() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "10Gi"},
        "accessModes": ["ReadWriteOnce"]
    })));
    assert!(has(&errs, "spec", ErrorType::Required), "got: {errs:?}");
}

/// Upstream reports the *second* source's own field path, not the spec's:
/// `field.Forbidden(fldPath.Child("nfs"), "may not specify more than 1 volume
/// type")` (`pkg/apis/core/validation/validation.go:2044`). A client reading
/// `spec: Forbidden` cannot tell which source to drop.
#[test]
fn multiple_volume_sources_forbidden() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "10Gi"},
        "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"},
        "nfs": {"server": "10.0.0.1", "path": "/exports"}
    })));
    assert!(
        has(&errs, "spec.nfs", ErrorType::Forbidden),
        "got: {errs:?}"
    );
}

#[test]
fn invalid_storage_class_name_rejected() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "10Gi"},
        "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"},
        "storageClassName": "Bad_Class"
    })));
    assert!(
        has(&errs, "spec.storageClassName", ErrorType::Invalid),
        "got: {errs:?}"
    );
}

/// `field.Required(fldPath.Child("accessModes"), "")` is bare (validation.go:1979-1981),
/// and it comes before the capacity errors (:2000-2005).
#[test]
fn missing_access_modes_is_bare_and_precedes_capacity() {
    let errs = validate_persistent_volume(&pv(json!({"hostPath": {"path": "/data"}})));
    let msgs: Vec<String> = errs.iter().map(|e| e.to_string()).collect();
    assert_eq!(
        &msgs[..3],
        [
            "spec.accessModes: Required value",
            "spec.capacity: Required value",
            r#"spec.capacity: Unsupported value: null: supported values: "storage""#,
        ]
    );
}

/// `pvSpec.Capacity` is a `ResourceList`: a JSON object, quantities in canonical form
/// (validation.go:2005).
#[test]
fn unsupported_capacity_key_renders_the_resource_list() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"cpu": "1000m", "storage": "10Gi"},
        "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"}
    })));
    assert!(
        errs.iter().any(|e| e.to_string()
            == r#"spec.capacity: Unsupported value: {"cpu":"1","storage":"10Gi"}: supported values: "storage""#),
        "{errs:?}"
    );
}

/// `ValidatePersistentVolumeSpec` runs access modes, capacity, reclaim policy and
/// nodeAffinity (validation.go:1979-2039) before the volume source, so a PV that is
/// wrong in all of them reports them in that order, with the source last.
#[test]
fn reclaim_policy_and_node_affinity_precede_the_volume_source() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "1Gi"},
        "accessModes": ["ReadWriteOnce"],
        "persistentVolumeReclaimPolicy": "Bogus",
        "nodeAffinity": {}
    })));
    let fields: Vec<&str> = errs.iter().map(|e| e.field.as_str()).collect();
    let pos = |f: &str| fields.iter().position(|x| *x == f).unwrap_or(usize::MAX);
    assert!(
        pos("spec.persistentVolumeReclaimPolicy") < pos("spec.nodeAffinity.required")
            && pos("spec.nodeAffinity.required") < pos("spec"),
        "{errs:?}"
    );
}

/// An inline volume (`VolumeAttachment.inlineVolumeSpec`) rejects a non-Retain reclaim
/// policy and any nodeAffinity right after capacity (validation.go:2013-2039),
/// ahead of the volume-source checks.
#[test]
fn inline_reclaim_policy_and_node_affinity_precede_the_volume_source() {
    use kubernetes_rs_common::resources::volume::PersistentVolumeSpec;
    use kubernetes_rs_validation::field::Path;
    use kubernetes_rs_validation::persistentvolume::validate_persistent_volume_spec;
    let spec: PersistentVolumeSpec = serde_json::from_value(json!({
        "accessModes": ["ReadWriteOnce"],
        "persistentVolumeReclaimPolicy": "Delete",
        "nodeAffinity": {"required": {"nodeSelectorTerms": []}},
        "hostPath": {"path": ""}
    }))
    .unwrap();
    let errs = validate_persistent_volume_spec(&spec, "pv", true, &Path::new("spec"));
    let fields: Vec<&str> = errs.iter().map(|e| e.field.as_str()).collect();
    let pos = |f: &str| fields.iter().position(|x| *x == f).unwrap_or(usize::MAX);
    assert!(
        pos("spec.persistentVolumeReclaimPolicy") < pos("spec.nodeAffinity")
            && pos("spec.nodeAffinity") < pos("spec.hostPath.path"),
        "{errs:?}"
    );
}

/// The Local node-affinity requirement lives inside the branch that counts the Local
/// source, right after `validateLocalVolumeSource` (validation.go:2187-2198).
#[test]
fn local_affinity_requirement_follows_the_local_source_checks() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "1Gi"},
        "accessModes": ["ReadWriteOnce"],
        "local": {"path": ""}
    })));
    let fields: Vec<&str> = errs.iter().map(|e| e.field.as_str()).collect();
    let pos = |f: &str| fields.iter().position(|x| *x == f).unwrap_or(usize::MAX);
    assert!(
        pos("spec.local.path") < pos("spec.nodeAffinity"),
        "{errs:?}"
    );
    assert!(pos("spec.nodeAffinity") != usize::MAX, "{errs:?}");
}

/// A Local source that is not the first counted source only gets the "more than 1
/// volume type" error: the affinity requirement is in the `else` branch (:2188-2196).
#[test]
fn local_as_second_source_gets_no_affinity_requirement() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "1Gi"},
        "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"},
        "local": {"path": "/mnt"}
    })));
    assert!(
        errs.iter().any(|e| e.field == "spec.local"
            && e.to_string()
                .contains("may not specify more than 1 volume type")),
        "{errs:?}"
    );
    assert!(
        !errs.iter().any(|e| e.field == "spec.nodeAffinity"),
        "{errs:?}"
    );
}

/// `storageClassName` is validated before `volumeMode` (validation.go:2226-2245).
#[test]
fn storage_class_name_is_validated_before_volume_mode() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "1Gi"},
        "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"},
        "storageClassName": "Bad Name",
        "volumeMode": "Bogus"
    })));
    let fields: Vec<&str> = errs.iter().map(|e| e.field.as_str()).collect();
    let pos = |f: &str| fields.iter().position(|x| *x == f).unwrap_or(usize::MAX);
    assert!(
        pos("spec.storageClassName") < pos("spec.volumeMode")
            && pos("spec.volumeMode") != usize::MAX,
        "{errs:?}"
    );
}

// validation.go:2246-2257 (#5601).
#[test]
fn volume_attributes_class_name_empty_is_required() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
        "csi": {"driver": "d", "volumeHandle": "h"},
        "volumeAttributesClassName": ""
    })));
    assert!(
        has(&errs, "spec.volumeAttributesClassName", ErrorType::Required),
        "{errs:?}"
    );
}

#[test]
fn volume_attributes_class_name_invalid() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
        "csi": {"driver": "d", "volumeHandle": "h"},
        "volumeAttributesClassName": "Bad_Name"
    })));
    assert!(
        has(&errs, "spec.volumeAttributesClassName", ErrorType::Invalid),
        "{errs:?}"
    );
}

#[test]
fn volume_attributes_class_name_requires_csi() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"},
        "volumeAttributesClassName": "gold"
    })));
    assert!(has(&errs, "spec.csi", ErrorType::Required), "{errs:?}");
}

// validation.go:397-403: zero capacity is rejected.
#[test]
fn zero_capacity_is_not_positive() {
    let errs = validate_persistent_volume(&pv(json!({
        "capacity": {"storage": "0"}, "accessModes": ["ReadWriteOnce"],
        "hostPath": {"path": "/data"}
    })));
    assert!(
        has(&errs, "spec.capacity[storage]", ErrorType::Invalid),
        "{errs:?}"
    );
}

/// `validatePvNodeAffinity` (validation.go:9274-9309); cases from upstream
/// `TestValidatePersistentVolumeAffinityUpdate`'s table.
fn affinity_update_errs(old_key: &str, new_key: &str) -> Vec<String> {
    let pv = |key: &str| -> kubernetes_rs_common::resources::volume::PersistentVolume {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolume",
            "metadata": {"name": "pv", "resourceVersion": "1"},
            "spec": {
                "capacity": {"storage": "1Gi"},
                "accessModes": ["ReadWriteOnce"],
                "hostPath": {"path": "/data"},
                "nodeAffinity": {"required": {"nodeSelectorTerms": [
                    {"matchExpressions": [{"key": key, "operator": "In", "values": ["bar"]}]}
                ]}}
            }
        }))
        .expect("must decode")
    };
    kubernetes_rs_validation::persistentvolume::validate_persistent_volume_update(
        &pv(new_key),
        &pv(old_key),
    )
    .iter()
    .map(|e| e.to_string())
    .filter(|e| e.starts_with("nodeAffinity: "))
    .collect()
}

const BETA_TO_GA: [(&str, &str); 5] = [
    (
        "failure-domain.beta.kubernetes.io/zone",
        "topology.kubernetes.io/zone",
    ),
    (
        "failure-domain.beta.kubernetes.io/region",
        "topology.kubernetes.io/region",
    ),
    ("beta.kubernetes.io/os", "kubernetes.io/os"),
    ("beta.kubernetes.io/arch", "kubernetes.io/arch"),
    (
        "beta.kubernetes.io/instance-type",
        "node.kubernetes.io/instance-type",
    ),
];

#[test]
fn node_affinity_may_move_from_a_beta_label_to_its_ga_label() {
    for (beta, ga) in BETA_TO_GA {
        assert!(affinity_update_errs(beta, ga).is_empty(), "{beta} -> {ga}");
    }
}

#[test]
fn other_node_affinity_key_changes_are_refused() {
    for (beta, ga) in BETA_TO_GA {
        for (old, new) in [(ga, beta), (beta, "foo")] {
            let errs = affinity_update_errs(old, new);
            assert_eq!(errs.len(), 1, "{old} -> {new}: {errs:?}");
            assert!(
                errs[0].ends_with("field is immutable, except for updating from beta label to GA"),
                "{errs:?}"
            );
        }
    }
}
