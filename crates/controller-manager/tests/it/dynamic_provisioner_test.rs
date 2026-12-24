// Integration tests for Dynamic Provisioner Controller
// Note: These tests use in-memory storage for fast, isolated testing

use kubernetes_rs_common::resources::volume::*;
use kubernetes_rs_common::resources::Event;
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_controller_manager::controllers::dynamic_provisioner::DynamicProvisionerController;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::time::{sleep, Duration};

async fn setup_test() -> Arc<MemoryStorage> {
    Arc::new(MemoryStorage::new())
}

#[tokio::test]
async fn test_skips_pvc_without_storageclass() {
    let storage = setup_test().await;

    // Create PVC without storageClassName
    let mut requests = HashMap::new();
    requests.insert("storage".to_string(), "5Gi".to_string());

    let pvc = PersistentVolumeClaim {
        type_meta: TypeMeta {
            kind: "PersistentVolumeClaim".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: {
            let mut meta = ObjectMeta::new("no-sc-pvc");
            meta.namespace = Some("default".to_string());
            meta.uid = uuid::Uuid::new_v4().to_string();
            meta
        },
        spec: PersistentVolumeClaimSpec {
            access_modes: Some(vec![PersistentVolumeAccessMode::ReadWriteOnce]),
            resources: ResourceRequirements {
                limits: None,
                requests: Some(requests),
            },
            volume_name: None,
            storage_class_name: None, // No storage class
            volume_mode: Some(PersistentVolumeMode::Filesystem),
            selector: None,
            data_source: None,
            data_source_ref: None,
            volume_attributes_class_name: None,
        },
        status: Some(PersistentVolumeClaimStatus {
            allocated_resources: None,
            allocated_resource_statuses: None,
            resize_status: None,
            phase: PersistentVolumeClaimPhase::Pending,
            access_modes: None,
            capacity: None,
            conditions: None,
            current_volume_attributes_class_name: None,
            modify_volume_status: None,
        }),
    };

    let pvc_key = build_key("persistentvolumeclaims", Some("default"), "no-sc-pvc");
    storage.create(&pvc_key, &pvc).await.unwrap();

    // Run provisioner
    let controller = DynamicProvisionerController::new(storage.clone());
    controller.reconcile_all().await.unwrap();
    sleep(Duration::from_millis(500)).await;

    // Verify no PV was created
    let pv_name = "pvc-default-no-sc-pvc";
    let pv_key = build_key("persistentvolumes", None, pv_name);
    let pv: Result<PersistentVolume, _> = storage.get(&pv_key).await;

    assert!(
        pv.is_err(),
        "PV should not be created for PVC without storage class"
    );
}

#[tokio::test]
async fn test_skips_already_bound_pvcs() {
    let storage = setup_test().await;

    // Create StorageClass
    let sc = StorageClass {
        type_meta: TypeMeta {
            kind: "StorageClass".to_string(),
            api_version: "storage.k8s.io/v1".to_string(),
        },
        metadata: ObjectMeta::new("fast"),
        provisioner: "kubernetes-rs.io/hostpath".to_string(),
        parameters: None,
        reclaim_policy: Some(PersistentVolumeReclaimPolicy::Delete),
        volume_binding_mode: Some(VolumeBindingMode::Immediate),
        allowed_topologies: None,
        allow_volume_expansion: None,
        mount_options: None,
    };

    let sc_key = build_key("storageclasses", None, "fast");
    storage.create(&sc_key, &sc).await.unwrap();

    // Create already bound PVC
    let mut requests = HashMap::new();
    requests.insert("storage".to_string(), "5Gi".to_string());

    let pvc = PersistentVolumeClaim {
        type_meta: TypeMeta {
            kind: "PersistentVolumeClaim".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: {
            let mut meta = ObjectMeta::new("bound-pvc");
            meta.namespace = Some("default".to_string());
            meta.uid = uuid::Uuid::new_v4().to_string();
            meta
        },
        spec: PersistentVolumeClaimSpec {
            access_modes: Some(vec![PersistentVolumeAccessMode::ReadWriteOnce]),
            resources: ResourceRequirements {
                limits: None,
                requests: Some(requests),
            },
            volume_name: Some("existing-pv".to_string()), // Already bound
            storage_class_name: Some("fast".to_string()),
            volume_mode: Some(PersistentVolumeMode::Filesystem),
            selector: None,
            data_source: None,
            data_source_ref: None,
            volume_attributes_class_name: None,
        },
        status: Some(PersistentVolumeClaimStatus {
            allocated_resources: None,
            allocated_resource_statuses: None,
            resize_status: None,
            phase: PersistentVolumeClaimPhase::Bound,
            access_modes: Some(vec![PersistentVolumeAccessMode::ReadWriteOnce]),
            capacity: Some({
                let mut cap = HashMap::new();
                cap.insert("storage".to_string(), "5Gi".to_string());
                cap
            }),
            conditions: None,
            current_volume_attributes_class_name: None,
            modify_volume_status: None,
        }),
    };

    let pvc_key = build_key("persistentvolumeclaims", Some("default"), "bound-pvc");
    storage.create(&pvc_key, &pvc).await.unwrap();

    // Count existing PVs before provisioning
    let pvs_before: Vec<PersistentVolume> = storage
        .list("/registry/persistentvolumes/")
        .await
        .unwrap_or_default();
    let count_before = pvs_before.len();

    // Run provisioner
    let controller = DynamicProvisionerController::new(storage.clone());
    controller.reconcile_all().await.unwrap();
    sleep(Duration::from_millis(500)).await;

    // Verify no new PV was created
    let pvs_after: Vec<PersistentVolume> = storage
        .list("/registry/persistentvolumes/")
        .await
        .unwrap_or_default();
    let count_after = pvs_after.len();

    assert_eq!(
        count_after, count_before,
        "No new PV should be created for already bound PVC"
    );
}

/// `findProvisionablePlugin` (pv_controller.go:1941-1947): there is no in-tree
/// provisioner, so a class outside `kubernetes.io/` belongs to an external one.
/// The claim is annotated for it and no PV is created here.
#[tokio::test]
async fn external_provisioner_gets_the_claim_and_no_pv_is_created() {
    for provisioner in ["rancher.io/local-path", "kubernetes-rs.io/hostpath"] {
        let storage = setup_test().await;
        seed_class_and_claim(&storage, provisioner).await;

        DynamicProvisionerController::new(storage.clone())
            .reconcile_all()
            .await
            .unwrap();

        let claim: PersistentVolumeClaim = storage.get(&claim_key()).await.unwrap();
        let annotations = claim.metadata.annotations.unwrap();
        assert_eq!(
            annotations
                .get("volume.kubernetes.io/storage-provisioner")
                .map(String::as_str),
            Some(provisioner)
        );
        let volumes: Vec<PersistentVolume> =
            storage.list("/registry/persistentvolumes/").await.unwrap();
        assert!(volumes.is_empty(), "{provisioner} created {volumes:?}");
    }
}

/// `provisionClaimOperationExternal` failing to save the claim counts as a
/// failed provision operation (pv_controller.go:1841-1846, `:1604-1608`).
#[tokio::test]
async fn a_claim_that_cannot_be_annotated_counts_an_operation_error() {
    let storage = setup_test().await;
    seed_class_and_claim(&storage, "example.com/unsaved").await;
    storage.inject_conflicts(1);

    let _ = DynamicProvisionerController::new(storage.clone())
        .reconcile_all()
        .await;

    let labels = std::collections::HashMap::from([
        ("operation_name", "provision"),
        ("plugin_name", "example.com/unsaved"),
    ]);
    let families = prometheus::gather();
    let errors = families
        .iter()
        .find(|f| f.name() == "volume_operation_total_errors")
        .expect("metric registered")
        .get_metric()
        .iter()
        .find(|m| {
            m.get_label()
                .iter()
                .all(|l| labels.get(l.name()) == Some(&l.value()))
        })
        .expect("series for the provisioner");
    assert_eq!(errors.get_counter().value(), 1.0);
}

/// `provisionClaim` (pv_controller.go:1583-1591): an unknown `kubernetes.io/`
/// plugin is reported on the claim as `ProvisioningFailed`.
#[tokio::test]
async fn unknown_in_tree_plugin_records_provisioning_failed() {
    let storage = setup_test().await;
    seed_class_and_claim(&storage, "kubernetes.io/hostpath").await;

    DynamicProvisionerController::new(storage.clone())
        .reconcile_all()
        .await
        .unwrap();

    let events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
    assert!(
        events.iter().any(|e| e.reason == "ProvisioningFailed"
            && e.message
                .contains("no volume plugin matched name: kubernetes.io/hostpath")),
        "{events:?}"
    );
}

fn claim_key() -> String {
    build_key("persistentvolumeclaims", Some("default"), "test-pvc")
}

async fn seed_class_and_claim(storage: &MemoryStorage, provisioner: &str) {
    let class: StorageClass = serde_json::from_value(serde_json::json!({
        "apiVersion": "storage.k8s.io/v1",
        "kind": "StorageClass",
        "metadata": {"name": "fast"},
        "provisioner": provisioner,
    }))
    .unwrap();
    storage
        .create(&build_key("storageclasses", None, "fast"), &class)
        .await
        .unwrap();
    let claim: PersistentVolumeClaim = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {"name": "test-pvc", "namespace": "default", "uid": "claim-uid"},
        "spec": {
            "accessModes": ["ReadWriteOnce"],
            "storageClassName": "fast",
            "resources": {"requests": {"storage": "5Gi"}},
        },
    }))
    .unwrap();
    storage.create(&claim_key(), &claim).await.unwrap();
}

/// `findProvisionablePlugin` (pv_controller.go:1936-1940) takes the external
/// path for a CSI-migrated plugin, and `provisionClaimOperationExternal`
/// annotates the claim with the CSI driver name.
#[tokio::test]
async fn migrated_in_tree_provisioner_is_handed_to_its_csi_driver() {
    for (in_tree, csi) in [
        ("kubernetes.io/aws-ebs", "ebs.csi.aws.com"),
        ("kubernetes.io/gce-pd", "pd.csi.storage.gke.io"),
        ("kubernetes.io/azure-disk", "disk.csi.azure.com"),
        ("kubernetes.io/azure-file", "file.csi.azure.com"),
        ("kubernetes.io/cinder", "cinder.csi.openstack.org"),
        ("kubernetes.io/vsphere-volume", "csi.vsphere.vmware.com"),
        ("kubernetes.io/portworx-volume", "pxd.portworx.com"),
    ] {
        let storage = setup_test().await;
        seed_class_and_claim(&storage, in_tree).await;

        DynamicProvisionerController::new(storage.clone())
            .reconcile_all()
            .await
            .unwrap();

        let claim: PersistentVolumeClaim = storage.get(&claim_key()).await.unwrap();
        let annotations = claim.metadata.annotations.unwrap_or_default();
        for key in [
            "volume.kubernetes.io/storage-provisioner",
            "volume.beta.kubernetes.io/storage-provisioner",
        ] {
            assert_eq!(
                annotations.get(key).map(String::as_str),
                Some(csi),
                "{in_tree}: {key}"
            );
        }
        let volumes: Vec<PersistentVolume> =
            storage.list("/registry/persistentvolumes/").await.unwrap();
        assert!(volumes.is_empty(), "{in_tree} created {volumes:?}");
    }
}

/// `setClaimProvisioner` (pv_controller_base.go:638-661) runs
/// `updateMigrationAnnotations` after writing the provisioner name. A CSI
/// driver name is not a migrated in-tree plugin, so a stale `migrated-to` is
/// removed and none is added.
#[tokio::test]
async fn claim_provisioner_update_drops_a_stale_migrated_to_annotation() {
    for provisioner in ["kubernetes.io/aws-ebs", "rancher.io/local-path"] {
        let storage = setup_test().await;
        seed_class_and_claim(&storage, provisioner).await;
        let mut claim: PersistentVolumeClaim = storage.get(&claim_key()).await.unwrap();
        claim
            .metadata
            .annotations
            .get_or_insert_with(Default::default)
            .insert(
                "pv.kubernetes.io/migrated-to".to_string(),
                "stale.example.com".to_string(),
            );
        storage.update(&claim_key(), &claim).await.unwrap();

        DynamicProvisionerController::new(storage.clone())
            .reconcile_all()
            .await
            .unwrap();

        let claim: PersistentVolumeClaim = storage.get(&claim_key()).await.unwrap();
        let annotations = claim.metadata.annotations.unwrap_or_default();
        assert!(annotations.contains_key("volume.kubernetes.io/storage-provisioner"));
        assert_eq!(
            annotations.get("pv.kubernetes.io/migrated-to"),
            None,
            "{provisioner}"
        );
    }
}
