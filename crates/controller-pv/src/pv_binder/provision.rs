//! In-tree provisioning of the PV controller: `provisionClaim` and
//! `provisionClaimOperation` (`pkg/controller/volume/persistentvolume/
//! pv_controller.go`) with the one in-tree provisioner, the hostPath plugin
//! (`pkg/volume/hostpath/host_path.go`). External provisioners are handled by
//! the dynamic-provisioner controller.

use super::*;
use kubernetes_rs_common::resources::volume::HostPathVolumeSource;
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_kubelet_core::go_selinux;
use std::collections::HashMap;

/// `hostPathPluginName` (`host_path.go:77`).
pub const HOST_PATH_PLUGIN_NAME: &str = "kubernetes.io/host-path";
/// `util.VolumeDynamicallyCreatedByKey` (`pkg/volume/util/util.go:66`).
const VOLUME_DYNAMICALLY_CREATED_BY: &str = "kubernetes.io/createdby";
/// `createProvisionedPVRetryCount` (`pv_controller.go:124`).
const CREATE_PV_RETRY_COUNT: u32 = 5;
/// `createProvisionedPVInterval` (`pv_controller.go:127`).
const CREATE_PV_INTERVAL: Duration = Duration::from_secs(10);

/// `hostPathProvisioner.Provision` (`host_path.go:302-345`): "simply creates a
/// local /tmp/%/%s directory as a new PersistentVolume". Development and
/// testing only; it does not work in a multi-node cluster.
async fn host_path_provision(
    pv_name: &str,
    reclaim_policy: PersistentVolumeReclaimPolicy,
    pvc: &PersistentVolumeClaim,
) -> std::result::Result<PersistentVolume, String> {
    if pvc.spec.volume_mode == Some(PersistentVolumeMode::Block) {
        return Err(format!(
            "{HOST_PATH_PLUGIN_NAME} does not support block volume provisioning"
        ));
    }
    let path = format!("/tmp/hostpath_pv/{}", uuid::Uuid::new_v4());
    let capacity = pvc
        .spec
        .resources
        .requests
        .as_ref()
        .and_then(|r| r.get("storage"))
        .cloned()
        .unwrap_or_else(|| "0".to_string());
    // "if len(r.options.PVC.Spec.AccessModes) == 0" the plugin's
    // `GetAccessModes` (`host_path.go:123-127`) apply.
    let access_modes = match pvc.spec.access_modes.as_ref() {
        Some(modes) if !modes.is_empty() => modes.clone(),
        _ => vec![PersistentVolumeAccessMode::ReadWriteOnce],
    };
    let mut metadata = ObjectMeta::new(pv_name);
    metadata.annotations = Some(HashMap::from([(
        VOLUME_DYNAMICALLY_CREATED_BY.to_string(),
        "hostpath-dynamic-provisioner".to_string(),
    )]));
    let pv = PersistentVolume {
        type_meta: TypeMeta {
            kind: "PersistentVolume".to_string(),
            api_version: "v1".to_string(),
        },
        metadata,
        spec: PersistentVolumeSpec {
            persistent_volume_reclaim_policy: Some(reclaim_policy),
            access_modes,
            capacity: HashMap::from([("storage".to_string(), capacity)]),
            host_path: Some(HostPathVolumeSource {
                path: path.clone(),
                r#type: None,
            }),
            ..Default::default()
        },
        status: None,
    };

    tokio::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o750)
        .create(&path)
        .await
        .map_err(|e| format!("mkdir {path}: {e}"))?;
    if go_selinux::get_enabled() {
        go_selinux::set_file_label(&path, go_selinux::KUBELET_CONTAINERS_SHARED_SELINUX_LABEL)
            .map_err(|e| format!("failed to set selinux label for {path:?}: {e}"))?;
    }
    Ok(pv)
}

impl<S: Storage + 'static> PVBinderController<S> {
    /// `provisionClaim` (`pv_controller.go:1574-1610`) for a class of an
    /// in-tree plugin. Other provisioners are left to the dynamic-provisioner
    /// controller.
    pub(super) async fn provision_claim(
        &self,
        pvc: &PersistentVolumeClaim,
        class_name: &str,
    ) -> Result<()> {
        // `:1575-1577`.
        if !self.enable_dynamic_provisioning {
            return Ok(());
        }
        let key = build_key("storageclasses", None, class_name);
        let class: StorageClass = match self.storage.get(&key).await {
            Ok(class) => class,
            // `findProvisionablePlugin` returns the lister's error, which
            // `provisionClaim` records (`:1583-1591`).
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                let msg = format!("storageclass.storage.k8s.io {class_name:?} not found");
                self.warn(object_ref_for_pvc(pvc), "ProvisioningFailed", &msg)
                    .await;
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };
        // `:1596-1597`.
        let claim_key = format!(
            "{}/{}",
            pvc.metadata.namespace.as_deref().unwrap_or_default(),
            pvc.metadata.name
        );
        let plugin = if class.provisioner == HOST_PATH_PLUGIN_NAME {
            HOST_PATH_PLUGIN_NAME.to_string()
        } else {
            super::external_provisioner_name(&class.provisioner)
        };
        self.operation_timestamps
            .add_if_not_exist(&claim_key, &plugin, "provision");
        if class.provisioner != HOST_PATH_PLUGIN_NAME {
            return Ok(());
        }
        let name = format!(
            "provision-{}/{}[{}]",
            pvc.metadata.namespace.as_deref().unwrap_or_default(),
            pvc.metadata.name,
            pvc.metadata.uid
        );
        let ctrl = self.operation_handle();
        let claim = pvc.clone();
        self.schedule_operation(name, async move {
            if let Err(e) = ctrl.provision_claim_operation(claim, class).await {
                ctrl.operation_timestamps.record(&claim_key, true);
                error!("provisionClaimOperation failed: {e}");
            }
        });
        Ok(())
    }

    /// `provisionClaimOperation` (`pv_controller.go:1614-1818`).
    async fn provision_claim_operation(
        &self,
        claim: PersistentVolumeClaim,
        class: StorageClass,
    ) -> Result<()> {
        let claim_class = class_of(
            claim.spec.storage_class_name.as_deref(),
            claim.metadata.annotations.as_ref(),
        )
        .to_string();
        if claim.spec.data_source.is_some() {
            let msg = format!(
                "plugin {HOST_PATH_PLUGIN_NAME:?} is not a CSI plugin. Only CSI plugin can provision a claim with a datasource"
            );
            self.warn(object_ref_for_pvc(&claim), "ProvisioningFailed", &msg)
                .await;
            anyhow::bail!(msg);
        }

        // "Add provisioner annotation to be consistent with external
        // provisioner workflow".
        let claim = self
            .set_claim_provisioner(claim, &class.provisioner)
            .await?;

        // `getProvisionedVolumeNameForClaim` (`:1890-1892`).
        let pv_name = format!("pvc-{}", claim.metadata.uid);
        if self.get_volume(&pv_name).await?.is_some() {
            return Ok(());
        }

        // "Refuse to provision if the plugin doesn't support mount options"
        // (the hostPath `SupportsMountOption` is false).
        if let Some(options) = class.mount_options.as_ref().filter(|o| !o.is_empty()) {
            let msg = format!(
                "Mount options are not supported by the provisioner but StorageClass {:?} has mount options [{}]",
                class.metadata.name,
                options.join(" ")
            );
            self.warn(object_ref_for_pvc(&claim), "ProvisioningFailed", &msg)
                .await;
            anyhow::bail!(msg);
        }

        // `hostPathPlugin.NewProvisioner` (`host_path.go:205-210`).
        if !self.recycler_config.host_path.provisioning_enabled {
            let msg = format!(
                "Failed to create provisioner: provisioning in volume plugin {HOST_PATH_PLUGIN_NAME:?} is disabled"
            );
            self.warn(object_ref_for_pvc(&claim), "ProvisioningFailed", &msg)
                .await;
            anyhow::bail!(msg);
        }

        if let Some(node) = claim
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get(ANN_SELECTED_NODE))
        {
            if let Err(e) = self
                .storage
                .get::<Node>(&build_key("nodes", None, node))
                .await
            {
                let msg = format!("Failed to get target node: {e}");
                self.warn(object_ref_for_pvc(&claim), "ProvisioningFailed", &msg)
                    .await;
                anyhow::bail!(msg);
            }
        }

        // The API server defaults `reclaimPolicy` to `Delete`
        // (`SetDefaults_StorageClass`).
        let reclaim_policy = class
            .reclaim_policy
            .clone()
            .unwrap_or(PersistentVolumeReclaimPolicy::Delete);
        let mut volume = match host_path_provision(&pv_name, reclaim_policy, &claim).await {
            Ok(volume) => volume,
            Err(e) => {
                self.reschedule_provisioning(claim.clone()).await;
                let msg = format!(
                    "Failed to provision volume with StorageClass {:?}: {e}",
                    class.metadata.name
                );
                self.warn(object_ref_for_pvc(&claim), "ProvisioningFailed", &msg)
                    .await;
                anyhow::bail!(msg);
            }
        };

        // "Bind it to the claim".
        volume.spec.claim_ref = Some(object_ref_for_pvc(&claim));
        volume.status = Some(PersistentVolumeStatus {
            phase: PersistentVolumePhase::Bound,
            message: None,
            reason: None,
            last_phase_transition_time: None,
        });
        volume.spec.storage_class_name = Some(claim_class);
        let annotations = volume.metadata.annotations.get_or_insert_with(HashMap::new);
        annotations.insert(ANN_BOUND_BY_CONTROLLER.to_string(), "yes".to_string());
        annotations.insert(
            ANN_DYNAMICALLY_PROVISIONED.to_string(),
            HOST_PATH_PLUGIN_NAME.to_string(),
        );
        if volume.spec.persistent_volume_reclaim_policy
            == Some(PersistentVolumeReclaimPolicy::Delete)
        {
            volume.metadata.finalizers =
                Some(vec![IN_TREE_PV_DELETION_PROTECTION_FINALIZER.to_string()]);
        }

        self.save_provisioned_volume(&claim, volume).await;
        Ok(())
    }

    /// The create-with-retries and cleanup tail of `provisionClaimOperation`
    /// (`pv_controller.go:1749-1817`).
    async fn save_provisioned_volume(
        &self,
        claim: &PersistentVolumeClaim,
        volume: PersistentVolume,
    ) {
        let claim_key = format!(
            "{}/{}",
            claim.metadata.namespace.as_deref().unwrap_or_default(),
            claim.metadata.name
        );
        let key = build_key("persistentvolumes", None, &volume.metadata.name);
        let mut failure = None;
        for attempt in 1..=CREATE_PV_RETRY_COUNT {
            match self.storage.create(&key, &volume).await {
                Ok(_) | Err(kubernetes_rs_common::Error::AlreadyExists(_)) => {
                    failure = None;
                    break;
                }
                Err(e) => failure = Some(e),
            }
            if attempt < CREATE_PV_RETRY_COUNT {
                time::sleep(CREATE_PV_INTERVAL).await;
            }
        }

        let Some(e) = failure else {
            let msg = format!(
                "Successfully provisioned volume {} using {HOST_PATH_PLUGIN_NAME}",
                volume.metadata.name
            );
            self.event(object_ref_for_pvc(claim), "ProvisioningSucceeded", &msg)
                .await;
            return;
        };
        // "Now we have a storage asset outside of Kubernetes, but we don't
        // have appropriate PV object for it."
        let msg = format!(
            "Error creating provisioned PV object for claim {claim_key}: {e}. Deleting the volume."
        );
        self.warn(object_ref_for_pvc(claim), "ProvisioningFailed", &msg)
            .await;
        let Some(host_path) = volume.spec.host_path.as_ref() else {
            return;
        };
        let mut delete_error = None;
        for attempt in 1..=CREATE_PV_RETRY_COUNT {
            match host_path_delete(&host_path.path).await {
                Ok(()) => return,
                Err(e) => delete_error = Some(e),
            }
            if attempt < CREATE_PV_RETRY_COUNT {
                time::sleep(CREATE_PV_INTERVAL).await;
            }
        }
        if let Some(e) = delete_error {
            let msg = format!(
                "Error cleaning provisioned volume for claim {claim_key}: {e}. Please delete manually."
            );
            self.warn(object_ref_for_pvc(claim), "ProvisioningCleanupFailed", &msg)
                .await;
        }
    }

    /// `setClaimProvisioner` (`pv_controller_base.go:636-665`).
    async fn set_claim_provisioner(
        &self,
        mut claim: PersistentVolumeClaim,
        provisioner: &str,
    ) -> Result<PersistentVolumeClaim> {
        let annotations = claim.metadata.annotations.get_or_insert_with(HashMap::new);
        if annotations.get(ANN_STORAGE_PROVISIONER).map(String::as_str) == Some(provisioner) {
            return Ok(claim);
        }
        annotations.insert(
            ANN_BETA_STORAGE_PROVISIONER.to_string(),
            provisioner.to_string(),
        );
        annotations.insert(ANN_STORAGE_PROVISIONER.to_string(), provisioner.to_string());
        update_migration_annotations(Some(annotations), true);
        let key = build_key(
            "persistentvolumeclaims",
            claim.metadata.namespace.as_deref(),
            &claim.metadata.name,
        );
        Ok(self.storage.update(&key, &claim).await?)
    }

    /// `rescheduleProvisioning` (`pv_controller.go:1865-1888`): "signal back
    /// to the scheduler to retry dynamic provisioning by removing the
    /// AnnSelectedNode annotation".
    async fn reschedule_provisioning(&self, mut claim: PersistentVolumeClaim) {
        let removed = claim
            .metadata
            .annotations
            .as_mut()
            .and_then(|a| a.remove(ANN_SELECTED_NODE));
        if removed.is_none() {
            return;
        }
        let key = build_key(
            "persistentvolumeclaims",
            claim.metadata.namespace.as_deref(),
            &claim.metadata.name,
        );
        if let Err(e) = self.storage.update(&key, &claim).await {
            debug!("Failed to delete annotation {ANN_SELECTED_NODE}: {e}");
        }
    }
}
