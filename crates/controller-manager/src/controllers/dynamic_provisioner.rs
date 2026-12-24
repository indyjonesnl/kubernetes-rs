use crate::controllers::pv_binder::HOST_PATH_PLUGIN_NAME;
use anyhow::{Context, Result};
use kubernetes_rs_common::csi_migration::{update_migration_annotations, PluginManager};
use kubernetes_rs_common::resources::service_account::ObjectReference;
use kubernetes_rs_common::resources::{
    EventSource, EventType, PersistentVolumeClaim, StorageClass,
};
use kubernetes_rs_storage::{build_key, extract_key, EventRecorder, Storage, WorkQueue};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time;
use tracing::{debug, error, info, warn};

pub struct DynamicProvisionerController<S: Storage> {
    storage: Arc<S>,
    recorder: EventRecorder<S>,
}

impl<S: Storage + 'static> DynamicProvisionerController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            recorder: EventRecorder::new(Arc::clone(&storage)),
            storage,
        }
    }

    /// `ctrl.eventRecorder.Event(claim, v1.EventTypeWarning,
    /// events.ProvisioningFailed, strerr)` (pv_controller.go:1632).
    async fn record_provisioning_failed(&self, pvc: &PersistentVolumeClaim, msg: &str) {
        let involved = ObjectReference {
            kind: Some("PersistentVolumeClaim".to_string()),
            namespace: pvc.metadata.namespace.clone(),
            name: Some(pvc.metadata.name.clone()),
            uid: Some(pvc.metadata.uid.clone()),
            api_version: Some("v1".to_string()),
            ..Default::default()
        };
        let source = EventSource {
            component: "persistentvolume-controller".to_string(),
            host: None,
        };
        if let Err(e) = self
            .recorder
            .event(
                &involved,
                &source,
                EventType::Warning,
                "ProvisioningFailed",
                msg,
            )
            .await
        {
            warn!("failed to record ProvisioningFailed event: {e}");
        }
    }

    /// `provisionClaimOperationExternal` (`pv_controller.go:1822-1861`) with
    /// `setClaimProvisioner` (`pv_controller_base.go:638-661`): "Add
    /// provisioner annotation so external provisioners know when to start",
    /// then report `ExternalProvisioning` and wait for the external
    /// provisioner, which for a CSI-migrated plugin is its CSI driver.
    async fn provision_claim_external(
        &self,
        pvc: &PersistentVolumeClaim,
        provisioner: &str,
    ) -> Result<()> {
        let namespace = pvc.metadata.namespace.as_deref().unwrap_or("default");
        let involved = ObjectReference {
            kind: Some("PersistentVolumeClaim".to_string()),
            namespace: Some(namespace.to_string()),
            name: Some(pvc.metadata.name.clone()),
            uid: Some(pvc.metadata.uid.clone()),
            api_version: Some("v1".to_string()),
            resource_version: pvc.metadata.resource_version.clone(),
            field_path: None,
        };
        let source = EventSource {
            component: "persistentvolume-controller".to_string(),
            host: None,
        };
        // pv_controller.go:1830-1841: "update the provisioner name to use the
        // migrated CSI plugin name".
        let manager = PluginManager::new();
        let csi_name;
        let provisioner = if manager.is_migration_enabled_for_plugin(provisioner) {
            match manager
                .translator
                .get_csi_name_from_in_tree_name(provisioner)
            {
                Ok(name) => {
                    csi_name = name;
                    csi_name.as_str()
                }
                Err(e) => {
                    // `getProvisionerName` is "N/A" when the translation
                    // fails (pv_controller.go:2029-2035).
                    crate::controllers::pv_binder::metrics::VOLUME_OPERATION_ERRORS
                        .with_label_values(&["N/A", "provision"])
                        .inc();
                    let msg =
                        format!("error getting CSI name for In tree plugin {provisioner}: {e}");
                    self.record_provisioning_failed(pvc, &msg).await;
                    return Ok(());
                }
            }
        } else {
            provisioner
        };
        let already_set = pvc
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get("volume.kubernetes.io/storage-provisioner"))
            .is_some_and(|v| v == provisioner);
        if !already_set {
            let mut claim = pvc.clone();
            let ann = claim.metadata.annotations.get_or_insert_with(HashMap::new);
            ann.insert(
                "volume.beta.kubernetes.io/storage-provisioner".to_string(),
                provisioner.to_string(),
            );
            ann.insert(
                "volume.kubernetes.io/storage-provisioner".to_string(),
                provisioner.to_string(),
            );
            update_migration_annotations(&manager, ann, true);
            let key = build_key(
                "persistentvolumeclaims",
                Some(namespace),
                &pvc.metadata.name,
            );
            if let Err(e) = self.storage.update(&key, &claim).await {
                // `provisionClaim` records the error of this operation
                // (pv_controller.go:1604-1608).
                crate::controllers::pv_binder::metrics::VOLUME_OPERATION_ERRORS
                    .with_label_values(&[provisioner, "provision"])
                    .inc();
                let msg = format!("Error saving claim: {e}");
                let _ = self
                    .recorder
                    .event(
                        &involved,
                        &source,
                        EventType::Warning,
                        "ProvisioningFailed",
                        &msg,
                    )
                    .await;
                return Err(e.into());
            }
        }
        let msg = format!(
            "Waiting for a volume to be created either by the external provisioner '{provisioner}' \
             or manually by the system administrator. If volume creation is delayed, please verify that \
             the provisioner is running and correctly registered."
        );
        if let Err(e) = self
            .recorder
            .event(
                &involved,
                &source,
                EventType::Normal,
                "ExternalProvisioning",
                &msg,
            )
            .await
        {
            warn!("Failed to record ExternalProvisioning event: {e}");
        }
        Ok(())
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        use futures::StreamExt;

        info!("Starting Dynamic Provisioner Controller");

        let queue = WorkQueue::new();

        // ONE worker, by upstream design (#2517): provisioning runs inside the PV
        // controller's `claimWorker`, which "must run only once" and is launched
        // a single time (pkg/controller/volume/persistentvolume/pv_controller_base.go:331,
        // doc at :553-555).
        let worker_queue = queue.clone();
        let worker_self = Arc::clone(&self);
        tokio::spawn(async move {
            worker_self.worker(worker_queue).await;
        });

        loop {
            self.enqueue_all(&queue).await;

            let prefix = kubernetes_rs_storage::build_prefix("persistentvolumeclaims", None);
            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    error!("Failed to establish watch: {}, retrying", e);
                    time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            let mut resync = tokio::time::interval(std::time::Duration::from_secs(30));
            resync.tick().await;

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                queue.add(key).await;
                            }
                            Some(Err(e)) => {
                                warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = resync.tick() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
        }
    }
    async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let parts: Vec<&str> = key.splitn(3, '/').collect();
            let (ns, name) = match parts.len() {
                3 => (parts[1], parts[2]),
                _ => {
                    queue.done(&key).await;
                    continue;
                }
            };
            let storage_key = build_key("persistentvolumeclaims", Some(ns), name);
            match self
                .storage
                .get::<PersistentVolumeClaim>(&storage_key)
                .await
            {
                Ok(pvc) => {
                    // Only process unbound PVCs with a storage class
                    if pvc.spec.volume_name.is_none() && pvc.spec.storage_class_name.is_some() {
                        match self.provision_volume(&pvc).await {
                            Ok(()) => queue.forget(&key).await,
                            Err(e) => {
                                error!("Failed to provision volume for {}: {}", key, e);
                                queue.requeue_rate_limited(key.clone()).await;
                            }
                        }
                    } else {
                        queue.forget(&key).await;
                    }
                }
                Err(_) => {
                    queue.forget(&key).await;
                }
            }
            queue.done(&key).await;
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self
            .storage
            .list::<PersistentVolumeClaim>("/registry/persistentvolumeclaims/")
            .await
        {
            Ok(items) => {
                for item in &items {
                    let ns = item.metadata.namespace.as_deref().unwrap_or("");
                    let key = format!("persistentvolumeclaims/{}/{}", ns, item.metadata.name);
                    queue.add(key).await;
                }
            }
            Err(e) => {
                error!("Failed to list persistentvolumeclaims for enqueue: {}", e);
            }
        }
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        // Get all PVCs
        let pvcs: Vec<PersistentVolumeClaim> = self
            .storage
            .list("/registry/persistentvolumeclaims/")
            .await?;

        for pvc in pvcs {
            // Only process unbound PVCs with a storage class
            if pvc.spec.volume_name.is_none() && pvc.spec.storage_class_name.is_some() {
                if let Err(e) = self.provision_volume(&pvc).await {
                    error!(
                        "Failed to provision volume for PVC {}/{}: {}",
                        pvc.metadata.namespace.as_deref().unwrap_or("default"),
                        pvc.metadata.name,
                        e
                    );
                }
            }
        }

        Ok(())
    }

    async fn provision_volume(&self, pvc: &PersistentVolumeClaim) -> Result<()> {
        let pvc_name = &pvc.metadata.name;
        let namespace = pvc.metadata.namespace.as_deref().unwrap_or("default");

        let storage_class_name = pvc
            .spec
            .storage_class_name
            .as_ref()
            .context("PVC has no storage class name")?;

        debug!(
            "Attempting to dynamically provision volume for PVC {}/{} using StorageClass {}",
            namespace, pvc_name, storage_class_name
        );

        // Get the StorageClass
        let sc_key = build_key("storageclasses", None, storage_class_name);
        let storage_class: StorageClass = self
            .storage
            .get(&sc_key)
            .await
            .with_context(|| format!("StorageClass {} not found", storage_class_name))?;

        // `findProvisionablePlugin` (pv_controller.go:1936-1947): a CSI-migrated
        // plugin does "not depend on in-tree plugin", and there is no in-tree
        // provisioner, so a class outside `kubernetes.io/` belongs to an external
        // one ("External provisioner is requested, do not report error").
        if PluginManager::new().is_migration_enabled_for_plugin(&storage_class.provisioner)
            || !storage_class.provisioner.starts_with("kubernetes.io/")
        {
            return self
                .provision_claim_external(pvc, &storage_class.provisioner)
                .await;
        }
        // The in-tree hostPath plugin provisions from the PV controller's
        // claim sync (`PVBinderController`).
        if storage_class.provisioner == HOST_PATH_PLUGIN_NAME {
            return Ok(());
        }
        // `provisionClaim` (pv_controller.go:1583-1591), with the error of
        // `FindProvisionablePluginByName` (pkg/volume/plugins.go:686).
        let msg = format!(
            "no volume plugin matched name: {}",
            storage_class.provisioner
        );
        self.record_provisioning_failed(pvc, &msg).await;
        Ok(())
    }
}
