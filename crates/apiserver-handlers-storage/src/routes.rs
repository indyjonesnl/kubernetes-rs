//! Route table for the storage handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{routing::get, Router};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The storage group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // StorageClasses (cluster-scoped)
        .route(
            "/apis/storage.k8s.io/v1/storageclasses",
            get(crate::storageclass::list_storageclasses)
                .post(crate::storageclass::create_storageclass)
                .delete(crate::storageclass::deletecollection_storageclasses),
        )
        .route(
            "/apis/storage.k8s.io/v1/storageclasses/:name",
            get(crate::storageclass::get_storageclass)
                .put(crate::storageclass::update_storageclass)
                .patch(crate::storageclass::patch_storageclass)
                .delete(crate::storageclass::delete_storageclass),
        )
        // Snapshot storage API - VolumeSnapshotClasses (cluster-scoped)
        .route(
            "/apis/snapshot.storage.k8s.io/v1/volumesnapshotclasses",
            get(crate::volumesnapshotclass::list_volumesnapshotclasses)
                .post(crate::volumesnapshotclass::create_volumesnapshotclass)
                .delete(crate::volumesnapshotclass::deletecollection_volumesnapshotclasses),
        )
        .route(
            "/apis/snapshot.storage.k8s.io/v1/volumesnapshotclasses/:name",
            get(crate::volumesnapshotclass::get_volumesnapshotclass)
                .put(crate::volumesnapshotclass::update_volumesnapshotclass)
                .patch(crate::volumesnapshotclass::patch_volumesnapshotclass)
                .delete(crate::volumesnapshotclass::delete_volumesnapshotclass),
        )
        // VolumeSnapshots (namespace-scoped)
        .route(
            "/apis/snapshot.storage.k8s.io/v1/namespaces/:namespace/volumesnapshots",
            get(crate::volumesnapshot::list_volumesnapshots)
                .post(crate::volumesnapshot::create_volumesnapshot)
                .delete(crate::volumesnapshot::deletecollection_volumesnapshots),
        )
        .route(
            "/apis/snapshot.storage.k8s.io/v1/namespaces/:namespace/volumesnapshots/:name",
            get(crate::volumesnapshot::get_volumesnapshot)
                .put(crate::volumesnapshot::update_volumesnapshot)
                .patch(crate::volumesnapshot::patch_volumesnapshot)
                .delete(crate::volumesnapshot::delete_volumesnapshot),
        )
        .route(
            "/apis/snapshot.storage.k8s.io/v1/namespaces/:namespace/volumesnapshots/:name/status",
            get(crate::volumesnapshot::get_status)
                .put(crate::volumesnapshot::update_status)
                .patch(crate::volumesnapshot::patch_status),
        )
        // VolumeSnapshots (all namespaces): LIST and WATCH only
        .route(
            "/apis/snapshot.storage.k8s.io/v1/volumesnapshots",
            get(crate::volumesnapshot::list_all_volumesnapshots),
        )
        // VolumeSnapshotContents (cluster-scoped)
        .route(
            "/apis/snapshot.storage.k8s.io/v1/volumesnapshotcontents",
            get(crate::volumesnapshotcontent::list_volumesnapshotcontents)
                .post(crate::volumesnapshotcontent::create_volumesnapshotcontent)
                .delete(crate::volumesnapshotcontent::deletecollection_volumesnapshotcontents),
        )
        .route(
            "/apis/snapshot.storage.k8s.io/v1/volumesnapshotcontents/:name",
            get(crate::volumesnapshotcontent::get_volumesnapshotcontent)
                .put(crate::volumesnapshotcontent::update_volumesnapshotcontent)
                .patch(crate::volumesnapshotcontent::patch_volumesnapshotcontent)
                .delete(crate::volumesnapshotcontent::delete_volumesnapshotcontent),
        )
        .route(
            "/apis/snapshot.storage.k8s.io/v1/volumesnapshotcontents/:name/status",
            get(crate::volumesnapshotcontent::get_status)
                .put(crate::volumesnapshotcontent::update_status)
                .patch(crate::volumesnapshotcontent::patch_status),
        )
        // Internal v1alpha1 API - StorageVersions (cluster-scoped; 404 unless
        // the StorageVersionAPI gate is on)
        .route(
            "/apis/internal.apiserver.k8s.io/v1alpha1/storageversions",
            get(crate::storageversion::list)
                .post(crate::storageversion::create)
                .delete(crate::storageversion::deletecollection),
        )
        .route(
            "/apis/internal.apiserver.k8s.io/v1alpha1/storageversions/:name",
            get(crate::storageversion::get)
                .put(crate::storageversion::update)
                .patch(crate::storageversion::patch)
                .delete(crate::storageversion::delete),
        )
        .route(
            "/apis/internal.apiserver.k8s.io/v1alpha1/storageversions/:name/status",
            get(crate::storageversion::get_status)
                .put(crate::storageversion::update_status)
                .patch(crate::storageversion::patch_status),
        )
        // StorageMigration v1beta1 API - StorageVersionMigrations
        // (cluster-scoped; 404 unless the StorageVersionMigrator gate is on)
        .route(
            "/apis/storagemigration.k8s.io/v1beta1/storageversionmigrations",
            get(crate::storageversionmigration::list)
                .post(crate::storageversionmigration::create)
                .delete(crate::storageversionmigration::deletecollection),
        )
        .route(
            "/apis/storagemigration.k8s.io/v1beta1/storageversionmigrations/:name",
            get(crate::storageversionmigration::get)
                .put(crate::storageversionmigration::update)
                .patch(crate::storageversionmigration::patch)
                .delete(crate::storageversionmigration::delete),
        )
        .route(
            "/apis/storagemigration.k8s.io/v1beta1/storageversionmigrations/:name/status",
            get(crate::storageversionmigration::get_status)
                .put(crate::storageversionmigration::update_status)
                .patch(crate::storageversionmigration::patch_status),
        )
        .route(
            "/apis/storagemigration.k8s.io/v1beta1/watch/storageversionmigrations",
            get(crate::watches::watch_storageversionmigrations),
        )
        // Storage v1 API - CSIStorageCapacity (namespace-scoped)
        .route(
            "/apis/storage.k8s.io/v1/namespaces/:namespace/csistoragecapacities",
            get(crate::csistoragecapacity::list_csistoragecapacities)
                .post(crate::csistoragecapacity::create_csistoragecapacity)
                .delete(crate::csistoragecapacity::deletecollection_csistoragecapacities),
        )
        .route(
            "/apis/storage.k8s.io/v1/namespaces/:namespace/csistoragecapacities/:name",
            get(crate::csistoragecapacity::get_csistoragecapacity)
                .put(crate::csistoragecapacity::update_csistoragecapacity)
                .patch(crate::csistoragecapacity::patch_csistoragecapacity)
                .delete(crate::csistoragecapacity::delete_csistoragecapacity),
        )
        // CSIStorageCapacity (all namespaces)
        .route(
            "/apis/storage.k8s.io/v1/csistoragecapacities",
            get(crate::csistoragecapacity::list_all_csistoragecapacities)
                .delete(crate::csistoragecapacity::deletecollection_csistoragecapacities),
        )
        // Storage v1 API - CSIDrivers (cluster-scoped)
        .route(
            "/apis/storage.k8s.io/v1/csidrivers",
            get(crate::csidriver::list_csidrivers)
                .post(crate::csidriver::create_csidriver)
                .delete(crate::csidriver::deletecollection_csidrivers),
        )
        .route(
            "/apis/storage.k8s.io/v1/csidrivers/:name",
            get(crate::csidriver::get_csidriver)
                .put(crate::csidriver::update_csidriver)
                .patch(crate::csidriver::patch_csidriver)
                .delete(crate::csidriver::delete_csidriver),
        )
        // Storage v1 API - CSINodes (cluster-scoped)
        .route(
            "/apis/storage.k8s.io/v1/csinodes",
            get(crate::csinode::list_csinodes)
                .post(crate::csinode::create_csinode)
                .delete(crate::csinode::deletecollection_csinodes),
        )
        .route(
            "/apis/storage.k8s.io/v1/csinodes/:name",
            get(crate::csinode::get_csinode)
                .put(crate::csinode::update_csinode)
                .patch(crate::csinode::patch_csinode)
                .delete(crate::csinode::delete_csinode),
        )
        // Storage v1 API - VolumeAttachments (cluster-scoped)
        .route(
            "/apis/storage.k8s.io/v1/volumeattachments",
            get(crate::volumeattachment::list_volumeattachments)
                .post(crate::volumeattachment::create_volumeattachment)
                .delete(crate::volumeattachment::deletecollection_volumeattachments),
        )
        .route(
            "/apis/storage.k8s.io/v1/volumeattachments/:name",
            get(crate::volumeattachment::get_volumeattachment)
                .put(crate::volumeattachment::update_volumeattachment)
                .patch(crate::volumeattachment::patch_volumeattachment)
                .delete(crate::volumeattachment::delete_volumeattachment),
        )
        .route(
            "/apis/storage.k8s.io/v1/volumeattachments/:name/status",
            get(crate::volumeattachment::get_status)
                .put(crate::volumeattachment::update_status)
                .patch(crate::volumeattachment::patch_status),
        )
        // Storage v1 API - VolumeAttributesClasses (cluster-scoped)
        .route(
            "/apis/storage.k8s.io/v1/volumeattributesclasses",
            get(crate::volumeattributesclass::list_volumeattributesclasses)
                .post(crate::volumeattributesclass::create_volumeattributesclass)
                .delete(crate::volumeattributesclass::deletecollection_volumeattributesclasses),
        )
        .route(
            "/apis/storage.k8s.io/v1/volumeattributesclasses/:name",
            get(crate::volumeattributesclass::get_volumeattributesclass)
                .put(crate::volumeattributesclass::update_volumeattributesclass)
                .patch(crate::volumeattributesclass::patch_volumeattributesclass)
                .delete(crate::volumeattributesclass::delete_volumeattributesclass),
        )
        .route(
            "/apis/storage.k8s.io/v1/watch/storageclasses",
            get(crate::watches::watch_storageclasses),
        )
}
