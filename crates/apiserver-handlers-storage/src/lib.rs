//! Storage-group handlers: storageclass, csidriver, csinode, csistoragecapacity, volumeattachment, volumeattributesclass, volumesnapshot(+class,+content), storageversion, storageversionmigration.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod csidriver;
pub mod csinode;
pub mod csistoragecapacity;
pub mod registry;
pub mod routes;
pub mod storageclass;
pub mod storageversion;
pub mod storageversionmigration;
pub mod volumeattachment;
pub mod volumeattributesclass;
pub mod volumesnapshot;
pub mod volumesnapshotclass;
pub mod volumesnapshotcontent;
pub mod watches;
