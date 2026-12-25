//! Object lifecycle controllers: the garbage collector (graph, workers, monitors), namespace finalization, resource quota and the storage-version migrator.
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod garbage_collector;
pub mod gc_api;
pub mod gc_graph;
pub mod gc_monitors;
pub mod gc_workers;
pub mod namespace;
pub mod resource_quota;
mod resource_quota_monitor;
pub mod storage_version_migrator;
pub mod storage_version_migrator_rv;
pub mod storage_version_migrator_svm;
