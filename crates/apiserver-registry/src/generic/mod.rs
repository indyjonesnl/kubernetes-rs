//! Port of `staging/src/k8s.io/apiserver/pkg/registry/generic/`.

pub mod managed_fields_timestamps;
pub mod store;

pub use store::{
    continue_revision, expired_list_error, last_key_read, page_by_key, reject_compacted_continue,
};
pub use store::{CreateOptions, Deleted, GetOptions, Store, UpdateOptions};

/// The first segment of a custom resource's storage key
/// (`/registry/{this}/{ns}/{name}`): the group with `.` as `_`, then the
/// plural. Upstream keys on `/<group>/<plural>`; this is the layout the
/// bespoke handlers already wrote, so stored objects stay readable.
pub fn storage_prefix(group: &str, plural: &str) -> String {
    format!("{}_{}", group.replace('.', "_"), plural)
}
