//! Core-group capacity handlers: persistentvolume(+claim), resourcequota, limitrange, replicationcontroller, podtemplate.
//! Split out of `kubernetes-rs-apiserver-handlers-core-misc` (#5497); that crate re-exports every module,
//! so existing paths keep working.

pub mod limitrange;
pub mod persistentvolume;
pub mod persistentvolumeclaim;
pub mod podtemplate;
pub mod replicationcontroller;
pub mod resourcequota;
pub mod watches;
