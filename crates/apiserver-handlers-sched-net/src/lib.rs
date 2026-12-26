//! Scheduling, networking and DRA handlers: priorityclass, runtimeclass, lease, leasecandidate, resourceclaim(+template), deviceclass, resourceslice, devicetaintrule, ingress(+class), networkpolicy, ipaddress, servicecidr.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod deviceclass;
pub mod devicetaintrule;
pub mod ingress;
pub mod ingressclass;
pub mod ipaddress;
pub mod lease;
pub mod leasecandidate;
pub mod networkpolicy;
pub mod priorityclass;
pub mod registry;
pub mod resourceclaim;
pub mod resourceclaimtemplate;
pub mod resourceslice;
pub mod routes;
pub mod runtimeclass;
pub mod servicecidr;
pub mod versioned;
pub mod watches;
