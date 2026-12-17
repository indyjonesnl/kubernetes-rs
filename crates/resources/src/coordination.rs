use chrono::{DateTime, Utc};
use kubernetes_rs_types::types::{ObjectMeta, TypeMeta};
use serde::{Deserialize, Serialize};

// The RFC3339Micro (`metav1.MicroTime`) serde module used below lives in
// `kubernetes_rs_types::types` — this file used to carry a third private copy of it.

/// Lease defines a lease concept
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Lease {
    #[serde(flatten)]
    pub type_meta: TypeMeta,

    #[serde(default)]
    pub metadata: ObjectMeta,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub spec: Option<LeaseSpec>,
}

impl Lease {
    pub fn new(name: impl Into<String>, namespace: impl Into<String>) -> Self {
        Self {
            type_meta: TypeMeta {
                kind: "Lease".to_string(),
                api_version: "coordination.k8s.io/v1".to_string(),
            },
            metadata: ObjectMeta::new(name).with_namespace(namespace),
            spec: None,
        }
    }

    pub fn with_spec(mut self, spec: LeaseSpec) -> Self {
        self.spec = Some(spec);
        self
    }
}

/// LeaseSpec is a specification of a Lease
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseSpec {
    /// holderIdentity contains the identity of the holder of a current lease
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder_identity: Option<String>,

    /// leaseDurationSeconds is a duration that candidates for a lease need to wait to force acquire it
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_duration_seconds: Option<i32>,

    /// acquireTime is the time when the current lease was acquired (MicroTime format)
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        serialize_with = "kubernetes_rs_types::types::k8s_micro_time::serialize",
        deserialize_with = "kubernetes_rs_types::types::k8s_micro_time::deserialize"
    )]
    pub acquire_time: Option<DateTime<Utc>>,

    /// renewTime is the time when the current holder of a lease has last updated the lease (MicroTime format)
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        serialize_with = "kubernetes_rs_types::types::k8s_micro_time::serialize",
        deserialize_with = "kubernetes_rs_types::types::k8s_micro_time::deserialize"
    )]
    pub renew_time: Option<DateTime<Utc>>,

    /// leaseTransitions is the number of transitions of a lease between holders
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_transitions: Option<i32>,

    /// preferredHolder signals to a lease holder that the lease has a more optimal holder
    /// and should be given up. This field can only be set if Strategy is also set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preferred_holder: Option<String>,

    /// strategy indicates the strategy for picking the leader for coordinated leader election.
    /// If the field is not specified, there is no active coordination for this lease.
    /// (OldestEmulationVersion)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
}

/// `OldestEmulationVersion` (`pkg/apis/coordination/types.go:32`): the only
/// Kubernetes-defined `CoordinatedLeaseStrategy`.
pub const OLDEST_EMULATION_VERSION: &str = "OldestEmulationVersion";

/// LeaseCandidate defines a candidate for a Lease object. Candidates are
/// created such that coordinated leader election will pick the best leader from
/// the list of candidates (`coordination.k8s.io/v1beta1`, `types.go:101`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseCandidate {
    #[serde(flatten)]
    pub type_meta: TypeMeta,

    #[serde(default)]
    pub metadata: ObjectMeta,

    #[serde(default)]
    pub spec: LeaseCandidateSpec,
}

/// LeaseCandidateSpec is a specification of a LeaseCandidate (`types.go:109`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseCandidateSpec {
    /// Name of the lease for which this candidate is contending. Immutable.
    #[serde(default)]
    pub lease_name: String,

    /// Last time the server requested the candidate to renew (MicroTime).
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        serialize_with = "kubernetes_rs_types::types::k8s_micro_time::serialize",
        deserialize_with = "kubernetes_rs_types::types::k8s_micro_time::deserialize"
    )]
    pub ping_time: Option<DateTime<Utc>>,

    /// Time the candidate was last updated (MicroTime).
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        serialize_with = "kubernetes_rs_types::types::k8s_micro_time::serialize",
        deserialize_with = "kubernetes_rs_types::types::k8s_micro_time::deserialize"
    )]
    pub renew_time: Option<DateTime<Utc>>,

    /// Binary version, semver without leading `v`. Required.
    #[serde(default)]
    pub binary_version: String,

    /// Emulation version, semver without leading `v`. Required when strategy is
    /// `OldestEmulationVersion`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub emulation_version: String,

    /// Strategy for picking the leader. Required.
    #[serde(default)]
    pub strategy: String,
}
