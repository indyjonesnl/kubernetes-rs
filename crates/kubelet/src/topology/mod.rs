//! Topology-manager primitives and policies (release-1.35).
//!
//! This module is a pure library: it has no runtime, no CRI and no
//! admission-hook dependencies. It ports the topology-manager primitives and
//! policies from the upstream `pkg/kubelet/cm/topologymanager/` package so
//! they can be wired into the kubelet later.
//!
//! Coverage (upstream files in parentheses):
//! - `bitmask.rs`: `bitmask/bitmask.go`.
//! - `numa_info.rs`: `numa_info.go`.
//! - `policy_options.rs`: `policy_options.go`.
//! - `policy.rs`: `policy.go`, `policy_none.go`, `policy_best_effort.go`,
//!   `policy_restricted.go`, `policy_single_numa_node.go`.
//!
//! Deliberately not ported (future PRs): `scope.go`/`scope_*.go` orchestration
//! and the hint-provider registry, `fake_topology_manager.go`, admission-time
//! integration, and checkpoint/state persistence.

pub mod bitmask;
pub mod numa_info;
pub mod policy;
pub mod policy_options;

pub use bitmask::{and, iterate_bitmasks, or, BitMask, BitMaskError};
pub use numa_info::{new_numa_info, MissingNUMADistancesError, NUMADistances, NUMAInfo, NUMANode};
pub use policy::{
    filter_providers_hints, filter_single_numa_hints, is_alignment_guaranteed,
    iterate_all_provider_topology_hints, max_of_min_affinity_counts, merge_permutation,
    narrowest_hint, BestEffortPolicy, HintMerger, NonePolicy, Policy, RestrictedPolicy,
    SingleNumaNodePolicy, TopologyHint, POLICY_BEST_EFFORT, POLICY_NONE, POLICY_RESTRICTED,
    POLICY_SINGLE_NUMA_NODE,
};
pub use policy_options::{
    new_policy_options, PolicyOptionError, PolicyOptions, DEFAULT_MAX_ALLOWABLE_NUMA_NODES,
    MAX_ALLOWABLE_NUMA_NODES, PREFER_CLOSEST_NUMA_NODES,
};
