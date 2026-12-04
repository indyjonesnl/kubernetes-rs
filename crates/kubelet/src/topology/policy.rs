//! Topology-manager policies (`pkg/kubelet/cm/topologymanager/policy.go`,
//! `policy_none.go`, `policy_best_effort.go`, `policy_restricted.go`,
//! `policy_single_numa_node.go`, release-1.35).
//!
//! The policy layer merges per-resource hints from every hint provider. Each
//! provider returns a map from resource name to its affinity hints. The
//! merged hint is chosen by `HintMerger`: walking all permutations of the
//! per-provider hint lists, merging each permutation into a single
//! `TopologyHint` (bitwise-AND of affinity masks), and keeping the hint
//! that is the best fit under the policy's rules.
//!
//! The `Policy` trait intentionally has no logger parameter: tracing is
//! used for the log-level information that upstream emits through klog.
//!
//! ## Notes on parity
//! - Upstream distinguishes a resource present with a `nil` hint slice
//!   (`[{nil, true}]`) from a resource present with an empty slice
//!   (`[{nil, false}]`). This port models per-resource values as
//!   `Option<Vec<TopologyHint>>` so the two cases remain distinct.
//! - Upstream iterates Go maps (non-deterministic order). This port iterates
//!   `BTreeMap` in sorted key order, which is deterministic and behaviorally
//!   equivalent because per-resource hint lists are independent.
//! - `TopologyHint::less_than` is lenient on masks that are both `None`
//!   (upstream would panic); no production path depends on the nil case.

use std::collections::BTreeMap;

use super::bitmask::BitMask;
use super::numa_info::NUMAInfo;
use super::policy_options::PolicyOptions;

/// Policy name: `none`.
pub const POLICY_NONE: &str = "none";
/// Policy name: `best-effort`.
pub const POLICY_BEST_EFFORT: &str = "best-effort";
/// Policy name: `restricted`.
pub const POLICY_RESTRICTED: &str = "restricted";
/// Policy name: `single-numa-node`.
pub const POLICY_SINGLE_NUMA_NODE: &str = "single-numa-node";

/// A topology hint: NUMA-node affinity mask (or `None` when the provider
/// does not care) plus the preferred flag. `Option<BitMask>` is used
/// instead of a plain `BitMask` so a "don't care" hint is represented
/// distinctly from an empty mask.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopologyHint {
    pub numa_node_affinity: Option<BitMask>,
    pub preferred: bool,
}

impl TopologyHint {
    /// `TopologyHint.IsEqual`: true when preferred flags are equal and the
    /// affinity masks are equal (both `None` counts as equal).
    pub fn is_equal(&self, other: &TopologyHint) -> bool {
        if self.preferred != other.preferred {
            return false;
        }
        match (self.numa_node_affinity, other.numa_node_affinity) {
            (None, None) => true,
            (Some(a), Some(b)) => a.is_equal(&b),
            _ => false,
        }
    }

    /// `TopologyHint.LessThan`: true when this is a preferred hint and the
    /// other is not, or when both are non-preferred and this affinity mask
    /// is narrower. Upstream would panic if both masks were nil; this port
    /// returns `false` in that case.
    pub fn less_than(&self, other: &TopologyHint) -> bool {
        if self.preferred != other.preferred {
            return self.preferred;
        }
        match (self.numa_node_affinity, other.numa_node_affinity) {
            (None, None) => false,
            (Some(a), Some(b)) => a.is_narrower_than(&b),
            (None, Some(_)) => false,
            (Some(_), None) => true,
        }
    }
}

/// Topology-manager policy interface.
///
/// Upstream's `Merge(logger, providersHints)` takes a klog logger; this port
/// uses `tracing` for the same informational logging.
pub trait Policy: std::fmt::Debug + Sync {
    /// Returns the policy name (`"none"`, `"best-effort"`, `"restricted"`,
    /// `"single-numa-node"`).
    fn name(&self) -> &'static str;

    /// Returns the merged `TopologyHint` and the Pod Admit Handler response.
    ///
    /// `providers_hints` holds, per hint provider, a map from resource name
    /// to the list of affinity hints for that resource. A `None` value means
    /// the provider has no preference for the resource; `Some(vec![])` means
    /// no possible affinities.
    fn merge(
        &self,
        providers_hints: &[BTreeMap<String, Option<Vec<TopologyHint>>>],
    ) -> (TopologyHint, bool);
}

/// `IsAlignmentGuaranteed`: true when the policy guarantees that the compute
/// resources are allocated within a NUMA boundary, or the allocation will
/// fail at all.
pub fn is_alignment_guaranteed<P: Policy + ?Sized>(p: &P) -> bool {
    p.name() == POLICY_SINGLE_NUMA_NODE
}

/// `mergePermutation`: merge a permutation of hints into a single hint by
/// AND-ing the affinity masks. The merged hint is `preferred` only when every
/// hint in the permutation is preferred and every set affinity mask equals
/// the first one observed.
pub fn merge_permutation(default_affinity: BitMask, permutation: &[TopologyHint]) -> TopologyHint {
    let mut preferred = true;
    let mut numa_affinities: Vec<BitMask> = Vec::new();
    for hint in permutation {
        if let Some(mask) = hint.numa_node_affinity {
            if let Some(first) = numa_affinities.first() {
                if !mask.is_equal(first) {
                    preferred = false;
                }
            }
            numa_affinities.push(mask);
        }
        if !hint.preferred {
            preferred = false;
        }
    }

    let mut merged_affinity = default_affinity;
    merged_affinity.and(numa_affinities.iter());

    TopologyHint {
        numa_node_affinity: Some(merged_affinity),
        preferred,
    }
}

/// `filterProvidersHints`: normalize the per-provider hint maps into a
/// flat list of per-resource hint lists.
///
/// - A provider with no mappable hints (empty map) is treated as having no
///   preference for any resource: it yields a single `[{nil, true}]` entry.
/// - A provider entry with a `None` resource value is the same: `[{nil, true}]`.
/// - A provider entry with an empty resource value yields `[{nil, false}]`.
/// - Otherwise the provider's per-resource hint list is used unchanged.
///
/// Iteration order of `providers_hints` is deterministic but differs from
/// upstream's Go map iteration order (sorted by resource key); see the module
/// docs.
pub fn filter_providers_hints(
    providers_hints: &[BTreeMap<String, Option<Vec<TopologyHint>>>],
) -> Vec<Vec<TopologyHint>> {
    let mut all_provider_hints: Vec<Vec<TopologyHint>> = Vec::new();

    for hints in providers_hints {
        // If the provider returned no hints at all, assume it has no preference.
        if hints.is_empty() {
            tracing::info!("Hint Provider has no preference for NUMA affinity with any resource");
            all_provider_hints.push(vec![TopologyHint::default()]);
            continue;
        }

        for (resource, hint_vec) in hints {
            match hint_vec {
                None => {
                    tracing::info!(
                        resource = resource,
                        "Hint Provider has no preference for NUMA affinity with resource"
                    );
                    all_provider_hints.push(vec![TopologyHint::default()]);
                }
                Some(resources_hints) => {
                    if resources_hints.is_empty() {
                        tracing::info!(
                            resource = resource,
                            "Hint Provider has no possible NUMA affinities for resource"
                        );
                        all_provider_hints.push(vec![TopologyHint {
                            numa_node_affinity: None,
                            preferred: false,
                        }]);
                    } else {
                        all_provider_hints.push(resources_hints.clone());
                    }
                }
            }
        }
    }

    all_provider_hints
}

/// `narrowestHint`: the hint with the narrowest affinity mask, skipping hints
/// with no affinity set. Returns `None` when no hint carries an affinity.
pub fn narrowest_hint(hints: &[TopologyHint]) -> Option<TopologyHint> {
    if hints.is_empty() {
        return None;
    }
    let mut narrowest_hint: Option<TopologyHint> = None;
    for hint in hints {
        let mask = match hint.numa_node_affinity {
            Some(m) => m,
            None => continue,
        };
        let current = match narrowest_hint {
            Some(n) => n,
            None => {
                narrowest_hint = Some(*hint);
                continue;
            }
        };
        let current_mask = current
            .numa_node_affinity
            .expect("narrowest_hint always stores a non-nil affinity");
        if mask.is_narrower_than(&current_mask) {
            narrowest_hint = Some(*hint);
        }
    }
    narrowest_hint
}

/// `maxOfMinAffinityCounts`: the maximum, over all resource hint lists, of
/// the narrowest hint's affinity-mask count. Returns 0 when no list has a
/// usable hint.
pub fn max_of_min_affinity_counts(filtered_hints: &[Vec<TopologyHint>]) -> i32 {
    let mut max_of_min_count: i32 = 0;
    for resource_hints in filtered_hints {
        let Some(narrowest) = narrowest_hint(resource_hints) else {
            continue;
        };
        let mask = narrowest
            .numa_node_affinity
            .expect("narrowest hint has an affinity mask");
        if mask.count() > max_of_min_count {
            max_of_min_count = mask.count();
        }
    }
    max_of_min_count
}

/// `iterateAllProviderTopologyHints`: invoke `callback` with every
/// permutation of hints, i.e. the cartesian product over the per-provider
/// hint lists. The callback receives the permutation as a slice.
pub fn iterate_all_provider_topology_hints(
    all_provider_hints: &[Vec<TopologyHint>],
    callback: &mut impl FnMut(&[TopologyHint]),
) {
    fn iterate(
        all_provider_hints: &[Vec<TopologyHint>],
        i: usize,
        accum: &mut Vec<TopologyHint>,
        callback: &mut impl FnMut(&[TopologyHint]),
    ) {
        if i == all_provider_hints.len() {
            callback(accum);
            return;
        }
        for hint in all_provider_hints[i].iter() {
            accum.push(*hint);
            iterate(all_provider_hints, i + 1, accum, callback);
            accum.pop();
        }
    }

    let mut accum: Vec<TopologyHint> = Vec::new();
    iterate(all_provider_hints, 0, &mut accum, callback);
}

/// `HintMerger`: merges the hints of all hint providers into a single
/// `TopologyHint`. The permutations are compared pairwise; the winner is kept
/// by `compare`.
///
/// The best non-preferred affinity count is used to pick a non-preferred
/// hint whose mask count is as close as possible (but not higher than) the
/// best (maximum) minimum affinity count of any provider.
pub struct HintMerger<'a> {
    pub numa_info: &'a NUMAInfo,
    pub hints: Vec<Vec<TopologyHint>>,
    /// Maximum, over resource hint lists, of the narrowest hint's mask count.
    pub best_non_preferred_affinity_count: i32,
    pub policy_name: &'static str,
    pub opts: PolicyOptions,
}

impl<'a> HintMerger<'a> {
    pub fn new(
        numa_info: &'a NUMAInfo,
        hints: Vec<Vec<TopologyHint>>,
        policy_name: &'static str,
        opts: PolicyOptions,
    ) -> Self {
        let best_non_preferred_affinity_count = max_of_min_affinity_counts(&hints);
        Self {
            numa_info,
            hints,
            best_non_preferred_affinity_count,
            policy_name,
            opts,
        }
    }

    /// `compareNumaAffinityMasks`: return `current` when its mask is fitter
    /// (or equal), otherwise `candidate`.
    fn compare_numa_affinity_masks(
        &self,
        current: &TopologyHint,
        candidate: &TopologyHint,
    ) -> TopologyHint {
        let cur_mask = current
            .numa_node_affinity
            .expect("compare_numa_affinity_masks expects a non-nil mask");
        let cand_mask = candidate
            .numa_node_affinity
            .expect("compare_numa_affinity_masks expects a non-nil mask");

        if cand_mask.is_equal(&cur_mask) {
            return *current;
        }

        let best = if (self.policy_name != POLICY_SINGLE_NUMA_NODE) && self.opts.prefer_closest_numa
        {
            self.numa_info.closest(&cur_mask, &cand_mask)
        } else {
            self.numa_info.narrowest(&cur_mask, &cand_mask)
        };
        if best.is_equal(&cur_mask) {
            *current
        } else {
            *candidate
        }
    }

    /// `compare`: decide whether `candidate` replaces `current`.
    ///
    /// Returns `None` when no hint has been selected yet.
    fn compare(
        &self,
        current: Option<TopologyHint>,
        candidate: &TopologyHint,
    ) -> Option<TopologyHint> {
        let cand_mask = candidate
            .numa_node_affinity
            .expect("candidate affinity mask must be set");

        // Only consider candidates that result in a NUMANodeAffinity > 0.
        if cand_mask.count() == 0 {
            return current;
        }

        let Some(current) = current else {
            return Some(*candidate);
        };

        let cur_mask = current
            .numa_node_affinity
            .expect("current affinity mask must be set");

        // If both are preferred, keep only the fitter affinity mask.
        if current.preferred && candidate.preferred {
            return Some(self.compare_numa_affinity_masks(&current, candidate));
        }

        if !current.preferred && candidate.preferred {
            return Some(*candidate);
        }

        if current.preferred && !candidate.preferred {
            return Some(current);
        }

        // Both are non-preferred.
        let cur_count = cur_mask.count();
        let cand_count = cand_mask.count();
        let best_count = self.best_non_preferred_affinity_count;

        // Case 1: current is wider than best non-preferred.
        if cur_count > best_count {
            return Some(self.compare_numa_affinity_masks(&current, candidate));
        }
        // Case 2: current equals best non-preferred.
        if cur_count == best_count {
            if cand_count != best_count {
                return Some(current);
            }
            return Some(self.compare_numa_affinity_masks(&current, candidate));
        }
        // Case 3: current is narrower than best non-preferred.
        if cand_count > best_count {
            return Some(current);
        }
        if cand_count == best_count {
            return Some(*candidate);
        }
        if cand_count > cur_count {
            return Some(*candidate);
        }
        if cand_count < cur_count {
            return Some(current);
        }

        // Case 3cc: candidate count equals current count.
        Some(self.compare_numa_affinity_masks(&current, candidate))
    }

    /// `Merge`: the winning `TopologyHint` across all provider permutations.
    pub fn merge(&self) -> TopologyHint {
        let default_affinity = self.numa_info.default_affinity_mask();

        let mut best_hint: Option<TopologyHint> = None;
        iterate_all_provider_topology_hints(&self.hints, &mut |permutation| {
            let merged_hint = merge_permutation(default_affinity, permutation);
            best_hint = self.compare(best_hint, &merged_hint);
        });

        best_hint.unwrap_or(TopologyHint {
            numa_node_affinity: Some(default_affinity),
            preferred: false,
        })
    }
}

/// `filterSingleNumaHints`: keep only hints that are either nil-affinity +
/// preferred ("don't care") or single-NUMA-node + preferred.
pub fn filter_single_numa_hints(
    all_resources_hints: &[Vec<TopologyHint>],
) -> Vec<Vec<TopologyHint>> {
    let mut filtered: Vec<Vec<TopologyHint>> = Vec::new();
    for resource_hints in all_resources_hints {
        let mut kept: Vec<TopologyHint> = Vec::new();
        for hint in resource_hints {
            match hint.numa_node_affinity {
                None => {
                    if hint.preferred {
                        kept.push(*hint);
                    }
                }
                Some(mask) => {
                    if mask.count() == 1 && hint.preferred {
                        kept.push(*hint);
                    }
                }
            }
        }
        filtered.push(kept);
    }
    filtered
}

/// `none` policy: admits every Pod, returns the empty hint.
#[derive(Debug, Clone, Copy, Default)]
pub struct NonePolicy;

impl Policy for NonePolicy {
    fn name(&self) -> &'static str {
        POLICY_NONE
    }

    fn merge(
        &self,
        _providers_hints: &[BTreeMap<String, Option<Vec<TopologyHint>>>],
    ) -> (TopologyHint, bool) {
        (TopologyHint::default(), true)
    }
}

/// `best-effort` policy: never refuses admission.
#[derive(Debug, Clone, Default)]
pub struct BestEffortPolicy {
    pub numa_info: NUMAInfo,
    pub opts: PolicyOptions,
}

impl BestEffortPolicy {
    pub fn new(numa_info: NUMAInfo, opts: PolicyOptions) -> Self {
        Self { numa_info, opts }
    }
}

impl Policy for BestEffortPolicy {
    fn name(&self) -> &'static str {
        POLICY_BEST_EFFORT
    }

    fn merge(
        &self,
        providers_hints: &[BTreeMap<String, Option<Vec<TopologyHint>>>],
    ) -> (TopologyHint, bool) {
        let filtered_hints = filter_providers_hints(providers_hints);
        let merger = HintMerger::new(
            &self.numa_info,
            filtered_hints,
            POLICY_BEST_EFFORT,
            self.opts.clone(),
        );
        let best_hint = merger.merge();
        (best_hint, true)
    }
}

/// `restricted` policy: merges like `best-effort` but admits only when the
/// merged hint is preferred.
#[derive(Debug, Clone, Default)]
pub struct RestrictedPolicy {
    pub numa_info: NUMAInfo,
    pub opts: PolicyOptions,
}

impl RestrictedPolicy {
    pub fn new(numa_info: NUMAInfo, opts: PolicyOptions) -> Self {
        Self { numa_info, opts }
    }
}

impl Policy for RestrictedPolicy {
    fn name(&self) -> &'static str {
        POLICY_RESTRICTED
    }

    fn merge(
        &self,
        providers_hints: &[BTreeMap<String, Option<Vec<TopologyHint>>>],
    ) -> (TopologyHint, bool) {
        let filtered_hints = filter_providers_hints(providers_hints);
        let merger = HintMerger::new(
            &self.numa_info,
            filtered_hints,
            POLICY_RESTRICTED,
            self.opts.clone(),
        );
        let best_hint = merger.merge();
        (best_hint, best_hint.preferred)
    }
}

/// `single-numa-node` policy: like best-effort but only single-NUMA-node
/// hints are considered, and the merged hint falls back to "don't care"
/// (`nil` affinity) when it spans all NUMA nodes. Admission is allowed only
/// when the merged hint is preferred.
#[derive(Debug, Clone, Default)]
pub struct SingleNumaNodePolicy {
    pub numa_info: NUMAInfo,
    pub opts: PolicyOptions,
}

impl SingleNumaNodePolicy {
    pub fn new(numa_info: NUMAInfo, opts: PolicyOptions) -> Self {
        Self { numa_info, opts }
    }
}

impl Policy for SingleNumaNodePolicy {
    fn name(&self) -> &'static str {
        POLICY_SINGLE_NUMA_NODE
    }

    fn merge(
        &self,
        providers_hints: &[BTreeMap<String, Option<Vec<TopologyHint>>>],
    ) -> (TopologyHint, bool) {
        let filtered_hints = filter_providers_hints(providers_hints);
        let single_numa_hints = filter_single_numa_hints(&filtered_hints);
        let merger = HintMerger::new(
            &self.numa_info,
            single_numa_hints,
            POLICY_SINGLE_NUMA_NODE,
            self.opts.clone(),
        );
        let mut best_hint = merger.merge();

        let default_affinity = self.numa_info.default_affinity_mask();
        if best_hint
            .numa_node_affinity
            .is_some_and(|m| m.is_equal(&default_affinity))
        {
            best_hint = TopologyHint {
                numa_node_affinity: None,
                preferred: best_hint.preferred,
            };
        }

        (best_hint, best_hint.preferred)
    }
}
