//! Ports of pkg/kubelet/cm/topologymanager tests.
//!
//! Reference cases (release-1.35):
//! - bitmask: pkg/kubelet/cm/topologymanager/bitmask/bitmask_test.go
//! - numa_info: pkg/kubelet/cm/topologymanager/numa_info_test.go
//! - policy_options: pkg/kubelet/cm/topologymanager/policy_options_test.go
//! - policy: pkg/kubelet/cm/topologymanager/policy_test.go,
//!   policy_best_effort_test.go, policy_restricted_test.go,
//!   policy_single_numa_node_test.go (key cases only)

use std::collections::BTreeMap;

use kubernetes_rs_kubelet::topology::bitmask::{and, iterate_bitmasks, BitMask};
use kubernetes_rs_kubelet::topology::numa_info::{new_numa_info, NUMAInfo, NUMANode};
use kubernetes_rs_kubelet::topology::policy::{
    filter_providers_hints, filter_single_numa_hints, is_alignment_guaranteed,
    max_of_min_affinity_counts, merge_permutation, narrowest_hint, BestEffortPolicy, HintMerger,
    NonePolicy, Policy, RestrictedPolicy, SingleNumaNodePolicy, TopologyHint, POLICY_BEST_EFFORT,
    POLICY_NONE, POLICY_RESTRICTED, POLICY_SINGLE_NUMA_NODE,
};
use kubernetes_rs_kubelet::topology::policy_options::{
    new_policy_options, PolicyOptionError, MAX_ALLOWABLE_NUMA_NODES, PREFER_CLOSEST_NUMA_NODES,
};

fn mask(bits: &[i32]) -> BitMask {
    BitMask::new(bits).unwrap()
}

fn hint(bits: &[i32], preferred: bool) -> TopologyHint {
    TopologyHint {
        numa_node_affinity: Some(mask(bits)),
        preferred,
    }
}

fn nil_hint(preferred: bool) -> TopologyHint {
    TopologyHint {
        numa_node_affinity: None,
        preferred,
    }
}

fn providers(
    entries: &[(&str, Option<Vec<TopologyHint>>)],
) -> BTreeMap<String, Option<Vec<TopologyHint>>> {
    entries
        .iter()
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect()
}

fn three_node_info(prefer_closest_numa: bool) -> NUMAInfo {
    let topology = vec![
        NUMANode {
            id: 0,
            distances: Some(vec![10, 20, 30]),
        },
        NUMANode {
            id: 1,
            distances: Some(vec![20, 10, 20]),
        },
        NUMANode {
            id: 2,
            distances: Some(vec![30, 20, 10]),
        },
    ];
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions {
        prefer_closest_numa,
        ..Default::default()
    };
    new_numa_info(&topology, &opts).unwrap()
}

fn three_node_info_defaults() -> NUMAInfo {
    let topology = vec![
        NUMANode {
            id: 0,
            distances: None,
        },
        NUMANode {
            id: 1,
            distances: None,
        },
        NUMANode {
            id: 2,
            distances: None,
        },
    ];
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default();
    new_numa_info(&topology, &opts).unwrap()
}

// ----- BitMask -----

#[test]
fn bitmask_new_and_add_remove() {
    let mut m = mask(&[1, 2]);
    assert!(m.is_set(1) && m.is_set(2) && !m.is_set(0));
    m.add(vec![3].into_iter()).unwrap();
    assert!(m.is_set(3));
    m.remove(vec![1].into_iter()).unwrap();
    assert!(!m.is_set(1) && m.is_set(2) && m.is_set(3));
}

#[test]
fn bitmask_add_rejects_out_of_range() {
    let mut m = mask(&[1]);
    assert!(m.add(vec![-1].into_iter()).is_err());
    assert!(m.add(vec![64].into_iter()).is_err());
    // Partial mutation is NOT allowed.
    let before = m;
    assert!(m.add(vec![0, 64].into_iter()).is_err());
    assert_eq!(m, before);
}

#[test]
fn bitmask_and_or_are_isolated() {
    let mask1 = mask(&[0, 1]);
    let mask2 = mask(&[0, 2]);
    let merged = and(&mask1, [mask2].iter());
    assert!(merged.is_set(0) && !merged.is_set(1) && !merged.is_set(2));
    let union = kubernetes_rs_kubelet::topology::bitmask::or(&mask1, [mask2].iter());
    assert!(union.is_set(0) && union.is_set(1) && union.is_set(2));
    // Inputs are unchanged.
    assert!(mask1.is_set(0) && mask1.is_set(1));
}

#[test]
fn bitmask_any_set_and_is_empty_clear_fill() {
    let mut m = mask(&[0, 2]);
    assert!(m.any_set(&[0, 7]));
    assert!(!m.any_set(&[1, 7]));
    assert!(!m.is_empty());
    m.clear();
    assert!(m.is_empty());
    m.fill();
    assert!(m.count() == 64 && m.is_set(63));
}

#[test]
fn bitmask_comparison_semantics() {
    let a = mask(&[0, 1]);
    let b = mask(&[0]);
    let c = mask(&[1, 2]);
    assert!(b.is_narrower_than(&a));
    // Equal counts: lower-numbered bits win.
    let d = mask(&[0]);
    let e = mask(&[1]);
    assert!(d.is_narrower_than(&e));
    assert!(!e.is_narrower_than(&d));
    assert!(a.is_less_than(&c)); // 0b0011 < 0b0110
    assert!(c.is_greater_than(&a));
    assert!(a.is_equal(&mask(&[0, 1])));
    assert!(!a.is_equal(&b));
}

#[test]
fn bitmask_count_and_get_bits() {
    let m = mask(&[0, 2, 5]);
    assert_eq!(m.count(), 3);
    assert_eq!(m.get_bits(), vec![0, 2, 5]);
}

#[test]
fn bitmask_binary_grouping_and_display() {
    // Minimum width 2 for values under 4.
    let m = mask(&[0]);
    assert_eq!(m.binary(), "01");
    assert_eq!(m.to_string(), "01");

    // mask(0, 1, 2) = 0b111 needs width 4 -> "0111".
    let m3 = mask(&[0, 1, 2]);
    assert_eq!(m3.binary(), "0111");

    // Full mask prints as 64 bits.
    let full = mask(&[
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
        25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47,
        48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63,
    ]);
    assert_eq!(full.binary().len(), 64);
}

#[test]
fn bitmask_iterate_bitmasks_subsets() {
    let mut seen: Vec<Vec<i32>> = Vec::new();
    iterate_bitmasks(&[0, 1, 2], |m| {
        seen.push(m.get_bits());
    });
    // 2^3 - 1 = 7 non-empty subsets.
    assert_eq!(seen.len(), 7);
    assert!(seen.contains(&vec![0]));
    assert!(seen.contains(&vec![1]));
    assert!(seen.contains(&vec![2]));
    assert!(seen.contains(&vec![0, 1]));
    assert!(seen.contains(&vec![0, 2]));
    assert!(seen.contains(&vec![1, 2]));
    assert!(seen.contains(&vec![0, 1, 2]));
}

// ----- NUMAInfo -----

#[test]
fn numa_info_no_prefer_closest_has_empty_distances() {
    let info = three_node_info_defaults();
    assert_eq!(info.nodes, vec![0, 1, 2]);
    // Upstream stores a (nil) entry for every node even without distances.
    assert_eq!(info.numa_distances.0.len(), 3);
    assert!(info.numa_distances.0.values().all(|d| d.is_empty()));
}

#[test]
fn numa_info_prefer_closest_requires_distances() {
    let topology = vec![NUMANode {
        id: 0,
        distances: None,
    }];
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions {
        prefer_closest_numa: true,
        ..Default::default()
    };
    let err = new_numa_info(&topology, &opts).unwrap_err();
    assert_eq!(
        err.to_string(),
        "error getting NUMA distances from cadvisor"
    );
}

#[test]
fn numa_info_prefer_closest_stores_distances() {
    let info = three_node_info(true);
    assert_eq!(info.numa_distances.0.len(), 3);
    assert_eq!(info.numa_distances.0[&1], vec![20, 10, 20]);
}

#[test]
fn numa_info_narrowest_prefers_fewer_bits() {
    let info = three_node_info_defaults();
    let m_small = mask(&[0]);
    let m_big = mask(&[0, 1]);
    assert_eq!(info.narrowest(&m_small, &m_big), m_small);
    // Equal counts: more lower-numbered bits set wins.
    let a = mask(&[0]);
    let b = mask(&[1]);
    assert_eq!(info.narrowest(&a, &b), a);
}

#[test]
fn numa_info_closest_uses_narrowest_for_different_counts() {
    let info = three_node_info(true);
    let m_small = mask(&[0]);
    let m_big = mask(&[0, 1]);
    assert_eq!(info.closest(&m_small, &m_big), m_small);
}

#[test]
fn numa_info_closest_uses_average_for_equal_counts() {
    let info = three_node_info(true);
    // {0,1}: mean of 10,20,20,10 = 15
    // {0,2}: mean of 10,30,30,10 = 20
    let a = mask(&[0, 1]);
    let b = mask(&[0, 2]);
    assert_eq!(info.closest(&a, &b), a);
}

#[test]
fn numa_info_closest_tie_breaks_to_less_than() {
    // Symmetric matrix: {0,1} and {1,2} tie on average -> lower mask wins.
    let topology: Vec<NUMANode> = (0..4)
        .map(|i| NUMANode {
            id: i,
            distances: Some(vec![10, 10, 10, 10]),
        })
        .collect();
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions {
        prefer_closest_numa: true,
        ..Default::default()
    };
    let info = new_numa_info(&topology, &opts).unwrap();

    let a = mask(&[0, 1]);
    let b = mask(&[2, 3]);
    // Equal counts and equal averages -> IsLessThan wins.
    assert_eq!(info.closest(&a, &b), a);
}

#[test]
fn numa_info_default_affinity_mask() {
    let info = three_node_info_defaults();
    assert_eq!(info.default_affinity_mask(), mask(&[0, 1, 2]));
}

#[test]
fn numa_info_calculate_average_for_empty_mask_is_zero() {
    let info = three_node_info_defaults();
    let empty = BitMask::empty();
    assert_eq!(info.numa_distances.calculate_average_for(&empty), 0.0);
}

#[test]
fn numa_info_calculate_average_for_sums_pair_distances() {
    let info = three_node_info(true);
    // {0,1}: (10+20+20+10)/4 = 15
    let m = mask(&[0, 1]);
    assert_eq!(info.numa_distances.calculate_average_for(&m), 15.0);
}

// ----- PolicyOptions -----

#[test]
fn policy_options_defaults() {
    let opts = new_policy_options(&BTreeMap::new()).unwrap();
    assert!(!opts.prefer_closest_numa);
    assert_eq!(opts.max_allowable_numa_nodes, 8);
}

#[test]
fn policy_options_prefer_closest_parses() {
    let mut map = BTreeMap::new();
    map.insert(PREFER_CLOSEST_NUMA_NODES.to_string(), "true".to_string());
    let opts = new_policy_options(&map).unwrap();
    assert!(opts.prefer_closest_numa);
    assert_eq!(opts.max_allowable_numa_nodes, 8);
}

#[test]
fn policy_options_rejects_bad_bool() {
    let mut map = BTreeMap::new();
    map.insert(
        PREFER_CLOSEST_NUMA_NODES.to_string(),
        "not-a-bool".to_string(),
    );
    let err = new_policy_options(&map).unwrap_err();
    assert!(matches!(err, PolicyOptionError::InvalidBool(..)));
}

#[test]
fn policy_options_rejects_unknown_option() {
    let mut map = BTreeMap::new();
    map.insert("bogus-option".to_string(), "true".to_string());
    let err = new_policy_options(&map).unwrap_err();
    assert!(matches!(err, PolicyOptionError::UnknownOption(_)));
}

#[test]
fn policy_options_max_below_minimum_rejected() {
    let mut map = BTreeMap::new();
    map.insert(MAX_ALLOWABLE_NUMA_NODES.to_string(), "7".to_string());
    let err = new_policy_options(&map).unwrap_err();
    assert!(matches!(err, PolicyOptionError::TooSmall(..)));
}

#[test]
fn policy_options_max_above_default_is_allowed() {
    let mut map = BTreeMap::new();
    map.insert(MAX_ALLOWABLE_NUMA_NODES.to_string(), "16".to_string());
    let opts = new_policy_options(&map).unwrap();
    assert_eq!(opts.max_allowable_numa_nodes, 16);
}

// ----- mergePermutation -----

#[test]
fn merge_permutation_single_hint_with_affinity_is_preferred() {
    let merged = merge_permutation(mask(&[0, 1, 2]), &[hint(&[0], true)]);
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0])));
    assert!(merged.preferred);
}

#[test]
fn merge_permutation_all_equal_preferred_stays_preferred() {
    let merged = merge_permutation(mask(&[0, 1, 2]), &[hint(&[0], true), hint(&[0], true)]);
    assert!(merged.preferred);
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0])));
}

#[test]
fn merge_permutation_unequal_affinities_not_preferred() {
    let merged = merge_permutation(mask(&[0, 1, 2]), &[hint(&[0], true), hint(&[0, 1], true)]);
    assert!(!merged.preferred);
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0]))); // AND of masks
}

#[test]
fn merge_permutation_unpreferred_hint_not_preferred() {
    let merged = merge_permutation(mask(&[0, 1, 2]), &[hint(&[0], false)]);
    assert!(!merged.preferred);
}

#[test]
fn merge_permutation_nil_hint_keeps_default_affinity() {
    let merged = merge_permutation(mask(&[0, 1, 2]), &[nil_hint(true)]);
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0, 1, 2])));
    assert!(merged.preferred);
}

// ----- filterProvidersHints -----

#[test]
fn filter_providers_hints_empty_provider_gets_any_numa() {
    let hints = filter_providers_hints(&[BTreeMap::new()]);
    assert_eq!(hints.len(), 1);
    assert_eq!(hints[0], vec![TopologyHint::default()]);
}

#[test]
fn filter_providers_hints_nil_resource_value_gets_any_numa() {
    let mut map = BTreeMap::new();
    map.insert("cpu".to_string(), None);
    let hints = filter_providers_hints(&[map]);
    assert_eq!(hints.len(), 1);
    assert_eq!(hints[0], vec![TopologyHint::default()]);
}

#[test]
fn filter_providers_hints_empty_resource_value_is_not_preferred() {
    let mut map = BTreeMap::new();
    map.insert("cpu".to_string(), Some(vec![]));
    let hints = filter_providers_hints(&[map]);
    assert_eq!(hints.len(), 1);
    assert_eq!(
        hints[0],
        vec![TopologyHint {
            numa_node_affinity: None,
            preferred: false,
        }]
    );
}

#[test]
fn filter_providers_hints_passes_through_hint_lists() {
    let mut map = BTreeMap::new();
    map.insert("cpu".to_string(), Some(vec![hint(&[0], true)]));
    let hints = filter_providers_hints(&[map]);
    assert_eq!(hints, vec![vec![hint(&[0], true)]]);
}

// ----- narrowestHint / maxOfMinAffinityCounts -----

#[test]
fn narrowest_hint_selects_narrowest_and_skips_nil() {
    let hints = vec![nil_hint(true), hint(&[0, 1], true), hint(&[1], true)];
    let winner = narrowest_hint(&hints).unwrap();
    assert_eq!(winner, hint(&[1], true));
}

#[test]
fn narrowest_hint_returns_none_when_no_affinity() {
    let hints = vec![nil_hint(true), nil_hint(false)];
    assert!(narrowest_hint(&hints).is_none());
}

#[test]
fn max_of_min_affinity_counts_tracks_largest_minimum() {
    let filtered = vec![
        vec![hint(&[0, 1], true), hint(&[2], true)], // min 1
        vec![hint(&[0], true)],                      // min 1
        vec![hint(&[0, 1, 2], true)],                // min 3
    ];
    assert_eq!(max_of_min_affinity_counts(&filtered), 3);
}

// ----- HintMerger -----

#[test]
fn hint_merger_empty_hints_falls_back_to_default_affinity() {
    let info = three_node_info_defaults();
    // No providers: hints = [[{nil, true}]] — merged hint = default affinity.
    let merger = HintMerger::new(
        &info,
        vec![vec![TopologyHint {
            numa_node_affinity: None,
            preferred: true,
        }]],
        POLICY_BEST_EFFORT,
        kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
    );
    let merged = merger.merge();
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0, 1, 2])));
    assert!(merged.preferred);
}

#[test]
fn hint_merger_empty_intersection_falls_back_to_default_affinity() {
    let info = three_node_info_defaults();
    // Disjoint masks: merged affinity is empty -> fallback.
    let hints = vec![vec![hint(&[0], true)], vec![hint(&[1], false)]];
    let merger = HintMerger::new(
        &info,
        hints,
        POLICY_BEST_EFFORT,
        kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
    );
    let merged = merger.merge();
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0, 1, 2])));
    assert!(!merged.preferred);
}

#[test]
fn hint_merger_preferred_candidate_wins_in_either_order() {
    let info = three_node_info_defaults();
    // Provider 1 offers a preferred hint and an unpreferred one. In either
    // iteration order, a preferred merged candidate ultimately wins.
    for hints in [
        vec![vec![hint(&[0], true), hint(&[0], false)]],
        vec![vec![hint(&[0], false), hint(&[0], true)]],
    ] {
        let merger = HintMerger::new(
            &info,
            hints,
            POLICY_BEST_EFFORT,
            kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
        );
        let merged = merger.merge();
        assert_eq!(merged.numa_node_affinity, Some(mask(&[0])));
        assert!(merged.preferred);
    }
}

// ----- Policies -----

#[test]
fn none_policy_name_and_merge() {
    let policy = NonePolicy;
    assert_eq!(policy.name(), POLICY_NONE);
    let (hint, admit) = policy.merge(&[]);
    assert!(admit);
    assert_eq!(hint, TopologyHint::default());
}

#[test]
fn best_effort_policy_name_and_admits_unconditionally() {
    let info = three_node_info_defaults();
    let policy = BestEffortPolicy::new(
        info,
        kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
    );
    assert_eq!(policy.name(), POLICY_BEST_EFFORT);
    // Providers with an empty map and an empty resource list still admit.
    let (_, admit) = policy.merge(&[BTreeMap::new(), providers(&[("cpu", Some(vec![]))])]);
    assert!(admit);
}

#[test]
fn best_effort_policy_merges_provider_hints() {
    let info = three_node_info_defaults();
    let policy = BestEffortPolicy::new(
        info,
        kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
    );
    let hints = vec![providers(&[("cpu", Some(vec![hint(&[0], true)]))])];
    let (merged, admit) = policy.merge(&hints);
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0])));
    assert!(admit);
}

#[test]
fn restricted_policy_admits_only_when_preferred() {
    let info = three_node_info_defaults();
    let policy = RestrictedPolicy::new(
        info,
        kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
    );
    assert_eq!(policy.name(), POLICY_RESTRICTED);

    let hints = vec![providers(&[("cpu", Some(vec![hint(&[0], true)]))])];
    let (merged, admit) = policy.merge(&hints);
    assert!(merged.preferred);
    assert!(admit);

    // Provider hint is not preferred -> not admitted.
    let hints = vec![providers(&[("cpu", Some(vec![hint(&[0], false)]))])];
    let (merged, admit) = policy.merge(&hints);
    assert!(!merged.preferred);
    assert!(!admit);
}

#[test]
fn single_numa_node_policy_filters_and_falls_back_to_nil() {
    let info = three_node_info_defaults();
    let policy = SingleNumaNodePolicy::new(
        info,
        kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
    );
    assert_eq!(policy.name(), POLICY_SINGLE_NUMA_NODE);

    // Provider hint spans all NUMA nodes -> normalized to nil (don't care).
    let hints = vec![providers(&[("cpu", Some(vec![hint(&[0, 1, 2], true)]))])];
    let (merged, admit) = policy.merge(&hints);
    // Filtered out by filterSingleNumaHints (count > 1) -> no permutations ->
    // fallback default affinity (non-preferred) -> converted to nil.
    assert_eq!(merged.numa_node_affinity, None);
    assert!(!admit);
}

#[test]
fn single_numa_node_policy_admits_only_single_numa_preferred_hint() {
    let info = three_node_info_defaults();
    let policy = SingleNumaNodePolicy::new(
        info,
        kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
    );

    let hints = vec![providers(&[("cpu", Some(vec![hint(&[0], true)]))])];
    let (merged, admit) = policy.merge(&hints);
    assert_eq!(merged.numa_node_affinity, Some(mask(&[0])));
    assert!(admit);

    // A non-preferred single-NUMA hint never survives filterSingleNumaHints.
    let hints = vec![providers(&[("cpu", Some(vec![hint(&[0], false)]))])];
    let (merged, admit) = policy.merge(&hints);
    assert_eq!(merged.numa_node_affinity, None);
    assert!(!admit);
}

#[test]
fn is_alignment_guaranteed_only_for_single_numa_node() {
    assert!(is_alignment_guaranteed(&SingleNumaNodePolicy::default()));
    assert!(!is_alignment_guaranteed(&BestEffortPolicy::default()));
    assert!(!is_alignment_guaranteed(&NonePolicy));
    assert!(!is_alignment_guaranteed(&RestrictedPolicy::default()));
}

#[test]
fn policy_defaults_trait_object_is_usable() {
    // Smoke test that the policies can be used through the trait object.
    let hints: Vec<BTreeMap<String, Option<Vec<TopologyHint>>>> = vec![];
    let policy: Box<dyn Policy> = Box::new(NonePolicy);
    let (hint, admit) = policy.merge(&hints);
    assert!(admit);
    let _ = hint;
}

#[test]
fn filter_single_numa_hints_keeps_only_preferred_singles_and_nil() {
    let filtered = vec![vec![
        hint(&[0], true),    // kept
        hint(&[0], false),   // dropped (not preferred)
        hint(&[0, 1], true), // dropped (multi-node)
        nil_hint(true),      // kept
        nil_hint(false),     // dropped
    ]];
    let kept = filter_single_numa_hints(&filtered);
    assert_eq!(kept.len(), 1);
    let mut kept_hints = kept[0].clone();
    kept_hints.sort_by_key(|h| {
        (
            h.numa_node_affinity
                .map(|m| m.get_bits())
                .unwrap_or_default(),
            h.preferred,
        )
    });
    assert_eq!(kept_hints.len(), 2);
    assert!(kept_hints.contains(&hint(&[0], true)));
    assert!(kept_hints.contains(&nil_hint(true)));
}

#[test]
fn topo_hint_is_equal_nil_affinity() {
    let a = TopologyHint {
        preferred: true,
        ..Default::default()
    };
    let b = TopologyHint {
        preferred: true,
        ..Default::default()
    };
    assert!(a.is_equal(&b));
    assert!(!a.is_equal(&TopologyHint::default()));
}

#[test]
fn topo_hint_less_than_prefers_preferred_and_narrower() {
    let preferred_wide = hint(&[0, 1], true);
    let unpreferred_narrow = hint(&[0], false);
    assert!(preferred_wide.less_than(&unpreferred_narrow));

    let narrow = hint(&[0], false);
    let wide = hint(&[0, 1], false);
    assert!(narrow.less_than(&wide));
}

// ----- review: Go parity and edge cases -----

#[test]
fn policy_options_bool_accepts_every_go_parse_bool_spelling() {
    for (spelling, want) in [
        ("1", true),
        ("t", true),
        ("T", true),
        ("TRUE", true),
        ("true", true),
        ("True", true),
        ("0", false),
        ("f", false),
        ("F", false),
        ("FALSE", false),
        ("false", false),
        ("False", false),
    ] {
        let mut map = BTreeMap::new();
        map.insert(PREFER_CLOSEST_NUMA_NODES.to_string(), spelling.to_string());
        let opts = new_policy_options(&map).unwrap_or_else(|e| panic!("{spelling}: {e}"));
        assert_eq!(opts.prefer_closest_numa, want, "{spelling}");
    }
}

#[test]
fn policy_options_bool_rejects_what_go_rejects_with_its_message() {
    for bad in ["", "yes", "tRUE", "TrUe", "fAlse", "2", " true", "on"] {
        let mut map = BTreeMap::new();
        map.insert(PREFER_CLOSEST_NUMA_NODES.to_string(), bad.to_string());
        let err = new_policy_options(&map).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "bad value for option \"prefer-closest-numa-nodes\": strconv.ParseBool: parsing {bad:?}: invalid syntax"
            )
        );
    }
}

fn node(id: i32) -> NUMANode {
    NUMANode {
        id,
        distances: None,
    }
}

#[test]
fn numa_info_accepts_node_ids_zero_and_sixty_three() {
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default();
    let info = new_numa_info(&[node(0), node(63)], &opts).unwrap();
    assert_eq!(info.default_affinity_mask(), mask(&[0, 63]));
}

#[test]
fn numa_info_rejects_node_ids_outside_the_bitmask_range() {
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default();
    for bad in [64, -1, i32::MAX, i32::MIN] {
        let err = new_numa_info(&[node(0), node(bad)], &opts).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("NUMA node id {bad} is outside the supported range 0-63")
        );
    }
}

#[test]
fn numa_info_empty_topology_has_an_empty_default_affinity() {
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default();
    let info = new_numa_info(&[], &opts).unwrap();
    assert!(info.nodes.is_empty());
    assert!(info.numa_distances.0.is_empty());
    assert_eq!(info.default_affinity_mask(), BitMask::empty());
}

#[test]
#[should_panic(expected = "missing entry")]
fn numa_distances_missing_entry_panics_like_go_index_out_of_range() {
    // `d[node1][node2]` with a short row: Go panics (index out of range).
    let topology = vec![NUMANode {
        id: 0,
        distances: Some(vec![10]),
    }];
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions {
        prefer_closest_numa: true,
        ..Default::default()
    };
    let info = new_numa_info(&topology, &opts).unwrap();
    info.numa_distances.calculate_average_for(&mask(&[0, 1]));
}

#[test]
#[should_panic]
fn numa_distances_missing_row_panics_like_go_index_out_of_range() {
    // `d[node1]` is nil for an unknown node, and indexing nil panics in Go.
    let info = three_node_info(true);
    info.numa_distances.calculate_average_for(&mask(&[5]));
}

#[test]
fn alignment_guarantee_accepts_trait_objects() {
    let info = three_node_info_defaults();
    let opts = kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default();
    let policies: Vec<Box<dyn Policy>> = vec![
        Box::new(NonePolicy),
        Box::new(BestEffortPolicy::new(info.clone(), opts.clone())),
        Box::new(RestrictedPolicy::new(info.clone(), opts.clone())),
        Box::new(SingleNumaNodePolicy::new(info, opts)),
    ];
    let guaranteed: Vec<bool> = policies
        .iter()
        .map(|p| is_alignment_guaranteed(p.as_ref()))
        .collect();
    assert_eq!(guaranteed, vec![false, false, false, true]);
}

#[test]
fn hint_merger_equal_counts_different_masks_is_order_independent() {
    // Two preferred candidates of equal width: the lower mask wins whichever
    // comes first (`Narrowest` tie-break: IsLessThan).
    let info = three_node_info_defaults();
    for hints in [
        vec![vec![hint(&[1], true), hint(&[0], true)]],
        vec![vec![hint(&[0], true), hint(&[1], true)]],
        vec![vec![hint(&[2], true), hint(&[1], true), hint(&[0], true)]],
    ] {
        let merged = HintMerger::new(
            &info,
            hints,
            POLICY_BEST_EFFORT,
            kubernetes_rs_kubelet::topology::policy_options::PolicyOptions::default(),
        )
        .merge();
        assert_eq!(merged.numa_node_affinity, Some(mask(&[0])));
        assert!(merged.preferred);
    }
}
