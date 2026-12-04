//! NUMA topology information (`pkg/kubelet/cm/topologymanager/numa_info.go`,
//! release-1.35).
//!
//! `NUMAInfo` represents the list of NUMA nodes and the distance matrix
//! between them. It is built from a list of cadvisor-like topology nodes;
//! this module has no cadvisor dependency so the topology manager stays a
//! pure library. The distance matrix is mandatory only when
//! `PreferClosestNUMA` is enabled, matching upstream.

use std::collections::BTreeMap;

use thiserror::Error;

use super::bitmask::BitMask;
use super::policy_options::PolicyOptions;

/// A single NUMA topology node as consumed by `NewNUMAInfo` — a local
/// stand-in for `cadvisorapi.Node` so the topology manager does not take a
/// cadvisor dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NUMANode {
    /// NUMA node id.
    pub id: i32,
    /// Distances from this node to every other node, indexed by NUMA node id
    /// (`None` when the machine does not provide them).
    pub distances: Option<Vec<u64>>,
}

/// `NUMADistances`: map from NUMA node id to the distances from that node to
/// each other node (empty vector when unavailable).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NUMADistances(pub BTreeMap<i32, Vec<u64>>);

/// NUMA topology information.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NUMAInfo {
    /// Node ids present on the machine.
    pub nodes: Vec<i32>,
    pub numa_distances: NUMADistances,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum NUMAInfoError {
    #[error("error getting NUMA distances from cadvisor")]
    MissingDistances,
    /// Not in upstream: `NewNUMAInfo` accepts any id and
    /// `DefaultAffinityMask` drops the `NewBitMask` error, which turns a
    /// topology with an id outside 0-63 into an empty default mask. Reject it
    /// where the topology enters instead.
    #[error("NUMA node id {0} is outside the supported range 0-63")]
    InvalidNodeId(i32),
}

/// `NewNUMAInfo`: build the topology view from the node list.
pub fn new_numa_info(
    topology: &[NUMANode],
    opts: &PolicyOptions,
) -> Result<NUMAInfo, NUMAInfoError> {
    let mut numa_nodes = Vec::new();
    let mut distances = BTreeMap::new();
    for node in topology {
        if !(0..64).contains(&node.id) {
            return Err(NUMAInfoError::InvalidNodeId(node.id));
        }
        numa_nodes.push(node.id);
        // Upstream stores an entry for every node; without PreferClosestNUMA
        // its value is a nil slice.
        let node_distance = if opts.prefer_closest_numa {
            node.distances
                .clone()
                .ok_or(NUMAInfoError::MissingDistances)?
        } else {
            Vec::new()
        };
        distances.insert(node.id, node_distance);
    }
    Ok(NUMAInfo {
        nodes: numa_nodes,
        numa_distances: NUMADistances(distances),
    })
}

impl NUMAInfo {
    /// `Narrowest`: the narrower of two affinity masks.
    pub fn narrowest(&self, m1: &BitMask, m2: &BitMask) -> BitMask {
        if m1.is_narrower_than(m2) {
            *m1
        } else {
            *m2
        }
    }

    /// `Closest`: the mask whose average NUMA distance is lowest.
    /// Different-count masks collapse to the narrowest one.
    pub fn closest(&self, m1: &BitMask, m2: &BitMask) -> BitMask {
        if m1.count() != m2.count() {
            return self.narrowest(m1, m2);
        }
        let m1_distance = self.numa_distances.calculate_average_for(m1);
        let m2_distance = self.numa_distances.calculate_average_for(m2);
        if m1_distance == m2_distance {
            if m1.is_less_than(m2) {
                return *m1;
            }
            return *m2;
        }
        if m1_distance < m2_distance {
            *m1
        } else {
            *m2
        }
    }

    /// `DefaultAffinityMask`: all NUMA nodes.
    pub fn default_affinity_mask(&self) -> BitMask {
        // Ids are range-checked by `new_numa_info`; the fallback only covers
        // a hand-built `NUMAInfo`.
        BitMask::new(&self.nodes).unwrap_or_else(|_| BitMask::empty())
    }
}

impl NUMADistances {
    /// `CalculateAverageFor`: mean of `distances[node1][node2]` across all
    /// node pairs in the mask.
    pub fn calculate_average_for(&self, bm: &BitMask) -> f64 {
        // Upstream never divides by zero here; the empty-mask case is
        // explicitly 0.
        if bm.count() == 0 {
            return 0.0;
        }
        let mut sum = 0.0f64;
        let mut count = 0.0f64;
        let bits = bm.get_bits();
        for &node1 in &bits {
            for &node2 in &bits {
                let value = self
                    .0
                    .get(&node1)
                    .and_then(|d| d.get(node2 as usize))
                    .copied()
                    .unwrap_or_else(|| {
                        panic!("NUMA distances for node {node1} missing entry {node2}")
                    });
                sum += value as f64;
                count += 1.0;
            }
        }
        sum / count
    }
}
