//! Topology-manager policy options (`pkg/kubelet/cm/topologymanager/policy_options.go`,
//! release-1.35).
//!
//! `PolicyOptions` carries the knobs consumed by the topology manager. The
//! `PreferClosestNUMANodes` and `MaxAllowableNUMANodes` options are both
//! stable in release-1.35 (the alpha/beta gates were removed), so this port
//! does not reproduce the feature-gating machinery. Unknown option names
//! are rejected exactly as upstream does; malformed values are rejected with
//! errors that name the failing option.

use std::collections::BTreeMap;

use thiserror::Error;

/// Option name: prefer the closest NUMA nodes when choosing affinity masks.
pub const PREFER_CLOSEST_NUMA_NODES: &str = "prefer-closest-numa-nodes";
/// Option name: maximum number of NUMA nodes supported.
pub const MAX_ALLOWABLE_NUMA_NODES: &str = "max-allowable-numa-nodes";

/// Default maximum allowable NUMA nodes (upstream package constant
/// `defaultMaxAllowableNUMANodes`).
pub const DEFAULT_MAX_ALLOWABLE_NUMA_NODES: i32 = 8;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PolicyOptionError {
    #[error("unknown Topology Manager Policy option: {0:?}")]
    UnknownOption(String),
    #[error("bad value for option {0:?}: {1}")]
    InvalidBool(String, std::str::ParseBoolError),
    #[error("unable to convert policy option to integer {0:?}: {1}")]
    InvalidInt(String, std::num::ParseIntError),
    #[error("the minimum value of {0:?} should not be less than {1}")]
    TooSmall(String, i32),
}

/// `PolicyOptions`: the parsed policy options.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicyOptions {
    pub prefer_closest_numa: bool,
    pub max_allowable_numa_nodes: i32,
}

/// `NewPolicyOptions`: parse the given options map.
pub fn new_policy_options(
    policy_options: &BTreeMap<String, String>,
) -> Result<PolicyOptions, PolicyOptionError> {
    let mut opts = PolicyOptions {
        max_allowable_numa_nodes: DEFAULT_MAX_ALLOWABLE_NUMA_NODES,
        ..Default::default()
    };

    for (name, value) in policy_options {
        match name.as_str() {
            PREFER_CLOSEST_NUMA_NODES => {
                let parsed: bool = value
                    .parse()
                    .map_err(|e| PolicyOptionError::InvalidBool(name.clone(), e))?;
                opts.prefer_closest_numa = parsed;
            }
            MAX_ALLOWABLE_NUMA_NODES => {
                let parsed: i32 = value
                    .parse()
                    .map_err(|e| PolicyOptionError::InvalidInt(name.clone(), e))?;
                if parsed < DEFAULT_MAX_ALLOWABLE_NUMA_NODES {
                    return Err(PolicyOptionError::TooSmall(
                        name.clone(),
                        DEFAULT_MAX_ALLOWABLE_NUMA_NODES,
                    ));
                }
                if parsed > DEFAULT_MAX_ALLOWABLE_NUMA_NODES {
                    tracing::warn!(
                        max_allowable_numa_nodes = parsed,
                        default_max_allowable_numa_nodes = DEFAULT_MAX_ALLOWABLE_NUMA_NODES,
                        "the value of max-allowable-numa-nodes is more than the default recommended value"
                    );
                }
                opts.max_allowable_numa_nodes = parsed;
            }
            _ => return Err(PolicyOptionError::UnknownOption(name.clone())),
        }
    }
    Ok(opts)
}
