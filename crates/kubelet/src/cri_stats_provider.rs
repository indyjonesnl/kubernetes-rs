//! The CRI stats source selection of `criStatsProvider.listPodStats`.
//!
//! Ports `pkg/kubelet/stats/cri_stats_provider.go` `listPodStats` (:163-190):
//! with `PodAndContainerStatsFromCRI` on, the stats come strictly from CRI
//! `ListPodSandboxStats` (`listPodStatsStrictlyFromCRI`, :257-261); if the
//! runtime answers `Unimplemented` the call falls back to the partially-CRI
//! path, whose CRI input is `ListContainerStats` with an empty filter
//! (`listPodStatsPartiallyFromCRI`, :193-198). Any other error is a legitimate
//! failure and is returned as is.
//!
//! Only the source decision and the CRI calls are ported here; building
//! `statsapi.PodStats` from the result is a later slice.
//!
//! Deliberate deviation: the fallback is logged at `debug` (upstream
//! `logger.V(5)`), and there is no cAdvisor to merge with in the fallback path.

use kubernetes_rs_cri::{v1, CriClient, CriError};
use tonic::Code;
use tracing::debug;

/// Raw CRI stats for the pods of a node, by the path that produced them.
#[derive(Debug, Clone, PartialEq)]
pub enum CriStats {
    /// `ListPodSandboxStats` (strictly from CRI).
    PodSandbox(Vec<v1::PodSandboxStats>),
    /// `ListContainerStats` (partially from CRI).
    Container(Vec<v1::ContainerStats>),
}

/// True for the `status.FromError` + `codes.Unimplemented` check
/// (`cri_stats_provider.go:178-181`); a non-gRPC error is not a fallback case.
pub fn is_unimplemented(err: &CriError) -> bool {
    matches!(err, CriError::Rpc { source, .. } if source.code() == Code::Unimplemented)
}

/// Fetch the CRI stats `listPodStats` builds its result from.
/// `from_cri` is the `PodAndContainerStatsFromCRI` feature gate.
pub async fn list_cri_stats(cri: &mut CriClient, from_cri: bool) -> Result<CriStats, CriError> {
    if from_cri {
        match cri
            .list_pod_sandbox_stats(Some(v1::PodSandboxStatsFilter::default()))
            .await
        {
            Ok(stats) => return Ok(CriStats::PodSandbox(stats)),
            Err(e) if is_unimplemented(&e) => debug!(
                err = %e,
                "CRI implementation must be updated to support ListPodSandboxStats if \\
                 PodAndContainerStatsFromCRI is enabled; falling back to ListContainerStats"
            ),
            Err(e) => return Err(e),
        }
    }
    let stats = cri
        .list_container_stats(Some(v1::ContainerStatsFilter::default()))
        .await?;
    Ok(CriStats::Container(stats))
}
