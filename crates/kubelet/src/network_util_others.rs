//! The non-Linux side of `network_util`: `initNetworkUtil` in
//! `pkg/kubelet/kubelet_network_others.go` (release-1.35) does nothing.

/// `func (kl *Kubelet) initNetworkUtil() {}`.
pub async fn init_network_util() {}
