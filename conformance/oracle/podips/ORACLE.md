# podips oracle

| | |
|---|---|
| Upstream | `Kubelet.sortPodIPs` (`pkg/kubelet/kubelet_pods.go:2051`) and the host-IP block at the end of `generateAPIPodStatus` (`:2005-2040`). Both are methods on `*Kubelet`, so `oracle.go` copies them verbatim with `kl.nodeIPs`, `kl.getHostIPsAnyWay()` and the event recorder replaced by the case inputs and a captured message. `utilnode.GetNodeHostIPs`, `utilnet.*` and `kubecontainer.IsHostNetworkPod` are the real functions |
| Upstream tests | `kubelet_pods_test.go` (`TestSortPodIPs`, `TestGenerateAPIPodStatusHostNetworkPodIPs`), `pkg/util/node/node_test.go` (`TestGetNodeHostIPs`) |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh podips` |
| Rust under test | `crates/kubelet-runtime/src/node_ip.rs` (`sort_pod_ips`, `apply_host_ips`, `get_node_host_ips`, `parse_ip_sloppy`) |
| Rust test | `crates/kubelet/tests/it/oracle_podips.rs` |

## Inputs
3606 cases. `sort`: six node-IP shapes (none, v4, v6, dual both orders, IPv4-mapped) x every
pair from a pool of v4 / v6 / irregular / invalid pod IPs plus 300 seeded longer lists.
`host`: 19 node-address sets (internal / external / hostname / single / dual / invalid) x 10
prior statuses (hostIP, podIP, podIPs) x hostNetwork on/off.

## Compared per case
The sorted pod IPs; or the resulting `hostIP`, `hostIPs`, `podIP`, `podIPs`, the
`HostIPsIPFamilyMismatch` message, and whether `GetNodeHostIPs` errored.

## Found
`::ffff:1.2.3.4` is an IPv4 address in Go (`To4()` non-nil, `String()` is the dotted quad);
`parse_ip_sloppy` kept it IPv6. Fixed in `parse_ip_sloppy`.

## Not covered
`getHostIPsAnyWay`'s node lookup (`getNodeAnyWay`) and the event emission itself.
