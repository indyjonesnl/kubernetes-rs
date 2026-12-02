# Oracle: Node authorizer

Upstream (`oracle.go`): the real `plugin/pkg/auth/authorizer/node`
`NodeAuthorizer.Authorize` (graph + `bootstrappolicy.NodeRules()` + the default
`DefaultNodeIdentifier`, default feature gates: `AuthorizeNodeWithSelectors`
and `KubeletServiceAccountTokenForCredentialProviders` on,
`PodCertificateRequest` off). The graph is fed through the exported
`Graph.AddPod/AddPV/AddVolumeAttachment/AddResourceSlice`, as the graph
populator's add handlers do. Output per case: `{decision, reason}`.

Rust: `crates/common/tests/it/oracle_authznode.rs` feeds `GraphPopulator` and
runs `NodeAuthorizer::authorize_opinion`.

Corpus (2151 cases): three worlds (full, empty, PV/attachment/slice only), seven
callers (two nodes, unregistered node, empty node name, node name without the
`system:nodes` group, non-node, group without the username prefix) x requests
on secrets/configmaps/PVCs(+status)/PVs/ResourceClaims/VolumeAttachments/
ServiceAccounts(+token)/leases/CSINodes/Nodes(+status)/ResourceSlices/Pods
(+status, eviction, binding, exec, field selectors, parse error)/the static
rules/non-resource URLs. The rich pod references every object kind the graph
walks (env, envFrom, init containers, projected, CSI/RBD secret refs, PVC,
ephemeral, resource claims and claim statuses, SA token projection).

Result: 0 divergences, 0 pinned. A mutation (a node may no longer `delete`
pods) fails 12 cases.

Not covered: PodCertificateRequest edges (the gate is off by default), graph
updates and deletes (populator update/delete handlers), `RulesFor`.

Regenerate: `conformance/oracle/regen.sh authznode`.
