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

Corpus (3845 cases; the first 2151 are the static-graph cases below): three worlds (full, empty, PV/attachment/slice only), seven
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

Event sequences (1680 cases, #4836): `steps` replays informer add/update/delete
events through the REAL `graphPopulator` handlers (`node.AddGraphEventHandlers`
over capturing informers, so the handlers run synchronously), then probes 21
requests as two nodes, with the `PodCertificateRequest` gate off and on. It
covers `updatePod`'s skip rule (node, uid, new ephemeral containers, claim
statuses), pods without a node, shared secrets across a delete, PV claim moves,
VolumeAttachment node moves, the ResourceSlice and PCR add/delete edges and the
nil `UpdateFunc`s. Mutation: an `updatePod` that always skips fails 32 cases.
`rules` cases (14) compare `RulesFor` (`incomplete` + the "does not support user
rule resolution" error for node identities).

Not covered: `DeletedFinalStateUnknown` tombstones.

Regenerate: `conformance/oracle/regen.sh authznode`.
