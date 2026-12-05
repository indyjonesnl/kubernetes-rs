# selectable-fields oracle

| | |
|---|---|
| Upstream | `Scheme.ConvertFieldLabel` (per-GVK `AddFieldLabelConversionFunc` in `pkg/apis/*/*/conversion.go`, fallback `DefaultMetaV1FieldSelectorConversion`) and each registry strategy's `GetAttrs` (`ToSelectableFields`) |
| Upstream tests | `pkg/registry/*/*/strategy_test.go` (`TestSelectableFieldLabelConversions`, `TestPodToSelectableFields`, ...) |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh selectable-fields` |
| Rust under test | `crates/common/src/field_label.rs`; wired by `crates/api-server/src/handlers/filtering.rs` and `watch.rs` |
| Rust test | `crates/common/tests/it/oracle_selectable_fields.rs` |

## Inputs (`cases.json`, written by `gen_cases.py`)
- `labels`: 40 group/version/kinds (every kind with a registered conversion,
  every served version of them, and kinds that fall back to the default) x 55
  candidate labels (all supported ones, aliases such as `spec.host`, near
  misses, `""`, case and whitespace variants).
- `objects`: v1 objects per kind, decoded and converted to the internal type
  by the real scheme, then run through the kind's `GetAttrs`. Covers absent
  vs zero typed fields, `status.podIP` vs `podIPs`, event `source` fallback,
  nil `nodeName`, cluster-scoped objects that carry a namespace.

## Compared per case
Labels: `ok`, the resolved label (alias target), the exact error text.
Objects: the whole flat field set (keys and values).

## Found by this oracle (fixed)
- Rust accepted any dotted path as a field label on every kind. Upstream
  rejects anything but the kind's whitelist with `field label not supported`,
  or (kinds with no conversion, e.g. apps/v1 Deployment) `"x" is not a known
  field selector: only "metadata.name", "metadata.namespace"`. Rejection is a
  400 before listing or watching (`handlers/get.go:212-224`) and on
  deletecollection (`handlers/delete.go:251-262`).
- apps/v1 ReplicaSet only allows `metadata.name` and `metadata.namespace`;
  `status.replicas` is selectable in the storage set but rejected at the REST
  layer. Same for batch/v1 Job `status.successful` (allowed) vs
  CronJob (default).
- `spec.host` is an alias for `spec.nodeName` on pods.
- `status.podIP` is `PodIPs[0]` after the v1 -> internal conversion, where a
  set `status.podIP` wins over `podIPs`.
- Node has no `metadata.namespace`; Namespace/PV/PVC also select `name`
  ("a bug, but we need to support it for backward compatibility").
- events.k8s.io `regarding.*` / `reportingController` map onto the core
  event's `involvedObject.*` / `reportingComponent`.

## Known divergences
None (`known-divergences.json` is empty).

## Not covered
- `ClusterTrustBundle` and `PodCertificateRequest`: their `getAttrs` are
  unexported in `storage` packages, so the oracle cannot call them. Their
  label whitelists are covered; their field sets are ported from source
  (`certificates/clustertrustbundle/storage/storage.go:68`,
  `podcertificaterequest/storage/storage.go:85`).
- Custom resources: they have no registry strategy; their `selectableFields`
  are validated in `custom_resource.rs` and are not an upstream-Go oracle yet.
- Kinds served by the aggregator or other apiservers (metrics, APIService).
