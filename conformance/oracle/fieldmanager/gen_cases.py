#!/usr/bin/env python3
"""Deterministic case corpus for the fieldmanager oracle.

Each case is a sequence of steps against one object, run through the real
upstream FieldManager (Go) and the Rust field manager. A step is
`create` (create.go UpdateNoErrors), `update` (update.go Update) or `apply`
(patch.go applyPatcher -> FieldManager.Apply).

Every case is written by hand from an upstream test or a rule in the upstream
code (the comment on each says which). There is no random corpus: the field
manager's behaviour is a handful of rules, each of which wants a named case.
"""
import copy
import json
import sys

CASES = []


def case(name, kind, api, steps, schema="builtin", subresource="", crd=None,
         reset=None, same_second=False):
    c = {"name": name, "kind": kind, "apiVersion": api, "schema": schema,
         "subresource": subresource, "steps": steps}
    if crd is not None:
        c["crd"] = crd
    if reset:
        c["resetFields"] = reset
    if same_second:
        c["sameSecond"] = True
    CASES.append(c)


def step(op, manager, obj, force=False):
    s = {"op": op, "manager": manager, "object": obj}
    if force:
        s["force"] = True
    return s


def apply(m, obj, force=False):
    return step("apply", m, obj, force)


def update(m, obj):
    return step("update", m, obj)


def create(m, obj):
    return step("create", m, obj)


# ---------------------------------------------------------------- ConfigMap
def cm(data=None, labels=None, annotations=None, extra=None, name="c"):
    o = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}}
    if labels:
        o["metadata"]["labels"] = labels
    if annotations:
        o["metadata"]["annotations"] = annotations
    if data is not None:
        o["data"] = data
    if extra:
        o.update(extra)
    return o


def cmcase(name, steps, **kw):
    case(name, "ConfigMap", "v1", steps, **kw)


# apply creates the object and records an Apply entry (structuredmerge.go Apply).
cmcase("cm_apply_create", [apply("m1", cm({"a": "1", "b": "2"}))])
cmcase("cm_apply_create_labels", [apply("m1", cm({"a": "1"}, labels={"app": "x"}, annotations={"n": "v"}))])
# update.go:230-254: an applier that drops a key it owned loses the field.
cmcase("cm_apply_twice_drops_key", [
    apply("m1", cm({"a": "1", "b": "2"})),
    apply("m1", cm({"a": "1"})),
])
cmcase("cm_apply_twice_drops_all", [
    apply("m1", cm({"a": "1", "b": "2"})),
    apply("m1", cm()),
])
cmcase("cm_apply_idempotent", [
    apply("m1", cm({"a": "1"})),
    apply("m1", cm({"a": "1"})),
])
cmcase("cm_apply_changes_value", [
    apply("m1", cm({"a": "1"})),
    apply("m1", cm({"a": "2"})),
])
# Conflicts (conflict_test.go, fieldmanager_test.go TestApplyConflict...).
cmcase("cm_conflict_one", [
    apply("m1", cm({"a": "1"})),
    apply("m2", cm({"a": "2"})),
])
cmcase("cm_conflict_one_force", [
    apply("m1", cm({"a": "1"})),
    apply("m2", cm({"a": "2"}), force=True),
])
cmcase("cm_conflict_same_value_shares_ownership", [
    apply("m1", cm({"a": "1"})),
    apply("m2", cm({"a": "1"})),
])
cmcase("cm_conflict_two_same_manager", [
    apply("m1", cm({"a": "1", "b": "2"})),
    apply("m2", cm({"a": "x", "b": "y"})),
])
cmcase("cm_conflict_two_managers", [
    apply("m1", cm({"a": "1"})),
    apply("m2", cm({"b": "2"})),
    apply("m3", cm({"a": "x", "b": "y"})),
])
cmcase("cm_conflict_two_managers_force", [
    apply("m1", cm({"a": "1"})),
    apply("m2", cm({"b": "2"})),
    apply("m3", cm({"a": "x", "b": "y"}), force=True),
])
cmcase("cm_conflict_partial_force_leaves_empty_owner", [
    apply("m1", cm({"a": "1"})),
    apply("m2", cm({"a": "2", "b": "3"}), force=True),
])
cmcase("cm_conflict_manager_name_quoting", [
    apply('m"1\\x', cm({"a": "1"})),
    apply("m2", cm({"a": "2"})),
])
cmcase("cm_conflict_metadata_label", [
    apply("m1", cm(labels={"k": "1"})),
    apply("m2", cm(labels={"k": "2"})),
])
cmcase("cm_conflict_metadata_annotation", [
    apply("m1", cm(annotations={"k": "1"})),
    apply("m2", cm(annotations={"k": "2"})),
])
# A `/` in a map key is part of the key in Path.String().
cmcase("cm_conflict_metadata_slash_keys", [
    apply("m1", cm(labels={"app.kubernetes.io/name": "1"}, annotations={"example.com/note": "1"})),
    apply("m2", cm(labels={"app.kubernetes.io/name": "2"}, annotations={"example.com/note": "2"})),
])
# Conflict order is Set.Iterate's (fieldpath/set.go iteratePrefix): leaf
# members, then children, each by name.
cmcase("cm_conflict_order_across_groups", [
    apply("m1", cm({"b": "1", "a": "1"}, labels={"k": "1"}, annotations={"k": "1"},
                   extra={"binaryData": {"c": "YQ=="}})),
    apply("m2", cm({"b": "2", "a": "2"}, labels={"k": "2"}, annotations={"k": "2"},
                   extra={"binaryData": {"c": "Yg=="}})),
])


def secret(value, type_):
    return {"apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": "s", "labels": {"k": value}},
            "type": type_, "stringData": {"a": value}}


case("secret_conflict_order_leaf_before_children", "Secret", "v1", [
    apply("m1", secret("1", "a")),
    apply("m2", secret("2", "b")),
])
# Apply on top of an Update-owned field: the conflict names the Update entry
# with its apiVersion and time (conflict.go printManager).
cmcase("cm_conflict_with_update_entry", [
    create("u1", cm({"a": "1"})),
    apply("m1", cm({"a": "2"})),
])
cmcase("cm_conflict_with_update_entry_force", [
    create("u1", cm({"a": "1"})),
    apply("m1", cm({"a": "2"}), force=True),
])
# A conflict does not change the object or the entries.
cmcase("cm_conflict_then_succeed", [
    apply("m1", cm({"a": "1"})),
    apply("m2", cm({"a": "2"})),
    apply("m2", cm({"b": "2"})),
])
# Update path (managedfieldsupdater_test.go).
cmcase("cm_create_records_update_entry", [create("u1", cm({"a": "1", "b": "2"}))])
cmcase("cm_create_labels", [create("u1", cm({"a": "1"}, labels={"l": "v"}))])
cmcase("cm_update_adds_key_same_manager", [
    create("u1", cm({"a": "1"})),
    update("u1", cm({"a": "1", "b": "2"})),
])
cmcase("cm_update_adds_key_other_manager", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "b": "2"})),
])
cmcase("cm_update_noop_other_manager_no_entry", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1"})),
])
cmcase("cm_update_takes_applied_field", [
    apply("m1", cm({"a": "1", "b": "2"})),
    update("u1", cm({"a": "changed", "b": "2"})),
])
cmcase("cm_update_removes_applied_field", [
    apply("m1", cm({"a": "1", "b": "2"})),
    update("u1", cm({"a": "1"})),
])
cmcase("cm_update_removes_all_of_owner_drops_entry", [
    apply("m1", cm({"a": "1"})),
    update("u1", cm()),
])
cmcase("cm_update_removes_update_owned_field", [
    create("u1", cm({"a": "1", "b": "2"})),
    update("u2", cm({"a": "1"})),
])
cmcase("cm_update_adds_label", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1"}, labels={"x": "y"})),
])
cmcase("cm_update_then_apply_other_field", [
    create("u1", cm({"a": "1"})),
    apply("m1", cm({"b": "2"})),
])
cmcase("cm_apply_then_update_then_apply_prunes", [
    apply("m1", cm({"a": "1", "b": "2"})),
    update("u1", cm({"a": "1", "b": "2", "c": "3"})),
    apply("m1", cm({"a": "1"})),
])
# A field the applier no longer applies stays if another manager owns it
# (update.go prune / addBackOwnedItems).
cmcase("cm_apply_drop_keeps_shared_field", [
    apply("m1", cm({"a": "1", "b": "2"})),
    apply("m2", cm({"b": "2"})),
    apply("m1", cm({"a": "1"})),
])
cmcase("cm_apply_drop_keeps_update_owned_field", [
    apply("m1", cm({"a": "1", "b": "2"})),
    update("u1", cm({"a": "1", "b": "2", "c": "3"})),
    update("u1", cm({"a": "1", "b": "2", "c": "3x"})),
    apply("m1", cm({"a": "1"})),
])
# skipnonapplied.go: an update on an object with no managers is not tracked,
# the first apply then records the existing fields as before-first-apply.
cmcase("cm_reset_managed_fields_then_apply", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "z": "9"}, extra={"metadata": {"name": "c", "managedFields": []}})),
    apply("m1", cm({"b": "2"})),
])
cmcase("cm_reset_managed_fields_untracked_update", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "z": "9"}, extra={"metadata": {"name": "c", "managedFields": []}})),
    update("u3", cm({"a": "1", "z": "9", "q": "0"})),
])
cmcase("cm_reset_managed_fields_empty_item", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "z": "9"}, extra={"metadata": {"name": "c", "managedFields": [{}]}})),
    apply("m1", cm({"b": "2"})),
])
# decodeLiveOrNew (fieldmanager.go:63-92): a body carrying managedFields wins;
# one that does not decode falls back to the live entries.
CM_MF = [{"manager": "manual", "operation": "Update", "apiVersion": "v1",
          "fieldsType": "FieldsV1", "fieldsV1": {"f:data": {"f:a": {}}}}]
cmcase("cm_update_body_managed_fields_used", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "b": "2"}, extra={"metadata": {"name": "c", "managedFields": CM_MF}})),
])
cmcase("cm_update_body_managed_fields_bad_operation", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "b": "2"}, extra={"metadata": {"name": "c", "managedFields": [
        dict(CM_MF[0], operation="Bogus")]}})),
])
cmcase("cm_update_body_managed_fields_bad_fieldstype", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "b": "2"}, extra={"metadata": {"name": "c", "managedFields": [
        dict(CM_MF[0], fieldsType="FieldsV2")]}})),
])
cmcase("cm_update_body_managed_fields_no_apiversion", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "b": "2"}, extra={"metadata": {"name": "c", "managedFields": [
        {k: v for k, v in CM_MF[0].items() if k != "apiVersion"}]}})),
])
cmcase("cm_update_body_managed_fields_bad_fieldsv1", [
    create("u1", cm({"a": "1"})),
    update("u2", cm({"a": "1", "b": "2"}, extra={"metadata": {"name": "c", "managedFields": [
        dict(CM_MF[0], fieldsV1={"x": {}})]}})),
])
# managerOrUserAgent / BuildManagerIdentifier: empty manager is "unknown"
# (buildmanagerinfo.go).
cmcase("cm_create_empty_manager_is_unknown", [create("", cm({"a": "1"}))])
cmcase("cm_apply_empty_manager_is_unknown", [apply("", cm({"a": "1"}))])
# Apply and Update by the same name are distinct identities.
cmcase("cm_same_manager_name_apply_and_update", [
    apply("m", cm({"a": "1"})),
    update("m", cm({"a": "1", "b": "2"})),
])
# versioncheck.go
cmcase("cm_apply_wrong_apiversion", [
    apply("m1", {"apiVersion": "v2", "kind": "ConfigMap", "metadata": {"name": "c"}, "data": {"a": "1"}}),
])
cmcase("cm_apply_wrong_kind", [
    apply("m1", {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "c"}, "data": {"a": "1"}}),
])
cmcase("cm_apply_no_gvk", [apply("m1", {"metadata": {"name": "c"}, "data": {"a": "1"}})])
# Strict typed schema of a built-in (typeconverter.go ObjectToTyped).
cmcase("cm_apply_unknown_field", [apply("m1", cm({"a": "1"}, extra={"nope": "x"}))])
cmcase("cm_apply_unknown_nested_metadata_field", [
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "nope": 1}, "data": {"a": "1"}}),
])
# structuredmerge.go Apply: the applied configuration must not carry managedFields.
cmcase("cm_apply_with_managed_fields", [
    apply("m1", cm({"a": "1"}, extra={"metadata": {"name": "c", "managedFields": []}})),
])
cmcase("cm_apply_with_managed_fields_null", [
    apply("m1", cm({"a": "1"}, extra={"metadata": {"name": "c", "managedFields": None}})),
])
cmcase("cm_apply_wrong_type_data", [apply("m1", cm("not-a-map"))])
cmcase("cm_apply_wrong_type_value", [apply("m1", cm({"a": 5}))])
cmcase("cm_apply_immutable", [
    apply("m1", cm({"a": "1"}, extra={"immutable": True})),
    apply("m2", cm({"b": "1"}, extra={"immutable": False})),
])
cmcase("cm_apply_binary_data", [apply("m1", cm({"a": "1"}, extra={"binaryData": {"b": "AAEC"}}))])
# stripmeta.go: name, namespace, uid etc. are never owned.
cmcase("cm_apply_strips_metadata", [
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap",
                 "metadata": {"name": "c", "namespace": "ns", "labels": {"k": "v"}}, "data": {"a": "1"}}),
])
# Finalizers are a set, ownerReferences are keyed by uid (metav1.ObjectMeta).
OWNER = {"apiVersion": "v1", "kind": "Pod", "name": "p", "uid": "u-1"}
cmcase("cm_apply_finalizers_set", [
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "finalizers": ["f1", "f2"]}}),
    apply("m2", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "finalizers": ["f3"]}}),
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "finalizers": ["f1"]}}),
])
cmcase("cm_apply_finalizers_shared", [
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "finalizers": ["f1", "f2"]}}),
    apply("m2", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "finalizers": ["f2"]}}),
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "finalizers": ["f1"]}}),
])
cmcase("cm_apply_owner_references_keyed", [
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "ownerReferences": [OWNER]}}),
    apply("m2", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "ownerReferences": [
        dict(OWNER, uid="u-2", name="q")]}}),
])
cmcase("cm_apply_owner_references_conflict", [
    apply("m1", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "ownerReferences": [OWNER]}}),
    apply("m2", {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "ownerReferences": [
        dict(OWNER, name="renamed")]}}),
])
# cap-managers (capmanagers.go): more than 10 Update managers are merged into
# `ancient-changes`. Sorted by time, ties by manager id, so the case must run
# inside one wall-clock second (sameSecond).
cmcase("cm_cap_update_managers", [create("u00", cm({"k00": "v"}))] + [
    update("u%02d" % i, cm(dict(("k%02d" % j, "v") for j in range(i + 1))))
    for i in range(1, 13)
], same_second=True)
cmcase("cm_cap_update_managers_with_applier", [apply("m1", cm({"own": "1"})), update("u00", cm({"own": "1", "k00": "v"}))] + [
    update("u%02d" % i, cm(dict([("own", "1")] + [("k%02d" % j, "v") for j in range(i + 1)])))
    for i in range(1, 12)
], same_second=True)


# --------------------------------------------------------------- Deployment
def dep(spec=None, status=None, labels=None, name="d"):
    o = {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": name}}
    if labels:
        o["metadata"]["labels"] = labels
    if spec is not None:
        o["spec"] = spec
    if status is not None:
        o["status"] = status
    return o


def tmpl(containers, labels=None, extra=None):
    t = {"spec": {"containers": containers}}
    if extra:
        t["spec"].update(extra)
    if labels:
        t["metadata"] = {"labels": labels}
    return t


def depspec(containers, replicas=None, labels=None, sel=None, extra=None):
    s = {"template": tmpl(containers, labels or {"app": "x"}, extra)}
    s["selector"] = {"matchLabels": sel or {"app": "x"}}
    if replicas is not None:
        s["replicas"] = replicas
    return s


def depcase(name, steps, **kw):
    case(name, "Deployment", "apps/v1", steps, **kw)


C1 = {"name": "c1", "image": "i1"}
C2 = {"name": "c2", "image": "i2"}
depcase("dep_apply_create", [apply("m1", dep(depspec([C1], replicas=2)))])
depcase("dep_containers_merge_by_name", [
    apply("m1", dep(depspec([C1]))),
    apply("m2", dep(depspec([C2]))),
])
depcase("dep_containers_image_conflict", [
    apply("m1", dep(depspec([C1]))),
    apply("m2", dep(depspec([dict(C1, image="other")]))),
])
depcase("dep_containers_image_conflict_force", [
    apply("m1", dep(depspec([C1]))),
    apply("m2", dep(depspec([dict(C1, image="other")])), force=True),
])
depcase("dep_replicas_conflict", [
    apply("m1", dep(depspec([C1], replicas=1))),
    apply("m2", dep(depspec([C1], replicas=3))),
])
depcase("dep_replicas_update_takes_ownership", [
    apply("m1", dep(depspec([C1], replicas=1))),
    update("hpa", dep(depspec([C1], replicas=5))),
    apply("m1", dep(depspec([C1], replicas=1))),
])
depcase("dep_replicas_shared_same_value", [
    apply("m1", dep(depspec([C1], replicas=2))),
    apply("m2", dep(depspec([C1], replicas=2))),
])
depcase("dep_drop_container", [
    apply("m1", dep(depspec([C1, C2]))),
    apply("m1", dep(depspec([C1]))),
])
depcase("dep_drop_container_shared_survives", [
    apply("m1", dep(depspec([C1, C2]))),
    apply("m2", dep(depspec([C2]))),
    apply("m1", dep(depspec([C1]))),
])
depcase("dep_container_order_follows_apply", [
    apply("m1", dep(depspec([C1, C2]))),
    apply("m2", dep(depspec([C2, C1]))),
])
depcase("dep_container_insert_between", [
    apply("m1", dep(depspec([C1, {"name": "c3", "image": "i3"}]))),
    apply("m2", dep(depspec([C2]))),
])
depcase("dep_ports_keyed_port_protocol", [
    apply("m1", dep(depspec([dict(C1, ports=[{"containerPort": 80}])]))),
    apply("m2", dep(depspec([dict(C1, ports=[{"containerPort": 80, "protocol": "UDP"}, {"containerPort": 81}])]))),
])
depcase("dep_ports_conflict_on_name", [
    apply("m1", dep(depspec([dict(C1, ports=[{"containerPort": 80, "name": "http"}])]))),
    apply("m2", dep(depspec([dict(C1, ports=[{"containerPort": 80, "name": "web"}])]))),
])
depcase("dep_env_keyed_by_name", [
    apply("m1", dep(depspec([dict(C1, env=[{"name": "A", "value": "1"}])]))),
    apply("m2", dep(depspec([dict(C1, env=[{"name": "B", "value": "2"}])]))),
    apply("m2", dep(depspec([dict(C1, env=[{"name": "A", "value": "9"}])]))),
])
depcase("dep_env_valuefrom", [
    apply("m1", dep(depspec([dict(C1, env=[{"name": "A", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}])]))),
    apply("m2", dep(depspec([dict(C1, env=[{"name": "A", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}}])]))),
])
# args/command are atomic lists: one conflict at the list, not per item.
depcase("dep_args_atomic_list", [
    apply("m1", dep(depspec([dict(C1, args=["a", "b"])]))),
    apply("m2", dep(depspec([dict(C1, args=["a", "c"])]))),
])
depcase("dep_args_atomic_list_same", [
    apply("m1", dep(depspec([dict(C1, args=["a", "b"])]))),
    apply("m2", dep(depspec([dict(C1, args=["a", "b"])]))),
])
# tolerations are atomic in PodSpec (listType=atomic).
depcase("dep_tolerations_atomic", [
    apply("m1", dep(depspec([C1], extra={"tolerations": [{"key": "a", "operator": "Exists"}]}))),
    apply("m2", dep(depspec([C1], extra={"tolerations": [{"key": "b", "operator": "Exists"}]}))),
])
depcase("dep_volumes_keyed_by_name", [
    apply("m1", dep(depspec([C1], extra={"volumes": [{"name": "v1", "emptyDir": {}}]}))),
    apply("m2", dep(depspec([C1], extra={"volumes": [{"name": "v2", "emptyDir": {}}]}))),
])
depcase("dep_volume_mounts_keyed_by_mountpath", [
    apply("m1", dep(depspec([dict(C1, volumeMounts=[{"name": "v1", "mountPath": "/a"}])]))),
    apply("m2", dep(depspec([dict(C1, volumeMounts=[{"name": "v1", "mountPath": "/b"}])]))),
])
# LabelSelector is an atomic struct (x-kubernetes-map-type: atomic) but
# matchLabels inside a pod template's metadata is a granular map.
depcase("dep_selector_atomic_conflict", [
    apply("m1", dep(depspec([C1], sel={"app": "x"}))),
    apply("m2", dep(depspec([C1], sel={"app": "y"}))),
])
depcase("dep_template_labels_granular", [
    apply("m1", dep(depspec([C1], labels={"app": "x", "a": "1"}))),
    apply("m2", dep(depspec([C1], labels={"app": "x", "b": "2"}))),
])
depcase("dep_node_selector_map", [
    apply("m1", dep(depspec([C1], extra={"nodeSelector": {"a": "1"}}))),
    apply("m2", dep(depspec([C1], extra={"nodeSelector": {"b": "2"}}))),
    apply("m2", dep(depspec([C1], extra={"nodeSelector": {"a": "2"}}))),
])
depcase("dep_resources_requests", [
    apply("m1", dep(depspec([dict(C1, resources={"requests": {"cpu": "100m"}})]))),
    apply("m2", dep(depspec([dict(C1, resources={"requests": {"memory": "64Mi"}})]))),
    apply("m2", dep(depspec([dict(C1, resources={"requests": {"cpu": "200m"}})]))),
])
depcase("dep_strategy_rolling_update", [
    apply("m1", dep(depspec([C1], extra=None) | {"strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "25%"}}})),
    apply("m2", dep(depspec([C1], extra=None) | {"strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 1}}})),
])
depcase("dep_unknown_spec_field", [apply("m1", dep(depspec([C1]) | {"bogus": 1}))])
depcase("dep_wrong_type_replicas", [apply("m1", dep(depspec([C1], replicas="two")))])
depcase("dep_wrong_type_containers", [apply("m1", dep(depspec("c1")))])
depcase("dep_container_without_key", [apply("m1", dep(depspec([{"image": "x"}])))])
depcase("dep_duplicate_container_keys", [apply("m1", dep(depspec([C1, dict(C1, image="again")])))])
# int64 fields round-trip (typeconverter ints).
depcase("dep_int_fields", [
    apply("m1", dep(depspec([C1], replicas=3) | {"minReadySeconds": 10, "revisionHistoryLimit": 0})),
    apply("m1", dep(depspec([C1], replicas=3) | {"revisionHistoryLimit": 0})),
])
depcase("dep_bool_pointer_field", [
    apply("m1", dep(depspec([C1]) | {"paused": False})),
    apply("m2", dep(depspec([C1]) | {"paused": True})),
])
# Status through the main resource and through the /status subresource.
depcase("dep_status_main_apply", [
    apply("m1", dep(depspec([C1], replicas=1), status={"replicas": 1})),
])
depcase("dep_status_subresource_apply", [
    apply("m1", dep(depspec([C1], replicas=1))),
    apply("ctrl", dep(status={"replicas": 1, "readyReplicas": 1}), force=False),
], subresource="status")
depcase("dep_status_subresource_conflict_names_subresource", [
    apply("ctrl", dep(status={"replicas": 1})),
    apply("ctrl2", dep(status={"replicas": 2})),
], subresource="status")
depcase("dep_status_conditions_keyed_by_type", [
    apply("ctrl", dep(status={"conditions": [{"type": "Available", "status": "True"}]})),
    apply("ctrl2", dep(status={"conditions": [{"type": "Progressing", "status": "True"}]})),
    apply("ctrl2", dep(status={"conditions": [{"type": "Available", "status": "False"}]})),
], subresource="status")
depcase("dep_subresource_update_entry", [
    create("u1", dep(depspec([C1], replicas=1))),
    update("kcm", dep(depspec([C1], replicas=1), status={"replicas": 1})),
], subresource="status")
# resetFields: the strategy's reset paths are not owned (structuredmerge.go
# 94-117, 122-129).
depcase("dep_reset_fields_status_apply", [
    apply("m1", dep(depspec([C1], replicas=1), status={"replicas": 1})),
], reset={"apps/v1": [["status"]]})
depcase("dep_reset_fields_status_update", [
    create("u1", dep(depspec([C1], replicas=1), status={"replicas": 1})),
    update("u2", dep(depspec([C1], replicas=1), status={"replicas": 2})),
], reset={"apps/v1": [["status"]]})
depcase("dep_reset_fields_spec_on_status_subresource", [
    apply("ctrl", dep(depspec([C1], replicas=1), status={"replicas": 1})),
], subresource="status", reset={"apps/v1": [["spec"]]})


# ---------------------------------------------------------------------- Pod
def pod(spec=None, status=None, labels=None, name="p"):
    o = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name}}
    if labels:
        o["metadata"]["labels"] = labels
    if spec is not None:
        o["spec"] = spec
    if status is not None:
        o["status"] = status
    return o


case("pod_apply_create", "Pod", "v1", [apply("m1", pod({"containers": [C1]}))])
case("pod_containers_merge", "Pod", "v1", [
    apply("m1", pod({"containers": [C1]})),
    apply("m2", pod({"containers": [C2]})),
    apply("m1", pod({"containers": [dict(C1, image="n")]})),
])
case("pod_node_name_update_then_apply", "Pod", "v1", [
    apply("m1", pod({"containers": [C1]})),
    update("scheduler", pod({"containers": [C1], "nodeName": "n1"})),
    apply("m1", pod({"containers": [C1], "nodeName": "n2"})),
])
case("pod_status_subresource", "Pod", "v1", [
    apply("kubelet", pod(status={"phase": "Running", "podIP": "10.0.0.1"})),
    apply("kubelet2", pod(status={"phase": "Pending"})),
    apply("kubelet", pod(status={"phase": "Running", "podIPs": [{"ip": "10.0.0.1"}]})),
], subresource="status")
case("pod_status_conditions", "Pod", "v1", [
    apply("kubelet", pod(status={"conditions": [{"type": "Ready", "status": "True"}]})),
    apply("sched", pod(status={"conditions": [{"type": "PodScheduled", "status": "True"}]})),
], subresource="status")
case("pod_status_container_statuses_by_name", "Pod", "v1", [
    apply("kubelet", pod(status={"containerStatuses": [{"name": "c1", "ready": True, "image": "i", "imageID": "x", "restartCount": 0}]})),
], subresource="status")
case("pod_ephemeral_containers_subresource", "Pod", "v1", [
    apply("dbg", pod({"ephemeralContainers": [{"name": "e1", "image": "busybox"}]})),
], subresource="ephemeralcontainers")
case("pod_dns_and_security_fields", "Pod", "v1", [
    apply("m1", pod({"containers": [C1], "dnsPolicy": "ClusterFirst", "securityContext": {"runAsUser": 1000}})),
    apply("m2", pod({"containers": [C1], "securityContext": {"runAsUser": 2000}})),
])
case("pod_host_aliases_keyed_ip", "Pod", "v1", [
    apply("m1", pod({"containers": [C1], "hostAliases": [{"ip": "1.1.1.1", "hostnames": ["a"]}]})),
    apply("m2", pod({"containers": [C1], "hostAliases": [{"ip": "2.2.2.2", "hostnames": ["b"]}]})),
    apply("m2", pod({"containers": [C1], "hostAliases": [{"ip": "1.1.1.1", "hostnames": ["z"]}]})),
])
case("pod_update_creates", "Pod", "v1", [
    create("u1", pod({"containers": [C1]}, labels={"a": "b"})),
    update("u2", pod({"containers": [C1, C2]}, labels={"a": "b"})),
])


# ------------------------------------------------------------------ Service
def svc(spec=None, status=None, name="s"):
    o = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": name}}
    if spec is not None:
        o["spec"] = spec
    if status is not None:
        o["status"] = status
    return o


P80 = {"port": 80, "protocol": "TCP", "targetPort": 8080}
case("svc_apply_create", "Service", "v1", [apply("m1", svc({"ports": [P80], "selector": {"a": "b"}, "type": "ClusterIP"}))])
case("svc_ports_keyed_port_protocol", "Service", "v1", [
    apply("m1", svc({"ports": [P80]})),
    apply("m2", svc({"ports": [{"port": 80, "protocol": "UDP"}, {"port": 81, "protocol": "TCP"}]})),
])
case("svc_ports_conflict_target_port", "Service", "v1", [
    apply("m1", svc({"ports": [P80]})),
    apply("m2", svc({"ports": [dict(P80, targetPort=9090)]})),
])
case("svc_ports_name_key_less", "Service", "v1", [
    apply("m1", svc({"ports": [{"port": 80}]})),
    apply("m2", svc({"ports": [{"port": 80, "protocol": "TCP"}]})),
])
case("svc_selector_map", "Service", "v1", [
    apply("m1", svc({"selector": {"a": "1"}})),
    apply("m2", svc({"selector": {"b": "2"}})),
    apply("m2", svc({"selector": {"a": "3"}})),
])
case("svc_type_conflict", "Service", "v1", [
    apply("m1", svc({"type": "ClusterIP"})),
    apply("m2", svc({"type": "NodePort"})),
])
case("svc_update_cluster_ip_by_apiserver", "Service", "v1", [
    apply("m1", svc({"ports": [P80]})),
    update("apiserver", svc({"ports": [P80], "clusterIP": "10.0.0.1", "clusterIPs": ["10.0.0.1"]})),
    apply("m1", svc({"ports": [P80]})),
])
case("svc_external_ips_atomic_or_set", "Service", "v1", [
    apply("m1", svc({"externalIPs": ["1.1.1.1", "2.2.2.2"]})),
    apply("m2", svc({"externalIPs": ["2.2.2.2"]})),
])
case("svc_status_load_balancer", "Service", "v1", [
    apply("lb", svc(status={"loadBalancer": {"ingress": [{"ip": "1.2.3.4"}]}})),
    apply("lb2", svc(status={"loadBalancer": {"ingress": [{"ip": "5.6.7.8"}]}})),
], subresource="status")
case("svc_session_affinity_config", "Service", "v1", [
    apply("m1", svc({"sessionAffinity": "ClientIP", "sessionAffinityConfig": {"clientIP": {"timeoutSeconds": 10}}})),
    apply("m2", svc({"sessionAffinity": "ClientIP", "sessionAffinityConfig": {"clientIP": {"timeoutSeconds": 20}}})),
])


# ---------------------------------------------------------------------- Job
def job(spec=None, name="j"):
    o = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name}}
    if spec is not None:
        o["spec"] = spec
    return o


case("job_apply_create", "Job", "batch/v1", [
    apply("m1", job({"template": {"spec": {"containers": [C1], "restartPolicy": "Never"}}, "backoffLimit": 3})),
])
case("job_conflict_backoff_limit", "Job", "batch/v1", [
    apply("m1", job({"template": {"spec": {"containers": [C1], "restartPolicy": "Never"}}, "backoffLimit": 3})),
    apply("m2", job({"template": {"spec": {"containers": [C1], "restartPolicy": "Never"}}, "backoffLimit": 4})),
])
case("job_success_policy_rules_atomic", "Job", "batch/v1", [
    apply("m1", job({"successPolicy": {"rules": [{"succeededIndexes": "0-2"}]}})),
    apply("m2", job({"successPolicy": {"rules": [{"succeededCount": 1}]}})),
])


# ---------------------------------------------------------------------- CRD
def crd_for(schema, preserve=None, version="v1", kind="Widget"):
    d = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "spec": {
            "group": "example.com",
            "scope": "Namespaced",
            "names": {"plural": "widgets", "singular": "widget", "kind": kind, "listKind": kind + "List"},
            "versions": [{"name": version, "served": True, "storage": True,
                          "schema": {"openAPIV3Schema": schema}}],
        },
    }
    if preserve is not None:
        d["spec"]["preserveUnknownFields"] = preserve
    return d


def widget(spec=None, status=None, name="w", extra=None):
    o = {"apiVersion": "example.com/v1", "kind": "Widget", "metadata": {"name": name}}
    if spec is not None:
        o["spec"] = spec
    if status is not None:
        o["status"] = status
    if extra:
        o.update(extra)
    return o


STRUCT = {
    "type": "object",
    "properties": {
        "spec": {
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "count": {"type": "integer"},
                "ratio": {"type": "number"},
                "flag": {"type": "boolean"},
                "port": {"x-kubernetes-int-or-string": True},
                "tags": {"type": "array", "items": {"type": "string"}, "x-kubernetes-list-type": "set"},
                "args": {"type": "array", "items": {"type": "string"}},
                "atomicargs": {"type": "array", "items": {"type": "string"}, "x-kubernetes-list-type": "atomic"},
                "items": {
                    "type": "array",
                    "x-kubernetes-list-type": "map",
                    "x-kubernetes-list-map-keys": ["id"],
                    "items": {"type": "object", "required": ["id"], "properties": {
                        "id": {"type": "string"}, "val": {"type": "string"}}},
                },
                "multikey": {
                    "type": "array",
                    "x-kubernetes-list-type": "map",
                    "x-kubernetes-list-map-keys": ["a", "b"],
                    "items": {"type": "object", "required": ["a", "b"], "properties": {
                        "a": {"type": "string"}, "b": {"type": "integer"}, "v": {"type": "string"}}},
                },
                "granular": {"type": "object", "properties": {"x": {"type": "string"}, "y": {"type": "string"}}},
                "atomicobj": {"type": "object", "x-kubernetes-map-type": "atomic",
                              "properties": {"x": {"type": "string"}, "y": {"type": "string"}}},
                "labels": {"type": "object", "additionalProperties": {"type": "string"}},
                "atomicmap": {"type": "object", "x-kubernetes-map-type": "atomic",
                              "additionalProperties": {"type": "string"}},
                "free": {"type": "object", "x-kubernetes-preserve-unknown-fields": True},
                "untyped": {"x-kubernetes-preserve-unknown-fields": True},
                "nested": {"type": "object", "properties": {"list": {
                    "type": "array", "items": {"type": "object", "properties": {"k": {"type": "string"}}}}}},
            },
        },
        "status": {"type": "object", "properties": {"phase": {"type": "string"},
                                                     "conditions": {"type": "array", "x-kubernetes-list-type": "map",
                                                                    "x-kubernetes-list-map-keys": ["type"],
                                                                    "items": {"type": "object", "properties": {
                                                                        "type": {"type": "string"},
                                                                        "status": {"type": "string"}}}}}},
    },
}


def crdcase(name, steps, schema=None, preserve=None, mode="crd", **kw):
    case(name, "Widget", "example.com/v1", steps, schema=mode,
         crd=crd_for(schema or STRUCT, preserve) if mode == "crd" else None, **kw)


crdcase("crd_apply_create", [apply("m1", widget({"name": "a", "count": 1, "flag": True, "ratio": 1.5}))])
crdcase("crd_conflict_scalar", [
    apply("m1", widget({"name": "a"})),
    apply("m2", widget({"name": "b"})),
])
crdcase("crd_conflict_scalar_force", [
    apply("m1", widget({"name": "a"})),
    apply("m2", widget({"name": "b"}), force=True),
])
crdcase("crd_int_or_string", [
    apply("m1", widget({"port": 80})),
    apply("m2", widget({"port": "http"})),
])
crdcase("crd_set_list", [
    apply("m1", widget({"tags": ["a", "b"]})),
    apply("m2", widget({"tags": ["b", "c"]})),
    apply("m1", widget({"tags": ["a"]})),
])
crdcase("crd_plain_list_is_atomic", [
    apply("m1", widget({"args": ["a", "b"]})),
    apply("m2", widget({"args": ["a", "c"]})),
])
crdcase("crd_atomic_list", [
    apply("m1", widget({"atomicargs": ["a", "b"]})),
    apply("m2", widget({"atomicargs": ["a", "b"]})),
    apply("m3", widget({"atomicargs": ["z"]})),
])
crdcase("crd_map_list", [
    apply("m1", widget({"items": [{"id": "1", "val": "a"}]})),
    apply("m2", widget({"items": [{"id": "2", "val": "b"}]})),
    apply("m2", widget({"items": [{"id": "1", "val": "z"}]})),
])
# An empty associative list has no items to visit (tofieldset.go:111-133), so
# the list itself is not a member of the applier's set.
crdcase("crd_map_list_empty", [apply("m1", widget({"name": "a", "items": []}))])
crdcase("crd_map_list_empty_then_filled", [
    apply("m1", widget({"items": []})),
    apply("m2", widget({"items": [{"id": "1", "val": "a"}]})),
])
crdcase("crd_set_list_empty", [apply("m1", widget({"name": "a", "tags": []}))])
crdcase("crd_map_list_drop", [
    apply("m1", widget({"items": [{"id": "1", "val": "a"}, {"id": "2", "val": "b"}]})),
    apply("m1", widget({"items": [{"id": "2", "val": "b"}]})),
])
crdcase("crd_map_list_multi_key", [
    apply("m1", widget({"multikey": [{"a": "x", "b": 1, "v": "1"}]})),
    apply("m2", widget({"multikey": [{"a": "x", "b": 2, "v": "2"}]})),
    apply("m2", widget({"multikey": [{"a": "x", "b": 1, "v": "3"}]})),
])
crdcase("crd_granular_struct", [
    apply("m1", widget({"granular": {"x": "1"}})),
    apply("m2", widget({"granular": {"y": "2"}})),
])
crdcase("crd_atomic_struct", [
    apply("m1", widget({"atomicobj": {"x": "1"}})),
    apply("m2", widget({"atomicobj": {"y": "2"}})),
])
crdcase("crd_granular_map", [
    apply("m1", widget({"labels": {"a": "1"}})),
    apply("m2", widget({"labels": {"b": "2"}})),
    apply("m2", widget({"labels": {"a": "9"}})),
])
crdcase("crd_atomic_map", [
    apply("m1", widget({"atomicmap": {"a": "1"}})),
    apply("m2", widget({"atomicmap": {"b": "2"}})),
])
crdcase("crd_preserve_unknown_subtree", [
    apply("m1", widget({"free": {"a": {"b": 1}, "l": [1, 2]}})),
    apply("m2", widget({"free": {"a": {"c": 2}}})),
    apply("m2", widget({"free": {"a": {"b": 2}}})),
])
crdcase("crd_untyped_preserve_unknown", [
    apply("m1", widget({"untyped": {"a": 1}})),
    apply("m2", widget({"untyped": {"b": 2}})),
])
crdcase("crd_nested_list_of_structs_is_atomic", [
    apply("m1", widget({"nested": {"list": [{"k": "a"}]}})),
    apply("m2", widget({"nested": {"list": [{"k": "b"}]}})),
])
crdcase("crd_unknown_field_pruned_schema", [
    apply("m1", widget({"name": "a", "nope": 1})),
])
crdcase("crd_unknown_field_preserve_unknown_fields_true", [
    apply("m1", widget({"name": "a", "nope": 1})),
    apply("m2", widget({"nope": 2})),
], preserve=True)
crdcase("crd_wrong_type", [apply("m1", widget({"count": "x"}))])
crdcase("crd_integer_given_float", [apply("m1", widget({"count": 1.5}))])
crdcase("crd_number_given_int", [apply("m1", widget({"ratio": 2}))])
crdcase("crd_status_subresource", [
    apply("ctrl", widget(status={"phase": "Ready", "conditions": [{"type": "A", "status": "True"}]})),
    apply("ctrl2", widget(status={"conditions": [{"type": "B", "status": "True"}]})),
], subresource="status")
crdcase("crd_update_entry_and_apply", [
    create("u1", widget({"name": "a", "tags": ["x"], "items": [{"id": "1", "val": "a"}]})),
    apply("m1", widget({"items": [{"id": "2", "val": "b"}], "tags": ["y"]})),
    apply("m1", widget({"items": [{"id": "1", "val": "b"}]})),
])
crdcase("crd_update_changes_set_list", [
    create("u1", widget({"tags": ["x"]})),
    update("u2", widget({"tags": ["x", "y"]})),
    update("u1", widget({"tags": ["y"]})),
])
crdcase("crd_metadata_embedded", [
    apply("m1", widget({"name": "a"}, extra={"metadata": {"name": "w", "labels": {"l": "1"}, "finalizers": ["f"]}})),
    apply("m2", widget({"name": "a"}, extra={"metadata": {"name": "w", "labels": {"m": "2"}, "finalizers": ["g"]}})),
])
# NewDeducedTypeConverter (typeconverter.go:82): a CRD without a schema.
crdcase("deduced_apply_create", [apply("m1", widget({"a": 1, "b": {"c": "d"}, "l": [1, 2]}))], mode="deduced")
crdcase("deduced_conflict_scalar", [
    apply("m1", widget({"a": 1})),
    apply("m2", widget({"a": 2})),
], mode="deduced")
crdcase("deduced_nested_struct_granular", [
    apply("m1", widget({"b": {"c": "d"}})),
    apply("m2", widget({"b": {"e": "f"}})),
    apply("m2", widget({"b": {"c": "z"}})),
], mode="deduced")
crdcase("deduced_lists_are_atomic", [
    apply("m1", widget({"l": [1, 2]})),
    apply("m2", widget({"l": [1, 2]})),
    apply("m3", widget({"l": [3]})),
], mode="deduced")
crdcase("deduced_list_of_maps_atomic", [
    apply("m1", widget({"l": [{"name": "a", "v": 1}]})),
    apply("m2", widget({"l": [{"name": "b", "v": 1}]})),
], mode="deduced")
crdcase("deduced_drop_field", [
    apply("m1", widget({"a": 1, "b": 2})),
    apply("m1", widget({"a": 1})),
], mode="deduced")
crdcase("deduced_update_and_apply", [
    create("u1", widget({"a": 1})),
    update("u2", widget({"a": 1, "b": {"c": 1}})),
    apply("m1", widget({"b": {"c": 2}})),
    apply("m1", widget({"b": {"c": 2}}), force=True),
], mode="deduced")
crdcase("deduced_null_value", [
    apply("m1", widget({"a": None, "b": 1})),
], mode="deduced")
crdcase("deduced_number_kinds", [
    apply("m1", widget({"i": 1, "f": 1.5, "s": "x", "t": True})),
    apply("m2", widget({"i": 1.0})),
], mode="deduced")


if __name__ == "__main__":
    names = [c["name"] for c in CASES]
    assert len(names) == len(set(names)), "duplicate case names"
    with open(sys.argv[1], "w") as f:
        json.dump(CASES, f, indent=1, sort_keys=True)
        f.write("\n")
