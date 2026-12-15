#!/usr/bin/env python3
"""Writes cases.json deterministically: hand-written scenarios from upstream's
store_test.go / rest tests, plus seeded random operation sequences.

A case is {name, config, steps}. Steps run in order against one fresh Store.
Strings of the form "@N.uid" / "@N.rv" inside `obj` and `options` refer to the
uid / resourceVersion of the object step N returned.
"""
import json
import random
import sys

cases = []


def case(name, steps, **config):
    cases.append({"name": name, "config": config, "steps": steps})


def cm(name=None, data=None, **meta):
    m = dict(meta)
    if name is not None:
        m["name"] = name
    o = {"metadata": m}
    if data is not None:
        o["data"] = data
    return o


def create(obj, **kw):
    return dict(op="create", obj=obj, **kw)


def update(name, obj, **kw):
    return dict(op="update", name=name, obj=obj, **kw)


def get(name, **kw):
    return dict(op="get", name=name, **kw)


def delete(name, options=None, **kw):
    s = dict(op="delete", name=name, **kw)
    if options is not None:
        s["options"] = options
    return s


def delcol(options=None, **kw):
    s = dict(op="deleteCollection", **kw)
    if options is not None:
        s["options"] = options
    return s


D = {"node": "m"}

# --- create ---------------------------------------------------------------
case("create-basic", [create(cm("a", D)), get("a")])
case("create-labels-annotations", [create(cm("a", D, labels={"x": "y"}, annotations={"k": "v"})), get("a")])
case("create-duplicate", [create(cm("a", D)), create(cm("a", D))])
case("create-generate-name", [create(cm(None, D, generateName="gen-")), create(cm(None, D, generateName="gen-"))])
case("create-generate-name-and-name", [create(cm("fixed", D, generateName="gen-"))])
case("create-generate-name-duplicate-name", [create(cm("fixed", D, generateName="gen-")), create(cm("fixed", D, generateName="gen-"))])
case("create-no-name", [create(cm(None, D))])
case("create-invalid-name-uppercase", [create(cm("Not_Valid", D))])
case("create-name-with-slash", [create(cm("a/b", D))])
case("create-name-dotdot", [create(cm("..", D))])
case("create-invalid-data", [create(cm("a", {"invalid": "x"}))])
case("create-client-resource-version", [create(cm("a", D, resourceVersion="5"))])
case("create-client-system-fields", [create(cm("a", D, uid="client-uid", creationTimestamp="2001-01-01T00:00:00Z", deletionTimestamp="2001-01-01T00:00:00Z", deletionGracePeriodSeconds=5)), get("a")])
case("create-client-generation", [create(cm("a", D, generation=7)), get("a")])
case("create-client-generation-bump", [create(cm("a", D, generation=7)), get("a")], bumpGeneration=True)
case("create-client-finalizers", [create(cm("a", D, finalizers=["example.com/f"])), get("a")])
case("create-client-ownerrefs", [create(cm("a", D, ownerReferences=[{"apiVersion": "v1", "kind": "Pod", "name": "p", "uid": "11111111-1111-1111-1111-111111111111"}])), get("a")])
case("create-ns-from-request", [create(cm("a", D), ns="other"), get("a", ns="other"), get("a")])
case("create-ns-mismatch", [create(cm("a", D, namespace="other"))])
case("create-ns-match", [create(cm("a", D, namespace="test")), get("a")])
case("create-no-request-ns", [create(cm("a", D), ns="")])
case("create-no-request-ns-obj-ns", [create(cm("a", D, namespace="test"), ns="")])
case("create-same-name-other-ns", [create(cm("a", D)), create(cm("a", D), ns="other"), get("a", ns="other")])
case("create-dry-run", [create(cm("a", D), dryRun=True), get("a")])
case("create-dry-run-duplicate", [create(cm("a", D)), create(cm("a", D), dryRun=True)])
case("create-dry-run-generate-name", [create(cm(None, D, generateName="gen-"), dryRun=True)])
case("create-deny", [create(cm("a", D), deny=True), get("a")])
case("create-deny-invalid-first", [create(cm("a", {"invalid": "x"}), deny=True)])
case("create-bump-generation", [create(cm("a", D)), get("a")], bumpGeneration=True)
case("create-cluster-scoped", [create(cm("a", D), ns=""), get("a", ns="")], namespaceScoped=False)
case("create-cluster-scoped-obj-ns", [create(cm("a", D, namespace="test"), ns=""), get("a", ns="")], namespaceScoped=False)
case("create-cluster-scoped-request-ns", [create(cm("a", D)), get("a", ns="")], namespaceScoped=False)
case("create-after-delete", [create(cm("a", D)), delete("a"), create(cm("a", D)), get("a")])
case("create-while-terminating", [create(cm("a", D, finalizers=["example.com/f"])), delete("a"), create(cm("a", D))])
case("create-long-generate-name", [create(cm(None, D, generateName="y" * 70 + "-"))])
case("create-empty-generate-name", [create(cm("a", D, generateName=""))])

# --- get ------------------------------------------------------------------
case("get-missing", [get("nope")])
case("get-rv-zero", [create(cm("a", D)), get("a", rv="0")])
case("get-rv-current", [create(cm("a", D)), get("a", rv="@0.rv")])
case("get-no-request-ns", [create(cm("a", D)), get("a", ns="")])
case("get-bad-name", [get("a/b")])
case("get-empty-name", [get("")])
case("get-other-ns", [create(cm("a", D)), get("a", ns="other")])
case("get-cluster-scoped-with-ns", [create(cm("a", D), ns=""), get("a")], namespaceScoped=False)

# --- update ---------------------------------------------------------------
case("update-basic", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv")), get("a")])
case("update-keeps-uid-and-creation", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv", uid="@0.uid")), get("a")])
case("update-stale-rv", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv")), update("a", cm("a", {"node": "o"}, resourceVersion="@0.rv"))])
case("update-garbage-rv", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="abc"))])
case("update-future-rv", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="999999999"))])
case("update-no-rv-unconditional", [create(cm("a", D)), update("a", cm("a", {"node": "n"})), get("a")], allowUnconditionalUpdate=True)
case("update-no-rv-conditional", [create(cm("a", D)), update("a", cm("a", {"node": "n"}))], allowUnconditionalUpdate=False)
case("update-zero-rv-conditional", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="0"))], allowUnconditionalUpdate=False)
case("update-zero-rv-unconditional", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="0")), get("a")], allowUnconditionalUpdate=True)
case("update-noop", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv")), get("a")])
case("update-noop-unconditional", [create(cm("a", D)), update("a", cm("a", D)), get("a")], allowUnconditionalUpdate=True)
case("update-missing", [update("nope", cm("nope", D))])
case("update-missing-with-rv", [update("nope", cm("nope", D, resourceVersion="3"))])
case("update-missing-create-on-update", [update("a", cm("a", D)), get("a")], allowCreateOnUpdate=True)
case("update-missing-create-on-update-uncond", [update("a", cm("a", D)), get("a")], allowCreateOnUpdate=True, allowUnconditionalUpdate=True)
case("update-missing-create-on-update-rv", [update("a", cm("a", D, resourceVersion="7"))], allowCreateOnUpdate=True)
case("update-missing-create-on-update-invalid", [update("a", cm("a", {"invalid": "x"}))], allowCreateOnUpdate=True)
case("update-missing-create-on-update-deny", [update("a", cm("a", D), deny=True)], allowCreateOnUpdate=True)
case("update-missing-force-allow-create", [update("a", cm("a", D), force=True), get("a")])
case("update-missing-force-allow-create-uncond", [update("a", cm("a", D), force=True), get("a")], allowUnconditionalUpdate=True)
case("update-missing-create-on-update-generate-name", [update("a", cm(None, D, generateName="gen-"))], allowCreateOnUpdate=True)
case("update-missing-create-on-update-uid", [update("a", cm("a", D, uid="client-uid"))], allowCreateOnUpdate=True)
case("update-uid-precondition-mismatch", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv", uid="22222222-2222-2222-2222-222222222222"))])
case("update-uid-precondition-mismatch-uncond", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, uid="22222222-2222-2222-2222-222222222222"))], allowUnconditionalUpdate=True)
case("update-uid-precondition-after-recreate", [create(cm("a", D)), delete("a"), create(cm("a", D)), update("a", cm("a", {"node": "n"}, uid="@0.uid"))], allowUnconditionalUpdate=True)
case("update-creation-timestamp-ignored", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv", creationTimestamp="2001-01-01T00:00:00Z")), get("a")])
case("update-deletion-timestamp-ignored", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv", deletionTimestamp="2001-01-01T00:00:00Z", deletionGracePeriodSeconds=3)), get("a")])
case("update-generation-reset", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv", generation=99)), get("a")])
case("update-generation-bump-data", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv", generation=99)), get("a")], bumpGeneration=True)
case("update-generation-bump-labels-only", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv", labels={"x": "y"})), get("a")], bumpGeneration=True)
case("update-generation-bump-twice", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv")), update("a", cm("a", {"node": "o"}, resourceVersion="@1.rv")), get("a")], bumpGeneration=True)
case("update-labels", [create(cm("a", D, labels={"x": "1"})), update("a", cm("a", D, resourceVersion="@0.rv", labels={"x": "2", "y": "3"})), get("a")])
case("update-drop-prepare-label", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv")), get("a")])
case("update-invalid-data", [create(cm("a", D)), update("a", cm("a", {"invalid": "x"}, resourceVersion="@0.rv"))])
case("update-invalid-name", [create(cm("a", D)), update("a", cm("A_b", D, resourceVersion="@0.rv"))])
case("update-name-differs-from-path", [create(cm("a", D)), update("a", cm("b", D, resourceVersion="@0.rv"))])
case("update-empty-name-in-obj", [create(cm("a", D)), update("a", cm(None, D, resourceVersion="@0.rv"))])
case("update-ns-mismatch", [create(cm("a", D)), update("a", cm("a", D, namespace="other", resourceVersion="@0.rv"))])
case("update-ns-empty-in-obj", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv"))])
case("update-no-request-ns", [create(cm("a", D)), update("a", cm("a", D), ns="")])
case("update-cluster-scoped", [create(cm("a", D), ns=""), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv"), ns=""), get("a", ns="")], namespaceScoped=False)
case("update-dry-run", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv"), dryRun=True), get("a")])
case("update-dry-run-create-on-update", [update("a", cm("a", D), dryRun=True), get("a")], allowCreateOnUpdate=True)
case("update-dry-run-stale", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv")), update("a", cm("a", D, resourceVersion="@0.rv"), dryRun=True)])
case("update-deny", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv"), deny=True), get("a")])
case("update-finalizers-add", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv", finalizers=["example.com/f"])), get("a")])
case("update-finalizers-invalid-name", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv", finalizers=["bad name"]))])
case("update-owner-refs", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv", ownerReferences=[{"apiVersion": "v1", "kind": "Pod", "name": "p", "uid": "11111111-1111-1111-1111-111111111111"}])), get("a")])
case("update-owner-refs-invalid", [create(cm("a", D)), update("a", cm("a", D, resourceVersion="@0.rv", ownerReferences=[{"apiVersion": "v1", "kind": "Pod", "name": "p", "uid": ""}]))])

# --- finalizers + deletionTimestamp ----------------------------------------
F = ["example.com/f"]
case("finalizers-delete-pending", [create(cm("a", D, finalizers=F)), delete("a"), get("a")])
case("finalizers-delete-twice", [create(cm("a", D, finalizers=F)), delete("a"), delete("a"), get("a")])
case("finalizers-delete-then-remove", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", D, resourceVersion="@1.rv")), get("a")])
case("finalizers-remove-uncond", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", D)), get("a")], allowUnconditionalUpdate=True)
case("finalizers-remove-one-of-two", [create(cm("a", D, finalizers=["example.com/f", "example.com/g"])), delete("a"), update("a", cm("a", D, resourceVersion="@1.rv", finalizers=["example.com/g"])), get("a")])
case("finalizers-add-while-deleting", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", D, resourceVersion="@1.rv", finalizers=["example.com/f", "example.com/g"])), get("a")])
case("finalizers-remove-while-deleting-dry-run", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", D, resourceVersion="@1.rv"), dryRun=True), get("a")])
case("finalizers-update-data-while-deleting", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", {"node": "n"}, resourceVersion="@1.rv", finalizers=F)), get("a")])
case("finalizers-update-while-deleting-bump", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", {"node": "n"}, resourceVersion="@1.rv", finalizers=F)), get("a")], bumpGeneration=True)
case("finalizers-delete-pending-rv-precondition", [create(cm("a", D, finalizers=F)), delete("a", {"preconditions": {"resourceVersion": "@0.rv"}}), get("a")])
case("finalizers-delete-pending-uid-precondition", [create(cm("a", D, finalizers=F)), delete("a", {"preconditions": {"uid": "@0.uid"}}), get("a")])
case("finalizers-delete-pending-uid-mismatch", [create(cm("a", D, finalizers=F)), delete("a", {"preconditions": {"uid": "33333333-3333-3333-3333-333333333333"}}), get("a")])
case("finalizers-delete-dry-run", [create(cm("a", D, finalizers=F)), delete("a", dryRun=True), get("a")])
case("finalizers-delete-deny", [create(cm("a", D, finalizers=F)), delete("a", deny=True), get("a")])
case("finalizers-delete-then-recreate-conflict", [create(cm("a", D, finalizers=F)), delete("a"), create(cm("a", D))])
case("finalizers-remove-with-deny-update", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", D, resourceVersion="@1.rv"), deny=True), get("a")])
case("finalizers-remove-immediate-delete-return-object", [create(cm("a", D, finalizers=F)), delete("a"), update("a", cm("a", D, resourceVersion="@1.rv"))], returnDeletedObject=True)
case("finalizers-grace-zero", [create(cm("a", D, finalizers=F)), delete("a", {"gracePeriodSeconds": 0}), get("a")])
case("finalizers-grace-zero-graceful", [create(cm("a", D, finalizers=F)), delete("a", {"gracePeriodSeconds": 0}), get("a")], graceful="always")

# --- delete ---------------------------------------------------------------
case("delete-basic", [create(cm("a", D)), delete("a"), get("a")])
case("delete-missing", [delete("nope")])
case("delete-return-deleted-object", [create(cm("a", D)), delete("a")], returnDeletedObject=True)
case("delete-twice", [create(cm("a", D)), delete("a"), delete("a")])
case("delete-uid-precondition-ok", [create(cm("a", D)), delete("a", {"preconditions": {"uid": "@0.uid"}}), get("a")])
case("delete-uid-precondition-mismatch", [create(cm("a", D)), delete("a", {"preconditions": {"uid": "44444444-4444-4444-4444-444444444444"}}), get("a")])
case("delete-rv-precondition-ok", [create(cm("a", D)), delete("a", {"preconditions": {"resourceVersion": "@0.rv"}}), get("a")])
case("delete-rv-precondition-mismatch", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv")), delete("a", {"preconditions": {"resourceVersion": "@0.rv"}}), get("a")])
case("delete-both-preconditions-ok", [create(cm("a", D)), delete("a", {"preconditions": {"uid": "@0.uid", "resourceVersion": "@0.rv"}})])
case("delete-both-preconditions-uid-bad", [create(cm("a", D)), delete("a", {"preconditions": {"uid": "55555555-5555-5555-5555-555555555555", "resourceVersion": "@0.rv"}})])
case("delete-empty-uid-precondition", [create(cm("a", D)), delete("a", {"preconditions": {"uid": ""}}), get("a")])
case("delete-rv-precondition-garbage", [create(cm("a", D)), delete("a", {"preconditions": {"resourceVersion": "abc"}}), get("a")])
case("delete-dry-run", [create(cm("a", D)), delete("a", dryRun=True), get("a")])
case("delete-dry-run-missing", [delete("nope", dryRun=True)])
case("delete-dry-run-return-deleted-object", [create(cm("a", D)), delete("a", dryRun=True)], returnDeletedObject=True)
case("delete-deny", [create(cm("a", D)), delete("a", deny=True), get("a")])
case("delete-no-request-ns", [create(cm("a", D)), delete("a", ns="")])
case("delete-other-ns", [create(cm("a", D)), delete("a", ns="other")])
case("delete-cluster-scoped", [create(cm("a", D), ns=""), delete("a", ns=""), get("a", ns="")], namespaceScoped=False)
case("delete-bad-name", [delete("a/b")])
case("delete-grace-negative", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": -1}), get("a")])
case("delete-grace-zero", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 0}), get("a")])
case("delete-grace-ignored-without-graceful", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), get("a")])

# --- graceful deletion ------------------------------------------------------
for g in ("always", "mutating", "default"):
    case(f"graceful-{g}-default", [create(cm("a", D)), delete("a"), get("a")], graceful=g)
    case(f"graceful-{g}-grace-30", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), get("a")], graceful=g)
    case(f"graceful-{g}-grace-0", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 0}), get("a")], graceful=g)
    case(f"graceful-{g}-grace-negative", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": -1}), get("a")], graceful=g)
    case(f"graceful-{g}-twice", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), delete("a", {"gracePeriodSeconds": 30}), get("a")], graceful=g)
    case(f"graceful-{g}-shorten", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), delete("a", {"gracePeriodSeconds": 5}), get("a")], graceful=g)
    case(f"graceful-{g}-lengthen-ignored", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 5}), delete("a", {"gracePeriodSeconds": 30}), get("a")], graceful=g)
    case(f"graceful-{g}-then-immediate", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), delete("a", {"gracePeriodSeconds": 0}), get("a")], graceful=g)
    case(f"graceful-{g}-dry-run", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}, dryRun=True), get("a")], graceful=g)
    case(f"graceful-{g}-uid-precondition", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30, "preconditions": {"uid": "@0.uid"}}), get("a")], graceful=g)
    case(f"graceful-{g}-uid-mismatch", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30, "preconditions": {"uid": "66666666-6666-6666-6666-666666666666"}}), get("a")], graceful=g)
    case(f"graceful-{g}-rv-precondition", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30, "preconditions": {"resourceVersion": "@0.rv"}}), get("a")], graceful=g)
    case(f"graceful-{g}-rv-mismatch", [create(cm("a", D)), update("a", cm("a", {"node": "n"}, resourceVersion="@0.rv")), delete("a", {"gracePeriodSeconds": 30, "preconditions": {"resourceVersion": "@0.rv"}})], graceful=g)
    case(f"graceful-{g}-deny", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}, deny=True), get("a")], graceful=g)
    case(f"graceful-{g}-return-deleted", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 0})], graceful=g, returnDeletedObject=True)
    case(f"graceful-{g}-with-finalizers", [create(cm("a", D, finalizers=F)), delete("a", {"gracePeriodSeconds": 30}), delete("a", {"gracePeriodSeconds": 0}), get("a")], graceful=g)
    case(f"graceful-{g}-update-while-deleting", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), update("a", cm("a", {"node": "n"}, resourceVersion="@1.rv")), get("a")], graceful=g)
    case(f"graceful-{g}-update-tamper-grace", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), update("a", cm("a", D, resourceVersion="@1.rv", deletionGracePeriodSeconds=1000)), get("a")], graceful=g)
    case(f"graceful-{g}-update-remove-grace", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30}), update("a", cm("a", D, resourceVersion="@1.rv")), get("a")], graceful=g)
    case(f"graceful-{g}-orphan", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30, "propagationPolicy": "Orphan"}), get("a")], graceful=g)
    case(f"graceful-{g}-foreground", [create(cm("a", D)), delete("a", {"gracePeriodSeconds": 30, "propagationPolicy": "Foreground"}), get("a")], graceful=g)

# --- propagation policy / GC finalizers ------------------------------------
for pol in ("Orphan", "Foreground", "Background"):
    case(f"propagation-{pol.lower()}", [create(cm("a", D)), delete("a", {"propagationPolicy": pol}), get("a")])
    case(f"propagation-{pol.lower()}-gc-disabled", [create(cm("a", D)), delete("a", {"propagationPolicy": pol}), get("a")], disableGC=True)
    case(f"propagation-{pol.lower()}-twice", [create(cm("a", D)), delete("a", {"propagationPolicy": pol}), delete("a", {"propagationPolicy": pol}), get("a")])
    case(f"propagation-{pol.lower()}-dry-run", [create(cm("a", D)), delete("a", {"propagationPolicy": pol}, dryRun=True), get("a")])
    case(f"propagation-{pol.lower()}-existing-finalizer", [create(cm("a", D, finalizers=F)), delete("a", {"propagationPolicy": pol}), get("a")])
    case(f"propagation-{pol.lower()}-uid-precondition", [create(cm("a", D)), delete("a", {"propagationPolicy": pol, "preconditions": {"uid": "@0.uid"}}), get("a")])
    case(f"propagation-{pol.lower()}-uid-mismatch", [create(cm("a", D)), delete("a", {"propagationPolicy": pol, "preconditions": {"uid": "77777777-7777-7777-7777-777777777777"}}), get("a")])
    case(f"propagation-{pol.lower()}-rv-precondition", [create(cm("a", D)), delete("a", {"propagationPolicy": pol, "preconditions": {"resourceVersion": "@0.rv"}}), get("a")])
    case(f"propagation-{pol.lower()}-deny", [create(cm("a", D)), delete("a", {"propagationPolicy": pol}, deny=True), get("a")])
    for gc in ("orphan", "deleteDependents", "unsupported"):
        case(f"propagation-{pol.lower()}-gcpolicy-{gc}", [create(cm("a", D)), delete("a", {"propagationPolicy": pol}), get("a")], gcPolicy=gc)
case("propagation-orphan-return-deleted", [create(cm("a", D)), delete("a", {"propagationPolicy": "Orphan"})], returnDeletedObject=True)
case("propagation-invalid-value", [create(cm("a", D)), delete("a", {"propagationPolicy": "Sideways"}), get("a")])
case("propagation-orphan-dependents-true", [create(cm("a", D)), delete("a", {"orphanDependents": True}), get("a")])
case("propagation-orphan-dependents-false", [create(cm("a", D)), delete("a", {"orphanDependents": False}), get("a")])
case("propagation-orphan-dependents-and-policy", [create(cm("a", D)), delete("a", {"orphanDependents": True, "propagationPolicy": "Orphan"}), get("a")])
case("propagation-orphan-dependents-true-gc-disabled", [create(cm("a", D)), delete("a", {"orphanDependents": True}), get("a")], disableGC=True)
case("propagation-orphan-dependents-true-gcpolicy-delete", [create(cm("a", D)), delete("a", {"orphanDependents": True}), get("a")], gcPolicy="deleteDependents")
case("propagation-orphan-dependents-false-gcpolicy-orphan", [create(cm("a", D)), delete("a", {"orphanDependents": False}), get("a")], gcPolicy="orphan")
case("propagation-existing-orphan-finalizer", [create(cm("a", D, finalizers=["orphan"])), delete("a"), get("a")])
case("propagation-existing-orphan-finalizer-background", [create(cm("a", D, finalizers=["orphan"])), delete("a", {"propagationPolicy": "Background"}), get("a")])
case("propagation-existing-orphan-finalizer-foreground", [create(cm("a", D, finalizers=["orphan"])), delete("a", {"propagationPolicy": "Foreground"}), get("a")])
case("propagation-existing-foreground-finalizer", [create(cm("a", D, finalizers=["foregroundDeletion"])), delete("a"), get("a")])
case("propagation-existing-foreground-finalizer-orphan", [create(cm("a", D, finalizers=["foregroundDeletion"])), delete("a", {"propagationPolicy": "Orphan"}), get("a")])
case("propagation-existing-both-finalizers", [create(cm("a", D, finalizers=["foregroundDeletion", "orphan"])), delete("a"), get("a")])
case("propagation-existing-both-finalizers-orphan", [create(cm("a", D, finalizers=["foregroundDeletion", "orphan"])), delete("a", {"propagationPolicy": "Orphan"}), get("a")])
case("propagation-existing-both-finalizers-foreground", [create(cm("a", D, finalizers=["foregroundDeletion", "orphan"])), delete("a", {"propagationPolicy": "Foreground"}), get("a")])
case("propagation-default-gcpolicy-orphan", [create(cm("a", D)), delete("a"), get("a")], gcPolicy="orphan")
case("propagation-default-gcpolicy-orphan-gc-disabled", [create(cm("a", D)), delete("a"), get("a")], gcPolicy="orphan", disableGC=True)
case("propagation-default-gcpolicy-delete", [create(cm("a", D)), delete("a"), get("a")], gcPolicy="deleteDependents")
case("propagation-default-gcpolicy-unsupported", [create(cm("a", D)), delete("a"), get("a")], gcPolicy="unsupported")
case("propagation-finalizer-then-remove", [create(cm("a", D)), delete("a", {"propagationPolicy": "Orphan"}), update("a", cm("a", D, resourceVersion="@1.rv")), get("a")])
case("propagation-foreground-remove-finalizer", [create(cm("a", D)), delete("a", {"propagationPolicy": "Foreground"}), update("a", cm("a", D, resourceVersion="@1.rv")), get("a")])
case("propagation-foreground-then-background-delete", [create(cm("a", D)), delete("a", {"propagationPolicy": "Foreground"}), delete("a", {"propagationPolicy": "Background"}), get("a")])
case("propagation-orphan-then-foreground-delete", [create(cm("a", D)), delete("a", {"propagationPolicy": "Orphan"}), delete("a", {"propagationPolicy": "Foreground"}), get("a")])
case("propagation-foreground-then-orphan-delete", [create(cm("a", D)), delete("a", {"propagationPolicy": "Foreground"}), delete("a", {"propagationPolicy": "Orphan"}), get("a")])
case("propagation-orphan-grace", [create(cm("a", D)), delete("a", {"propagationPolicy": "Orphan", "gracePeriodSeconds": 30}), get("a")])
case("propagation-foreground-grace-zero", [create(cm("a", D)), delete("a", {"propagationPolicy": "Foreground", "gracePeriodSeconds": 0}), get("a")])

# --- delete collection ------------------------------------------------------
case("delcol-empty", [delcol()])
case("delcol-all", [create(cm("a", D)), create(cm("b", D)), create(cm("c", D)), delcol(), get("a"), get("b")])
case("delcol-label-selector", [create(cm("a", D, labels={"x": "1"})), create(cm("b", D, labels={"x": "2"})), create(cm("c", D, labels={"x": "1"})), delcol(labelSelector="x=1"), get("a"), get("b")])
case("delcol-label-selector-none", [create(cm("a", D, labels={"x": "1"})), delcol(labelSelector="x=9"), get("a")])
case("delcol-label-selector-invalid", [create(cm("a", D)), delcol(labelSelector="x=1,,"), get("a")])
case("delcol-other-ns", [create(cm("a", D)), create(cm("b", D), ns="other"), delcol(), get("a"), get("b", ns="other")])
case("delcol-no-request-ns", [create(cm("a", D)), create(cm("b", D), ns="other"), delcol(ns=""), get("a"), get("b", ns="other")])
case("delcol-cluster-scoped", [create(cm("a", D), ns=""), create(cm("b", D), ns=""), delcol(ns=""), get("a", ns="")], namespaceScoped=False)
case("delcol-finalizers", [create(cm("a", D, finalizers=F)), create(cm("b", D)), delcol(), get("a"), get("b")])
case("delcol-dry-run", [create(cm("a", D)), create(cm("b", D)), delcol(dryRun=True), get("a")])
case("delcol-deny", [create(cm("a", D)), create(cm("b", D)), delcol(deny=True), get("a"), get("b")])
case("delcol-graceful", [create(cm("a", D)), create(cm("b", D)), delcol({"gracePeriodSeconds": 30}), get("a")], graceful="always")
case("delcol-graceful-mutating", [create(cm("a", D)), create(cm("b", D)), delcol(), get("a")], graceful="mutating")
case("delcol-orphan", [create(cm("a", D)), create(cm("b", D)), delcol({"propagationPolicy": "Orphan"}), get("a")])
case("delcol-foreground", [create(cm("a", D)), create(cm("b", D)), delcol({"propagationPolicy": "Foreground"}), get("a")])
case("delcol-precondition-uid", [create(cm("a", D)), create(cm("b", D)), delcol({"preconditions": {"uid": "@0.uid"}}), get("a"), get("b")])
case("delcol-return-deleted", [create(cm("a", D)), create(cm("b", D)), delcol()], returnDeletedObject=True)
case("delcol-invalid-options", [create(cm("a", D)), delcol({"propagationPolicy": "Sideways"}), get("a")])
case("delcol-order", [create(cm(n, D)) for n in ["z", "m", "a", "k"]] + [delcol()])

# --- seeded random sequences ------------------------------------------------
rng = random.Random(4980)
CONFIGS = [
    {},
    {"allowUnconditionalUpdate": True},
    {"allowCreateOnUpdate": True, "allowUnconditionalUpdate": True},
    {"graceful": "always", "bumpGeneration": True},
    {"graceful": "mutating", "gcPolicy": "orphan"},
    {"graceful": "default", "gcPolicy": "deleteDependents", "bumpGeneration": True},
    {"gcPolicy": "deleteDependents", "allowUnconditionalUpdate": True},
    {"gcPolicy": "unsupported", "graceful": "always"},
    {"disableGC": True, "returnDeletedObject": True},
    {"namespaceScoped": False, "bumpGeneration": True, "allowUnconditionalUpdate": True},
    {"allowCreateOnUpdate": True, "bumpGeneration": True},
]
NAMES = ["a", "b", "c"]
FINAL = [None, None, ["example.com/f"], ["example.com/f", "example.com/g"], ["foregroundDeletion"], ["orphan"]]
for i in range(120):
    cfg = dict(rng.choice(CONFIGS))
    scoped = cfg.get("namespaceScoped", True)
    steps = []
    last = {}  # name -> index of the latest step that touched it
    for _ in range(rng.randint(4, 12)):
        name = rng.choice(NAMES)
        ns = {} if scoped else {"ns": ""}
        op = rng.choices(["create", "update", "delete", "get", "deleteCollection"], [4, 5, 4, 2, 1])[0]
        if op == "create":
            meta = {}
            if rng.random() < 0.15:
                meta["generateName"] = "g" + rng.choice("xy") + "-"
            else:
                meta["name"] = name
            f = rng.choice(FINAL)
            if f:
                meta["finalizers"] = f
            if rng.random() < 0.2:
                meta["labels"] = {"k": rng.choice("12")}
            steps.append(create({"metadata": meta, "data": {"node": rng.choice("mn")}}, **ns, **({"dryRun": True} if rng.random() < 0.1 else {})))
        elif op == "update":
            meta = {"name": name}
            r = rng.random()
            if name in last and r < 0.55:
                meta["resourceVersion"] = f"@{last[name]}.rv"
            elif r < 0.7:
                meta["resourceVersion"] = "0"
            if name in last and rng.random() < 0.2:
                meta["uid"] = f"@{last[name]}.uid"
            f = rng.choice(FINAL)
            if f is not None:
                meta["finalizers"] = f
            if rng.random() < 0.1:
                meta["generation"] = rng.randint(1, 50)
            if rng.random() < 0.2:
                meta["labels"] = {"k": rng.choice("12")}
            steps.append(update(name, {"metadata": meta, "data": {"node": rng.choice("mn")}}, **ns, **({"dryRun": True} if rng.random() < 0.1 else {}), **({"force": True} if rng.random() < 0.1 else {})))
        elif op == "delete":
            opt = {}
            if rng.random() < 0.4:
                opt["gracePeriodSeconds"] = rng.choice([0, 1, 5, 30])
            if rng.random() < 0.4:
                opt["propagationPolicy"] = rng.choice(["Orphan", "Foreground", "Background"])
            if rng.random() < 0.08:
                opt["orphanDependents"] = rng.choice([True, False])
            if name in last and rng.random() < 0.25:
                opt["preconditions"] = {"uid": f"@{last[name]}.uid"}
            if name in last and rng.random() < 0.15:
                opt.setdefault("preconditions", {})["resourceVersion"] = f"@{last[name]}.rv"
            steps.append(delete(name, opt or None, **ns, **({"dryRun": True} if rng.random() < 0.1 else {})))
        elif op == "get":
            steps.append(get(name, **ns))
        else:
            opt = {}
            if rng.random() < 0.3:
                opt["propagationPolicy"] = rng.choice(["Orphan", "Foreground", "Background"])
            steps.append(delcol(opt or None, **ns))
        last[name] = len(steps) - 1
    case(f"random-{i:03d}", steps, **cfg)

out = sys.argv[1] if len(sys.argv) > 1 else "cases.json"
with open(out, "w") as f:
    json.dump({"cases": cases}, f, indent=1, sort_keys=True)
    f.write("\n")
print(f"{len(cases)} cases", file=sys.stderr)
