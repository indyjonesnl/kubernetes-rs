#!/usr/bin/env python3
"""Deterministically write cases.json for the watch oracle."""
import json, random, sys

def o(name, rv, v=1): return {"name": name, "rv": str(rv), "v": v}
def ev(t, name, rv, v=1): return {"type": t, "name": name, "rv": str(rv), "v": v}
def err(kind): return {"type": "ERROR", "err": kind}
def L(items, rv, paginated=False): return {"items": items, "rv": str(rv), "paginated": paginated}
def Le(kind): return {"error": kind}
def W(events, end="hang"): return {"events": events, "end": end}
def We(kind): return {"error": kind}

cases = []
def add(id, lists, watches, consumer=None):
    c = {"id": id, "lists": lists, "watches": watches}
    if consumer: c["consumer"] = consumer
    cases.append(c)

# -- initial list and plain watch
add("list-only", [L([o("a", 10), o("b", 11)], 12)], [W([])])
add("empty-list", [L([], 5)], [W([])])
add("watch-add-modify-delete", [L([o("a", 10)], 10)],
    [W([ev("ADDED", "b", 11), ev("MODIFIED", "a", 12, 2), ev("DELETED", "b", 13)])])
add("watch-add-existing-key", [L([o("a", 10)], 10)], [W([ev("ADDED", "a", 11, 5)])])
add("watch-modify-unknown-key", [L([], 10)], [W([ev("MODIFIED", "z", 11, 2)])])
add("watch-delete-unknown-key", [L([o("a", 10)], 10)], [W([ev("DELETED", "z", 11)])])
add("watch-bookmark-advances-rv", [L([o("a", 10)], 10)], [W([ev("BOOKMARK", "", 20)])])
add("watch-bookmark-no-store-change", [L([o("a", 10)], 10)],
    [W([ev("MODIFIED", "a", 11, 2), ev("BOOKMARK", "", 15), ev("MODIFIED", "a", 16, 3)])])
add("watch-event-empty-rv", [L([o("a", 10)], 10)], [W([ev("MODIFIED", "a", "", 2)])])
add("watch-many-events", [L([o("a", 1)], 1)],
    [W([ev("ADDED", f"n{i}", 2 + i, i) for i in range(10)])])
add("watch-delete-then-readd", [L([o("a", 10)], 10)],
    [W([ev("DELETED", "a", 11), ev("ADDED", "a", 12, 7)])])
# -- graceful watch close with events: rewatch from the last rv, no relist
add("watch-close-rewatch", [L([o("a", 10)], 10)],
    [W([ev("MODIFIED", "a", 11, 2)], "close"), W([ev("MODIFIED", "a", 12, 3)])])
add("watch-close-rewatch-after-bookmark", [L([o("a", 10)], 10)],
    [W([ev("BOOKMARK", "", 30)], "close"), W([])])
add("watch-close-twice", [L([o("a", 10)], 10)],
    [W([ev("ADDED", "b", 11)], "close"), W([ev("ADDED", "c", 12)], "close"), W([])])
# -- very short watch: closed with no events -> VeryShortWatchError -> relist
add("watch-close-no-events-relists", [L([o("a", 10)], 10), L([o("a", 10), o("b", 12)], 13)],
    [W([], "close"), W([])])
add("watch-close-no-events-relist-deletes", [L([o("a", 10), o("b", 11)], 11), L([o("a", 10)], 12)],
    [W([], "close"), W([])])
add("watch-close-no-events-relist-updates", [L([o("a", 10)], 10), L([o("a", 15, 9)], 16)],
    [W([], "close"), W([])])
# -- errors
add("watch-error-expired-relists", [L([o("a", 10)], 10), L([o("a", 10), o("b", 21)], 22)],
    [W([ev("MODIFIED", "a", 11, 2), err("expired")]), W([])])
add("watch-error-expired-relist-uses-last-rv", [L([o("a", 10)], 10), L([o("a", 31)], 32)],
    [W([ev("MODIFIED", "a", 30, 2), err("expired")]), W([])])
add("watch-error-gone-relists", [L([o("a", 10)], 10), L([o("a", 10)], 22)],
    [W([err("gone")]), W([])])
add("watch-error-internal-relists", [L([o("a", 10)], 10), L([o("a", 10), o("c", 14)], 15)],
    [W([ev("ADDED", "b", 11), err("internal")]), W([])])
add("watch-error-other-relists", [L([o("a", 10)], 10), L([o("a", 10)], 11)],
    [W([err("other")]), W([])])
add("watch-error-relist-deletes", [L([o("a", 10), o("b", 11)], 11), L([o("a", 10)], 20)],
    [W([ev("MODIFIED", "a", 12, 2), err("expired")]), W([])])
add("watch-establish-error-relists", [L([o("a", 10)], 10), L([o("a", 10), o("b", 12)], 13)],
    [We("other"), W([])])
add("watch-establish-expired-relists", [L([o("a", 10)], 10), L([o("a", 10)], 99)],
    [We("expired"), W([])])
add("watch-429-retries-watch-no-relist", [L([o("a", 10)], 10)],
    [We("429"), W([ev("MODIFIED", "a", 11, 2)])])
add("watch-event-429-retries-watch", [L([o("a", 10)], 10)],
    [W([ev("MODIFIED", "a", 11, 2), err("429")]), W([ev("MODIFIED", "a", 12, 3)])])
add("list-error-expired-retry-from-empty", [Le("expired"), L([o("a", 5)], 6)], [W([])])
add("list-error-toolarge-retry", [Le("toolarge"), L([o("a", 5)], 6)], [W([])])
add("list-error-other-stops-run", [Le("other"), L([o("a", 5)], 6)], [W([])])
add("relist-after-expired-list", [L([o("a", 10)], 10), Le("expired"), L([o("a", 40)], 41)],
    [W([ev("MODIFIED", "a", 30, 2), err("expired")]), W([])])
# -- pagination: first list paginated -> keep paging on relist
add("paginated-initial-list", [L([o("a", 1), o("b", 2), o("c", 3)], 4, True)], [W([])])
add("paginated-relist-keeps-limit", [L([o("a", 1), o("b", 2)], 4, True), L([o("a", 1), o("b", 2)], 9, True)],
    [W([err("expired")]), W([])])
add("unpaginated-relist-limit-zero", [L([o("a", 1)], 4), L([o("a", 1)], 9)],
    [W([ev("MODIFIED", "a", 5, 2), err("expired")]), W([])])
# -- multiple relists
add("relist-twice", [L([o("a", 1)], 1), L([o("a", 1), o("b", 3)], 4), L([o("b", 3)], 7)],
    [W([err("expired")]), W([err("expired")]), W([])])
add("deleted-event-then-relist-missing", [L([o("a", 1), o("b", 2)], 2), L([o("a", 1)], 9)],
    [W([ev("DELETED", "b", 3), err("expired")]), W([])])

# -- seeded random event streams over a small key space
rnd = random.Random(20260702)
keys = ["a", "b", "c", "d"]
for i in range(40):
    rv = 1
    items = [o(k, (rv := rv + 1), 1) for k in keys if rnd.random() < 0.6]
    lists = [L(items, rv)]
    watches = []
    nsess = rnd.randint(1, 3)
    for s in range(nsess):
        evs = []
        for _ in range(rnd.randint(0, 6)):
            rv += 1
            t = rnd.choice(["ADDED", "MODIFIED", "MODIFIED", "DELETED", "BOOKMARK"])
            evs.append(ev(t, "" if t == "BOOKMARK" else rnd.choice(keys), rv, rnd.randint(1, 9)))
        last = s == nsess - 1
        kind = rnd.choice(["close", "err-expired", "err-other", "hang"]) if not last else "hang"
        if kind == "err-expired": evs.append(err("expired")); watches.append(W(evs, "close"))
        elif kind == "err-other": evs.append(err("other")); watches.append(W(evs, "close"))
        elif kind == "close": watches.append(W(evs, "close"))
        else: watches.append(W(evs, "hang" if last else "close"))
        if kind in ("err-expired", "err-other") or (kind == "close" and not evs):
            # the reflector relists next: give it a fresh list
            rv += 1
            items = [o(k, (rv := rv + 1), rnd.randint(1, 9)) for k in keys if rnd.random() < 0.6]
            lists.append(L(items, rv))
    add(f"rand-{i}", lists, watches)

# -- lagging consumer (see oracle.go gatedStore): nothing is popped until the
# script is over, so a re-list's Replace and the watch events that follow it
# meet keys that are still queued. DeltaFIFO coalesces them (dedupDeltas /
# isDeletionDup, delta_fifo.go:380-418).
lag = lambda id, lists, watches: add(id, lists, watches, "lagging")
# a re-list drops b, then the watch reports the real delete of b: one real
# OnDelete (what rand-8 / rand-26 used to show by accident of scheduling)
lag("lag-relist-drops-then-real-delete", [L([o("a", 10), o("b", 11)], 11), L([o("a", 10)], 20)],
    [W([ev("MODIFIED", "a", 12, 2), err("expired")], "close"), W([ev("DELETED", "b", 21)])])
lag("lag-relist-drops-no-real-delete", [L([o("a", 10), o("b", 11)], 11), L([o("a", 10)], 20)],
    [W([err("expired")], "close"), W([])])
lag("lag-real-delete-then-relist-drops", [L([o("a", 10), o("b", 11)], 11), L([o("a", 10)], 30)],
    [W([ev("DELETED", "b", 12), err("expired")], "close"), W([])])
lag("lag-add-update-delete-coalesce", [L([o("a", 10)], 10)],
    [W([ev("ADDED", "b", 11), ev("MODIFIED", "b", 12, 2), ev("DELETED", "b", 13)])])
lag("lag-delete-unknown-key", [L([o("a", 10)], 10)], [W([ev("DELETED", "z", 11)])])
lag("lag-delete-key-in-queue-only", [L([o("a", 10)], 10)],
    [W([ev("ADDED", "b", 11), ev("DELETED", "b", 12), ev("ADDED", "b", 13, 4)])])
lag("lag-relist-twice-same-keys", [L([o("a", 1)], 1), L([o("a", 1), o("b", 3)], 4), L([o("b", 3)], 7)],
    [W([err("expired")], "close"), W([err("expired")], "close"), W([])])
lag("lag-relist-readds-deleted", [L([o("a", 1), o("b", 2)], 2), L([o("a", 1), o("b", 9)], 10)],
    [W([ev("DELETED", "b", 3), err("expired")], "close"), W([])])
# the seeded random streams again, with a consumer that lags
rnd2 = random.Random(20261218)
for i in range(40):
    rv = 1
    items = [o(k, (rv := rv + 1), 1) for k in keys if rnd2.random() < 0.6]
    lists = [L(items, rv)]
    watches = []
    nsess = rnd2.randint(1, 3)
    for s in range(nsess):
        evs = []
        for _ in range(rnd2.randint(0, 6)):
            rv += 1
            t = rnd2.choice(["ADDED", "MODIFIED", "MODIFIED", "DELETED", "BOOKMARK"])
            evs.append(ev(t, "" if t == "BOOKMARK" else rnd2.choice(keys), rv, rnd2.randint(1, 9)))
        last = s == nsess - 1
        kind = rnd2.choice(["close", "err-expired", "err-other", "hang"]) if not last else "hang"
        if kind == "err-expired": evs.append(err("expired")); watches.append(W(evs, "close"))
        elif kind == "err-other": evs.append(err("other")); watches.append(W(evs, "close"))
        elif kind == "close": watches.append(W(evs, "close"))
        else: watches.append(W(evs, "hang" if last else "close"))
        if kind in ("err-expired", "err-other") or (kind == "close" and not evs):
            rv += 1
            items = [o(k, (rv := rv + 1), rnd2.randint(1, 9)) for k in keys if rnd2.random() < 0.6]
            lists.append(L(items, rv))
    lag(f"lag-rand-{i}", lists, watches)

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")
