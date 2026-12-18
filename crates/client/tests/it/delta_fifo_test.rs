//! Port of `staging/src/k8s.io/client-go/tools/cache/delta_fifo_test.go`
//! (release-1.35) against `kubernetes_rs_client::delta_fifo::DeltaFifo`.

use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_client::delta_fifo::{
    dedup_deltas, DeletedFinalStateUnknown, Delta, DeltaFifo, DeltaFifoOptions, DeltaObject,
    DeltaType, KeyListerGetter,
};
use DeltaType::{Added, Deleted, Replaced, Sync, Updated};

#[derive(Debug, Clone, PartialEq)]
struct Obj {
    name: String,
    val: i64,
}

fn mk(name: &str, val: i64) -> Obj {
    Obj {
        name: name.to_string(),
        val,
    }
}

fn key_fn() -> kubernetes_rs_client::delta_fifo::KeyFn<Obj> {
    Arc::new(|o: &Obj| Ok(o.name.clone()))
}

/// `literalListerGetter`.
struct Literal(Vec<Obj>);

impl KeyListerGetter<Obj> for Literal {
    fn list_keys(&self) -> Vec<String> {
        self.0.iter().map(|o| o.name.clone()).collect()
    }
    fn get_by_key(&self, key: &str) -> anyhow::Result<Option<Obj>> {
        Ok(self.0.iter().find(|o| o.name == key).cloned())
    }
}

fn fifo(known: Option<Vec<Obj>>, replaced: bool) -> DeltaFifo<Obj> {
    let mut o = DeltaFifoOptions::new(key_fn());
    o.known_objects = known.map(|k| Arc::new(Literal(k)) as Arc<dyn KeyListerGetter<Obj>>);
    o.emit_delta_type_replaced = replaced;
    DeltaFifo::new(o)
}

fn obj(o: Obj) -> DeltaObject<Obj> {
    DeltaObject::Object(o)
}

fn d(t: DeltaType, o: Obj) -> Delta<Obj> {
    Delta::new(t, obj(o))
}

fn dfsu(key: &str, o: Option<Obj>) -> DeltaObject<Obj> {
    DeltaObject::DeletedFinalStateUnknown(DeletedFinalStateUnknown {
        key: key.to_string(),
        obj: o,
    })
}

/// `Pop(f)`: the Deltas of the next key.
async fn pop(f: &DeltaFifo<Obj>) -> Vec<Delta<Obj>> {
    f.pop(|_, _| Ok(())).await.unwrap().deltas
}

/// `testPop`: the newest object of the next key.
async fn test_pop(f: &DeltaFifo<Obj>) -> Obj {
    match pop(f).await.pop().unwrap().object {
        DeltaObject::Object(o) => o,
        other => panic!("{other:?}"),
    }
}

async fn pop_within(f: &DeltaFifo<Obj>, ms: u64) -> Option<Vec<Delta<Obj>>> {
    tokio::time::timeout(Duration::from_millis(ms), pop(f))
        .await
        .ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn basic_pops_each_key_in_add_order() {
    let f = Arc::new(fifo(None, false));
    const AMOUNT: i64 = 500;
    for (prefix, f2) in [("a", f.clone()), ("b", f.clone())] {
        tokio::spawn(async move {
            for i in 0..AMOUNT {
                f2.add(mk(&format!("{prefix}{i}"), i + 1)).unwrap();
            }
        });
    }
    let (mut last_a, mut last_b) = (0, 0);
    for _ in 0..AMOUNT * 2 {
        let o = test_pop(&f).await;
        let last = if o.name.starts_with('a') {
            &mut last_a
        } else {
            &mut last_b
        };
        assert!(o.val > *last, "{o:?} out of order, last was {last}");
        *last = o.val;
    }
}

#[tokio::test]
async fn replace_with_delete_delta_in() {
    let (old, new) = (mk("foo", 1), mk("foo", 2));
    let f = fifo(Some(vec![old.clone()]), false);
    f.delete(obj(old.clone())).unwrap();
    f.replace(vec![new.clone()]).unwrap();
    assert_eq!(pop(&f).await, vec![d(Deleted, old), d(Sync, new)]);
}

#[tokio::test]
async fn replace_makes_deletions_for_objects_only_in_queue() {
    let o = mk("foo", 2);
    let v2 = mk("foo", 3);
    type Ops = Box<dyn Fn(&DeltaFifo<Obj>)>;
    let (o1, v21) = (o.clone(), v2.clone());
    let table: Vec<(&str, bool, Ops, Vec<Delta<Obj>>)> = vec![
        (
            "Added object should be deleted on Replace",
            false,
            {
                let o = o.clone();
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![
                d(Added, o.clone()),
                Delta::new(Deleted, dfsu("foo", Some(o.clone()))),
            ],
        ),
        (
            "Replaced object should have only a single Delete",
            true,
            {
                let o = o.clone();
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.replace(vec![o.clone()]).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![
                d(Added, o.clone()),
                d(Replaced, o.clone()),
                Delta::new(Deleted, dfsu("foo", Some(o.clone()))),
            ],
        ),
        (
            "Deleted object should have only a single Delete",
            false,
            {
                let o = o.clone();
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.delete(obj(o.clone())).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![d(Added, o.clone()), d(Deleted, o.clone())],
        ),
        (
            "Synced objects should have a single delete",
            false,
            {
                let o = o.clone();
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.replace(vec![o.clone()]).unwrap();
                    f.replace(vec![o.clone()]).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![
                d(Added, o.clone()),
                d(Sync, o.clone()),
                d(Sync, o.clone()),
                Delta::new(Deleted, dfsu("foo", Some(o.clone()))),
            ],
        ),
        (
            "Added objects should have a single delete on multiple Replaces",
            false,
            {
                let o = o.clone();
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.replace(vec![]).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![
                d(Added, o.clone()),
                Delta::new(Deleted, dfsu("foo", Some(o.clone()))),
            ],
        ),
        (
            "Added and deleted and added object should be deleted",
            false,
            {
                let (o, v2) = (o1.clone(), v21.clone());
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.delete(obj(o.clone())).unwrap();
                    f.add(v2.clone()).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![
                d(Added, o.clone()),
                d(Deleted, o.clone()),
                d(Added, v2.clone()),
                Delta::new(Deleted, dfsu("foo", Some(v2.clone()))),
            ],
        ),
    ];
    for (name, replaced, ops, expected) in table {
        for known in [Some(vec![]), None] {
            let f = fifo(known, replaced);
            ops(&f);
            assert_eq!(pop(&f).await, expected, "{name}");
            assert_eq!(f.len(), 0, "{name}: expected no extra deltas");
        }
    }
}

#[tokio::test]
async fn add_update_delete_coalesce_to_the_newest() {
    let f = fifo(None, false);
    f.add(mk("foo", 10)).unwrap();
    f.update(mk("foo", 12)).unwrap();
    f.delete(obj(mk("foo", 15))).unwrap();
    assert_eq!(f.queued_keys(), vec!["foo".to_string()]);
    assert_eq!(test_pop(&f).await.val, 15);
    assert!(pop_within(&f, 50).await.is_none(), "got a second value");
    assert!(f.get_by_key("foo").is_none(), "item did not get removed");
}

#[tokio::test]
async fn transformer_runs_once_per_object_and_not_on_tombstones() {
    // TestDeltaFIFO_transformer: the transform counts its calls in the
    // object; a tombstone carries the already transformed object.
    let xfrm: kubernetes_rs_client::delta_fifo::TransformFn<Obj> = Arc::new(|mut o: Obj| {
        o.val += 1000; // one transformation
        Ok(o)
    });
    let mut opts = DeltaFifoOptions::new(key_fn());
    opts.transformer = Some(xfrm);
    let f = DeltaFifo::new(opts);
    f.add(mk("foo", 10)).unwrap();
    f.add(mk("bar", 11)).unwrap();
    f.update(mk("foo", 12)).unwrap();
    f.delete(obj(mk("foo", 15))).unwrap();
    f.replace(vec![]).unwrap();
    f.add(mk("bar", 16)).unwrap();
    f.replace(vec![]).unwrap();
    assert_eq!(f.queued_keys(), vec!["foo".to_string(), "bar".to_string()]);
    for i in 0..2 {
        let newest = pop(&f).await.pop().unwrap();
        match newest.object {
            DeltaObject::Object(o) => {
                assert_eq!(o.name, "foo", "expected regular deletion of foo");
                assert_eq!(o.val, 1015, "expected last message, once transformed");
            }
            DeltaObject::DeletedFinalStateUnknown(t) => {
                let o = t.obj.unwrap();
                assert_eq!(o.name, "bar", "expected tombstone deletion of bar");
                assert_eq!(o.val, 1016, "tombstoned obj transformed once");
            }
        }
        let _ = i;
    }
}

#[tokio::test]
async fn enqueueing_no_lister() {
    let f = fifo(None, false);
    f.add(mk("foo", 10)).unwrap();
    f.update(mk("bar", 15)).unwrap();
    f.add(mk("qux", 17)).unwrap();
    f.delete(obj(mk("qux", 18))).unwrap();
    f.delete(obj(mk("baz", 20))).unwrap(); // unknown: dropped
    for expect in [10, 15, 18] {
        assert_eq!(test_pop(&f).await.val, expect);
    }
    assert_eq!(f.len(), 0);
}

#[tokio::test]
async fn enqueueing_with_lister() {
    let f = fifo(Some(vec![mk("foo", 5), mk("bar", 6), mk("baz", 7)]), false);
    f.add(mk("foo", 10)).unwrap();
    f.update(mk("bar", 15)).unwrap();
    f.delete(obj(mk("baz", 20))).unwrap(); // known: queued
    for expect in [10, 15, 20] {
        assert_eq!(test_pop(&f).await.val, expect);
    }
    assert_eq!(f.len(), 0);
}

#[tokio::test]
async fn add_replace() {
    let f = fifo(None, false);
    f.add(mk("foo", 10)).unwrap();
    f.replace(vec![mk("foo", 15)]).unwrap();
    assert_eq!(test_pop(&f).await.val, 15);
    assert!(pop_within(&f, 50).await.is_none());
    assert!(f.get_by_key("foo").is_none());
}

#[tokio::test]
async fn resync_non_existing() {
    let f = fifo(Some(vec![mk("foo", 5)]), false);
    f.delete(obj(mk("foo", 10))).unwrap();
    f.resync().unwrap();
    let deltas = f.get_by_key("foo").unwrap();
    assert_eq!(deltas.len(), 1, "{deltas:?}");
    assert_eq!(deltas[0].delta_type, Deleted);
}

#[tokio::test]
async fn resync() {
    let f = fifo(Some(vec![mk("foo", 5)]), false);
    f.resync().unwrap();
    let deltas = f.get_by_key("foo").unwrap();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].delta_type, Sync);
}

#[tokio::test]
async fn delete_existing_non_propagated() {
    let f = fifo(Some(vec![]), false);
    f.add(mk("foo", 5)).unwrap();
    f.delete(obj(mk("foo", 6))).unwrap();
    let deltas = f.get_by_key("foo").unwrap();
    assert_eq!(deltas.len(), 2);
    assert_eq!(deltas[1].delta_type, Deleted);
}

fn known3() -> Option<Vec<Obj>> {
    Some(vec![mk("foo", 5), mk("bar", 6), mk("baz", 7)])
}

#[tokio::test]
async fn replace_makes_deletions() {
    // 1: a queued delete of a known key stays a plain Delete.
    let f = fifo(known3(), false);
    f.delete(obj(mk("baz", 10))).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for expected in [
        vec![d(Deleted, mk("baz", 10))],
        vec![d(Sync, mk("foo", 5))],
        vec![Delta::new(Deleted, dfsu("bar", Some(mk("bar", 6))))],
    ] {
        assert_eq!(pop(&f).await, expected);
    }

    // 2: an added key missing from the list gets a tombstone of the added obj.
    let f = fifo(known3(), false);
    f.add(mk("baz", 10)).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for expected in [
        vec![
            d(Added, mk("baz", 10)),
            Delta::new(Deleted, dfsu("baz", Some(mk("baz", 10)))),
        ],
        vec![d(Sync, mk("foo", 5))],
        vec![Delta::new(Deleted, dfsu("bar", Some(mk("bar", 6))))],
    ] {
        assert_eq!(pop(&f).await, expected);
    }

    // 3: delete + add, then the list lacks it.
    let f = fifo(known3(), false);
    f.delete(obj(mk("bar", 6))).unwrap();
    f.add(mk("bar", 100)).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for expected in [
        vec![
            d(Deleted, mk("bar", 6)),
            d(Added, mk("bar", 100)),
            Delta::new(Deleted, dfsu("bar", Some(mk("bar", 100)))),
        ],
        vec![d(Sync, mk("foo", 5))],
        vec![Delta::new(Deleted, dfsu("baz", Some(mk("baz", 7))))],
    ] {
        assert_eq!(pop(&f).await, expected);
    }

    // 4: two Replaces; the second drops bar, and baz's tombstone is deduped.
    let f = fifo(known3(), false);
    f.replace(vec![mk("bar", 100), mk("foo", 5)]).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for expected in [
        vec![
            d(Sync, mk("bar", 100)),
            Delta::new(Deleted, dfsu("bar", Some(mk("bar", 100)))),
        ],
        vec![d(Sync, mk("foo", 5)), d(Sync, mk("foo", 5))],
        vec![Delta::new(Deleted, dfsu("baz", Some(mk("baz", 7))))],
    ] {
        assert_eq!(pop(&f).await, expected);
    }

    // 5: no known objects.
    let f = fifo(None, false);
    f.add(mk("baz", 10)).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for expected in [
        vec![
            d(Added, mk("baz", 10)),
            Delta::new(Deleted, dfsu("baz", Some(mk("baz", 10)))),
        ],
        vec![d(Sync, mk("foo", 5))],
    ] {
        assert_eq!(pop(&f).await, expected);
    }
}

#[tokio::test]
async fn replace_makes_deletions_replaced() {
    let f = fifo(known3(), true);
    f.delete(obj(mk("baz", 10))).unwrap();
    f.replace(vec![mk("foo", 6)]).unwrap();
    for expected in [
        vec![d(Deleted, mk("baz", 10))],
        vec![d(Replaced, mk("foo", 6))],
        vec![Delta::new(Deleted, dfsu("bar", Some(mk("bar", 6))))],
    ] {
        assert_eq!(pop(&f).await, expected);
    }
}

#[tokio::test]
async fn replace_delta_type() {
    let f = fifo(Some(vec![mk("foo", 5)]), true);
    f.replace(vec![mk("foo", 5)]).unwrap();
    assert_eq!(pop(&f).await, vec![d(Replaced, mk("foo", 5))]);
}

#[tokio::test]
async fn update_resync_race() {
    let f = fifo(Some(vec![mk("foo", 5)]), false);
    f.update(mk("foo", 6)).unwrap();
    f.resync().unwrap();
    assert_eq!(pop(&f).await, vec![d(Updated, mk("foo", 6))]);
}

#[tokio::test]
async fn has_synced_correct_on_deletion() {
    let f = fifo(known3(), false);
    f.replace(vec![mk("foo", 5)]).unwrap();
    for expected in [
        vec![d(Sync, mk("foo", 5))],
        vec![Delta::new(Deleted, dfsu("bar", Some(mk("bar", 6))))],
        vec![Delta::new(Deleted, dfsu("baz", Some(mk("baz", 7))))],
    ] {
        assert!(!f.has_synced(), "expected HasSynced to be false");
        let mut initial = false;
        let popped = f
            .pop(|_, i| {
                initial = i;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(popped.deltas, expected);
        assert!(initial, "expected initial list item");
    }
    assert!(f.has_synced(), "expected HasSynced to be true");
}

#[tokio::test]
async fn detect_line_jumpers() {
    let f = fifo(None, false);
    f.add(mk("foo", 10)).unwrap();
    f.add(mk("bar", 1)).unwrap();
    f.add(mk("foo", 11)).unwrap();
    f.add(mk("foo", 13)).unwrap();
    f.add(mk("zab", 30)).unwrap();
    assert_eq!(test_pop(&f).await.val, 13);
    f.add(mk("foo", 14)).unwrap(); // ensure foo doesn't jump back in line
    assert_eq!(test_pop(&f).await.val, 1);
    assert_eq!(test_pop(&f).await.val, 30);
    assert_eq!(test_pop(&f).await.val, 14);
}

#[test]
fn key_of() {
    let f = fifo(None, false);
    assert_eq!(f.key_of(&obj(mk("A", 0))).unwrap(), "A");
    assert_eq!(f.key_of(&dfsu("B", None)).unwrap(), "B");
    assert_eq!(f.key_of_deltas(&[d(Added, mk("C", 0))]).unwrap(), "C");
    assert_eq!(
        f.key_of_deltas(&[Delta::new(Deleted, dfsu("D", None))])
            .unwrap(),
        "D"
    );
    assert!(f.key_of_deltas(&[]).is_err(), "ErrZeroLengthDeltasObject");
}

#[tokio::test]
async fn has_synced() {
    type Action = Box<dyn Fn(&DeltaFifo<Obj>)>;
    let replace2: fn() -> Action = || {
        Box::new(|f| {
            f.replace(vec![mk("a", 1), mk("b", 2)]).unwrap();
        })
    };
    // (actions, pops, expected)
    let cases: Vec<(Vec<Action>, usize, bool)> = vec![
        (vec![], 0, false),
        (vec![Box::new(|f| f.add(mk("a", 1)).unwrap())], 0, true),
        (vec![Box::new(|f| f.replace(vec![]).unwrap())], 0, true),
        (vec![replace2()], 0, false),
        (vec![replace2()], 1, false),
        (vec![replace2()], 2, true),
        (
            vec![Box::new(|f| {
                f.replace(vec![mk("a", 1), mk("a", 2)]).unwrap()
            })],
            1,
            true,
        ),
    ];
    for (i, (actions, pops, expected)) in cases.into_iter().enumerate() {
        let f = fifo(None, false);
        for a in &actions {
            a(&f);
        }
        for _ in 0..pops {
            pop(&f).await;
        }
        assert_eq!(f.has_synced(), expected, "case {i}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pop_should_unblock_when_closed() {
    let f = Arc::new(fifo(Some(vec![mk("foo", 5)]), false));
    let mut jobs = Vec::new();
    for _ in 0..10 {
        let f = f.clone();
        jobs.push(tokio::spawn(
            async move { f.pop(|_, _| Ok(())).await.is_err() },
        ));
    }
    tokio::task::yield_now().await;
    f.close();
    for j in jobs {
        let closed = tokio::time::timeout(Duration::from_millis(500), j)
            .await
            .expect("timed out waiting for Pop to return after Close")
            .unwrap();
        assert!(closed, "Pop returns ErrFIFOClosed on an empty closed queue");
    }
    assert!(f.is_closed());
}

#[test]
fn dedup_deltas_examines_only_the_last_two() {
    // dedupDeltas / isDeletionDup (delta_fifo.go:380-418).
    let real = |v| d(Deleted, mk("a", v));
    let tomb = |v| Delta::new(Deleted, dfsu("a", Some(mk("a", v))));
    assert!(dedup_deltas::<Obj>(vec![]).is_empty());
    assert_eq!(
        dedup_deltas(vec![d(Added, mk("a", 1)), d(Updated, mk("a", 2))]).len(),
        2
    );
    // tombstone then real: the real (newer) one is kept.
    assert_eq!(dedup_deltas(vec![tomb(1), real(2)]), vec![real(2)]);
    // real then tombstone: the real (older) one is kept.
    assert_eq!(dedup_deltas(vec![real(1), tomb(2)]), vec![real(1)]);
    // two real deletions: the older is kept.
    assert_eq!(dedup_deltas(vec![real(1), real(2)]), vec![real(1)]);
    // a non-deletion before the pair is untouched.
    assert_eq!(
        dedup_deltas(vec![d(Added, mk("a", 0)), tomb(1), real(2)]),
        vec![d(Added, mk("a", 0)), real(2)]
    );
}
