//! Port of `staging/src/k8s.io/client-go/tools/cache/the_real_fifo_test.go`
//! (release-1.35) against `kubernetes_rs_client::real_fifo::RealFifo`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_client::delta_fifo::{
    DeletedFinalStateUnknown, Delta, DeltaObject, DeltaType, KeyFn, KeyListerGetter, TransformFn,
};
use kubernetes_rs_client::real_fifo::{RealFifo, RealFifoOptions};
use DeltaType::{Added, Deleted, Replaced, Sync, Updated};

#[derive(Debug, Clone, PartialEq)]
struct Obj {
    name: String,
    val: i64,
    /// `rvAndXfrm.xfrm`: how many times the transformer ran on it.
    xfrm: u32,
}

fn mk(name: &str, val: i64) -> Obj {
    Obj {
        name: name.to_string(),
        val,
        xfrm: 0,
    }
}

fn key_fn() -> KeyFn<Obj> {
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

fn fifo(known: Vec<Obj>) -> RealFifo<Obj> {
    RealFifo::new(RealFifoOptions::new(key_fn(), Arc::new(Literal(known))))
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

fn tomb(key: &str, o: Obj) -> Delta<Obj> {
    Delta::new(Deleted, dfsu(key, Some(o)))
}

/// `Pop(f)`: the one delta of the next pop.
async fn pop(f: &RealFifo<Obj>) -> Vec<Delta<Obj>> {
    f.pop(|_, _| Ok(())).await.unwrap().deltas
}

/// `testRealFIFOPop`: the object of the next delta.
async fn test_pop(f: &RealFifo<Obj>) -> Obj {
    match pop(f).await.pop().unwrap().object {
        DeltaObject::Object(o) => o,
        other => panic!("{other:?}"),
    }
}

/// `popN` + `collapseDeltas`.
async fn pop_n(f: &RealFifo<Obj>, n: usize) -> Vec<Delta<Obj>> {
    let mut out = Vec::new();
    for _ in 0..n {
        out.extend(pop(f).await);
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn basic_pops_each_producer_in_order() {
    let f = Arc::new(fifo(vec![]));
    const AMOUNT: i64 = 500;
    for prefix in ["a", "b"] {
        let f2 = f.clone();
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

#[test]
fn replace_with_delete_delta_in() {
    let (old, new) = (mk("foo", 1), mk("foo", 2));
    let f = fifo(vec![old.clone()]);
    f.delete(obj(old.clone())).unwrap();
    f.replace(vec![new.clone()]).unwrap();
    assert_eq!(f.items(), vec![d(Deleted, old), d(Replaced, new)]);
}

#[tokio::test]
async fn replace_makes_deletions_for_objects_only_in_queue() {
    let o = mk("foo", 2);
    let v2 = mk("foo", 3);
    type Ops = Box<dyn Fn(&RealFifo<Obj>)>;
    let table: Vec<(&str, Ops, Vec<Delta<Obj>>)> = vec![
        (
            "Added object should be deleted on Replace",
            {
                let o = o.clone();
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![d(Added, o.clone()), tomb("foo", o.clone())],
        ),
        (
            "Deleted object should have only a single Delete",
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
                d(Replaced, o.clone()),
                d(Replaced, o.clone()),
                tomb("foo", o.clone()),
            ],
        ),
        (
            "Added objects should have a single delete on multiple Replaces",
            {
                let o = o.clone();
                Box::new(move |f| {
                    f.add(o.clone()).unwrap();
                    f.replace(vec![]).unwrap();
                    f.replace(vec![]).unwrap();
                })
            },
            vec![d(Added, o.clone()), tomb("foo", o.clone())],
        ),
        (
            "Added and deleted and added object should be deleted",
            {
                let (o, v2) = (o.clone(), v2.clone());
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
                tomb("foo", v2.clone()),
            ],
        ),
    ];
    for (name, ops, expected) in table {
        let f = fifo(vec![]);
        ops(&f);
        let n = f.len();
        assert_eq!(pop_n(&f, n).await, expected, "{name}");
        assert_eq!(f.len(), 0, "{name}: expected no extra deltas");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn add_update_delete_stay_separate_and_in_order() {
    let f = Arc::new(fifo(vec![]));
    f.add(mk("foo", 10)).unwrap();
    f.update(mk("foo", 12)).unwrap();
    f.delete(obj(mk("foo", 15))).unwrap();
    assert_eq!(
        f.items(),
        vec![
            d(Added, mk("foo", 10)),
            d(Updated, mk("foo", 12)),
            d(Deleted, mk("foo", 15)),
        ]
    );
    for expect in [10, 12, 15] {
        assert_eq!(test_pop(&f).await.val, expect);
    }
    let f2 = f.clone();
    let blocked = tokio::spawn(async move { f2.pop(|_, _| Ok(())).await.is_err() });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), async {
            while !blocked.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_err(),
        "got a second value"
    );
    assert_eq!(f.len(), 0);
    f.close();
    assert!(
        blocked.await.unwrap(),
        "Pop returns ErrFIFOClosed after Close"
    );
}

#[tokio::test]
async fn transformer_runs_once_and_not_on_tombstones() {
    // TestRealFIFO_transformer: the transform counts its calls in the
    // object; a tombstone carries the already transformed object.
    let xfrm: TransformFn<Obj> = Arc::new(|mut o: Obj| {
        o.xfrm += 1;
        Ok(o)
    });
    let mut opts = RealFifoOptions::new(key_fn(), Arc::new(Literal(vec![])));
    opts.transformer = Some(xfrm.clone());
    let f = RealFifo::new(opts);
    let t = |o: Obj| xfrm(o).unwrap();
    f.add(mk("foo", 10)).unwrap();
    f.add(mk("bar", 11)).unwrap();
    f.update(mk("foo", 12)).unwrap();
    f.delete(obj(mk("foo", 15))).unwrap();
    f.replace(vec![]).unwrap();
    f.add(mk("bar", 16)).unwrap();
    f.replace(vec![]).unwrap();
    let expected = vec![
        d(Added, t(mk("foo", 10))),
        d(Added, t(mk("bar", 11))),
        d(Updated, t(mk("foo", 12))),
        d(Deleted, t(mk("foo", 15))),
        tomb("bar", t(mk("bar", 11))),
        d(Added, t(mk("bar", 16))),
        tomb("bar", t(mk("bar", 16))),
    ];
    assert_eq!(f.items(), expected);
    for (i, e) in expected.iter().enumerate() {
        let a = pop(&f).await;
        assert_eq!(&a[0], e, "{i}");
    }
}

#[tokio::test]
async fn enqueueing_no_lister() {
    let f = fifo(vec![]);
    f.add(mk("foo", 10)).unwrap();
    f.update(mk("bar", 15)).unwrap();
    f.add(mk("qux", 17)).unwrap();
    f.delete(obj(mk("qux", 18))).unwrap();
    f.delete(obj(mk("baz", 20))).unwrap();
    for expect in [10, 15, 17, 18, 20] {
        assert_eq!(test_pop(&f).await.val, expect);
    }
    assert_eq!(f.len(), 0);
}

#[tokio::test]
async fn enqueueing_with_lister() {
    let f = fifo(vec![mk("foo", 5), mk("bar", 6), mk("baz", 7)]);
    f.add(mk("foo", 10)).unwrap();
    f.update(mk("bar", 15)).unwrap();
    f.delete(obj(mk("baz", 20))).unwrap();
    for expect in [10, 15, 20] {
        assert_eq!(test_pop(&f).await.val, expect);
    }
    assert_eq!(f.len(), 0);
}

#[tokio::test]
async fn add_replace() {
    let f = fifo(vec![]);
    f.add(mk("foo", 10)).unwrap();
    f.replace(vec![mk("foo", 15)]).unwrap();
    assert_eq!(test_pop(&f).await.val, 10);
    assert_eq!(test_pop(&f).await.val, 15);
    assert!(f.items().is_empty(), "item did not get removed");
}

#[test]
fn resync_non_existing() {
    let f = fifo(vec![mk("foo", 5)]);
    f.delete(obj(mk("foo", 10))).unwrap();
    f.resync().unwrap();
    let deltas = f.items();
    assert_eq!(deltas.len(), 1, "{deltas:?}");
    assert_eq!(deltas[0].delta_type, Deleted);
}

#[test]
fn resync() {
    let f = fifo(vec![mk("foo", 5)]);
    f.resync().unwrap();
    let deltas = f.items();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].delta_type, Sync);
}

#[test]
fn delete_existing_non_propagated() {
    let f = fifo(vec![]);
    f.add(mk("foo", 5)).unwrap();
    f.delete(obj(mk("foo", 6))).unwrap();
    let deltas = f.items();
    assert_eq!(deltas.len(), 2);
    assert_eq!(deltas[1].delta_type, Deleted);
}

fn known3() -> Vec<Obj> {
    vec![mk("foo", 5), mk("bar", 6), mk("baz", 7)]
}

#[tokio::test]
async fn replace_makes_deletions() {
    let f = fifo(known3());
    f.delete(obj(mk("baz", 10))).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for e in [
        d(Deleted, mk("baz", 10)),
        tomb("bar", mk("bar", 6)),
        d(Replaced, mk("foo", 5)),
    ] {
        assert_eq!(pop(&f).await, vec![e]);
    }

    let f = fifo(known3());
    f.add(mk("baz", 10)).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for e in [
        d(Added, mk("baz", 10)),
        tomb("baz", mk("baz", 10)),
        tomb("bar", mk("bar", 6)),
        d(Replaced, mk("foo", 5)),
    ] {
        assert_eq!(pop(&f).await, vec![e]);
    }

    let f = fifo(known3());
    f.delete(obj(mk("bar", 6))).unwrap();
    f.add(mk("bar", 100)).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for e in [
        d(Deleted, mk("bar", 6)),
        d(Added, mk("bar", 100)),
        tomb("bar", mk("bar", 100)),
        tomb("baz", mk("baz", 7)),
        d(Replaced, mk("foo", 5)),
    ] {
        assert_eq!(pop(&f).await, vec![e]);
    }

    let f = fifo(known3());
    f.replace(vec![mk("bar", 100), mk("foo", 5)]).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for (i, e) in [
        tomb("baz", mk("baz", 7)),
        d(Replaced, mk("bar", 100)),
        d(Replaced, mk("foo", 5)),
        tomb("bar", mk("bar", 100)),
        d(Replaced, mk("foo", 5)),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(pop(&f).await, vec![e], "{i}");
    }

    let f = fifo(vec![]);
    f.add(mk("baz", 10)).unwrap();
    f.replace(vec![mk("foo", 5)]).unwrap();
    for e in [
        d(Added, mk("baz", 10)),
        tomb("baz", mk("baz", 10)),
        d(Replaced, mk("foo", 5)),
    ] {
        assert_eq!(pop(&f).await, vec![e]);
    }
}

#[tokio::test]
async fn replace_makes_deletions_replaced() {
    let f = fifo(known3());
    f.delete(obj(mk("baz", 10))).unwrap();
    f.replace(vec![mk("foo", 6)]).unwrap();
    for e in [
        d(Deleted, mk("baz", 10)),
        tomb("bar", mk("bar", 6)),
        d(Replaced, mk("foo", 6)),
    ] {
        assert_eq!(pop(&f).await, vec![e]);
    }
}

#[tokio::test]
async fn update_resync_race() {
    let f = fifo(vec![mk("foo", 5)]);
    f.update(mk("foo", 6)).unwrap();
    f.resync().unwrap();
    assert_eq!(pop(&f).await, vec![d(Updated, mk("foo", 6))]);
}

#[tokio::test]
async fn has_synced_correct_on_deletion() {
    let f = fifo(known3());
    f.replace(vec![mk("foo", 5)]).unwrap();
    for e in [
        tomb("bar", mk("bar", 6)),
        tomb("baz", mk("baz", 7)),
        d(Replaced, mk("foo", 5)),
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
        assert_eq!(popped.deltas, vec![e]);
        assert!(initial, "expected initial list item");
    }
    assert!(f.has_synced(), "expected HasSynced to be true");
}

#[tokio::test]
async fn detect_line_jumpers() {
    let f = fifo(vec![]);
    f.add(mk("foo", 10)).unwrap();
    f.add(mk("bar", 1)).unwrap();
    f.add(mk("foo", 11)).unwrap();
    f.add(mk("foo", 13)).unwrap();
    f.add(mk("zab", 30)).unwrap();
    assert_eq!(test_pop(&f).await.val, 10);
    f.add(mk("foo", 14)).unwrap(); // ensure foo doesn't jump back in line
    for expect in [1, 11, 13, 30, 14] {
        assert_eq!(test_pop(&f).await.val, expect);
    }
}

#[test]
fn key_of() {
    let f = fifo(vec![]);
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
    type Action = Box<dyn Fn(&RealFifo<Obj>)>;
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
            2,
            true,
        ),
    ];
    for (i, (actions, pops, expected)) in cases.into_iter().enumerate() {
        let f = fifo(vec![]);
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
    let f = Arc::new(fifo(vec![mk("foo", 5)]));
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
        assert!(closed);
    }
    assert!(f.is_closed());
}

/// Pop batches until nothing is queued: (batch, isInInitialList).
fn drain_batches(f: &RealFifo<Obj>) -> Vec<(Vec<Delta<Obj>>, bool)> {
    let mut out = Vec::new();
    while let Some(p) = f.try_pop_batch(|_, _| Ok(())) {
        out.push((p.deltas, false));
        let _ = p.result;
    }
    out
}

#[test]
fn pop_multiple_delta_in_batch() {
    const UNLIMITED: usize = 999_999;
    let (o1, o2, o3, o4) = (mk("foo1", 5), mk("foo2", 5), mk("foo3", 5), mk("foo4", 5));
    type Action = Box<dyn Fn(&RealFifo<Obj>)>;
    let upd = |o: &Obj| -> Action {
        let o = o.clone();
        Box::new(move |f| f.update(o.clone()).unwrap())
    };
    let r = |o: &Obj| d(Replaced, o.clone());
    let u = |o: &Obj| d(Updated, o.clone());
    #[allow(clippy::type_complexity)]
    let cases: Vec<(&str, Vec<Obj>, Vec<Action>, usize, Vec<Vec<Delta<Obj>>>)> = vec![
        (
            "non-split: pop unique items should work",
            vec![o1.clone(), o2.clone(), o3.clone()],
            vec![],
            UNLIMITED,
            vec![vec![r(&o1), r(&o2), r(&o3)]],
        ),
        (
            "split due to initial list: initial 2 items with 2 updates should have 2 batches",
            vec![o1.clone(), o2.clone()],
            vec![upd(&o3), upd(&o4)],
            2,
            vec![vec![r(&o1), r(&o2)], vec![u(&o3), u(&o4)]],
        ),
        (
            "split due to non-unique#1: update single item for multiple items should have separate batch",
            vec![o1.clone()],
            vec![upd(&o1), upd(&o1)],
            UNLIMITED,
            vec![vec![r(&o1)], vec![u(&o1)], vec![u(&o1)]],
        ),
        (
            "split due to non-unique#2: non-unique item at the end should have separate batch",
            vec![o1.clone(), o2.clone()],
            vec![upd(&o2), upd(&o3)],
            UNLIMITED,
            vec![vec![r(&o1), r(&o2)], vec![u(&o2), u(&o3)]],
        ),
        (
            "split due to non-unique#3: non-unique item in the mid should have separate batch",
            vec![o1.clone(), o2.clone(), o3.clone()],
            vec![upd(&o2)],
            UNLIMITED,
            vec![vec![r(&o1), r(&o2), r(&o3)], vec![u(&o2)]],
        ),
        (
            "split due to batch size#1: batching initial list should work",
            vec![o1.clone(), o2.clone(), o3.clone()],
            vec![],
            2,
            vec![vec![r(&o1), r(&o2)], vec![r(&o3)]],
        ),
        (
            "split due to batch size#2: batching incoming non-initial deltas should work",
            vec![],
            vec![upd(&o1), upd(&o2), upd(&o3)],
            2,
            vec![vec![u(&o1), u(&o2)], vec![u(&o3)]],
        ),
        (
            "split due to batch size#3: 4 mixed initial & non-initial items, batch size 2: 3 batches",
            vec![o1.clone(), o2.clone(), o3.clone()],
            vec![upd(&o4)],
            2,
            vec![vec![r(&o1), r(&o2)], vec![r(&o3)], vec![u(&o4)]],
        ),
    ];
    for (name, initial, actions, batch_size, expected) in cases {
        let mut f = fifo(initial.clone());
        f.set_batch_size(batch_size);
        f.replace(initial.clone()).unwrap();
        for a in &actions {
            a(&f);
        }
        // Pop batches, recording which were popped while the initial list was
        // still being delivered.
        let mut batches = Vec::new();
        let mut initial_items = Vec::new();
        loop {
            let mut was_initial = false;
            let Some(p) = f.try_pop_batch(|_, i| {
                was_initial = i;
                Ok(())
            }) else {
                break;
            };
            if was_initial {
                for delta in &p.deltas {
                    if let DeltaObject::Object(o) = &delta.object {
                        initial_items.push(o.clone());
                    }
                }
            }
            batches.push(p.deltas);
        }
        assert_eq!(batches, expected, "{name}");
        assert_eq!(initial_items, initial, "{name}: isInInitialList items");
    }
    let _ = drain_batches;
}

#[test]
fn pop_broken_items_in_batch() {
    let (ok1, ok2) = (mk("foo1", 5), mk("foo2", 5));
    let (fail3, fail4) = (mk("foo3", 5), mk("foo4", 5));
    let a = |o: &Obj| d(Added, o.clone());
    type BrokenCase = (&'static str, Vec<Obj>, Vec<Vec<Delta<Obj>>>);
    let cases: Vec<BrokenCase> = vec![
        (
            "1st item is broken",
            vec![fail3.clone()],
            vec![vec![a(&fail3)]],
        ),
        (
            "nth item is broken",
            vec![ok1.clone(), ok2.clone(), fail3.clone()],
            vec![vec![a(&ok1), a(&ok2), a(&fail3)]],
        ),
        (
            "multiple nth items are broken",
            vec![ok1.clone(), ok2.clone(), fail3.clone(), fail4.clone()],
            vec![vec![a(&ok1), a(&ok2), a(&fail3)], vec![a(&fail4)]],
        ),
        (
            "mixed 1st and nth items are broken",
            vec![fail3.clone(), ok1.clone(), fail4.clone()],
            vec![vec![a(&fail3)], vec![a(&ok1), a(&fail4)]],
        ),
    ];
    for (name, incoming, expected) in cases {
        let broken: HashSet<String> = ["foo3".to_string(), "foo4".to_string()].into();
        let key: KeyFn<Obj> = Arc::new(move |o: &Obj| {
            if broken.contains(&o.name) {
                anyhow::bail!("test key func error")
            }
            Ok(o.name.clone())
        });
        let mut f = RealFifo::new(RealFifoOptions::new(key, Arc::new(Literal(vec![]))));
        f.set_batch_size(999_999);
        for o in &incoming {
            f.push_unchecked(d(Added, o.clone()));
        }
        let mut batches = Vec::new();
        while let Some(p) = f.try_pop_batch(|_, _| Ok(())) {
            batches.push(p.deltas);
        }
        assert_eq!(batches, expected, "{name}");
    }
}
