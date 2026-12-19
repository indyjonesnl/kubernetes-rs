//! Ported from client-go `controller_test.go` `TestProcessDeltasInBatch`
//! (release-1.35) against `process_deltas_in_batch`, with a `TransactionStore`
//! that fails chosen objects (`mockTxnStore`).

use std::sync::{Arc, Mutex};

use kubernetes_rs_client::delta_fifo::{Delta, DeltaObject, DeltaType};
use kubernetes_rs_client::index::{Transaction, TransactionError, TransactionStore};
use kubernetes_rs_client::reflector::{process_deltas_in_batch, StoreEvent};

#[derive(Clone, Debug, PartialEq)]
struct Cm {
    name: &'static str,
}

fn key(c: &Cm) -> String {
    c.name.to_string()
}

/// `mockTxnStore`: a transaction on a failing object fails, the rest succeed.
struct MockTxnStore {
    failing: Vec<&'static str>,
    succeed_count: Mutex<usize>,
}

impl TransactionStore<Cm> for MockTxnStore {
    fn transaction(
        &self,
        txns: Vec<Transaction<Cm>>,
    ) -> Result<Vec<Option<Arc<Cm>>>, TransactionError<Cm>> {
        let total = txns.len();
        let mut ok = Vec::new();
        let mut errors = Vec::new();
        for (i, t) in txns.iter().enumerate() {
            let k = match t {
                Transaction::Add(k, _) | Transaction::Update(k, _) | Transaction::Delete(k) => k,
            };
            if self.failing.contains(&k.as_str()) {
                errors.push("test error".to_string());
            } else {
                ok.push(i);
            }
        }
        if !errors.is_empty() {
            *self.succeed_count.lock().unwrap() = ok.len();
            return Err(TransactionError {
                olds: vec![None; ok.len()],
                successful_indices: ok,
                total_transactions: total,
                errors,
            });
        }
        *self.succeed_count.lock().unwrap() = total;
        Ok(vec![None; total])
    }
}

fn added(name: &'static str) -> Delta<Cm> {
    Delta::new(DeltaType::Added, DeltaObject::Object(Cm { name }))
}

#[test]
fn batch_processing_notifies_only_successful_transactions() {
    // (name, deltas, failing, expected success count, expected error part,
    //  expected listener objects)
    #[allow(clippy::type_complexity)]
    let cases: Vec<(
        &str,
        Vec<Delta<Cm>>,
        Vec<&'static str>,
        usize,
        Option<&str>,
        Vec<&'static str>,
    )> = vec![
        (
            "all transaction succeeding should works",
            vec![added("testname1")],
            vec![],
            1,
            None,
            vec!["testname1"],
        ),
        (
            "all transaction failing should not trigger listener",
            vec![added("testname1")],
            vec!["testname1"],
            0,
            Some("failed to execute (1/1) transactions"),
            vec![],
        ),
        (
            "partial transaction failing should only trigger successful events to listener #1",
            vec![added("testname1"), added("testname2")],
            vec!["testname2"],
            1,
            Some("failed to execute (1/2) transactions"),
            vec!["testname1"],
        ),
        (
            "partial transaction failing should only trigger successful events to listener #2",
            vec![added("testname1"), added("testname2"), added("testname3")],
            vec!["testname2"],
            2,
            Some("failed to execute (1/3) transactions"),
            vec!["testname1", "testname3"],
        ),
    ];
    for (name, deltas, failing, count, err_part, expected) in cases {
        let store = MockTxnStore {
            failing,
            succeed_count: Mutex::new(0),
        };
        let mut received = Vec::new();
        let res = process_deltas_in_batch(&store, &key, &deltas, |e| match e {
            StoreEvent::Added(o) => received.push(o.name),
            other => panic!("{name}: unexpected {other:?}"),
        });
        match err_part {
            Some(part) => {
                let e = format!("{:#}", res.expect_err(name));
                assert!(
                    e.contains("not all items in the batch successfully processed")
                        && e.contains(part),
                    "{name}: {e}"
                );
            }
            None => res.unwrap(),
        }
        assert_eq!(*store.succeed_count.lock().unwrap(), count, "{name}");
        assert_eq!(received, expected, "{name}");
    }
}
