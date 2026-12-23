//! Integration tests for the hard-eviction allocatable reservation
//! (`reservation::hard_eviction_reservation`, port of
//! `hardEvictionReservation` in `pkg/kubelet/cm/helpers.go:42-64`) and for the
//! reservation subtraction in `sync_allocatable_with_capacity`.
//!
//! Ported from `TestNodeAllocatableReservationForScheduling`
//! (`pkg/kubelet/cm/node_container_manager_linux_test.go`): the upstream test
//! covers system/kube reserved as well (this kubelet does not implement those
//! yet), so the expected values here cover only the eviction reservation.

use kubernetes_rs_common::quantity::{Format, Quantity};
use kubernetes_rs_common::resources::NodeStatus;
use kubernetes_rs_kubelet::eviction::{EvictionSignal, EvictionThreshold, EvictionValue};
use kubernetes_rs_kubelet::kubelet::sync_allocatable_with_capacity;
use kubernetes_rs_kubelet::reservation::{
    hard_eviction_reservation, EPHEMERAL_STORAGE_RESOURCE, MEMORY_RESOURCE,
};
use std::collections::HashMap;

fn memory_hard(value: EvictionValue) -> EvictionThreshold {
    EvictionThreshold {
        signal: EvictionSignal::MemoryAvailable,
        hard: Some(value),
        soft: None,
        grace_period: None,
    }
}

fn nodefs_hard(value: EvictionValue) -> EvictionThreshold {
    EvictionThreshold {
        signal: EvictionSignal::NodeFsAvailable,
        hard: Some(value),
        soft: None,
        grace_period: None,
    }
}

fn capacity(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// Upstream `hardEvictionReservation` with an absolute memory threshold.
#[test]
fn reservation_absolute_memory() {
    let capacity = capacity(&[(MEMORY_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(
        &[memory_hard(EvictionValue::bytes(100 * 1024 * 1024))],
        &capacity,
    );
    let memory = res.get(MEMORY_RESOURCE).unwrap();
    assert_eq!(memory.value(), 100 * 1024 * 1024);
    assert!(!res.contains_key(EPHEMERAL_STORAGE_RESOURCE));
}

/// Upstream `hardEvictionReservation` with a percentage memory threshold:
/// 5% of a 10Gi capacity. Upstream's `TestNodeAllocatableReservationForScheduling`
/// (`node_container_manager_linux_test.go:55-63`) expects 694157320 in total:
/// kube-reserved 100Mi + system-reserved 50Mi (157286400, not implemented
/// here) + the eviction part, 536870920. That is 5% of 10Gi (536870912) plus 8
/// from the float32 rounding of `Percentage: 0.05`; the Rust convention
/// stores 5.0 (whole percent), and rounds through f32 the same way.
#[test]
fn reservation_percentage_memory() {
    let capacity = capacity(&[(MEMORY_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(&[memory_hard(EvictionValue::Percentage(5.0))], &capacity);
    let memory = res.get(MEMORY_RESOURCE).unwrap();
    // 10Gi = 10737418240 bytes; 5% of it, through upstream's float32 path.
    assert_eq!(memory.value(), 536_870_920);
    // Upstream's oracle total: 150Mi (kube + system reserved) + eviction part.
    assert_eq!(memory.value() + 150 * 1024 * 1024, 694_157_320);
}

/// An absolute threshold above i64::MAX saturates instead of wrapping negative.
#[test]
fn reservation_absolute_overflow_saturates() {
    let capacity = capacity(&[(MEMORY_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(&[memory_hard(EvictionValue::bytes(u64::MAX))], &capacity);
    assert_eq!(res.get(MEMORY_RESOURCE).unwrap().value(), i64::MAX.into());
}

/// Several thresholds for one resource: the last one wins, as upstream's
/// `ret[v1.ResourceMemory] = *value` assignment does.
#[test]
fn reservation_duplicate_thresholds_last_wins() {
    let capacity = capacity(&[(MEMORY_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(
        &[
            memory_hard(EvictionValue::bytes(100 * 1024 * 1024)),
            memory_hard(EvictionValue::bytes(200 * 1024 * 1024)),
        ],
        &capacity,
    );
    assert_eq!(res.get(MEMORY_RESOURCE).unwrap().value(), 200 * 1024 * 1024);
}

/// Upstream `hardEvictionReservation` with an absolute ephemeral-storage
/// threshold.
#[test]
fn reservation_absolute_ephemeral_storage() {
    let capacity = capacity(&[(EPHEMERAL_STORAGE_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(
        &[nodefs_hard(EvictionValue::bytes(100 * 1024 * 1024))],
        &capacity,
    );
    assert_eq!(
        res.get(EPHEMERAL_STORAGE_RESOURCE).unwrap().value(),
        100 * 1024 * 1024
    );
    assert!(!res.contains_key(MEMORY_RESOURCE));
}

/// Upstream `hardEvictionReservation` with a percentage ephemeral-storage
/// threshold (5% of 10Gi).
#[test]
fn reservation_percentage_ephemeral_storage() {
    let capacity = capacity(&[(EPHEMERAL_STORAGE_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(&[nodefs_hard(EvictionValue::Percentage(5.0))], &capacity);
    assert_eq!(
        res.get(EPHEMERAL_STORAGE_RESOURCE).unwrap().value(),
        536_870_920
    );
}

/// Other signals (inodes, imagefs, pid) are not reserved — upstream's
/// `hardEvictionReservation` only handles the two resources above.
#[test]
fn reservation_ignores_other_signals() {
    let capacity = capacity(&[
        (MEMORY_RESOURCE, "10Gi"),
        (EPHEMERAL_STORAGE_RESOURCE, "10Gi"),
    ]);
    let thresholds = vec![
        EvictionThreshold {
            signal: EvictionSignal::NodeFsInodesFree,
            hard: Some(EvictionValue::Percentage(5.0)),
            soft: None,
            grace_period: None,
        },
        EvictionThreshold {
            signal: EvictionSignal::ImageFsAvailable,
            hard: Some(EvictionValue::Percentage(15.0)),
            soft: None,
            grace_period: None,
        },
        EvictionThreshold {
            signal: EvictionSignal::PidAvailable,
            hard: Some(EvictionValue::bytes(1000)),
            soft: None,
            grace_period: None,
        },
    ];
    assert!(hard_eviction_reservation(&thresholds, &capacity).is_empty());
}

/// Soft thresholds and thresholds without a hard value are ignored.
#[test]
fn reservation_ignores_soft_and_missing_hard() {
    let capacity = capacity(&[(MEMORY_RESOURCE, "10Gi")]);
    let thresholds = vec![
        EvictionThreshold {
            signal: EvictionSignal::MemoryAvailable,
            hard: None,
            soft: Some(EvictionValue::bytes(100 * 1024 * 1024)),
            grace_period: None,
        },
        EvictionThreshold {
            signal: EvictionSignal::MemoryAvailable,
            hard: None,
            soft: None,
            grace_period: None,
        },
    ];
    assert!(hard_eviction_reservation(&thresholds, &capacity).is_empty());
}

/// Zero reservations are dropped (mirrors the `!value.IsZero()` filter in
/// `GetNodeAllocatableReservation`).
#[test]
fn reservation_zero_is_dropped() {
    let capacity = capacity(&[(MEMORY_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(&[memory_hard(EvictionValue::Percentage(0.0))], &capacity);
    assert!(res.is_empty());
}

/// Missing capacity for a signal: percentage reservation computes against a
/// zero capacity (absolute reservation still applies, upstream-parity).
#[test]
fn reservation_missing_capacity() {
    let capacity = capacity(&[]);
    let percentage =
        hard_eviction_reservation(&[memory_hard(EvictionValue::Percentage(5.0))], &capacity);
    assert!(percentage.is_empty());
    let absolute = hard_eviction_reservation(
        &[memory_hard(EvictionValue::bytes(100 * 1024 * 1024))],
        &capacity,
    );
    assert_eq!(
        absolute.get(MEMORY_RESOURCE).unwrap().value(),
        100 * 1024 * 1024
    );
}

/// `sync_allocatable_with_capacity` subtracts the reservation and clamps at
/// zero (nodestatus/setters.go:305-316).
#[test]
fn sync_allocatable_subtracts_reservation() {
    let mut status = NodeStatus {
        capacity: Some(capacity(&[(MEMORY_RESOURCE, "8Gi"), ("cpu", "4")])),
        allocatable: Some(capacity(&[(MEMORY_RESOURCE, "8Gi"), ("cpu", "4")])),
        ..Default::default()
    };
    let reservation = HashMap::from([(
        MEMORY_RESOURCE.to_string(),
        Quantity::from_value(100 * 1024 * 1024, Format::BinarySI),
    )]);
    assert!(sync_allocatable_with_capacity(&mut status, &reservation));
    let memory = status.allocatable.as_ref().unwrap()[MEMORY_RESOURCE].clone();
    let memory_bytes = Quantity::parse(&memory).unwrap().value();
    assert_eq!(memory_bytes, 8 * 1024 * 1024 * 1024 - 100 * 1024 * 1024);
    // Untouched keys copy verbatim.
    assert_eq!(status.allocatable.as_ref().unwrap()["cpu"], "4");
}

/// The negative clamp: a reservation larger than capacity yields zero, never
/// a negative allocatable.
#[test]
fn sync_allocatable_clamps_to_zero() {
    let mut status = NodeStatus {
        capacity: Some(capacity(&[(MEMORY_RESOURCE, "1Gi")])),
        allocatable: Some(capacity(&[(MEMORY_RESOURCE, "1Gi")])),
        ..Default::default()
    };
    let reservation = HashMap::from([(
        MEMORY_RESOURCE.to_string(),
        Quantity::from_value(2 * 1024 * 1024 * 1024, Format::BinarySI),
    )]);
    assert!(sync_allocatable_with_capacity(&mut status, &reservation));
    assert_eq!(status.allocatable.as_ref().unwrap()[MEMORY_RESOURCE], "0");
}

/// Extended resources not present in capacity are dropped (existing behavior
/// preserved); extended resources in capacity copy verbatim (no reservation
/// applies to them).
#[test]
fn sync_allocatable_retains_extended_resources() {
    let mut status = NodeStatus {
        capacity: Some(capacity(&[("scheduling.k8s.io/foo", "5")])),
        allocatable: Some(capacity(&[
            ("scheduling.k8s.io/foo", "6"),
            ("scheduling.k8s.io/stale", "1"),
        ])),
        ..Default::default()
    };
    let reservation = HashMap::new();
    assert!(sync_allocatable_with_capacity(&mut status, &reservation));
    let a = status.allocatable.as_ref().unwrap();
    assert_eq!(a.len(), 1);
    assert_eq!(a["scheduling.k8s.io/foo"], "5");
}

/// A later zero threshold overwrites an earlier non-zero one, and the zero is
/// then filtered (`hardEvictionReservation` assigns, then
/// `GetNodeAllocatableReservation` drops zero entries).
#[test]
fn reservation_duplicate_thresholds_last_zero_wins() {
    let capacity = capacity(&[(MEMORY_RESOURCE, "10Gi")]);
    let res = hard_eviction_reservation(
        &[
            memory_hard(EvictionValue::bytes(100 * 1024 * 1024)),
            memory_hard(EvictionValue::bytes(0)),
        ],
        &capacity,
    );
    assert!(!res.contains_key(MEMORY_RESOURCE));
}

/// Percentage boundaries and a capacity that is not a whole GiB.
#[test]
fn reservation_percentage_boundaries() {
    let pct = |p: f64, cap: &str| {
        hard_eviction_reservation(
            &[memory_hard(EvictionValue::Percentage(p))],
            &capacity(&[(MEMORY_RESOURCE, cap)]),
        )
        .get(MEMORY_RESOURCE)
        .map(|q| q.value())
    };
    assert_eq!(pct(0.0, "10Gi"), None);
    assert_eq!(pct(100.0, "10Gi"), Some(10 * 1024 * 1024 * 1024));
    // 0.125 is exact in float32.
    assert_eq!(pct(12.5, "10Gi"), Some(1_342_177_280));
    assert_eq!(pct(50.0, "1000"), Some(500));
    // float32(17.12345) / 100 in float32 (upstream parsePercentage), not
    // float32(17.12345 / 100): 1838616320 vs 1838616480 bytes.
    assert_eq!(pct(17.12345, "10Gi"), Some(1_838_616_320));
}

/// An unparseable capacity is kept verbatim; other resources still sync.
#[test]
fn sync_allocatable_keeps_invalid_capacity_verbatim() {
    let mut status = NodeStatus {
        capacity: Some(capacity(&[(MEMORY_RESOURCE, "bogus"), ("cpu", "4")])),
        ..Default::default()
    };
    let reservation = HashMap::from([(
        MEMORY_RESOURCE.to_string(),
        Quantity::from_value(1024, Format::BinarySI),
    )]);
    sync_allocatable_with_capacity(&mut status, &reservation);
    let a = status.allocatable.as_ref().unwrap();
    assert_eq!(a[MEMORY_RESOURCE], "bogus");
    assert_eq!(a["cpu"], "4");
}

/// Syncing twice must not subtract the reservation twice.
#[test]
fn sync_allocatable_is_idempotent() {
    let mut status = NodeStatus {
        capacity: Some(capacity(&[(MEMORY_RESOURCE, "8Gi")])),
        ..Default::default()
    };
    let reservation = HashMap::from([(
        MEMORY_RESOURCE.to_string(),
        Quantity::from_value(100 * 1024 * 1024, Format::BinarySI),
    )]);
    assert!(sync_allocatable_with_capacity(&mut status, &reservation));
    let first = status.allocatable.clone();
    assert!(!sync_allocatable_with_capacity(&mut status, &reservation));
    assert_eq!(status.allocatable, first);
}

#[test]
fn parse_resource_list_rejects_what_upstream_parse_resource_list_rejects() {
    use kubernetes_rs_kubelet::reservation::parse_resource_list;
    let m = |k: &str, v: &str| HashMap::from([(k.to_string(), v.to_string())]);

    // server.go:1326-1348: valid cpu/memory/ephemeral-storage/pid pass.
    let ok = parse_resource_list(Some(&HashMap::from([
        ("cpu".to_string(), "100m".to_string()),
        ("memory".to_string(), "1Gi".to_string()),
        ("ephemeral-storage".to_string(), "1Gi".to_string()),
        ("pid".to_string(), "100".to_string()),
    ])))
    .unwrap();
    assert_eq!(ok.len(), 4);
    assert!(parse_resource_list(None).unwrap().is_empty());

    let err = parse_resource_list(Some(&m("memory", "lots"))).unwrap_err();
    assert!(err.contains("failed to parse quantity \"lots\" for \"memory\" resource"));
    let err = parse_resource_list(Some(&m("cpu", "-1"))).unwrap_err();
    assert!(err.contains("resource quantity for \"cpu\" cannot be negative: -1"));
    let err = parse_resource_list(Some(&m("nvidia.com/gpu", "1"))).unwrap_err();
    assert_eq!(err, "cannot reserve \"nvidia.com/gpu\" resource");
}

/// Every capacity entry is re-written in canonical form, reserved or not.
#[test]
fn sync_allocatable_canonicalizes_quantities() {
    let mut status = NodeStatus {
        capacity: Some(capacity(&[("memory", "1024Mi"), ("cpu", "1000m")])),
        ..Default::default()
    };
    sync_allocatable_with_capacity(&mut status, &HashMap::new());
    let allocatable = status.allocatable.unwrap();
    assert_eq!(allocatable["memory"], "1Gi");
    assert_eq!(allocatable["cpu"], "1");
}

/// The default hard threshold (memory.available 100Mi) is taken from capacity
/// once, however often the node status is synced.
#[test]
fn default_hard_threshold_is_reserved_once_across_syncs() {
    let manager = kubernetes_rs_kubelet::eviction::EvictionManager::new();
    let mut status = NodeStatus {
        capacity: Some(capacity(&[("memory", "8Gi")])),
        ..Default::default()
    };
    for _ in 0..2 {
        let reservation =
            hard_eviction_reservation(&manager.thresholds, status.capacity.as_ref().unwrap());
        sync_allocatable_with_capacity(&mut status, &reservation);
        assert_eq!(status.allocatable.as_ref().unwrap()["memory"], "8092Mi");
    }
}
