//! The APF configuration producer
//! (`pkg/registry/flowcontrol/ensurer/{flowschema,prioritylevelconfiguration}_test.go`,
//! `TestEnsureConfigurations`-style cases and `TestRemoveUnwantedObjects`).

use kubernetes_rs_apiserver_bootstrap::apf_ensurer::{ensure_apf_configuration, reconcile_until};
use kubernetes_rs_resources::flowcontrol::{FlowSchema, PriorityLevelConfiguration};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::{build_key, Storage};

const UPDATE: &str = "apf.kubernetes.io/autoupdate-spec";

async fn fs(s: &MemoryStorage, name: &str) -> FlowSchema {
    s.get(&build_key("flowschemas", None, name)).await.unwrap()
}

async fn put_fs(s: &MemoryStorage, f: &FlowSchema) {
    s.update(&build_key("flowschemas", None, &f.metadata.name), f)
        .await
        .unwrap();
}

/// An operator's edit: a new precedence, the given annotation and generation.
async fn tamper(s: &MemoryStorage, name: &str, annotation: Option<&str>, generation: i64) {
    let mut f = fs(s, name).await;
    f.spec.matching_precedence = 1234;
    f.metadata.generation = Some(generation);
    let annotations = f.metadata.annotations.get_or_insert_with(Default::default);
    match annotation {
        Some(v) => annotations.insert(UPDATE.to_string(), v.to_string()),
        None => annotations.remove(UPDATE),
    };
    put_fs(s, &f).await;
}

fn annotation(f: &FlowSchema) -> Option<&str> {
    f.metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get(UPDATE))
        .map(String::as_str)
}

async fn names<T>(s: &MemoryStorage, resource: &str, name: fn(T) -> String) -> Vec<String>
where
    T: serde::de::DeserializeOwned + serde::Serialize + Send + Sync,
{
    let items: Vec<T> = s.list(&build_key(resource, None, "")).await.unwrap();
    let mut names: Vec<String> = items.into_iter().map(name).collect();
    names.sort();
    names
}

#[tokio::test]
async fn a_fresh_store_gets_the_mandatory_and_suggested_objects() {
    let s = MemoryStorage::new();
    ensure_apf_configuration(&s).await.unwrap();
    assert_eq!(
        names::<PriorityLevelConfiguration>(&s, "prioritylevelconfigurations", |p| p.metadata.name)
            .await,
        [
            "catch-all",
            "exempt",
            "global-default",
            "leader-election",
            "node-high",
            "system",
            "workload-high",
            "workload-low",
        ]
    );
    assert_eq!(
        names::<FlowSchema>(&s, "flowschemas", |f| f.metadata.name).await,
        [
            "catch-all",
            "exempt",
            "global-default",
            "kube-controller-manager",
            "kube-scheduler",
            "kube-system-service-accounts",
            "probes",
            "service-accounts",
            "system-leader-election",
            "system-node-high",
            "system-nodes",
        ]
    );
    let f = fs(&s, "probes").await;
    assert_eq!(f.metadata.generation, Some(1));
    assert!(!f.metadata.uid.is_empty());
    assert_eq!(annotation(&f), Some("true"));
    // A second round changes nothing.
    ensure_apf_configuration(&s).await.unwrap();
    assert_eq!(
        fs(&s, "probes").await.metadata.resource_version,
        f.metadata.resource_version
    );
}

#[tokio::test]
async fn suggested_objects_follow_the_auto_update_annotation() {
    let s = MemoryStorage::new();
    ensure_apf_configuration(&s).await.unwrap();
    tamper(&s, "probes", Some("true"), 2).await;
    tamper(&s, "system-nodes", Some("false"), 1).await;
    tamper(&s, "global-default", None, 1).await;
    tamper(&s, "service-accounts", Some("junk"), 2).await;
    ensure_apf_configuration(&s).await.unwrap();

    let f = fs(&s, "probes").await;
    assert_eq!(f.spec.matching_precedence, 2);
    assert_eq!(f.metadata.generation, Some(3));
    let f = fs(&s, "system-nodes").await;
    assert_eq!(f.spec.matching_precedence, 1234);
    assert_eq!(annotation(&f), Some("false"));
    // Never changed by an operator (generation 1): still auto-updated.
    let f = fs(&s, "global-default").await;
    assert_eq!(f.spec.matching_precedence, 9900);
    assert_eq!(annotation(&f), Some("true"));
    // Changed by an operator: kept, and marked so.
    let f = fs(&s, "service-accounts").await;
    assert_eq!(f.spec.matching_precedence, 1234);
    assert_eq!(annotation(&f), Some("false"));
}

#[tokio::test]
async fn mandatory_objects_are_always_restored_and_exempt_shares_are_tunable() {
    let s = MemoryStorage::new();
    ensure_apf_configuration(&s).await.unwrap();
    tamper(&s, "catch-all", Some("false"), 2).await;
    let key = build_key("prioritylevelconfigurations", None, "exempt");
    let mut exempt: PriorityLevelConfiguration = s.get(&key).await.unwrap();
    exempt
        .spec
        .exempt
        .as_mut()
        .unwrap()
        .nominal_concurrency_shares = Some(7);
    s.update(&key, &exempt).await.unwrap();
    ensure_apf_configuration(&s).await.unwrap();

    let f = fs(&s, "catch-all").await;
    assert_eq!(f.spec.matching_precedence, 10000);
    assert_eq!(annotation(&f), Some("true"));
    let exempt: PriorityLevelConfiguration = s.get(&key).await.unwrap();
    assert_eq!(
        exempt.spec.exempt.unwrap().nominal_concurrency_shares,
        Some(7)
    );
}

#[tokio::test]
async fn unwanted_objects_are_removed_only_when_auto_updated() {
    let s = MemoryStorage::new();
    ensure_apf_configuration(&s).await.unwrap();
    for (name, value) in [
        ("old-true", Some("true")),
        ("old-false", Some("false")),
        ("old-junk", Some("junk")),
        ("user", None),
    ] {
        let mut f = fs(&s, "probes").await;
        f.metadata.name = name.to_string();
        f.metadata.resource_version = None;
        f.metadata.annotations = value.map(|v| [(UPDATE.to_string(), v.to_string())].into());
        s.create(&build_key("flowschemas", None, name), &f)
            .await
            .unwrap();
    }
    ensure_apf_configuration(&s).await.unwrap();
    let left = names::<FlowSchema>(&s, "flowschemas", |f| f.metadata.name).await;
    assert!(!left.contains(&"old-true".to_string()));
    for kept in ["old-false", "old-junk", "user"] {
        assert!(left.contains(&kept.to_string()), "{kept}");
    }
}

/// The periodic round restores a deleted object and ends with the server
/// (`hookContext.Done()`).
#[tokio::test]
async fn the_periodic_round_restores_objects_and_stops_on_shutdown() {
    use std::time::Duration;
    let s = std::sync::Arc::new(MemoryStorage::new());
    ensure_apf_configuration(s.as_ref()).await.unwrap();
    let key = build_key("flowschemas", None, "probes");
    s.delete(&key).await.unwrap();

    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let storage = s.clone();
    let task = tokio::spawn(async move {
        reconcile_until(storage.as_ref(), Duration::from_millis(10), async {
            let _ = stopped.await;
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(s.get::<FlowSchema>(&key).await.is_ok());

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("exits on stop")
        .unwrap();
}

/// `wait.PollImmediateUntil` (storage_flowcontrol.go:154-165): the periodic
/// round does not wait a period before its first pass.
#[tokio::test]
async fn the_periodic_round_runs_at_once() {
    use std::time::Duration;
    let s = MemoryStorage::new();
    reconcile_until(
        &s,
        Duration::from_secs(3600),
        tokio::time::sleep(Duration::from_millis(500)),
    )
    .await;
    assert!(s
        .get::<FlowSchema>(&build_key("flowschemas", None, "probes"))
        .await
        .is_ok());
}
