//! Under leader migration each controller is built under the lock its filter
//! result names (`filteredControllerDescriptors`,
//! `cmd/kube-controller-manager/app/controllermanager.go`). API mode builds
//! one lock's controllers at a time.

use clap::Parser;
use futures::FutureExt;
use kubernetes_rs_controller_manager::cli::{api_mode_config, Args};
use kubernetes_rs_controller_manager::leader_migration::{
    ControllerLeaderConfiguration, FilterResult, LeaderMigrationConfiguration, LeaderMigrator,
    KUBE_CONTROLLER_MANAGER,
};
use kubernetes_rs_controller_manager::try_spawn_controllers_in_group;
use kubernetes_rs_storage::memory::MemoryStorage;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

/// `deployment-controller` and `namespace-controller` migrate to this binary,
/// `job-controller` to another.
fn migrator() -> LeaderMigrator {
    let leader = |name: &str, component: &str| ControllerLeaderConfiguration {
        name: name.to_string(),
        component: component.to_string(),
    };
    LeaderMigrator::new(
        &LeaderMigrationConfiguration {
            leader_name: "migration".to_string(),
            resource_lock: "leases".to_string(),
            controller_leaders: vec![
                leader("deployment-controller", KUBE_CONTROLLER_MANAGER),
                leader("namespace-controller", "*"),
                leader("job-controller", "cloud-controller-manager"),
            ],
        },
        KUBE_CONTROLLER_MANAGER,
    )
}

/// The clients `group` asks for, one per controller built.
fn built(group: Option<FilterResult>) -> BTreeSet<&'static str> {
    let args = Args::parse_from(["kube-controller-manager"]);
    let config = api_mode_config(&args, None, None, false).unwrap();
    let storage = Arc::new(MemoryStorage::new());
    let names = Mutex::new(BTreeSet::new());
    let migrator = migrator();
    let handles = try_spawn_controllers_in_group(
        |name| {
            names.lock().unwrap().insert(name);
            storage.clone()
        },
        config,
        group.map(|group| (&migrator, group)),
        None,
    )
    .unwrap();
    for handle in handles {
        handle.abort();
    }
    names.into_inner().unwrap()
}

#[tokio::test]
async fn the_migration_lock_builds_the_migrated_controllers_only() {
    let migrated = built(Some(FilterResult::ControllerMigrated));
    assert_eq!(
        migrated.into_iter().collect::<Vec<_>>(),
        ["Deployment", "Namespace"]
    );
}

/// The main lock keeps everything the configuration does not name, the
/// controllers without an upstream name among them.
#[tokio::test]
async fn the_main_lock_builds_the_rest_without_the_unowned() {
    let mut expected = built(None);
    for name in ["Deployment", "Namespace", "Job"] {
        assert!(expected.remove(name), "{name} is built without migration");
    }
    assert!(expected.contains("StorageClass"));
    assert_eq!(built(Some(FilterResult::ControllerNonMigrated)), expected);
}

/// Spawn the main lock's controllers and return the `MigrationReady` signal.
fn spawn_main_lock(args: &[&str]) -> (Arc<Notify>, Vec<tokio::task::JoinHandle<()>>) {
    let args = Args::parse_from([&["kube-controller-manager"], args].concat());
    let config = api_mode_config(&args, None, None, false).unwrap();
    let storage = Arc::new(MemoryStorage::new());
    let ready = Arc::new(Notify::new());
    let handles = try_spawn_controllers_in_group(
        |_| storage.clone(),
        config,
        Some((&migrator(), FilterResult::ControllerNonMigrated)),
        Some(ready.clone()),
    )
    .unwrap();
    (ready, handles)
}

/// The migration lock is sought once the ServiceAccount token controller has
/// started, not when it is built (`<-leaderMigrator.MigrationReady`).
#[tokio::test]
async fn migration_is_ready_once_the_token_controller_runs() {
    let (ready, handles) = spawn_main_lock(&[]);
    // Built, but the current-thread runtime has not run the task yet.
    assert!(ready.notified().now_or_never().is_none());
    tokio::time::timeout(Duration::from_secs(5), ready.notified())
        .await
        .expect("the token controller started");
    handles.iter().for_each(|h| h.abort());
}

/// Without the controller there is nothing to wait for.
#[tokio::test]
async fn migration_is_ready_without_the_token_controller() {
    let (ready, handles) = spawn_main_lock(&["--controllers=*,-serviceaccount-controller"]);
    assert!(ready.notified().now_or_never().is_some());
    handles.iter().for_each(|h| h.abort());
}
