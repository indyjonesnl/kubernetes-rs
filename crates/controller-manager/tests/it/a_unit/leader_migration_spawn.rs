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

type Spawned = (
    BTreeSet<&'static str>,
    Arc<Notify>,
    Vec<tokio::task::JoinHandle<()>>,
);

/// Spawn one lock's controllers: the clients asked for and the
/// `MigrationReady` signal.
fn spawn_lock(args: &[&str], migrator: &LeaderMigrator, group: FilterResult) -> Spawned {
    let key = key_file();
    let key_flag = format!(
        "--service-account-private-key-file={}",
        key.path().display()
    );
    spawn_lock_without_key(&[args, &[key_flag.as_str()]].concat(), migrator, group)
}

fn key_file() -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    std::fs::write(file.path(), key.serialize_pem()).unwrap();
    file
}

fn spawn_lock_without_key(
    args: &[&str],
    migrator: &LeaderMigrator,
    group: FilterResult,
) -> Spawned {
    let args = Args::parse_from([&["kube-controller-manager"], args].concat());
    let config = api_mode_config(&args, None, None, false).unwrap();
    let storage = Arc::new(MemoryStorage::new());
    let ready = Arc::new(Notify::new());
    let names = Mutex::new(BTreeSet::new());
    let handles = try_spawn_controllers_in_group(
        |name| {
            names.lock().unwrap().insert(name);
            storage.clone()
        },
        config,
        Some((migrator, group)),
        Some(ready.clone()),
    )
    .unwrap();
    (names.into_inner().unwrap(), ready, handles)
}

/// The migration lock is sought once the ServiceAccount token controller has
/// started, not when it is built (`<-leaderMigrator.MigrationReady`).
#[tokio::test]
#[serial_test::parallel(attach_detach_gauges)]
async fn migration_is_ready_once_the_token_controller_runs() {
    let (_, ready, handles) = spawn_lock(&[], &migrator(), FilterResult::ControllerNonMigrated);
    // Built, but the current-thread runtime has not run the task yet.
    assert!(ready.notified().now_or_never().is_none());
    tokio::time::timeout(Duration::from_secs(5), ready.notified())
        .await
        .expect("the token controller started");
    handles.iter().for_each(|h| h.abort());
}

/// The token controller is not the ServiceAccounts controller: `--controllers`
/// cannot turn it off (`requiresSpecialHandling`, controllermanager.go).
#[tokio::test]
#[serial_test::parallel(attach_detach_gauges)]
async fn the_token_controller_is_built_whatever_controllers_says() {
    for flag in [
        "--controllers=*,-serviceaccount-controller",
        "--controllers=*,-serviceaccount-token-controller",
        "--controllers=deployment-controller",
    ] {
        let (names, ready, handles) =
            spawn_lock(&[flag], &migrator(), FilterResult::ControllerNonMigrated);
        assert!(names.contains("TokensController"), "{flag}: {names:?}");
        // Built, so the migration lock still waits for it.
        assert!(ready.notified().now_or_never().is_none(), "{flag}");
        tokio::time::timeout(Duration::from_secs(5), ready.notified())
            .await
            .expect("the token controller started");
        handles.iter().for_each(|h| h.abort());
    }
}

/// It stays under the main lock even when the configuration migrates both
/// ServiceAccount controllers (`DO NOT start saTokenController under
/// migration lock`).
#[tokio::test]
async fn the_token_controller_never_migrates() {
    let leader = |name: &str| ControllerLeaderConfiguration {
        name: name.to_string(),
        component: "*".to_string(),
    };
    let migrator = LeaderMigrator::new(
        &LeaderMigrationConfiguration {
            leader_name: "migration".to_string(),
            resource_lock: "leases".to_string(),
            controller_leaders: vec![
                leader("serviceaccount-controller"),
                leader("serviceaccount-token-controller"),
            ],
        },
        KUBE_CONTROLLER_MANAGER,
    );
    let (main, _, handles) = spawn_lock(&[], &migrator, FilterResult::ControllerNonMigrated);
    handles.iter().for_each(|h| h.abort());
    assert!(main.contains("TokensController"), "{main:?}");
    assert!(!main.contains("ServiceAccount"), "{main:?}");

    let (migrated, _, handles) = spawn_lock(&[], &migrator, FilterResult::ControllerMigrated);
    handles.iter().for_each(|h| h.abort());
    assert_eq!(migrated.into_iter().collect::<Vec<_>>(), ["ServiceAccount"]);
}

/// Without a private key the token controller is disabled
/// (`newServiceAccountTokenController`, service_accounts.go), and the
/// migration lock does not wait for it.
#[tokio::test]
async fn the_token_controller_is_disabled_without_a_key() {
    let (names, ready, handles) =
        spawn_lock_without_key(&[], &migrator(), FilterResult::ControllerNonMigrated);
    handles.iter().for_each(|h| h.abort());
    assert!(!names.contains("TokensController"), "{names:?}");
    assert!(names.contains("ServiceAccount"), "{names:?}");
    assert!(ready.notified().now_or_never().is_some());
}
