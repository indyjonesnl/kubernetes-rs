//! Controller leader migration, ported from
//! `staging/src/k8s.io/controller-manager/pkg/leadermigration`.
//!
//! With `--enable-leader-migration` the controllers named in the migration
//! configuration run under a second lock, so they can be handed from one
//! controller manager to another during an HA upgrade. Each controller is
//! started under the main lock, under the migration lock, or not at all
//! ([`FilterResult`]).

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_controller_certs::flags_csr_signing::CsrSigningConfig;
use serde::{Deserialize, Deserializer};

/// The component name this binary migrates as (`kubeControllerManager`,
/// cmd/kube-controller-manager/app/controllermanager.go).
pub const KUBE_CONTROLLER_MANAGER: &str = "kube-controller-manager";

/// `config.ResourceLockLeases` (leadermigration/config/config.go).
pub const RESOURCE_LOCK_LEASES: &str = "leases";
/// `config.ResourceLockEndpoints`: passes validation, but
/// `resourcelock.New` refuses it.
pub const RESOURCE_LOCK_ENDPOINTS: &str = "endpoints";

const GROUP: &str = "controllermanager.config.k8s.io";

/// `LeaderMigrationConfiguration` (controller-manager/config/types.go).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderMigrationConfiguration {
    pub leader_name: String,
    pub resource_lock: String,
    pub controller_leaders: Vec<ControllerLeaderConfiguration>,
}

/// `ControllerLeaderConfiguration` (controller-manager/config/types.go).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerLeaderConfiguration {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub component: String,
}

/// A YAML `null` leaves a Go field at its zero value.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// The wire form of `v1alpha1` and `v1beta1`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct VersionedWithLock {
    #[serde(rename = "apiVersion")]
    _api_version: String,
    #[serde(rename = "kind")]
    _kind: String,
    #[serde(default, deserialize_with = "null_default")]
    leader_name: String,
    #[serde(default, deserialize_with = "null_default")]
    resource_lock: String,
    #[serde(default, deserialize_with = "null_default")]
    controller_leaders: Vec<ControllerLeaderConfiguration>,
}

/// The wire form of `v1`, which has no `resourceLock` (config/v1/types.go).
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct VersionedV1 {
    #[serde(rename = "apiVersion")]
    _api_version: String,
    #[serde(rename = "kind")]
    _kind: String,
    #[serde(default, deserialize_with = "null_default")]
    leader_name: String,
    #[serde(default, deserialize_with = "null_default")]
    controller_leaders: Vec<ControllerLeaderConfiguration>,
}

/// `DefaultLeaderMigrationConfiguration` (leadermigration/config/default.go).
pub fn default_leader_migration_configuration() -> LeaderMigrationConfiguration {
    LeaderMigrationConfiguration {
        leader_name: "cloud-provider-extraction-migration".to_string(),
        resource_lock: RESOURCE_LOCK_LEASES.to_string(),
        controller_leaders: [
            "route-controller",
            "service-controller",
            "cloud-node-lifecycle-controller",
        ]
        .into_iter()
        .map(|name| ControllerLeaderConfiguration {
            name: name.to_string(),
            component: "*".to_string(),
        })
        .collect(),
    }
}

/// `ReadLeaderMigrationConfiguration` (leadermigration/config/config.go):
/// strict decoding (unknown and duplicate fields are errors). The result may
/// still be invalid.
pub fn read_leader_migration_configuration(
    path: &str,
) -> Result<LeaderMigrationConfiguration, String> {
    let data = std::fs::read_to_string(path)
        .map_err(|e| format!("unable to read leader migration configuration from {path:?}: {e}"))?;
    // Decoding into a `Value` first rejects duplicate keys.
    let value: serde_yaml::Value = serde_yaml::from_str(&data).map_err(|e| e.to_string())?;
    let field = |name: &str| {
        value
            .get(name)
            .and_then(serde_yaml::Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let (api_version, kind) = (field("apiVersion"), field("kind"));
    if kind != "LeaderMigrationConfiguration" {
        return Err(format!(
            "unexpected config type: apiVersion {api_version:?}, kind {kind:?}"
        ));
    }
    match api_version.split_once('/') {
        Some((GROUP, "v1alpha1" | "v1beta1")) => {
            let c: VersionedWithLock = serde_yaml::from_value(value).map_err(|e| e.to_string())?;
            Ok(LeaderMigrationConfiguration {
                leader_name: c.leader_name,
                resource_lock: c.resource_lock,
                controller_leaders: c.controller_leaders,
            })
        }
        Some((GROUP, "v1")) => {
            let c: VersionedV1 = serde_yaml::from_value(value).map_err(|e| e.to_string())?;
            Ok(LeaderMigrationConfiguration {
                leader_name: c.leader_name,
                // `Convert_v1_LeaderMigrationConfiguration_To_config_...`
                // (config/v1/conversion.go).
                resource_lock: RESOURCE_LOCK_LEASES.to_string(),
                controller_leaders: c.controller_leaders,
            })
        }
        _ => Err(format!(
            "no kind {kind:?} is registered for version {api_version:?}"
        )),
    }
}

/// `ValidateLeaderMigrationConfiguration` (leadermigration/config/config.go).
/// Empty means valid.
pub fn validate_leader_migration_configuration(
    config: &LeaderMigrationConfiguration,
) -> Vec<String> {
    let mut errs = Vec::new();
    if config.leader_name.is_empty() {
        errs.push(
            "leaderName: Required value: leaderName must be set for LeaderMigrationConfiguration"
                .to_string(),
        );
    }
    if config.resource_lock != RESOURCE_LOCK_LEASES
        && config.resource_lock != RESOURCE_LOCK_ENDPOINTS
    {
        errs.push(format!(
            "resourceLock: Invalid value: {:?}: resource Lock must be one of 'leases' or 'endpoints'",
            config.resource_lock
        ));
    }
    for (i, leader) in config.controller_leaders.iter().enumerate() {
        if leader.component.is_empty() {
            errs.push(format!("controllerLeaders[{i}].component: Required value"));
        }
        if leader.name.is_empty() {
            errs.push(format!("controllerLeaders[{i}].name: Required value"));
        }
    }
    errs
}

/// `LeaderMigrationOptions.ApplyTo` (leadermigration/options/options.go):
/// `None` unless enabled; an empty path selects the default configuration.
pub fn apply_options(
    enabled: bool,
    config_path: &str,
) -> Result<Option<LeaderMigrationConfiguration>, String> {
    if !enabled {
        return Ok(None);
    }
    if config_path.is_empty() {
        return Ok(Some(default_leader_migration_configuration()));
    }
    let config = read_leader_migration_configuration(config_path)?;
    let errs = validate_leader_migration_configuration(&config);
    if !errs.is_empty() {
        return Err(format!(
            "failed to parse leader migration configuration: [{}]",
            errs.join(", ")
        ));
    }
    Ok(Some(config))
}

/// `resourcelock.New` (client-go tools/leaderelection/resourcelock/interface.go)
/// for the lock types validation lets through.
pub fn check_resource_lock(resource_lock: &str) -> Result<(), String> {
    match resource_lock {
        RESOURCE_LOCK_LEASES => Ok(()),
        RESOURCE_LOCK_ENDPOINTS => Err("endpoints lock is removed, migrate to leases".to_string()),
        other => Err(format!("invalid lock-type {other}")),
    }
}

/// `FilterResult` (leadermigration/filter.go).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterResult {
    /// Owned by another controller manager: not started here.
    ControllerUnowned,
    /// Started under the migration lock.
    ControllerMigrated,
    /// Started under the main lock.
    ControllerNonMigrated,
}

/// `LeaderMigrator` (leadermigration/migrator.go). `MigrationReady` has no
/// field here: the caller starts the migration lock once the main lock is held.
#[derive(Clone, Debug)]
pub struct LeaderMigrator {
    migrated_controllers: Arc<HashMap<String, bool>>,
}

impl LeaderMigrator {
    /// `NewLeaderMigrator`.
    pub fn new(config: &LeaderMigrationConfiguration, component: &str) -> Self {
        Self {
            migrated_controllers: Arc::new(
                config
                    .controller_leaders
                    .iter()
                    .map(|l| {
                        let owned = l.component == component || l.component == "*";
                        (l.name.clone(), owned)
                    })
                    .collect(),
            ),
        }
    }

    /// `FilterFunc`, by upstream controller name.
    pub fn filter(&self, controller_name: &str) -> FilterResult {
        match self.migrated_controllers.get(controller_name) {
            Some(true) => FilterResult::ControllerMigrated,
            Some(false) => FilterResult::ControllerUnowned,
            None => FilterResult::ControllerNonMigrated,
        }
    }
}

/// The one CSR controller here plays two upstream controllers, which the
/// filter may put under different locks (`filteredControllerDescriptors`,
/// controllermanager.go): one configuration per lock, holding only the roles
/// that lock runs.
pub fn csr_signing_groups(
    migrator: Option<&LeaderMigrator>,
    config: CsrSigningConfig,
) -> Vec<(FilterResult, CsrSigningConfig)> {
    let Some(migrator) = migrator else {
        return vec![(FilterResult::ControllerNonMigrated, config)];
    };
    [
        FilterResult::ControllerNonMigrated,
        FilterResult::ControllerMigrated,
    ]
    .into_iter()
    .filter_map(|group| {
        let c = csr_signing_in_group(config.clone(), migrator, group);
        (c.signing_enabled || c.approving_enabled).then_some((group, c))
    })
    .collect()
}

/// `config` with only the CSR roles the lock of `group` runs.
pub fn csr_signing_in_group(
    mut config: CsrSigningConfig,
    migrator: &LeaderMigrator,
    group: FilterResult,
) -> CsrSigningConfig {
    config.signing_enabled &=
        migrator.filter("certificatesigningrequest-signing-controller") == group;
    config.approving_enabled &=
        migrator.filter("certificatesigningrequest-approving-controller") == group;
    config
}
