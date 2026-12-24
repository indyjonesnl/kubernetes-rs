//! Ports `leadermigration/config/config_test.go`, `migrator_test.go` and
//! `options/options_test.go`.

use kubernetes_rs_controller_manager::flags_csr_signing::CsrSigningConfig;
use kubernetes_rs_controller_manager::leader_migration::*;

const BASIC: &str = "apiVersion: controllermanager.config.k8s.io/v1alpha1
kind: LeaderMigrationConfiguration
leaderName: migration-120-to-121
";

fn write_config(content: &str) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), content).unwrap();
    file
}

fn read(content: &str) -> Result<LeaderMigrationConfiguration, String> {
    let file = write_config(content);
    read_leader_migration_configuration(file.path().to_str().unwrap())
}

fn leaders(component: &str) -> Vec<ControllerLeaderConfiguration> {
    ["route-controller", "service-controller"]
        .into_iter()
        .map(|name| ControllerLeaderConfiguration {
            name: name.to_string(),
            component: component.to_string(),
        })
        .collect()
}

#[test]
fn read_configuration() {
    for lock in ["leases", "endpoints"] {
        let got = read(&format!(
            "{BASIC}resourceLock: {lock}\ncontrollerLeaders: []\n"
        ))
        .unwrap();
        assert_eq!(got.leader_name, "migration-120-to-121");
        assert_eq!(got.resource_lock, lock);
        assert!(got.controller_leaders.is_empty());
    }
    let got = read(&format!(
        "{BASIC}resourceLock: endpoints
controllerLeaders:
  - name: route-controller
    component: kube-controller-manager
  - name: service-controller
    component: kube-controller-manager
"
    ))
    .unwrap();
    assert_eq!(got.controller_leaders, leaders("kube-controller-manager"));
}

#[test]
fn read_configuration_errors() {
    assert!(read("").is_err());
    assert!(
        read("apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n").is_err()
    );
    assert!(read(&format!("{BASIC}resourceLock: endpoints\nfoo: bar\n")).is_err());
    assert!(read(&format!(
        "{BASIC}resourceLock: endpoints\nresourceLock: endpoints1\n"
    ))
    .is_err());
}

#[test]
fn v1_has_no_resource_lock() {
    let v1 = BASIC.replace("v1alpha1", "v1");
    assert_eq!(read(&v1).unwrap().resource_lock, "leases");
    assert!(read(&format!("{v1}resourceLock: leases\n")).is_err());
}

#[test]
fn validate_configuration() {
    let config = |leader_name: &str, resource_lock: &str| LeaderMigrationConfiguration {
        leader_name: leader_name.to_string(),
        resource_lock: resource_lock.to_string(),
        controller_leaders: Vec::new(),
    };
    assert!(!validate_leader_migration_configuration(&config("", "leases")).is_empty());
    assert!(!validate_leader_migration_configuration(&config("test", "invalid")).is_empty());
    assert!(validate_leader_migration_configuration(&config("test", "leases")).is_empty());
    let mut endpoints = config("migration-120-to-121", "endpoints");
    endpoints.controller_leaders = leaders("kube-controller-manager");
    assert!(validate_leader_migration_configuration(&endpoints).is_empty());
}

#[test]
fn apply_options_selects_the_configuration() {
    assert_eq!(apply_options(false, "/does/not/exist"), Ok(None));
    assert_eq!(
        apply_options(true, ""),
        Ok(Some(default_leader_migration_configuration()))
    );
    assert!(apply_options(true, "/does/not/exist").is_err());
    let file = write_config(BASIC);
    let err = apply_options(true, file.path().to_str().unwrap()).unwrap_err();
    assert!(err.starts_with("failed to parse leader migration configuration"));
}

#[test]
fn removed_resource_lock_is_refused() {
    assert!(check_resource_lock("leases").is_ok());
    assert!(check_resource_lock("endpoints").is_err());
}

#[test]
fn filter_func() {
    use FilterResult::*;
    let config = |component: &str| {
        let mut c = default_leader_migration_configuration();
        for l in &mut c.controller_leaders {
            l.component = component.to_string();
        }
        c
    };
    for (from, component, expected) in [
        (
            "kube-controller-manager",
            "kube-controller-manager",
            ControllerMigrated,
        ),
        (
            "kube-controller-manager",
            "cloud-controller-manager",
            ControllerUnowned,
        ),
        (
            "cloud-controller-manager",
            "kube-controller-manager",
            ControllerUnowned,
        ),
        (
            "cloud-controller-manager",
            "cloud-controller-manager",
            ControllerMigrated,
        ),
        ("*", "kube-controller-manager", ControllerMigrated),
        ("*", "cloud-controller-manager", ControllerMigrated),
    ] {
        let migrator = LeaderMigrator::new(&config(from), component);
        assert_eq!(
            migrator.filter("deployment-controller"),
            ControllerNonMigrated
        );
        for name in [
            "route-controller",
            "service-controller",
            "cloud-node-lifecycle-controller",
        ] {
            assert_eq!(migrator.filter(name), expected, "{from} {component} {name}");
        }
    }
}

#[test]
fn csr_roles_follow_their_own_lock() {
    use FilterResult::*;
    let roles = |groups: Vec<(FilterResult, CsrSigningConfig)>| {
        groups
            .into_iter()
            .map(|(g, c)| (g, c.signing_enabled, c.approving_enabled))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        roles(csr_signing_groups(None, CsrSigningConfig::default())),
        vec![(ControllerNonMigrated, true, true)]
    );
    let migrator = |component: &str| {
        let mut c = default_leader_migration_configuration();
        c.controller_leaders = vec![ControllerLeaderConfiguration {
            name: "certificatesigningrequest-signing-controller".to_string(),
            component: component.to_string(),
        }];
        LeaderMigrator::new(&c, KUBE_CONTROLLER_MANAGER)
    };
    assert_eq!(
        roles(csr_signing_groups(
            Some(&migrator("*")),
            CsrSigningConfig::default()
        )),
        vec![
            (ControllerNonMigrated, false, true),
            (ControllerMigrated, true, false)
        ]
    );
    assert_eq!(
        roles(csr_signing_groups(
            Some(&migrator("cloud-controller-manager")),
            CsrSigningConfig::default()
        )),
        vec![(ControllerNonMigrated, false, true)]
    );
}
