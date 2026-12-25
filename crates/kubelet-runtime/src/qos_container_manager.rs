//! The QoS level cgroups: `qosContainerManagerImpl`
//! (`pkg/kubelet/cm/qos_container_manager_linux.go`) and `ParseQOSReserved`
//! (`pkg/kubelet/cm/container_manager.go:251-283`).
//!
//! The noop manager for `cgroupsPerQOS: false` is not ported: without per-QoS
//! cgroups there is nothing to start or update. Nothing calls this module yet:
//! the container manager and sync loop wiring stay in #4865.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubernetes_rs_common::qos::{get_pod_qos, QoSClass};
use kubernetes_rs_common::quota::{pod_requests, ResourceList};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet_core::cm_helpers::{milli_cpu_to_shares, CGROUP2_MEMORY_MIN, MIN_SHARES};
use tracing::{debug, info};

use crate::cgroup_manager::{CgroupConfig, CgroupManager};
use crate::cgroup_name::{CgroupName, QosContainersInfo};

/// `periodicQOSCgroupUpdateInterval`.
const UPDATE_INTERVAL: Duration = Duration::from_secs(60);
/// `setHugePagesUnbounded`: effectively no limit.
const UNBOUNDED_HUGE_PAGES: i64 = 1 << 62;

/// `ActivePodsFunc`.
pub type ActivePods = Arc<dyn Fn() -> Vec<Pod> + Send + Sync>;
/// `getNodeAllocatable`.
pub type NodeAllocatable = Arc<dyn Fn() -> ResourceList + Send + Sync>;

/// `parsePercentage`.
fn parse_percentage(value: &str) -> Result<i64, String> {
    if !value.ends_with('%') {
        return Err(format!("percentage expected, got '{value}'"));
    }
    let percentage: i64 = value
        .trim_end_matches('%')
        .parse()
        .map_err(|_| format!("invalid number in percentage '{value}'"))?;
    if !(0..=100).contains(&percentage) {
        return Err("percentage must be between 0 and 100".to_string());
    }
    Ok(percentage)
}

/// `ParseQOSReserved`: the `qosReserved` configuration; only memory.
pub fn parse_qos_reserved(
    reserved: &HashMap<String, String>,
) -> Result<BTreeMap<String, i64>, String> {
    reserved
        .iter()
        .map(|(name, value)| {
            if name != "memory" {
                return Err(format!("cannot reserve \"{name}\" resource"));
            }
            let percentage = parse_percentage(value).map_err(|e| {
                format!("failed to parse percentage \"{value}\" for \"{name}\" resource: {e}")
            })?;
            Ok((name.clone(), percentage))
        })
        .collect()
}

/// One `CgroupConfig` per QoS class.
struct QosConfigs {
    guaranteed: CgroupConfig,
    burstable: CgroupConfig,
    best_effort: CgroupConfig,
}

impl QosConfigs {
    fn all(&self) -> [&CgroupConfig; 3] {
        [&self.guaranteed, &self.burstable, &self.best_effort]
    }

    fn all_mut(&mut self) -> [&mut CgroupConfig; 3] {
        [
            &mut self.guaranteed,
            &mut self.burstable,
            &mut self.best_effort,
        ]
    }
}

fn gate(name: &str) -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled(name).unwrap_or(false)
}

/// `qosContainerManagerImpl`.
pub struct QosContainerManager {
    cgroup_manager: CgroupManager,
    cgroup_root: CgroupName,
    /// Percent of requests to reserve, by resource (`QOSReserved` gate).
    qos_reserved: BTreeMap<String, i64>,
    active_pods: ActivePods,
    node_allocatable: NodeAllocatable,
    update_lock: Mutex<()>,
}

impl QosContainerManager {
    pub fn new(
        cgroup_manager: CgroupManager,
        cgroup_root: CgroupName,
        qos_reserved: BTreeMap<String, i64>,
        active_pods: ActivePods,
        node_allocatable: NodeAllocatable,
    ) -> Self {
        Self {
            cgroup_manager,
            cgroup_root,
            qos_reserved,
            active_pods,
            node_allocatable,
            update_lock: Mutex::new(()),
        }
    }

    /// `GetQOSContainersInfo`.
    pub fn qos_containers_info(&self) -> QosContainersInfo {
        QosContainersInfo::new(&self.cgroup_root)
    }

    fn config(&self, name: CgroupName) -> CgroupConfig {
        CgroupConfig {
            name,
            ..Default::default()
        }
    }

    /// `setHugePagesUnbounded`.
    fn set_huge_pages_unbounded(&self, config: &mut CgroupConfig) {
        config.resources.huge_page_limit = self
            .cgroup_manager
            .huge_page_sizes()
            .iter()
            .map(|size| (*size, UNBOUNDED_HUGE_PAGES))
            .collect();
    }

    /// The setup half of `Start`: validate the root, then create or update
    /// the Burstable and BestEffort cgroups. `run` is the periodic half.
    pub fn start(&self) -> io::Result<()> {
        self.cgroup_manager
            .validate(&self.cgroup_root)
            .map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!(
                        "error validating root container {:?} : {e}",
                        self.cgroup_root
                    ),
                )
            })?;

        let info = self.qos_containers_info();
        for (class, name) in [
            ("Burstable", info.burstable),
            ("BestEffort", info.best_effort),
        ] {
            let mut config = self.config(name);
            if class == "BestEffort" {
                config.resources.cpu_shares = Some(MIN_SHARES);
            }
            self.set_huge_pages_unbounded(&mut config);
            let (action, result) = if self.cgroup_manager.exists(&config.name) {
                ("update", self.cgroup_manager.update(&config))
            } else {
                ("create", self.cgroup_manager.create(&config))
            };
            result.map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("failed to {action} top level {class} QOS cgroup : {e}"),
                )
            })?;
        }
        Ok(())
    }

    /// `wait.Until(UpdateCgroups, periodicQOSCgroupUpdateInterval)`.
    pub async fn run(&self) {
        loop {
            if let Err(e) = self.update_cgroups() {
                info!("Failed to reserve QoS requests: {e}");
            }
            tokio::time::sleep(UPDATE_INTERVAL).await;
        }
    }

    /// `setCPUCgroupConfig`: Burstable gets the shares of its pods' CPU
    /// requests, BestEffort the minimum.
    fn set_cpu_config(&self, configs: &mut QosConfigs) {
        let burstable_request: i64 = (self.active_pods)()
            .iter()
            .filter(|pod| get_pod_qos(pod) == QoSClass::Burstable)
            .filter_map(|pod| pod_requests(pod).get("cpu").map(|q| q.milli_value()))
            .map(|milli| i64::try_from(milli).unwrap_or(i64::MAX))
            .fold(0, i64::saturating_add);
        configs.best_effort.resources.cpu_shares = Some(MIN_SHARES);
        configs.burstable.resources.cpu_shares = Some(milli_cpu_to_shares(burstable_request));
    }

    /// `getQoSMemoryRequests`: (Guaranteed, Burstable) request sums.
    fn memory_requests(&self) -> (i64, i64) {
        let (mut guaranteed, mut burstable) = (0_i64, 0_i64);
        for pod in (self.active_pods)() {
            let total = match get_pod_qos(&pod) {
                QoSClass::Guaranteed => &mut guaranteed,
                QoSClass::Burstable => &mut burstable,
                QoSClass::BestEffort => continue,
            };
            if let Some(request) = pod_requests(&pod).get("memory") {
                let request = i64::try_from(request.value()).unwrap_or(i64::MAX);
                *total = total.saturating_add(request);
            }
        }
        (guaranteed, burstable)
    }

    /// `setMemoryReserve`: each lower class is limited to what the requests
    /// above it leave of the node allocatable memory.
    fn set_memory_reserve(&self, configs: &mut QosConfigs, percent: i64) {
        let (guaranteed, burstable) = self.memory_requests();
        let allocatable = (self.node_allocatable)()
            .get("memory")
            .map(|q| i64::try_from(q.value()).unwrap_or(i64::MAX));
        let Some(allocatable) = allocatable.filter(|a| *a != 0) else {
            debug!(
                "Allocatable memory value could not be determined, not setting QoS memory limits"
            );
            return;
        };
        let reserved = |requests: i64| {
            i64::try_from(i128::from(requests) * i128::from(percent) / 100).unwrap_or(i64::MAX)
        };
        let burstable_limit = allocatable - reserved(guaranteed);
        configs.burstable.resources.memory = Some(burstable_limit);
        configs.best_effort.resources.memory = Some(burstable_limit - reserved(burstable));
    }

    /// `retrySetMemoryReserve`: a class already above its new limit is held
    /// at its usage, to stop further growth.
    fn retry_set_memory_reserve(&self, configs: &mut QosConfigs) {
        for config in configs.all_mut() {
            let usage = match self.cgroup_manager.memory_usage(&config.name) {
                Ok(usage) => i64::try_from(usage).unwrap_or(i64::MAX),
                Err(e) => {
                    debug!("Failed to get resource stats: {e}");
                    return;
                }
            };
            if config.resources.memory.is_some_and(|limit| usage > limit) {
                config.resources.memory = Some(usage);
            }
        }
    }

    /// `setMemoryQoS`: `memory.min` of Burstable is its pods' requests, that
    /// of the root adds the Guaranteed ones.
    fn set_memory_qos(&self, configs: &mut QosConfigs) {
        let (guaranteed, burstable) = self.memory_requests();
        for (config, min) in [
            (&mut configs.burstable, burstable),
            (
                &mut configs.guaranteed,
                guaranteed.saturating_add(burstable),
            ),
        ] {
            if min > 0 {
                config
                    .resources
                    .unified
                    .insert(CGROUP2_MEMORY_MIN.to_string(), min.to_string());
            }
        }
    }

    /// `UpdateCgroups`.
    pub fn update_cgroups(&self) -> io::Result<()> {
        let _guard = self.update_lock.lock().unwrap_or_else(|e| e.into_inner());
        let info = self.qos_containers_info();
        let mut configs = QosConfigs {
            guaranteed: self.config(info.guaranteed),
            burstable: self.config(info.burstable),
            best_effort: self.config(info.best_effort),
        };

        self.set_cpu_config(&mut configs);
        for config in configs.all_mut() {
            self.set_huge_pages_unbounded(config);
        }
        // Upstream also asks for cgroup v2, the only mode of this manager.
        if gate("MemoryQoS") {
            self.set_memory_qos(&mut configs);
        }

        if gate("QOSReserved") {
            let memory = self.qos_reserved.get("memory").copied();
            if let Some(percent) = memory {
                self.set_memory_reserve(&mut configs, percent);
            }
            let mut success = true;
            for config in configs.all() {
                success &= self.cgroup_manager.update(config).is_ok();
            }
            if success {
                debug!("Updated QoS cgroup configuration");
                return Ok(());
            }
            if memory.is_some() {
                self.retry_set_memory_reserve(&mut configs);
            }
        }

        for config in configs.all() {
            self.cgroup_manager.update(config)?;
        }
        debug!("Updated QoS cgroup configuration");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::quota::parse_resource_list;
    use serde_json::json;
    use std::path::Path;

    const MI: i64 = 1 << 20;

    fn pod(uid: &str, resources: serde_json::Value) -> Pod {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": uid, "namespace": "test", "uid": uid},
            "spec": {"containers": [{"name": "foo", "image": "busybox", "resources": resources}]}
        }))
        .unwrap()
    }

    /// `activeTestPods` (qos_container_manager_linux_test.go).
    fn active_test_pods() -> Vec<Pod> {
        vec![
            pod(
                "12345678",
                json!({"requests": {"memory": "128Mi", "cpu": "1"},
                       "limits": {"memory": "128Mi", "cpu": "1"}}),
            ),
            pod(
                "87654321",
                json!({"requests": {"memory": "128Mi", "cpu": "1"},
                       "limits": {"memory": "256Mi", "cpu": "2"}}),
            ),
            pod(
                "01234567",
                json!({"requests": {"memory": "256Mi", "cpu": "2"}}),
            ),
        ]
    }

    fn manager(root: &Path, qos_reserved: BTreeMap<String, i64>) -> QosContainerManager {
        std::fs::write(
            root.join("cgroup.controllers"),
            "cpu cpuset memory hugetlb pids",
        )
        .unwrap();
        std::fs::create_dir(root.join("kubepods")).unwrap();
        std::fs::write(
            root.join("kubepods/cgroup.controllers"),
            "cpu cpuset memory hugetlb pids",
        )
        .unwrap();
        let allocatable = json!({"memory": "1Gi"});
        QosContainerManager::new(
            CgroupManager::new(root, vec![2 << 20]).with_created_files(),
            CgroupName(vec!["kubepods".into()]),
            qos_reserved,
            Arc::new(active_test_pods),
            Arc::new(move || {
                parse_resource_list(&serde_json::from_value(allocatable.clone()).unwrap())
            }),
        )
    }

    fn read(root: &Path, file: &str) -> String {
        std::fs::read_to_string(root.join(file)).unwrap_or_else(|e| panic!("{file}: {e}"))
    }

    fn configs(m: &QosContainerManager) -> QosConfigs {
        let info = m.qos_containers_info();
        QosConfigs {
            guaranteed: m.config(info.guaranteed),
            burstable: m.config(info.burstable),
            best_effort: m.config(info.best_effort),
        }
    }

    #[test]
    fn start_creates_the_burstable_and_besteffort_cgroups() {
        let dir = tempfile::tempdir().unwrap();
        manager(dir.path(), BTreeMap::new()).start().unwrap();
        // 2 shares are weight 1.
        assert_eq!(read(dir.path(), "kubepods/besteffort/cpu.weight"), "1");
        for class in ["burstable", "besteffort"] {
            assert_eq!(
                read(dir.path(), &format!("kubepods/{class}/hugetlb.2MB.max")),
                (1_i64 << 62).to_string()
            );
        }
    }

    #[test]
    fn start_fails_without_the_root_cgroup() {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), BTreeMap::new());
        std::fs::remove_dir_all(dir.path().join("kubepods")).unwrap();
        let err = m.start().unwrap_err().to_string();
        assert!(err.starts_with("error validating root container"), "{err}");
    }

    #[test]
    fn update_sets_burstable_shares_from_the_requests() {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), BTreeMap::new());
        m.start().unwrap();
        m.update_cgroups().unwrap();
        // 3000m are 3072 shares, weight 1 + (3070 * 9999) / 262142 = 118.
        assert_eq!(read(dir.path(), "kubepods/burstable/cpu.weight"), "118");
        assert_eq!(read(dir.path(), "kubepods/besteffort/cpu.weight"), "1");
        assert!(!dir.path().join("kubepods/burstable/memory.max").exists());
    }

    /// `TestQoSContainerCgroup`.
    #[test]
    fn memory_qos_sets_memory_min() {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), BTreeMap::new());
        let mut configs = configs(&m);
        m.set_memory_qos(&mut configs);
        let min = |c: &CgroupConfig| c.resources.unified.get(CGROUP2_MEMORY_MIN).cloned();
        assert_eq!(min(&configs.burstable), Some((384 * MI).to_string()));
        assert_eq!(min(&configs.guaranteed), Some((512 * MI).to_string()));
        assert_eq!(min(&configs.best_effort), None);
    }

    #[test]
    fn memory_reserve_limits_the_lower_classes() {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), BTreeMap::new());
        let mut configs = configs(&m);
        m.set_memory_reserve(&mut configs, 50);
        assert_eq!(configs.burstable.resources.memory, Some((1024 - 64) * MI));
        assert_eq!(
            configs.best_effort.resources.memory,
            Some((1024 - 64 - 192) * MI)
        );
        assert_eq!(configs.guaranteed.resources.memory, None);
    }

    #[test]
    fn memory_reserve_retry_holds_a_class_at_its_usage() {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), BTreeMap::new());
        m.start().unwrap();
        for (class, usage) in [("", 0), ("burstable/", 2000 * MI), ("besteffort/", MI)] {
            std::fs::write(
                dir.path().join(format!("kubepods/{class}memory.current")),
                usage.to_string(),
            )
            .unwrap();
        }
        let mut configs = configs(&m);
        m.set_memory_reserve(&mut configs, 50);
        m.retry_set_memory_reserve(&mut configs);
        assert_eq!(configs.burstable.resources.memory, Some(2000 * MI));
        assert_eq!(
            configs.best_effort.resources.memory,
            Some((1024 - 64 - 192) * MI)
        );
    }

    /// `ParseQOSReserved`.
    #[test]
    fn qos_reserved_takes_a_memory_percentage_only() {
        let parse =
            |k: &str, v: &str| parse_qos_reserved(&HashMap::from([(k.to_string(), v.to_string())]));
        assert_eq!(
            parse("memory", "50%"),
            Ok(BTreeMap::from([("memory".to_string(), 50)]))
        );
        assert_eq!(
            parse("cpu", "50%"),
            Err("cannot reserve \"cpu\" resource".to_string())
        );
        assert_eq!(
            parse("memory", "50"),
            Err("failed to parse percentage \"50\" for \"memory\" resource: percentage expected, got '50'".to_string())
        );
        assert!(parse("memory", "101%")
            .unwrap_err()
            .ends_with("percentage must be between 0 and 100"));
        assert!(parse("memory", "x%")
            .unwrap_err()
            .ends_with("invalid number in percentage 'x%'"));
    }
}
