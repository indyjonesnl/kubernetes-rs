//! Ports of `pkg/kubelet/apis/podresources/server_v1_test.go`:
//! `TestListPodResourcesV1`, `TestListPodResourcesUsesOnlyActivePodsV1` and
//! the restartable-init-container case of `TestListPodResourcesWithInitContainersV1`.

use std::sync::Arc;

use kubernetes_rs_common::resources::pod::{Container, Pod, PodSpec};
use kubernetes_rs_kubelet::podresources::api::*;
use kubernetes_rs_kubelet::podresources::*;

struct Pods {
    pods: Vec<Arc<Pod>>,
    active: Vec<Arc<Pod>>,
}

impl PodsProvider for Pods {
    fn get_active_pods(&self) -> Vec<Arc<Pod>> {
        self.active.clone()
    }
    fn get_pods(&self) -> Vec<Arc<Pod>> {
        self.pods.clone()
    }
    fn get_pod_by_name(&self, ns: &str, name: &str) -> Option<Arc<Pod>> {
        self.pods
            .iter()
            .find(|p| p.metadata.name == name && p.metadata.namespace.as_deref() == Some(ns))
            .cloned()
    }
}

#[derive(Clone, Default)]
struct Fixed {
    devices: Vec<ContainerDevices>,
    cpus: Vec<i64>,
    memory: Vec<ContainerMemory>,
    dynamic: Vec<DynamicResource>,
}

impl DevicesProvider for Fixed {
    fn update_allocated_devices(&self) {}
    fn get_devices(&self, _: &str, _: &str) -> Vec<ContainerDevices> {
        self.devices.clone()
    }
    fn get_allocatable_devices(&self) -> Vec<ContainerDevices> {
        Vec::new()
    }
}
impl CpusProvider for Fixed {
    fn get_cpus(&self, _: &str, _: &str) -> Vec<i64> {
        self.cpus.clone()
    }
    fn get_allocatable_cpus(&self) -> Vec<i64> {
        Vec::new()
    }
}
impl MemoryProvider for Fixed {
    fn get_memory(&self, _: &str, _: &str) -> Vec<ContainerMemory> {
        self.memory.clone()
    }
    fn get_allocatable_memory(&self) -> Vec<ContainerMemory> {
        Vec::new()
    }
}
impl DynamicResourcesProvider for Fixed {
    fn get_dynamic_resources(&self, _: &Pod, _: &Container) -> Vec<DynamicResource> {
        self.dynamic.clone()
    }
}

fn container(name: &str, restartable: bool) -> Container {
    Container {
        name: name.into(),
        restart_policy: restartable.then(|| "Always".to_string()),
        ..Default::default()
    }
}

fn pod(name: &str, uid: &str, init: Vec<Container>, containers: Vec<Container>) -> Arc<Pod> {
    let mut p = Pod::new(
        name,
        PodSpec {
            init_containers: Some(init),
            containers,
            ..Default::default()
        },
    );
    p.metadata.namespace = Some("pod-namespace".into());
    p.metadata.uid = uid.into();
    Arc::new(p)
}

fn server(pods: Pods, fixed: Fixed, options: PodResourcesOptions) -> PodResourcesServer {
    let f = Arc::new(fixed);
    PodResourcesServer::new(
        PodResourcesProviders {
            pods: Arc::new(pods),
            devices: f.clone(),
            cpus: f.clone(),
            memory: f.clone(),
            dynamic_resources: f,
        },
        options,
    )
}

fn numa(id: i64) -> Option<TopologyInfo> {
    Some(TopologyInfo {
        nodes: vec![NumaNode { id }],
    })
}

fn sample() -> Fixed {
    Fixed {
        devices: vec![ContainerDevices {
            resource_name: "resource".into(),
            device_ids: vec!["dev0".into(), "dev1".into()],
            topology: numa(1),
        }],
        cpus: vec![12, 23, 30],
        memory: vec![
            ContainerMemory {
                memory_type: "memory".into(),
                size: 1073741824,
                topology: numa(1),
            },
            ContainerMemory {
                memory_type: "hugepages-1Gi".into(),
                size: 1073741824,
                topology: numa(1),
            },
        ],
        dynamic: vec![DynamicResource {
            claim_name: "claim-name".into(),
            claim_namespace: "default".into(),
            claim_resources: vec![ClaimResource {
                cdi_devices: vec![
                    CdiDevice {
                        name: "dra-dev0".into(),
                    },
                    CdiDevice {
                        name: "dra-dev1".into(),
                    },
                ],
                driver_name: "dra.example.com".into(),
                pool_name: "worker-1-pool".into(),
                device_name: "gpu-1".into(),
                share_id: None,
            }],
        }],
    }
}

#[test]
fn test_list_pod_resources_v1() {
    let p = pod(
        "pod-name",
        "pod-uid",
        vec![],
        vec![container("container-name", false)],
    );
    let s = sample();
    // (desc, pods, devices?, cpus/memory?, dynamic?)
    let cases = [
        ("no pods", false, false, false, false),
        ("pod without devices", true, false, false, false),
        ("pod with devices", true, true, true, false),
        ("pod with dynamic resources", true, false, true, true),
        (
            "pod with dynamic resources and devices",
            true,
            true,
            true,
            true,
        ),
    ];
    for (desc, with_pod, devs, cpumem, dra) in cases {
        let fixed = Fixed {
            devices: if devs { s.devices.clone() } else { vec![] },
            cpus: if cpumem { s.cpus.clone() } else { vec![] },
            memory: if cpumem { s.memory.clone() } else { vec![] },
            dynamic: if dra { s.dynamic.clone() } else { vec![] },
        };
        let pods = if with_pod { vec![p.clone()] } else { vec![] };
        let expected = ListPodResourcesResponse {
            pod_resources: if with_pod {
                vec![PodResources {
                    name: "pod-name".into(),
                    namespace: "pod-namespace".into(),
                    containers: vec![ContainerResources {
                        name: "container-name".into(),
                        devices: fixed.devices.clone(),
                        cpu_ids: fixed.cpus.clone(),
                        memory: fixed.memory.clone(),
                        dynamic_resources: fixed.dynamic.clone(),
                    }],
                }]
            } else {
                vec![]
            },
        };
        let srv = server(
            Pods {
                pods: pods.clone(),
                active: pods,
            },
            fixed,
            PodResourcesOptions::default(),
        );
        assert_eq!(srv.list(), expected, "{desc}");
    }
}

fn names(r: &ListPodResourcesResponse) -> Vec<String> {
    let mut v: Vec<String> = r
        .pod_resources
        .iter()
        .map(|p| format!("{}/{}", p.namespace, p.name))
        .collect();
    v.sort();
    v
}

fn make_pod(i: usize) -> Arc<Pod> {
    pod(
        &format!("pod-name-{i}"),
        &format!("pod-uid-{i}"),
        vec![],
        vec![container(&format!("container-name-{i}"), false)],
    )
}

#[test]
fn test_list_pod_resources_uses_only_active_pods_v1() {
    let all: Vec<_> = (1..=7).map(make_pod).collect();
    let active: Vec<_> = [1, 3, 4, 5, 6].iter().map(|i| make_pod(*i)).collect();
    let srv = server(
        Pods {
            pods: all.clone(),
            active: active.clone(),
        },
        sample(),
        PodResourcesOptions::default(),
    );
    let want: Vec<String> = active
        .iter()
        .map(|p| format!("pod-namespace/{}", p.metadata.name))
        .collect();
    assert_eq!(names(&srv.list()), want);

    // Gate off: all pods are listed (`GetPods`).
    let srv = server(
        Pods { pods: all, active },
        sample(),
        PodResourcesOptions {
            use_active_pods: false,
            ..Default::default()
        },
    );
    assert_eq!(names(&srv.list()).len(), 7);
}

#[test]
fn test_list_pod_resources_with_init_containers_v1() {
    let p = pod(
        "pod-name",
        "pod-uid",
        vec![container("plain-init", false), container("sidecar", true)],
        vec![container("container-name", false)],
    );
    let srv = server(
        Pods {
            pods: vec![p.clone()],
            active: vec![p],
        },
        sample(),
        PodResourcesOptions::default(),
    );
    let got: Vec<String> = srv.list().pod_resources[0]
        .containers
        .iter()
        .map(|c| c.name.clone())
        .collect();
    // Only restartable init containers are listed, ahead of regular ones.
    assert_eq!(got, vec!["sidecar", "container-name"]);
}

#[test]
fn dynamic_resources_gate_and_empty_provider() {
    let p = make_pod(1);
    let srv = server(
        Pods {
            pods: vec![p.clone()],
            active: vec![p.clone()],
        },
        sample(),
        PodResourcesOptions {
            dynamic_resources: false,
            ..Default::default()
        },
    );
    assert!(srv.list().pod_resources[0].containers[0]
        .dynamic_resources
        .is_empty());

    let e = Arc::new(EmptyProvider);
    let srv = PodResourcesServer::new(
        PodResourcesProviders {
            pods: Arc::new(Pods {
                pods: vec![p.clone()],
                active: vec![p],
            }),
            devices: e.clone(),
            cpus: e.clone(),
            memory: e.clone(),
            dynamic_resources: e,
        },
        PodResourcesOptions::default(),
    );
    let c = &srv.list().pod_resources[0].containers[0];
    assert!(c.devices.is_empty() && c.cpu_ids.is_empty() && c.memory.is_empty());
}
