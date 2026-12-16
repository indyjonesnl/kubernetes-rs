//! Ports of `pkg/kubelet/apis/podresources/server_v1_test.go`:
//! `TestListPodResourcesV1`, `TestListPodResourcesUsesOnlyActivePodsV1` and
//! the restartable-init-container case of `TestListPodResourcesWithInitContainersV1`,
//! `TestGetPodResourcesV1`, `TestGetPodResourcesWithInitContainersV1`,
//! `TestAllocatableResources`, plus a unix-socket round trip of the listener.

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

fn dev(name: &str, ids: &[&str], nodes: &[i64]) -> ContainerDevices {
    ContainerDevices {
        resource_name: name.into(),
        device_ids: ids.iter().map(|s| s.to_string()).collect(),
        topology: (!nodes.is_empty()).then(|| TopologyInfo {
            nodes: nodes.iter().map(|&id| NumaNode { id }).collect(),
        }),
    }
}

fn get_req() -> GetPodResourcesRequest {
    GetPodResourcesRequest {
        pod_name: "pod-name".into(),
        pod_namespace: "pod-namespace".into(),
    }
}

fn simple_server(p: Vec<Arc<Pod>>, f: Fixed, options: PodResourcesOptions) -> PodResourcesServer {
    server(
        Pods {
            pods: p.clone(),
            active: p,
        },
        f,
        options,
    )
}

#[test]
fn test_get_pod_resources_v1() {
    // "pod not exist"
    let srv = simple_server(vec![], Fixed::default(), PodResourcesOptions::default());
    let err = srv.get(&get_req()).unwrap_err();
    assert_eq!(
        err.message(),
        "pod pod-name in namespace pod-namespace not found"
    );

    // "pod without devices"
    let p = pod(
        "pod-name",
        "pod-uid",
        vec![],
        vec![container("container-name", false)],
    );
    let srv = simple_server(
        vec![p.clone()],
        Fixed::default(),
        PodResourcesOptions::default(),
    );
    assert_eq!(
        srv.get(&get_req()).unwrap(),
        GetPodResourcesResponse {
            pod_resources: Some(PodResources {
                name: "pod-name".into(),
                namespace: "pod-namespace".into(),
                containers: vec![ContainerResources {
                    name: "container-name".into(),
                    ..Default::default()
                }],
            }),
        }
    );

    // "pod with devices"
    let f = sample();
    let srv = simple_server(vec![p], f.clone(), PodResourcesOptions::default());
    let got = srv.get(&get_req()).unwrap().pod_resources.unwrap();
    assert_eq!(got.containers.len(), 1);
    let c = &got.containers[0];
    assert_eq!(c.devices, f.devices);
    assert_eq!(c.cpu_ids, f.cpus);
    assert_eq!(c.memory, f.memory);
    assert_eq!(c.dynamic_resources, f.dynamic);
}

#[test]
fn get_disabled_by_feature_gate() {
    let p = make_pod(1);
    let srv = simple_server(
        vec![p],
        Fixed::default(),
        PodResourcesOptions {
            get: false,
            ..Default::default()
        },
    );
    assert_eq!(
        srv.get(&get_req()).unwrap_err().message(),
        "PodResources API Get method disabled"
    );
}

#[test]
fn test_get_pod_resources_with_init_containers_v1() {
    let p = pod(
        "pod-name",
        "pod-uid",
        vec![container("plain-init", false), container("sidecar", true)],
        vec![container("container-name", false)],
    );
    let srv = simple_server(vec![p], sample(), PodResourcesOptions::default());
    let got: Vec<String> = srv
        .get(&get_req())
        .unwrap()
        .pod_resources
        .unwrap()
        .containers
        .iter()
        .map(|c| c.name.clone())
        .collect();
    assert_eq!(got, vec!["sidecar", "container-name"]);
}

#[test]
fn test_allocatable_resources() {
    let all_devs = vec![
        dev("resource", &["dev0"], &[0]),
        dev("resource", &["dev1"], &[1]),
        dev("resource-nt", &["devA"], &[]),
        dev("resource-mm", &["devM0"], &[0]),
        dev("resource-mm", &["devMM"], &[0, 1]),
    ];
    let all_cpus: Vec<i64> = (0..=16).collect();
    let mem = |t: &str, size: u64, node: i64| ContainerMemory {
        memory_type: t.into(),
        size,
        topology: numa(node),
    };
    let all_memory = vec![
        mem("memory", 5368709120, 0),
        mem("hugepages-2Mi", 1073741824, 0),
        mem("memory", 5368709120, 1),
        mem("hugepages-2Mi", 1073741824, 1),
    ];

    struct Alloc(AllocatableResourcesResponse);
    impl DevicesProvider for Alloc {
        fn update_allocated_devices(&self) {}
        fn get_devices(&self, _: &str, _: &str) -> Vec<ContainerDevices> {
            Vec::new()
        }
        fn get_allocatable_devices(&self) -> Vec<ContainerDevices> {
            self.0.devices.clone()
        }
    }
    impl CpusProvider for Alloc {
        fn get_cpus(&self, _: &str, _: &str) -> Vec<i64> {
            Vec::new()
        }
        fn get_allocatable_cpus(&self) -> Vec<i64> {
            self.0.cpu_ids.clone()
        }
    }
    impl MemoryProvider for Alloc {
        fn get_memory(&self, _: &str, _: &str) -> Vec<ContainerMemory> {
            Vec::new()
        }
        fn get_allocatable_memory(&self) -> Vec<ContainerMemory> {
            self.0.memory.clone()
        }
    }

    let cases = [
        ("no devices, no CPUs", vec![], vec![], vec![]),
        ("no devices, all CPUs", all_cpus.clone(), vec![], vec![]),
        (
            "no devices, no CPUs, all memory",
            vec![],
            vec![],
            all_memory.clone(),
        ),
        (
            "with devices, all CPUs",
            all_cpus.clone(),
            all_devs.clone(),
            vec![],
        ),
        ("with devices, no CPUs", vec![], all_devs, vec![]),
    ];
    for (desc, cpu_ids, devices, memory) in cases {
        let want = AllocatableResourcesResponse {
            devices,
            cpu_ids,
            memory,
        };
        let a = Arc::new(Alloc(want.clone()));
        let srv = PodResourcesServer::new(
            PodResourcesProviders {
                pods: Arc::new(Pods {
                    pods: vec![],
                    active: vec![],
                }),
                devices: a.clone(),
                cpus: a.clone(),
                memory: a,
                dynamic_resources: Arc::new(EmptyProvider),
            },
            PodResourcesOptions::default(),
        );
        assert_eq!(srv.get_allocatable_resources(), want, "{desc}");
    }
}

#[test]
fn rate_limiter_allows_burst_then_rejects() {
    let l = RateLimiter::new(DEFAULT_QPS, DEFAULT_BURST_TOKENS);
    let allowed = (0..DEFAULT_BURST_TOKENS + 5).filter(|_| l.allow()).count();
    // A burst of 10, plus at most a token or so refilled while looping.
    assert!((10..=12).contains(&allowed), "allowed {allowed}");
}

#[test]
fn socket_path_matches_local_endpoint() {
    assert_eq!(
        pod_resources_socket_path(std::path::Path::new("/var/lib/kubelet")),
        std::path::PathBuf::from("/var/lib/kubelet/pod-resources/kubelet.sock")
    );
}

#[tokio::test]
async fn serves_over_unix_socket() {
    use api::pod_resources_lister_client::PodResourcesListerClient;
    use hyper_util::rt::TokioIo;
    use tonic::transport::{Endpoint, Uri};

    let dir = tempfile::tempdir().unwrap();
    let sock = pod_resources_socket_path(dir.path());
    let p = pod(
        "pod-name",
        "pod-uid",
        vec![],
        vec![container("container-name", false)],
    );
    let f = Arc::new(sample());
    let providers = PodResourcesProviders {
        pods: Arc::new(Pods {
            pods: vec![p.clone()],
            active: vec![p],
        }),
        devices: f.clone(),
        cpus: f.clone(),
        memory: f.clone(),
        dynamic_resources: f,
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let path = sock.clone();
    let task = tokio::spawn(async move {
        listen_and_serve_pod_resources(
            &path,
            providers,
            PodResourcesOptions::default(),
            std::sync::Arc::new(kubernetes_rs_kubelet::podresources::PodResourcesMetrics::new()),
            async {
                let _ = rx.await;
            },
        )
        .await
        .unwrap();
    });
    for _ in 0..100 {
        if sock.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let connect_path = sock.clone();
    let chan = Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .connect_with_connector(tower::service_fn(move |_: Uri| {
            let p = connect_path.clone();
            async move {
                Ok::<_, std::io::Error>(TokioIo::new(tokio::net::UnixStream::connect(p).await?))
            }
        }))
        .await
        .unwrap();
    let mut client = PodResourcesListerClient::new(chan);
    let listed = client
        .list(ListPodResourcesRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.pod_resources.len(), 1);
    let got = client.get(get_req()).await.unwrap().into_inner();
    assert_eq!(got.pod_resources.unwrap().name, "pod-name");
    let missing = client
        .get(GetPodResourcesRequest {
            pod_name: "nope".into(),
            pod_namespace: "ns".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(missing.message(), "pod nope in namespace ns not found");

    tx.send(()).unwrap();
    task.await.unwrap();
}

/// Sum of one counter family in `registry` (all label sets).
fn counter(registry: &prometheus::Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|f| f.name() == name)
        .flat_map(|f| f.get_metric())
        .map(|m| m.get_counter().value())
        .sum()
}

/// `server_v1.go` `List`, `GetAllocatableResources` and `Get` bump
/// `PodResourcesEndpointRequestsTotalCount` plus their own request counter;
/// both `Get` failure paths (gate off, pod not found) bump
/// `PodResourcesEndpointErrorsGetCount` (`server_v1.go:62-63,106-107,120-131`).
#[test]
fn endpoint_metrics_follow_server_v1() {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(PodResourcesMetrics::new());
    metrics.register(&registry, true).unwrap();
    let f = Arc::new(Fixed::default());
    let providers = |pods: Vec<Arc<Pod>>| PodResourcesProviders {
        pods: Arc::new(Pods {
            pods: pods.clone(),
            active: pods,
        }),
        devices: f.clone(),
        cpus: f.clone(),
        memory: f.clone(),
        dynamic_resources: f.clone(),
    };
    let srv = PodResourcesServer::with_metrics(
        providers(vec![make_pod(1)]),
        PodResourcesOptions::default(),
        metrics.clone(),
    );

    srv.list();
    srv.get_allocatable_resources();
    // Not found: the pod is in namespace "pod-namespace" under another name.
    assert!(srv.get(&get_req()).is_err());
    let c = |n: &str| counter(&registry, &format!("kubelet_pod_resources_endpoint_{n}"));
    assert_eq!(c("requests_total"), 3.0);
    assert_eq!(c("requests_list"), 1.0);
    assert_eq!(c("requests_get_allocatable"), 1.0);
    assert_eq!(c("requests_get"), 1.0);
    assert_eq!(c("errors_get"), 1.0);
    assert_eq!(c("errors_list"), 0.0);
    assert_eq!(c("errors_get_allocatable"), 0.0);

    // Feature gate off: a request and an error, no pod lookup.
    let off = PodResourcesServer::with_metrics(
        providers(vec![]),
        PodResourcesOptions {
            get: false,
            ..Default::default()
        },
        metrics,
    );
    assert!(off.get(&get_req()).is_err());
    assert_eq!(c("requests_get"), 2.0);
    assert_eq!(c("errors_get"), 2.0);
}

/// `register(.., get_enabled = false)` leaves the `Get` counters out
/// (`metrics.go:1250-1253`).
#[test]
fn get_counters_registered_only_with_the_gate() {
    let registry = prometheus::Registry::new();
    let metrics = PodResourcesMetrics::new();
    metrics.register(&registry, false).unwrap();
    // Only counters with a child series are gathered, so touch each family.
    let srv = PodResourcesServer::with_metrics(
        PodResourcesProviders {
            pods: Arc::new(Pods {
                pods: vec![],
                active: vec![],
            }),
            devices: Arc::new(EmptyProvider),
            cpus: Arc::new(EmptyProvider),
            memory: Arc::new(EmptyProvider),
            dynamic_resources: Arc::new(EmptyProvider),
        },
        PodResourcesOptions::default(),
        Arc::new(metrics),
    );
    srv.list();
    let names: Vec<String> = registry
        .gather()
        .iter()
        .map(|f| f.name().to_string())
        .collect();
    assert!(names.contains(&"kubelet_pod_resources_endpoint_requests_list".to_string()));
    assert!(!names.iter().any(|n| n.ends_with("_requests_get")));
}

struct FixedPodManager(Vec<Arc<Pod>>);

impl kubernetes_rs_kubelet::podcertificate::PodManager for FixedPodManager {
    fn get_pod_by_uid(&self, uid: &str) -> Option<Arc<Pod>> {
        self.0.iter().find(|p| p.metadata.uid == uid).cloned()
    }
    fn get_pods(&self) -> Vec<Arc<Pod>> {
        self.0.clone()
    }
}

/// `kubeletPodsProvider` (`kubelet.go:3181-3203`): `GetPods` is the node's
/// pods, `GetActivePods` drops inactive ones, and `GetPodByName` applies
/// the same filtering as `GetActivePods`.
#[test]
fn kubelet_pods_provider_filters_like_upstream() {
    use kubernetes_rs_common::resources::pod::PodStatus;
    use kubernetes_rs_common::types::Phase;
    use kubernetes_rs_kubelet::kubelet::PodWorkerState;

    let mk = |name: &str, uid: &str, node: &str, phase: Phase| {
        let mut p = Pod::new(
            name,
            PodSpec {
                node_name: Some(node.into()),
                ..Default::default()
            },
        );
        p.metadata.namespace = Some("ns".into());
        p.metadata.uid = uid.into();
        p.status = Some(PodStatus {
            phase: Some(phase),
            ..Default::default()
        });
        Arc::new(p)
    };
    let states =
        std::collections::HashMap::from([("u-done".to_string(), PodWorkerState::TerminatedPod)]);
    let provider = KubeletPodsProvider {
        pod_manager: Arc::new(FixedPodManager(vec![
            mk("running", "u-run", "node-a", Phase::Running),
            mk("succeeded", "u-succ", "node-a", Phase::Succeeded),
            mk("worker-done", "u-done", "node-a", Phase::Running),
            mk("elsewhere", "u-else", "node-b", Phase::Running),
        ])),
        node_name: "node-a".into(),
        pod_states: Arc::new(std::sync::Mutex::new(states)),
    };

    let names = |v: Vec<Arc<Pod>>| {
        let mut n: Vec<String> = v.iter().map(|p| p.metadata.name.clone()).collect();
        n.sort();
        n
    };
    assert_eq!(
        names(provider.get_pods()),
        ["running", "succeeded", "worker-done"]
    );
    assert_eq!(names(provider.get_active_pods()), ["running"]);
    assert!(provider.get_pod_by_name("ns", "running").is_some());
    assert!(provider.get_pod_by_name("ns", "succeeded").is_none());
    assert!(provider.get_pod_by_name("ns", "worker-done").is_none());
    assert!(provider.get_pod_by_name("ns", "elsewhere").is_none());
    assert!(provider.get_pod_by_name("other-ns", "running").is_none());
}
