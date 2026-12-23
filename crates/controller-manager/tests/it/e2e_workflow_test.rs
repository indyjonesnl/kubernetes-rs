// End-to-End Workflow Tests
// Note: These tests use in-memory storage for fast, isolated testing

use kubernetes_rs_common::resources::pod::*;
use kubernetes_rs_common::resources::*;
use kubernetes_rs_common::types::{LabelSelector, ObjectMeta, Phase, TypeMeta};
use kubernetes_rs_controller_manager::controllers::deployment::DeploymentController;
use kubernetes_rs_controller_manager::controllers::replicaset::ReplicaSetController;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::time::{sleep, Duration};

async fn setup_test() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());

    // Clean up all test data (memory storage starts fresh)
    storage.clear();

    storage
}

#[tokio::test]
async fn test_complete_pod_lifecycle() {
    let storage = setup_test().await;

    // 1. Create namespace
    let namespace = Namespace {
        type_meta: TypeMeta {
            kind: "Namespace".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: {
            let mut meta = ObjectMeta::new("test-ns");
            meta.uid = uuid::Uuid::new_v4().to_string();
            meta
        },
        spec: None,
        status: None,
    };

    let ns_key = build_key("namespaces", None, "test-ns");
    storage.create(&ns_key, &namespace).await.unwrap();

    // 2. Create pod via storage (simulating API)
    let pod = Pod {
        type_meta: TypeMeta {
            kind: "Pod".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: {
            let mut meta = ObjectMeta::new("test-pod");
            meta.namespace = Some("test-ns".to_string());
            meta.uid = uuid::Uuid::new_v4().to_string();
            meta
        },
        spec: Some(PodSpec {
            containers: vec![Container {
                name: "nginx".to_string(),
                image: "nginx:1.25-alpine".to_string(),
                image_pull_policy: Some("IfNotPresent".to_string()),
                ports: Some(vec![]),
                env: None,
                volume_mounts: None,
                liveness_probe: None,
                readiness_probe: None,
                startup_probe: None,
                resources: None,
                working_dir: None,
                command: None,
                args: None,
                restart_policy: None,
                resize_policy: None,
                security_context: None,
                lifecycle: None,
                termination_message_path: None,
                termination_message_policy: None,
                stdin: None,
                stdin_once: None,
                tty: None,
                env_from: None,
                volume_devices: None,
                ..Default::default()
            }],
            init_containers: None,
            restart_policy: Some("Always".to_string()),
            node_selector: None,
            node_name: None,
            volumes: None,
            affinity: None,
            tolerations: None,
            service_account_name: None,
            service_account: None,
            priority: None,
            priority_class_name: None,
            hostname: None,
            subdomain: None,
            host_network: None,
            host_pid: None,
            host_ipc: None,
            automount_service_account_token: None,
            ephemeral_containers: None,
            overhead: None,
            scheduler_name: None,
            topology_spread_constraints: None,
            resource_claims: None,
            active_deadline_seconds: None,
            dns_policy: None,
            dns_config: None,
            security_context: None,
            image_pull_secrets: None,
            share_process_namespace: None,
            readiness_gates: None,
            runtime_class_name: None,
            enable_service_links: None,
            preemption_policy: None,
            host_users: None,
            set_hostname_as_fqdn: None,
            termination_grace_period_seconds: None,
            host_aliases: None,
            os: None,
            scheduling_gates: None,
            resources: None,
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some(Phase::Pending),
            message: None,
            reason: None,
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            container_statuses: None,
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            conditions: None,
            ..Default::default()
        }),
    };

    let pod_key = build_key("pods", Some("test-ns"), "test-pod");
    storage.create(&pod_key, &pod).await.unwrap();

    // 3. Verify pod stored in etcd
    let stored_pod: Pod = storage.get(&pod_key).await.unwrap();
    assert_eq!(stored_pod.metadata.name, "test-pod");
    assert_eq!(
        stored_pod.status.as_ref().unwrap().phase,
        Some(Phase::Pending)
    );

    // 4. Simulate scheduler assignment
    let mut updated_pod = stored_pod;
    updated_pod.spec.as_mut().unwrap().node_name = Some("worker-1".to_string());
    storage.update(&pod_key, &updated_pod).await.unwrap();

    // 5. Verify pod has nodeName
    let scheduled_pod: Pod = storage.get(&pod_key).await.unwrap();
    assert_eq!(
        scheduled_pod.spec.as_ref().unwrap().node_name,
        Some("worker-1".to_string())
    );

    // 6. Simulate kubelet updating status
    let mut running_pod = scheduled_pod;
    running_pod.status = Some(PodStatus {
        phase: Some(Phase::Running),
        message: None,
        reason: None,
        host_ip: Some("192.168.1.10".to_string()),
        host_i_ps: None,
        pod_ip: Some("10.244.1.5".to_string()),
        pod_i_ps: None,
        nominated_node_name: None,
        qos_class: None,
        start_time: None,
        container_statuses: None,
        init_container_statuses: None,
        ephemeral_container_statuses: None,
        resize: None,
        resource_claim_statuses: None,
        observed_generation: None,
        conditions: None,
        ..Default::default()
    });
    storage.update(&pod_key, &running_pod).await.unwrap();

    // 7. Verify pod phase is Running
    let final_pod: Pod = storage.get(&pod_key).await.unwrap();
    assert_eq!(
        final_pod.status.as_ref().unwrap().phase,
        Some(Phase::Running)
    );
    assert_eq!(
        final_pod.status.as_ref().unwrap().pod_ip,
        Some("10.244.1.5".to_string())
    );
}

#[tokio::test]
async fn test_deployment_workflow() {
    let storage = setup_test().await;

    // 1. Create deployment
    let mut labels = HashMap::new();
    labels.insert("app".to_string(), "web".to_string());

    let deployment = Deployment {
        type_meta: TypeMeta {
            kind: "Deployment".to_string(),
            api_version: "apps/v1".to_string(),
        },
        metadata: {
            let mut meta = ObjectMeta::new("web-deployment");
            meta.namespace = Some("default".to_string());
            meta.uid = uuid::Uuid::new_v4().to_string();
            meta
        },
        spec: DeploymentSpec {
            replicas: Some(3),
            selector: Some(LabelSelector {
                match_labels: Some(labels.clone()),
                match_expressions: None,
            }),
            min_ready_seconds: None,
            revision_history_limit: None,
            template: PodTemplateSpec {
                metadata: Some({
                    let mut meta = ObjectMeta::new("web-pod");
                    meta.labels = Some(labels);
                    meta
                }),
                spec: PodSpec {
                    containers: vec![Container {
                        name: "nginx".to_string(),
                        image: "nginx:1.25-alpine".to_string(),
                        image_pull_policy: Some("IfNotPresent".to_string()),
                        ports: Some(vec![]),
                        env: None,
                        volume_mounts: None,
                        liveness_probe: None,
                        readiness_probe: None,
                        startup_probe: None,
                        resources: None,
                        working_dir: None,
                        command: None,
                        args: None,
                        restart_policy: None,
                        resize_policy: None,
                        security_context: None,
                        lifecycle: None,
                        termination_message_path: None,
                        termination_message_policy: None,
                        stdin: None,
                        stdin_once: None,
                        tty: None,
                        env_from: None,
                        volume_devices: None,
                        ..Default::default()
                    }],
                    init_containers: None,
                    restart_policy: Some("Always".to_string()),
                    node_selector: None,
                    node_name: None,
                    volumes: None,
                    affinity: None,
                    tolerations: None,
                    service_account_name: None,
                    service_account: None,
                    priority: None,
                    priority_class_name: None,
                    hostname: None,
                    subdomain: None,
                    host_network: None,
                    host_pid: None,
                    host_ipc: None,
                    automount_service_account_token: None,
                    ephemeral_containers: None,
                    overhead: None,
                    scheduler_name: None,
                    topology_spread_constraints: None,
                    resource_claims: None,
                    active_deadline_seconds: None,
                    dns_policy: None,
                    dns_config: None,
                    security_context: None,
                    image_pull_secrets: None,
                    share_process_namespace: None,
                    readiness_gates: None,
                    runtime_class_name: None,
                    enable_service_links: None,
                    preemption_policy: None,
                    host_users: None,
                    set_hostname_as_fqdn: None,
                    termination_grace_period_seconds: None,
                    host_aliases: None,
                    os: None,
                    scheduling_gates: None,
                    resources: None,
                    ..Default::default()
                },
            },
            strategy: None,
            paused: None,
            progress_deadline_seconds: None,
        },
        status: Some(DeploymentStatus {
            replicas: Some(0),
            ready_replicas: Some(0),
            available_replicas: Some(0),
            unavailable_replicas: Some(0),
            updated_replicas: Some(0),
            conditions: None,
            collision_count: None,
            observed_generation: None,
            terminating_replicas: None,
        }),
    };

    let deployment_key = build_key("deployments", Some("default"), "web-deployment");
    storage.create(&deployment_key, &deployment).await.unwrap();

    // 2. DeploymentController creates ReplicaSet
    let deployment_controller = DeploymentController::new(storage.clone(), 10);
    deployment_controller.reconcile_all().await.unwrap();
    sleep(Duration::from_millis(100)).await;

    // 3. ReplicaSetController creates Pods
    let replicaset_controller = ReplicaSetController::new(storage.clone(), 10);
    replicaset_controller.reconcile_all().await.unwrap();
    sleep(Duration::from_millis(500)).await;

    // 4. Verify all pods created
    let pods: Vec<Pod> = storage.list("/registry/pods/default/").await.unwrap();
    assert_eq!(pods.len(), 3, "Should create 3 pods");

    // 5. Simulate scheduler assigning pods
    for pod in &pods {
        let mut updated_pod = pod.clone();
        updated_pod.spec.as_mut().unwrap().node_name = Some("worker-1".to_string());
        let pod_key = build_key("pods", Some("default"), &pod.metadata.name);
        storage.update(&pod_key, &updated_pod).await.unwrap();
    }

    // 6. Simulate kubelet running containers
    for pod in &pods {
        let pod_key = build_key("pods", Some("default"), &pod.metadata.name);
        let mut updated_pod: Pod = storage.get(&pod_key).await.unwrap();
        updated_pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: Some("192.168.1.10".to_string()),
            host_i_ps: None,
            pod_ip: Some("10.244.1.5".to_string()),
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            container_statuses: None,
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            conditions: None,
            ..Default::default()
        });
        storage.update(&pod_key, &updated_pod).await.unwrap();
    }

    // 7. Verify all pods running
    let final_pods: Vec<Pod> = storage.list("/registry/pods/default/").await.unwrap();
    assert_eq!(final_pods.len(), 3);
    for pod in &final_pods {
        assert_eq!(pod.status.as_ref().unwrap().phase, Some(Phase::Running));
    }
}
