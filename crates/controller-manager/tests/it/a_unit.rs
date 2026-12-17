//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod controller_selector;
mod controllers__attach_detach;
mod controllers__cascade_tests;
mod controllers__clustertrustbundle_publisher;
mod controllers__cronjob;
mod controllers__csi_attacher;
mod controllers__csi_capacity;
mod controllers__csi_provisioner;
mod controllers__csi_topology;
mod controllers__dynamic_provisioner;
mod controllers__ephemeral_volume;
mod controllers__events;
mod controllers__hpa;
mod controllers__hpa_behavior;
mod controllers__hpa_metrics_client;
mod controllers__hpa_pod_grouping;
mod controllers__hpa_replica_calculator;
mod flags_concurrent_syncs;
mod flags_endpoint;
mod flags_node_lifecycle;
mod flags_sync_period_volume;
