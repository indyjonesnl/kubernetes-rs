//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod controller_selector;
mod controllers__attach_detach;
mod controllers__cascade_tests;
mod controllers__clustertrustbundle_publisher;
mod flags_cloud_shared;
mod flags_concurrent_syncs;
mod flags_endpoint;
mod flags_node_lifecycle;
mod flags_sync_period_volume;
mod leader_migration_spawn;
