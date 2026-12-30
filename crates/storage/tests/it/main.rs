//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod apply_direct_backend_fieldmanager;
mod cas_retry_test;
mod cluster_startup_test;
mod configmap_handler_test;
mod continue_token_test;
mod crd_openapi_publish_test;
mod cronjob_handler_test;
mod csidriver_handler_test;
mod csinode_handler_test;
mod csistoragecapacity_test;
mod daemonset_handler_test;
mod delete_unreadable_test;
mod deployment_handler_test;
mod endpoints_handler_test;
mod endpointslice_handler_test;
mod etcd_db_size_metrics;
mod etcd_encryption_test;
mod etcd_list_paginated;
mod etcd_prefix_clean;
mod etcd_prefix_live;
mod etcd_servers_overrides;
mod etcd_unix_socket;
mod etcd_watch_decode_error;
mod event_bus_integration;
mod event_handler_test;
mod horizontalpodautoscaler_handler_test;
mod ingress_handler_test;
mod ingressclass_handler_test;
mod job_handler_test;
mod lease_handler_test;
mod limitrange_handler_test;
mod namespace_handler_test;
mod networkpolicy_handler_test;
mod node_handler_test;
mod patch_status_direct_backend;
mod patch_strategic_merge_direct_backend;
mod persistentvolume_handler_test;
mod persistentvolumeclaim_handler_test;
mod poddisruptionbudget_handler_test;
mod prepare_key_test;
mod priorityclass_handler_test;
mod rbac_handler_test;
mod readiness_check_test;
mod resourcequota_handler_test;
mod rhino_bus_test;
mod rhino_bus_ttl_test;
mod rhino_busy_contention_test;
mod rhino_encryption_test;
mod rhino_non_object_test;
mod runtimeclass_handler_test;
mod secret_handler_test;
mod serviceaccount_handler_test;
mod statefulset_handler_test;
mod status_subresource_test;
mod stor_unit;
mod storage_codec_test;
mod storage_media_type_backend_test;
mod storageclass_handler_test;
mod strategic_merge_applier_reachable;
mod unsafe_deletion_gate;
mod update_status_test;
mod volumeattachment_handler_test;
mod volumesnapshot_handler_test;
mod watch_handler_test;
