//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
#[cfg(feature = "api-client")]
mod api_storage;
mod busy;
mod concurrency;
mod corrupt_obj;
mod etcd;
mod etcd_compactor;
mod etcd_compactor_live;
mod etcd_endpoint;
mod etcd_list_page;
mod etcd_tls;
mod event_bus;
mod event_recorder;
mod latency;
mod lease_candidate;
mod lease_lock;
mod lib;
mod memory;
mod metadata;
mod preconditions;
mod ratelimiter;
#[cfg(any(feature = "sqlite", feature = "redis"))]
mod rhino;
mod size_estimator;
mod storage_metrics;
mod workqueue;
mod workqueue_delay_heap;
mod workqueue_metrics;
