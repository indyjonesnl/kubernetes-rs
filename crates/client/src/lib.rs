//! kubernetes-rs API client (client-go-lite): HTTP ops, kubeconfig and
//! in-cluster auth, typed watch, reflector/informer.

pub mod api_status;
pub mod backoff;
pub mod cert_rotation;
pub mod config;
pub mod content;
pub mod csaupgrade;
mod debugging;
pub mod delta_fifo;
pub mod dynamic;
mod env_proxy;
pub mod events;
pub mod exec_auth;
pub mod http;
pub mod index;
pub mod informer_queue;
pub mod kubeconfig;
pub mod metadata;
mod metrics;
pub mod oidc;
pub mod pager;
pub mod protobuf_envelope;
mod proxy_tunnel;
pub mod ratelimit;
pub mod real_fifo;
mod redirect;
pub mod reflector;
pub mod resync;
pub mod retry_watcher;
pub mod synctrack;
pub mod token_source;
pub mod urlbackoff;
pub mod warnings;
pub mod watch;
pub mod watch_list;
pub mod watch_until;
pub mod with_retry;
