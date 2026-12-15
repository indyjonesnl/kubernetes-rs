//! Generic watch core of the kubernetes-rs api-server handlers: `WatchParams`, `watch_namespaced`,
//! `watch_cluster_scoped` and the snapshot/bookmark/selector machinery that 60-odd resource handlers share. Split out of
//! `kubernetes-rs-api-server` (#5497) so the resource handlers can become crates of their own. The api-server re-exports
//! the module as `handlers::watch`, so existing paths keep working.

pub mod watch;
