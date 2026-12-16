//! `ApiServerState` extension slots (#5497): the CRD controllers' workqueue
//! lives behind a type-keyed slot, so `apiserver-endpoints` need not name the
//! apiextensions registry. The slot keeps what the plain field had: one
//! default per state, replaceable by the composition root.

use std::sync::Arc;

use kubernetes_rs_api_server::registry::apiextensions::controller_queue::CrdControllers;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_apiserver_endpoints::extensions::Extensions;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{MemoryStorage, StorageBackend};

fn state() -> ApiServerState {
    ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )
}

#[derive(Default)]
struct Marker(u32);

#[test]
fn get_or_default_creates_the_slot_once() {
    let ext = Extensions::default();
    assert!(ext.get::<Marker>().is_none());
    let a = ext.get_or_default::<Marker>();
    let b = ext.get_or_default::<Marker>();
    assert!(Arc::ptr_eq(&a, &b), "every caller sees the same value");
    assert!(Arc::ptr_eq(&a, &ext.get::<Marker>().unwrap()));
}

#[test]
fn insert_replaces_the_slot_and_types_do_not_collide() {
    let ext = Extensions::default();
    let default = ext.get_or_default::<Marker>();
    ext.insert(Arc::new(Marker(7)));
    let installed = ext.get::<Marker>().unwrap();
    assert_eq!(installed.0, 7);
    assert!(!Arc::ptr_eq(&default, &installed));
    // A different type is a different slot.
    assert!(ext.get::<String>().is_none());
    ext.insert(Arc::new(String::from("x")));
    assert_eq!(ext.get::<Marker>().unwrap().0, 7);
}

#[tokio::test]
async fn state_keeps_one_crd_controllers_default_per_state() {
    let s = state();
    let a = s.extension::<CrdControllers>();
    assert!(Arc::ptr_eq(&a, &s.extension::<CrdControllers>()));
    // Another state has its own queue, as the plain field gave it.
    assert!(!Arc::ptr_eq(&a, &state().extension::<CrdControllers>()));
}

#[tokio::test]
async fn with_extension_shares_the_hooks_controllers_with_the_request_path() {
    let shared: Arc<CrdControllers> = Default::default();
    let s = state().with_extension(Arc::clone(&shared));
    assert!(Arc::ptr_eq(&shared, &s.extension::<CrdControllers>()));
}
