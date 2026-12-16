//! Type-keyed slots on [`ApiServerState`](crate::state::ApiServerState).
//!
//! A handler group's own state (a workqueue, a cache) is not something the layers below the handlers should
//! name. `ApiServerState` lives in `apiserver-endpoints`, under every handler crate, so a field of a
//! handler-owned type makes that layer depend on the handler's registry and drags every edit of it into every
//! crate above (#5497). A slot keeps the type out of the state: the composition root installs the value with
//! `with_extension`, the owning handler reads it back by type.
//!
//! Deviation: Kubernetes has no equivalent. Upstream's apiextensions-apiserver is its own delegated server with
//! its own controllers (`pkg/apiserver/apiserver.go:244-252`), not a field of a shared state; this is the Rust
//! crate layering's stand-in for that separation, and works like `http::Extensions` / axum's `Extension`.
//! Unlike those, [`Extensions::get_or_default`] creates the value on first use, once per state, so a state
//! built without an installed value (a test) keeps the default it had as a plain field.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// One `Arc<T>` per type `T`. Reads vastly outnumber writes (a slot is written at startup).
#[derive(Default)]
pub struct Extensions {
    slots: RwLock<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

impl Extensions {
    /// Install `value` as the slot of type `T`, replacing any earlier one.
    pub fn insert<T: Send + Sync + 'static>(&self, value: Arc<T>) {
        self.slots
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(TypeId::of::<T>(), value);
    }

    /// The slot of type `T`, if one was installed or created.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        slots.get(&TypeId::of::<T>()).map(|v| {
            Arc::clone(v)
                .downcast::<T>()
                .expect("slot keyed by its own TypeId")
        })
    }

    /// The slot of type `T`, creating it with `T::default()` the first time. Every caller sees the same value.
    pub fn get_or_default<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        if let Some(v) = self.get::<T>() {
            return v;
        }
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let slot = slots
            .entry(TypeId::of::<T>())
            .or_insert_with(|| Arc::new(T::default()));
        Arc::clone(slot)
            .downcast::<T>()
            .expect("slot keyed by its own TypeId")
    }
}
