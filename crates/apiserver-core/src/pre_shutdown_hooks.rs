//! `AddPreShutdownHook` / `RunPreShutdownHooks`
//! (apiserver/pkg/server/hooks.go:124-193): work to undo while the server
//! still serves, run by `[graceful-termination]` once the stop signal fires.

use std::collections::BTreeMap;
use std::sync::Mutex;

use futures::future::BoxFuture;

type Hook = Box<dyn FnOnce() -> BoxFuture<'static, Result<(), String>> + Send>;

#[derive(Default)]
struct Hooks {
    hooks: BTreeMap<String, Hook>,
    called: bool,
}

/// `GenericAPIServer.preShutdownHooks`: the hooks of one server.
#[derive(Default)]
pub struct PreShutdownHooks(Mutex<Hooks>);

impl PreShutdownHooks {
    /// `AddPreShutdownHook`: a hook needs a name, which registers once, and not after the hooks
    /// have run.
    pub fn add<F, Fut>(&self, name: &str, hook: F) -> Result<(), String>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        if name.is_empty() {
            return Err("missing name".to_string());
        }
        let mut inner = self.0.lock().unwrap();
        if inner.called {
            return Err(format!(
                "unable to add {name:?} because PreShutdownHooks have already been called"
            ));
        }
        if inner.hooks.contains_key(name) {
            return Err(format!(
                "unable to add {name:?} because it is already registered"
            ));
        }
        inner
            .hooks
            .insert(name.to_string(), Box::new(|| Box::pin(hook())));
        Ok(())
    }

    /// `AddPreShutdownHookOrDie` (hooks.go:148-153).
    pub fn add_or_die<F, Fut>(&self, name: &str, hook: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        if let Err(e) = self.add(name, hook) {
            panic!("Error registering PreShutdownHook {name:?}: {e}");
        }
    }

    /// `RunPreShutdownHooks`: every hook runs; the failures are aggregated.
    pub async fn run(&self) -> Result<(), String> {
        let hooks = {
            let mut inner = self.0.lock().unwrap();
            inner.called = true;
            std::mem::take(&mut inner.hooks)
        };
        let mut errors = Vec::new();
        for (name, hook) in hooks {
            if let Err(e) = hook().await {
                errors.push(format!("PreShutdownHook {name:?} failed: {e}"));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join(", "))
        }
    }
}
