//! `handleErr` (pkg/controller/deployment/deployment_controller.go:505-524).

use kubernetes_rs_common::Error;
use kubernetes_rs_controller_apps::deployment::DeploymentController;
use kubernetes_rs_storage::{MemoryStorage, WorkQueue};

type Controller = DeploymentController<MemoryStorage>;

const KEY: &str = "deployments/default/web";

fn failure() -> kubernetes_rs_common::Result<()> {
    Err(Error::Storage("boom".to_string()))
}

#[tokio::test]
async fn a_failing_key_is_requeued_max_retries_times_then_dropped() {
    let queue = WorkQueue::new();
    for retry in 1..=15 {
        Controller::handle_err(&queue, KEY, failure()).await;
        assert_eq!(queue.num_requeues(KEY).await, retry);
    }
    // `maxRetries` reached: forgotten, and nothing further is scheduled.
    queue.get().await.expect("the last retry matures");
    queue.done(KEY).await;
    Controller::handle_err(&queue, KEY, failure()).await;
    assert_eq!(queue.num_requeues(KEY).await, 0);
    assert!(queue.inner.lock().await.delayed.is_empty());
    assert!(queue.is_empty().await);
}

#[tokio::test]
async fn a_namespace_terminating_rejection_is_not_retried() {
    let queue = WorkQueue::new();
    Controller::handle_err(&queue, KEY, failure()).await;
    queue.get().await.expect("the retry matures");
    queue.done(KEY).await;
    let terminating = Error::Forbidden(
        "unable to create new content in namespace default because it is being terminated"
            .to_string(),
    );
    Controller::handle_err(&queue, KEY, Err(terminating)).await;
    assert_eq!(queue.num_requeues(KEY).await, 0);
    assert!(queue.inner.lock().await.delayed.is_empty());
}

#[tokio::test]
async fn success_forgets_the_key() {
    let queue = WorkQueue::new();
    Controller::handle_err(&queue, KEY, failure()).await;
    Controller::handle_err(&queue, KEY, Ok(())).await;
    assert_eq!(queue.num_requeues(KEY).await, 0);
}
