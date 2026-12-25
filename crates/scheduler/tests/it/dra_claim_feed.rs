//! The ResourceClaim assume cache behind `claimTracker`
//! (`dynamicresources/dra_manager.go:40-90`, `:222-262`) and PreFilter's retry
//! (`dynamicresources.go:521-556`), PreBind's assume (`:1157-1173`) and
//! Unreserve's restore (`:1034-1038`).

use async_trait::async_trait;
use kubernetes_rs_common::resources::ResourceClaim;
use kubernetes_rs_scheduler::data_plane::ApiBackend;
use kubernetes_rs_scheduler::dra_allocated::{ClaimTracker, ConcurrentModification};
use kubernetes_rs_scheduler::dra_constraints::DeviceId;
use kubernetes_rs_scheduler::fwk::{
    AllocatedDevicesError, CycleState, Handle, PreFilterPlugin, ReservePlugin,
};
use kubernetes_rs_scheduler::in_tree::DynamicResources;
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::json;
use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn claim(rv: &str, device: Option<&str>) -> ResourceClaim {
    let mut c = json!({
        "apiVersion": "resource.k8s.io/v1", "kind": "ResourceClaim",
        "metadata": {"name": "c", "namespace": "default", "uid": "c-uid", "resourceVersion": rv},
        "spec": {"devices": {}},
    });
    if let Some(d) = device {
        c["status"] = json!({"allocation": {"devices": {"results":
            [{"request": "r", "driver": "drv", "pool": "p", "device": d}]}}});
    }
    serde_json::from_value(c).unwrap()
}

fn devices(names: &[&str]) -> HashSet<DeviceId> {
    names.iter().map(|n| DeviceId::new("drv", "p", n)).collect()
}

fn allocated(t: &ClaimTracker) -> HashSet<DeviceId> {
    t.list_all_allocated_devices().unwrap()
}

#[test]
fn assumed_claim_counts_until_restored() {
    let t = ClaimTracker::new();
    t.add_claim(&claim("1", None));
    t.assume_claim_after_api_call(&claim("2", Some("d0")))
        .unwrap();
    assert_eq!(allocated(&t), devices(&["d0"]));
    assert!(t.claim("default", "c").unwrap().status.is_some());
    // A resync of the old object does not override the assumed one.
    t.add_claim(&claim("1", None));
    assert_eq!(allocated(&t), devices(&["d0"]));
    t.assumed_claim_restore("default", "c");
    assert_eq!(allocated(&t), devices(&[]));
}

#[test]
fn informer_events_maintain_the_allocated_devices() {
    let t = ClaimTracker::new();
    t.add_claim(&claim("1", Some("d0")));
    assert_eq!(allocated(&t), devices(&["d0"]));
    t.add_claim(&claim("2", None));
    assert_eq!(allocated(&t), devices(&[]));
    t.add_claim(&claim("3", Some("d1")));
    t.delete_claim(&claim("3", Some("d1")));
    assert_eq!(allocated(&t), devices(&[]));
    assert!(t.claim("default", "c").is_none());
}

/// The scheduler's claim feed is what fills the tracker.
#[tokio::test]
async fn storage_claim_feed_fills_the_tracker() {
    let storage = Arc::new(MemoryStorage::new());
    let key = "/registry/resourceclaims/default/c";
    storage.create(key, &claim("", Some("d0"))).await.unwrap();
    let scheduler = Arc::new(Scheduler::new_with_name(
        storage.clone(),
        1,
        "default-scheduler".to_string(),
    ));
    tokio::time::timeout(Duration::from_secs(10), scheduler.start_informers())
        .await
        .unwrap();
    assert!(scheduler.claim_tracker.has_synced());
    assert_eq!(allocated(&scheduler.claim_tracker), devices(&["d0"]));

    storage.delete(key).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !allocated(&scheduler.claim_tracker).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the delete event releases the device");
}

/// An API server that lists one allocated claim and nothing else.
async fn claim_server() -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 1 << 16];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                // A server with the `WatchList` gate off: list + watch.
                if head.contains("sendInitialEvents") {
                    let _ = s
                        .write_all(b"HTTP/1.1 422 Unprocessable Entity\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                }
                if head.contains("watch=") {
                    // Keep the watch open without events.
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n")
                        .await;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    return;
                }
                let items = if head.contains("/resourceclaims") {
                    vec![claim("1", Some("d0"))]
                } else {
                    Vec::new()
                };
                let body = json!({"kind": "List", "apiVersion": "v1",
                    "metadata": {"resourceVersion": "1"}, "items": items})
                .to_string();
                let _ = s
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    format!("http://{addr}")
}

/// The informer delivers its initial list to the handlers before `HasSynced`.
#[tokio::test]
async fn api_claim_feed_delivers_the_initial_list() {
    let client = Arc::new(
        kubernetes_rs_client::http::ApiClient::new(&claim_server().await, true, None).unwrap(),
    );
    let scheduler = Arc::new(Scheduler::new_api_with_profiles(
        ApiBackend::new(client),
        3600,
        kubernetes_rs_scheduler::profile::Map::new_map(vec![
            kubernetes_rs_scheduler::profile::Profile::named("default-scheduler"),
        ])
        .unwrap(),
    ));
    tokio::time::timeout(Duration::from_secs(10), scheduler.start_informers())
        .await
        .unwrap();
    assert_eq!(allocated(&scheduler.claim_tracker), devices(&["d0"]));
}

/// A handle whose allocated-device listing fails `conflicts` times.
struct Conflicting {
    conflicts: usize,
    calls: AtomicUsize,
    restored: Mutex<Vec<String>>,
}

#[async_trait]
impl Handle for Conflicting {
    async fn resource_claim(&self, _ns: &str, _name: &str) -> Result<ResourceClaim, String> {
        Ok(claim("1", None))
    }
    async fn resource_slices(
        &self,
    ) -> Result<Vec<kubernetes_rs_common::resources::ResourceSlice>, String> {
        Ok(Vec::new())
    }
    async fn list_all_allocated_devices(&self) -> Result<HashSet<DeviceId>, AllocatedDevicesError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) < self.conflicts {
            return Err(AllocatedDevicesError::Concurrent(ConcurrentModification));
        }
        Ok(HashSet::new())
    }
    fn remove_claim_pending_allocation(&self, _uid: &str) -> bool {
        true
    }
    fn assumed_claim_restore(&self, namespace: &str, name: &str) {
        self.restored
            .lock()
            .unwrap()
            .push(format!("{namespace}/{name}"));
    }
}

#[tokio::test]
async fn pre_filter_retries_a_concurrent_modification_and_unreserve_restores() {
    let h = Conflicting {
        conflicts: 2,
        calls: AtomicUsize::new(0),
        restored: Mutex::default(),
    };
    let pod = serde_json::from_value(json!({
        "metadata": {"name": "p", "namespace": "default", "uid": "p-uid"},
        "spec": {"containers": [{"name": "c"}],
                 "resourceClaims": [{"name": "r", "resourceClaimName": "c"}]}
    }))
    .unwrap();
    let plugin = DynamicResources::default();
    let mut state = CycleState::new();
    let (_, status) = plugin.pre_filter(&mut state, &pod, &[], &[], &h).await;
    assert!(status.is_success(), "{status:?}");
    assert_eq!(h.calls.load(Ordering::SeqCst), 3);

    plugin.unreserve(&state, &pod, "n", &h).await;
    assert_eq!(*h.restored.lock().unwrap(), ["default/c"]);
}
