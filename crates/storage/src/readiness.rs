//! The etcd health / readiness check
//! (`staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go`
//! `newETCD3Check`, :153-223).
//!
//! Upstream builds one check per endpoint (`newETCD3HealthCheck`,
//! `newETCD3ReadyCheck`, :112-126), each with its own timeout and its own rate
//! limiter. A call that the limiter refuses returns the error of the last
//! probe sent, so a flood of `/healthz` requests turns into one backend read
//! per half timeout instead of one read per request.

use crate::Storage;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

/// `storagebackend.DefaultHealthcheckTimeout` (config.go:41).
pub const DEFAULT_HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(2);
/// `storagebackend.DefaultReadinessTimeout` (config.go:42).
pub const DEFAULT_READINESS_TIMEOUT: Duration = Duration::from_secs(2);

/// `atomicLastError` (etcd3.go:128-151): the error is only replaced by one
/// from a probe that started later than the stored one.
struct LastError {
    err: Option<String>,
    timestamp: Option<Instant>,
}

/// One `newETCD3Check` closure: the timeout, `rate.NewLimiter(rate.Every(
/// timeout/2), 1)` and `lastError`.
pub struct ReadinessCheck {
    timeout: Duration,
    /// When the limiter last allowed a call. A limiter with burst 1 allows
    /// again once `timeout/2` has passed.
    last_allowed: Mutex<Option<Instant>>,
    last_error: Mutex<LastError>,
}

impl ReadinessCheck {
    /// `timeout` of zero means the default (etcd3.go:112-126:
    /// `if c.HealthcheckTimeout != time.Duration(0)`).
    pub fn new(timeout: Duration, default: Duration) -> Self {
        Self {
            timeout: if timeout.is_zero() { default } else { timeout },
            last_allowed: Mutex::new(None),
            // "initial state is the clientErr" (etcd3.go:199-200).
            last_error: Mutex::new(LastError {
                err: Some("etcd client connection not yet established".to_string()),
                timestamp: None,
            }),
        }
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// `limiter.Allow()` (etcd3.go:214).
    fn allow(&self) -> bool {
        let now = Instant::now();
        let mut last = self.last_allowed.lock().unwrap();
        match *last {
            Some(prev) if now < prev + self.timeout / 2 => false,
            _ => {
                *last = Some(now);
                true
            }
        }
    }

    fn load(&self) -> Result<(), String> {
        match &self.last_error.lock().unwrap().err {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    fn store(&self, result: &Result<(), String>, started: Instant) {
        let mut last = self.last_error.lock().unwrap();
        if last.timestamp.is_none_or(|t| t < started) {
            last.err = result.clone().err();
            last.timestamp = Some(started);
        }
    }

    /// The check function (etcd3.go:202-223): a rate-limited call returns the
    /// last probe's error; otherwise one probe bounded by the timeout
    /// (`context.WithTimeout`), whose result is remembered.
    pub async fn check<S: Storage + ?Sized>(&self, storage: &S) -> Result<(), String> {
        if !self.allow() {
            return self.load();
        }
        let started = Instant::now();
        let result = match tokio::time::timeout(self.timeout, storage.readiness_check()).await {
            Ok(r) => r.map_err(|e| e.to_string()),
            Err(_) => Err("error getting data from etcd: context deadline exceeded".to_string()),
        };
        self.store(&result, started);
        result
    }
}
