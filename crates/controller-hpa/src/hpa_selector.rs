//! `validateAndParseSelector` and the `hpaSelectors` map behind it
//! (pkg/controller/podautoscaler/horizontal.go:366-430, release-1.35).

use crate::hpa_monitor;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Mutex;

use kubernetes_rs_common::label_selector::LabelSelector;
use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_common::resources::{EventType, HorizontalPodAutoscaler};
use kubernetes_rs_storage::Storage;

use crate::hpa::HorizontalPodAutoscalerController;

/// `hpaSelectors`: every known HPA, by `(namespace, name)`, with the selector
/// of its scale target (`labels.Nothing()`, `None`, until it has been read).
#[derive(Default)]
pub(crate) struct HpaSelectors(Mutex<BTreeMap<(String, String), Option<LabelSelector>>>);

/// `selector.Matches(labels.Set(pod.Labels))`.
pub(crate) fn selects(selector: &LabelSelector, pod: &Pod) -> bool {
    match &pod.metadata.labels {
        Some(labels) => selector.matches(labels),
        None => selector.matches(&Default::default()),
    }
}

impl HpaSelectors {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<(String, String), Option<LabelSelector>>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `enqueueHPA` (:243-252).
    pub(crate) fn register(&self, namespace: &str, name: &str) {
        let mut selectors = self.lock();
        selectors
            .entry((namespace.to_string(), name.to_string()))
            .or_insert(None);
        hpa_monitor::observe_hpa_count(selectors.len());
    }

    /// `deleteHPA` (:266-268).
    pub(crate) fn delete(&self, namespace: &str, name: &str) {
        let mut selectors = self.lock();
        selectors.remove(&(namespace.to_string(), name.to_string()));
        hpa_monitor::observe_hpa_count(selectors.len());
    }

    /// Store the selector of a registered HPA (:414-419).
    fn update(&self, namespace: &str, name: &str, selector: LabelSelector) {
        if let Some(entry) = self
            .lock()
            .get_mut(&(namespace.to_string(), name.to_string()))
        {
            *entry = Some(selector);
        }
    }

    /// `hpasControllingPodsUnderSelector` (:365-389): the HPAs of `namespace`
    /// selecting any of `pods`.
    fn controlling(&self, namespace: &str, pods: &[Pod]) -> BTreeSet<String> {
        self.lock()
            .iter()
            .filter(|((ns, _), selector)| {
                ns == namespace
                    && selector
                        .as_ref()
                        .is_some_and(|s| pods.iter().any(|p| selects(s, p)))
            })
            .map(|((_, name), _)| name.clone())
            .collect()
    }
}

/// A refused selector: the error, and the message of the `ScalingActive`
/// condition it sets, under `reason`.
#[derive(Debug)]
pub(crate) struct SelectorError {
    pub(crate) reason: &'static str,
    pub(crate) condition: String,
    message: String,
}

impl fmt::Display for SelectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SelectorError {}

impl<S: Storage + 'static> HorizontalPodAutoscalerController<S> {
    /// `validateAndParseSelector` (:391-430): the scale's selector string must
    /// be there, parse, and select no pod another HPA selects.
    pub(crate) async fn validate_selector(
        &self,
        hpa: &HorizontalPodAutoscaler,
        namespace: &str,
        selector: &str,
    ) -> anyhow::Result<LabelSelector> {
        if selector.is_empty() {
            return Err(self
                .refuse_selector(
                    hpa,
                    "SelectorRequired",
                    "InvalidSelector",
                    "the HPA target's scale is missing a selector".to_string(),
                    "selector is required".to_string(),
                )
                .await);
        }
        let parsed = match LabelSelector::parse(selector) {
            Ok(parsed) => parsed,
            Err(e) => {
                let message = format!(
                    "couldn't convert selector into a corresponding internal selector object: {e}"
                );
                return Err(self
                    .refuse_selector(
                        hpa,
                        "InvalidSelector",
                        "InvalidSelector",
                        message.clone(),
                        message,
                    )
                    .await);
            }
        };
        self.selectors
            .update(namespace, &hpa.metadata.name, parsed.clone());
        let pods = self.list_pods(namespace, &parsed).await?;
        let selecting = self.selectors.controlling(namespace, &pods);
        if selecting.len() > 1 {
            // `%v` of `[]selectors.Key{Name, Namespace}`.
            let keys: Vec<String> = selecting
                .iter()
                .map(|name| format!("{{{name} {namespace}}}"))
                .collect();
            let message = format!(
                "pods by selector {selector} are controlled by multiple HPAs: [{}]",
                keys.join(" ")
            );
            return Err(self
                .refuse_selector(
                    hpa,
                    "AmbiguousSelector",
                    "AmbiguousSelector",
                    message.clone(),
                    message,
                )
                .await);
        }
        Ok(parsed)
    }

    async fn refuse_selector(
        &self,
        hpa: &HorizontalPodAutoscaler,
        event: &str,
        reason: &'static str,
        condition: String,
        message: String,
    ) -> anyhow::Error {
        self.record_hpa_event(hpa, EventType::Warning, event, &message)
            .await;
        SelectorError {
            reason,
            condition,
            message,
        }
        .into()
    }
}
