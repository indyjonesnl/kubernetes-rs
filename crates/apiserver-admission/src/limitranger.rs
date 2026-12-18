//! The LimitRanger admission plugin for pods.
//!
//! Port of `plugin/pkg/admission/limitranger/admission.go` (release-1.35):
//!
//! - `LimitRanger.Admit` / `Validate` / `runLimitFunc` (:95-156): every
//!   LimitRange of the namespace in turn; `Admit` runs
//!   `PodMutateLimitFunc` (:476-481), `Validate` runs `PodValidateLimitFunc`
//!   (:483-560) and the first LimitRange to fail rejects the pod, its errors
//!   aggregated (`utilerrors.NewAggregate`).
//! - defaulting: `defaultContainerResourceRequirements` (:230-248),
//!   `mergeContainerResources` (:251-287) and `mergePodResourceRequirements`
//!   (:289-313), which defaults init containers as well and records the
//!   `kubernetes.io/limit-ranger` annotation.
//! - `minConstraint` (:327-343), `maxConstraint` (:360-377) and
//!   `limitRequestRatioConstraint` (:379-407) over the container's, init
//!   container's or pod's requests and limits, compared at
//!   `requestLimitEnforcedValues` precision (:315-325).
//! - `podRequests` / `podLimits` (:569-684), with sidecar init containers and
//!   the pod-level resources override.
//!
//! The upstream tests this follows: `limitranger_test.go` (`TestPodLimitFunc`,
//! `TestLimitRanger_*`).

use std::collections::{BTreeMap, HashMap};

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::{Container, LimitRange, LimitRangeItem, Pod, PodSpec};
use kubernetes_rs_common::types::ResourceRequirements;

/// `limitRangerAnnotation` (admission.go:55).
const LIMIT_RANGER_ANNOTATION: &str = "kubernetes.io/limit-ranger";

/// `resource.MaxMilliValue` (apimachinery/pkg/api/resource/quantity.go).
const MAX_MILLI_VALUE: i128 = (i64::MAX / 1000) as i128;

type ResourceList = BTreeMap<String, Quantity>;

fn sorted(m: &Option<HashMap<String, String>>) -> Vec<(&String, &String)> {
    let mut v: Vec<_> = m.iter().flatten().collect();
    v.sort();
    v
}

/// `DefaultLimitRangerActions.SupportsAttributes` (admission.go:418-440): the
/// pod `resize` UPDATE; no other subresource; no pod UPDATE; otherwise a Pod
/// or PersistentVolumeClaim.
pub fn supports_attributes(
    is_pod: bool,
    is_pvc: bool,
    subresource: Option<&str>,
    is_update: bool,
) -> bool {
    if subresource == Some("resize") && is_pod && is_update {
        return true;
    }
    if subresource.is_some_and(|s| !s.is_empty()) {
        return false;
    }
    if is_pod && is_update {
        return false;
    }
    is_pod || is_pvc
}

/// `PodMutateLimitFunc` over every LimitRange (`LimitRanger.Admit`): the
/// defaults of each LimitRange fill what the containers and init containers
/// leave unset.
pub fn limit_ranger_admit(pod: &mut Pod, limit_ranges: &[LimitRange]) {
    for lr in limit_ranges {
        pod_mutate_limit_func(lr, pod);
    }
}

/// `LimitRanger.Validate` for a pod: the first LimitRange whose
/// `PodValidateLimitFunc` fails rejects it; the message is the aggregate of
/// that LimitRange's errors.
pub fn limit_ranger_validate(pod: &Pod, limit_ranges: &[LimitRange]) -> Option<String> {
    for lr in limit_ranges {
        let errs = pod_validate_limit_func(lr, pod);
        if !errs.is_empty() {
            return Some(aggregate(&errs));
        }
    }
    None
}

/// `utilerrors.NewAggregate(errs).Error()` (apimachinery/pkg/util/errors/
/// errors.go): messages de-duplicated; one alone, several in brackets.
fn aggregate(errs: &[String]) -> String {
    let mut seen: Vec<&String> = Vec::new();
    for e in errs {
        if !seen.contains(&e) {
            seen.push(e);
        }
    }
    match seen.as_slice() {
        [one] => (*one).clone(),
        many => format!(
            "[{}]",
            many.iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// `PodMutateLimitFunc` (admission.go:476-481).
pub fn pod_mutate_limit_func(limit_range: &LimitRange, pod: &mut Pod) {
    let mut default_limits: HashMap<String, String> = HashMap::new();
    let mut default_requests: HashMap<String, String> = HashMap::new();
    // defaultContainerResourceRequirements (:230-248).
    for limit in &limit_range.spec.limits {
        if limit.item_type == "Container" {
            for (k, v) in limit.default_request.iter().flatten() {
                default_requests.insert(k.clone(), v.clone());
            }
            for (k, v) in limit.default.iter().flatten() {
                default_limits.insert(k.clone(), v.clone());
            }
        }
    }
    merge_pod_resource_requirements(pod, &default_limits, &default_requests);
}

/// `mergePodResourceRequirements` (admission.go:289-313).
fn merge_pod_resource_requirements(
    pod: &mut Pod,
    default_limits: &HashMap<String, String>,
    default_requests: &HashMap<String, String>,
) {
    let mut annotations: Vec<String> = Vec::new();
    if let Some(spec) = pod.spec.as_mut() {
        for c in &mut spec.containers {
            merge_container_resources(
                c,
                default_limits,
                default_requests,
                "container",
                &mut annotations,
            );
        }
        for c in spec.init_containers.iter_mut().flatten() {
            merge_container_resources(
                c,
                default_limits,
                default_requests,
                "init container",
                &mut annotations,
            );
        }
    }
    if !annotations.is_empty() {
        pod.metadata
            .annotations
            .get_or_insert_with(Default::default)
            .insert(
                LIMIT_RANGER_ANNOTATION.to_string(),
                format!("LimitRanger plugin set: {}", annotations.join("; ")),
            );
    }
}

/// `mergeContainerResources` (admission.go:251-287).
fn merge_container_resources(
    container: &mut Container,
    default_limits: &HashMap<String, String>,
    default_requests: &HashMap<String, String>,
    annotation_prefix: &str,
    annotations: &mut Vec<String>,
) {
    let mut set_requests: Vec<String> = Vec::new();
    let mut set_limits: Vec<String> = Vec::new();
    for (k, v) in default_limits {
        let present = container
            .resources
            .as_ref()
            .and_then(|r| r.limits.as_ref())
            .is_some_and(|l| l.contains_key(k));
        if !present {
            let r = container.resources.get_or_insert_with(empty_resources);
            r.limits
                .get_or_insert_with(HashMap::new)
                .insert(k.clone(), v.clone());
            set_limits.push(k.clone());
        }
    }
    for (k, v) in default_requests {
        let present = container
            .resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
            .is_some_and(|l| l.contains_key(k));
        if !present {
            let r = container.resources.get_or_insert_with(empty_resources);
            r.requests
                .get_or_insert_with(HashMap::new)
                .insert(k.clone(), v.clone());
            set_requests.push(k.clone());
        }
    }
    if !set_requests.is_empty() {
        set_requests.sort();
        annotations.push(format!(
            "{} request for {} {}",
            set_requests.join(", "),
            annotation_prefix,
            container.name
        ));
    }
    if !set_limits.is_empty() {
        set_limits.sort();
        annotations.push(format!(
            "{} limit for {} {}",
            set_limits.join(", "),
            annotation_prefix,
            container.name
        ));
    }
}

fn empty_resources() -> ResourceRequirements {
    ResourceRequirements {
        limits: None,
        requests: None,
        claims: None,
    }
}

/// A `v1.ResourceList` as the typed quantities Go holds; a value that does
/// not parse (pod validation has already refused it) is left out.
fn list_of(m: &Option<HashMap<String, String>>) -> ResourceList {
    m.iter()
        .flatten()
        .filter_map(|(k, v)| Quantity::parse(v).ok().map(|q| (k.clone(), q)))
        .collect()
}

fn container_lists(c: &Container) -> (ResourceList, ResourceList) {
    match &c.resources {
        Some(r) => (list_of(&r.requests), list_of(&r.limits)),
        None => Default::default(),
    }
}

/// `requestLimitEnforcedValues` (admission.go:315-325).
fn enforced_values(
    request: Option<&Quantity>,
    limit: Option<&Quantity>,
    enforced: &Quantity,
) -> (i128, i128, i128) {
    let zero = Quantity::from_value(0, kubernetes_rs_common::quantity::Format::DecimalSI);
    let (req, lim) = (request.unwrap_or(&zero), limit.unwrap_or(&zero));
    let (r, l, e) = (req.value(), lim.value(), enforced.value());
    if r <= MAX_MILLI_VALUE && l <= MAX_MILLI_VALUE && e <= MAX_MILLI_VALUE {
        (req.milli_value(), lim.milli_value(), enforced.milli_value())
    } else {
        (r, l, e)
    }
}

/// `minConstraint` (admission.go:327-343).
fn min_constraint(
    limit_type: &str,
    name: &str,
    enforced: &Quantity,
    request: &ResourceList,
    limit: &ResourceList,
) -> Result<(), String> {
    let (req, lim) = (request.get(name), limit.get(name));
    let (observed_req, observed_lim, enforced_value) = enforced_values(req, lim, enforced);
    let Some(req) = req else {
        return Err(format!(
            "minimum {name} usage per {limit_type} is {enforced}.  No request is specified"
        ));
    };
    if observed_req < enforced_value {
        return Err(format!(
            "minimum {name} usage per {limit_type} is {enforced}, but request is {req}"
        ));
    }
    if let Some(lim) = lim {
        if observed_lim < enforced_value {
            return Err(format!(
                "minimum {name} usage per {limit_type} is {enforced}, but limit is {lim}"
            ));
        }
    }
    Ok(())
}

/// `maxConstraint` (admission.go:360-377).
fn max_constraint(
    limit_type: &str,
    name: &str,
    enforced: &Quantity,
    request: &ResourceList,
    limit: &ResourceList,
) -> Result<(), String> {
    let (req, lim) = (request.get(name), limit.get(name));
    let (observed_req, observed_lim, enforced_value) = enforced_values(req, lim, enforced);
    let Some(lim) = lim else {
        return Err(format!(
            "maximum {name} usage per {limit_type} is {enforced}.  No limit is specified"
        ));
    };
    if observed_lim > enforced_value {
        return Err(format!(
            "maximum {name} usage per {limit_type} is {enforced}, but limit is {lim}"
        ));
    }
    if let Some(req) = req {
        if observed_req > enforced_value {
            return Err(format!(
                "maximum {name} usage per {limit_type} is {enforced}, but request is {req}"
            ));
        }
    }
    Ok(())
}

/// `limitRequestRatioConstraint` (admission.go:379-407).
fn limit_request_ratio_constraint(
    limit_type: &str,
    name: &str,
    enforced: &Quantity,
    request: &ResourceList,
    limit: &ResourceList,
) -> Result<(), String> {
    let (req, lim) = (request.get(name), limit.get(name));
    let (observed_req, observed_lim, _) = enforced_values(req, lim, enforced);
    if req.is_none() || observed_req == 0 {
        return Err(format!(
            "{name} max limit to request ratio per {limit_type} is {enforced}, but no request is specified or request is 0"
        ));
    }
    if lim.is_none() || observed_lim == 0 {
        return Err(format!(
            "{name} max limit to request ratio per {limit_type} is {enforced}, but no limit is specified or limit is 0"
        ));
    }
    let mut observed_ratio = observed_lim as f64 / observed_req as f64;
    let display_observed_ratio = observed_ratio;
    let mut max_ratio = enforced.value() as f64;
    if enforced.value() <= MAX_MILLI_VALUE {
        observed_ratio *= 1000.0;
        max_ratio = enforced.milli_value() as f64;
    }
    if observed_ratio > max_ratio {
        return Err(format!(
            "{name} max limit to request ratio per {limit_type} is {enforced}, but provided ratio is {display_observed_ratio:.6}"
        ));
    }
    Ok(())
}

/// `PodValidateLimitFunc` (admission.go:483-560).
pub fn pod_validate_limit_func(limit_range: &LimitRange, pod: &Pod) -> Vec<String> {
    let mut errs = Vec::new();
    let Some(spec) = &pod.spec else {
        return errs;
    };
    for limit in &limit_range.spec.limits {
        let limit_type = limit.item_type.as_str();
        let parse = |v: &String| Quantity::parse(v).ok();
        // Containers, then init containers, each against the same items.
        if limit_type == "Container" {
            for c in spec
                .containers
                .iter()
                .chain(spec.init_containers.iter().flatten())
            {
                let (req, lim) = container_lists(c);
                check_limits(limit, limit_type, &req, &lim, &mut errs, &parse);
            }
        }
        // enforce pod limits on init containers
        if limit_type == "Pod" {
            let (req, lim) = (pod_requests(spec), pod_limits(spec));
            check_limits(limit, limit_type, &req, &lim, &mut errs, &parse);
        }
    }
    errs
}

/// The min / max / maxLimitRequestRatio walk shared by the container, init
/// container and pod branches (keys sorted where Go's map order is random).
fn check_limits(
    limit: &LimitRangeItem,
    limit_type: &str,
    req: &ResourceList,
    lim: &ResourceList,
    errs: &mut Vec<String>,
    parse: &dyn Fn(&String) -> Option<Quantity>,
) {
    for (k, v) in sorted(&limit.min) {
        if let Some(q) = parse(v) {
            errs.extend(min_constraint(limit_type, k, &q, req, lim).err());
        }
    }
    for (k, v) in sorted(&limit.max) {
        if let Some(q) = parse(v) {
            errs.extend(max_constraint(limit_type, k, &q, req, lim).err());
        }
    }
    for (k, v) in sorted(&limit.max_limit_request_ratio) {
        if let Some(q) = parse(v) {
            errs.extend(limit_request_ratio_constraint(limit_type, k, &q, req, lim).err());
        }
    }
}

/// `addResourceList` (admission.go:686-696).
fn add_resource_list(list: &mut ResourceList, new_list: &ResourceList) {
    for (name, q) in new_list {
        match list.get(name) {
            None => {
                list.insert(name.clone(), *q);
            }
            Some(v) => {
                let sum = v.add(q).unwrap_or(*v);
                list.insert(name.clone(), sum);
            }
        }
    }
}

/// `maxResourceList` (admission.go:698-705).
fn max_resource_list(list: &mut ResourceList, new_list: &ResourceList) {
    for (name, q) in new_list {
        if list
            .get(name)
            .is_none_or(|v| q.cmp_value(v) == std::cmp::Ordering::Greater)
        {
            list.insert(name.clone(), *q);
        }
    }
}

/// `podRequests` / `podLimits` (admission.go:569-684): containers summed,
/// init containers taking the maximum (restartable ones also summed in, and
/// carried into the init containers that follow them), the pod-level
/// resources overriding cpu and memory.
fn pod_resources(spec: &PodSpec, limits: bool) -> ResourceList {
    let pick = |c: &Container| {
        let (req, lim) = container_lists(c);
        if limits {
            lim
        } else {
            req
        }
    };
    let mut total = ResourceList::new();
    for c in &spec.containers {
        add_resource_list(&mut total, &pick(c));
    }
    let mut restartable = ResourceList::new();
    let mut init_max = ResourceList::new();
    for c in spec.init_containers.iter().flatten() {
        let mut current = pick(c);
        if c.restart_policy.as_deref() == Some("Always") {
            add_resource_list(&mut total, &current);
            add_resource_list(&mut restartable, &current);
            current = restartable.clone();
        } else {
            let mut tmp = ResourceList::new();
            add_resource_list(&mut tmp, &current);
            add_resource_list(&mut tmp, &restartable);
            current = tmp;
        }
        max_resource_list(&mut init_max, &current);
    }
    max_resource_list(&mut total, &init_max);
    // `opts.PodLevelResourcesEnabled && pod.Spec.Resources != nil`
    // (admission.go:535, :611, :665); only cpu and memory are supported
    // pod-level resources (`isSupportedPodLevelResource`, :677-688).
    let pod_level_enabled = kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::PodLevelResources,
    );
    if let (true, Some(pod_level)) = (pod_level_enabled, &spec.resources) {
        let m = if limits {
            &pod_level.limits
        } else {
            &pod_level.requests
        };
        for (k, q) in list_of(m) {
            if k == "cpu" || k == "memory" {
                total.insert(k, q);
            }
        }
    }
    total
}

fn pod_requests(spec: &PodSpec) -> ResourceList {
    pod_resources(spec, false)
}

fn pod_limits(spec: &PodSpec) -> ResourceList {
    pod_resources(spec, true)
}
