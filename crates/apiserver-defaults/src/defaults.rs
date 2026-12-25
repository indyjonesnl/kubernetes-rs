use kubernetes_rs_common::resources::deployment::{DeploymentStrategy, RollingUpdateDeployment};
use kubernetes_rs_common::resources::policy::IntOrString;
use kubernetes_rs_common::resources::workloads::{
    DaemonSetUpdateStrategy, RollingUpdateDaemonSet, RollingUpdateStatefulSetStrategy,
    StatefulSetUpdateStrategy,
};
/// Shared defaulting functions matching K8s API server defaulting.
///
/// K8s applies defaults through registered scheme defaulting functions.
/// SetDefaults_PodSpec runs on ALL PodSpecs (including templates in workloads).
/// SetDefaults_Container runs on ALL containers.
/// SetDefaults_Probe runs on ALL probes.
///
/// K8s ref: pkg/apis/core/v1/defaults.go
/// K8s ref: pkg/apis/apps/v1/defaults.go
use kubernetes_rs_common::resources::PodSpec;

/// Returns `true` when an `Option<String>` is `None` or `Some("")`.
/// Mirrors the upstream Go check `if obj.<Field> == ""` for non-pointer
/// `string` fields in PodSpec — protobuf-decoded payloads from client-go
/// reach us as `Some("")` rather than `None` because the Go wire format
/// emits zero-valued strings.
fn is_unset_or_empty(s: &Option<String>) -> bool {
    s.as_deref().is_none_or(str::is_empty)
}

/// `Always` for a `latest` tag, otherwise `IfNotPresent`
/// (`SetDefaults_Container`, pkg/apis/core/v1/defaults.go:83-93). The tag comes
/// from `parsers.ParseImageName`, which supplies `latest` when neither tag nor
/// digest is given; its error is ignored, leaving an empty tag.
fn default_image_pull_policy(image: &str) -> String {
    let tag = kubernetes_rs_common::image_name::parse_image_name(image)
        .map(|p| p.tag)
        .unwrap_or_default();
    if tag == "latest" {
        "Always"
    } else {
        "IfNotPresent"
    }
    .to_string()
}

/// Apply K8s defaults to a PodSpec.
/// Matches SetDefaults_PodSpec from pkg/apis/core/v1/defaults.go
pub fn apply_pod_spec_defaults(spec: &mut PodSpec) {
    // `Convert_v1_PodSpec_To_core_PodSpec`: `serviceAccount` aliases
    // `serviceAccountName` (pkg/apis/core/v1/conversion.go:349-372).
    kubernetes_rs_common::defaults::sync_deprecated_service_account(spec);
    // K8s: SetDefaults_PodSpec
    if is_unset_or_empty(&spec.dns_policy) {
        spec.dns_policy = Some("ClusterFirst".to_string());
    }
    if is_unset_or_empty(&spec.restart_policy) {
        spec.restart_policy = Some("Always".to_string());
    }
    if spec.termination_grace_period_seconds.is_none() {
        spec.termination_grace_period_seconds = Some(30);
    }
    if is_unset_or_empty(&spec.scheduler_name) {
        spec.scheduler_name = Some("default-scheduler".to_string());
    }
    // K8s defaults securityContext to empty struct (not nil).
    // This matters for byte-level comparisons like DaemonSet ControllerRevision Match().
    // K8s ref: pkg/apis/core/v1/defaults.go:222-224
    if spec.security_context.is_none() {
        spec.security_context =
            Some(kubernetes_rs_common::resources::pod::PodSecurityContext::default());
    }

    // SetObjectDefaults_Pod: SetDefaults_ResourceList on overhead and the
    // pod-level resources (zz_generated.defaults.go).
    default_resource_list(&mut spec.overhead);
    if let Some(r) = spec.resources.as_mut() {
        default_resource_list(&mut r.limits);
        default_resource_list(&mut r.requests);
    }

    // K8s: SetDefaults_Container (runs on all containers in the spec)
    for container in &mut spec.containers {
        apply_container_defaults(container);
    }
    if let Some(ref mut init_containers) = spec.init_containers {
        for container in init_containers {
            apply_container_defaults(container);
        }
    }
    // K8s: SetDefaults_EphemeralContainer (the EphemeralContainerCommon shares
    // Container's defaulting for terminationMessage*, imagePullPolicy, ports).
    if let Some(ref mut ephemeral) = spec.ephemeral_containers {
        for ec in ephemeral {
            apply_ephemeral_container_defaults(ec);
        }
    }

    // K8s: SetDefaults_{Secret,ConfigMap,DownwardAPI,Projected}VolumeSource —
    // defaultMode defaults to 0644 when unset.
    if let Some(ref mut volumes) = spec.volumes {
        for vol in volumes {
            apply_volume_default_source(vol);
            apply_volume_default_mode(vol);
        }
    }
}

/// `SetDefaults_Volume` (pkg/apis/core/v1/defaults.go:66-71): a volume with no
/// source at all becomes an `emptyDir`
/// (`if ptr.AllPtrFieldsNil(&obj.VolumeSource)`). PodSecurity's
/// restricted-volumes check relies on this (upstream test fixture
/// `volume0` "implicit empty dir").
fn apply_volume_default_source(vol: &mut kubernetes_rs_common::resources::pod::Volume) {
    use kubernetes_rs_common::resources::pod::{EmptyDirVolumeSource, LegacyVolumeSources};
    let none = vol.empty_dir.is_none()
        && vol.host_path.is_none()
        && vol.config_map.is_none()
        && vol.secret.is_none()
        && vol.persistent_volume_claim.is_none()
        && vol.downward_api.is_none()
        && vol.csi.is_none()
        && vol.ephemeral.is_none()
        && vol.nfs.is_none()
        && vol.iscsi.is_none()
        && vol.projected.is_none()
        && vol.image.is_none()
        && vol.legacy_sources == LegacyVolumeSources::default();
    if none {
        vol.empty_dir = Some(EmptyDirVolumeSource {
            medium: None,
            size_limit: None,
        });
    }
}

/// Default `defaultMode` (0644) on the volume sources that carry it, mirroring
/// the per-source `SetDefaults_*VolumeSource` functions (pkg/apis/core/v1).
fn apply_volume_default_mode(vol: &mut kubernetes_rs_common::resources::pod::Volume) {
    const DEFAULT_MODE: i32 = 0o644;
    // rbd/azureDisk/scaleIO arms (zz_generated.defaults.go:224-290)
    kubernetes_rs_common::resources::pv_sources::apply_legacy_volume_source_defaults(
        &mut vol.legacy_sources,
    );
    if let Some(h) = vol.host_path.as_mut() {
        kubernetes_rs_common::defaults::default_host_path_volume_source(h);
    }
    if let Some(s) = vol.secret.as_mut() {
        s.default_mode.get_or_insert(DEFAULT_MODE);
    }
    if let Some(cm) = vol.config_map.as_mut() {
        cm.default_mode.get_or_insert(DEFAULT_MODE);
    }
    if let Some(d) = vol.downward_api.as_mut() {
        d.default_mode.get_or_insert(DEFAULT_MODE);
    }
    if let Some(p) = vol.projected.as_mut() {
        p.default_mode.get_or_insert(DEFAULT_MODE);
        kubernetes_rs_common::defaults::default_projected_service_account_tokens(p);
    }
    if let Some(i) = vol.iscsi.as_mut() {
        i.set_defaults();
    }
    // SetDefaults_DownwardAPIVolumeSource -> SetDefaults_ObjectFieldSelector
    // on every item's fieldRef (zz_generated.defaults.go: DownwardAPI arm).
    if let Some(d) = vol.downward_api.as_mut() {
        for f in d.items.iter_mut().flatten() {
            if let Some(fr) = f.field_ref.as_mut() {
                default_field_selector(fr);
            }
        }
    }
    // Projected sources: serviceAccountToken expiry and downwardAPI fieldRefs.
    if let Some(p) = vol.projected.as_mut() {
        for src in p.sources.iter_mut().flatten() {
            if let Some(t) = src.service_account_token.as_mut() {
                // SetDefaults_ServiceAccountTokenProjection: one hour.
                t.expiration_seconds.get_or_insert(3600);
            }
            if let Some(d) = src.downward_api.as_mut() {
                for f in d.items.iter_mut().flatten() {
                    if let Some(fr) = f.field_ref.as_mut() {
                        default_field_selector(fr);
                    }
                }
            }
        }
    }
    // SetDefaults_Volume (pkg/apis/core/v1/defaults.go:72): behind the
    // ImageVolume gate, pullPolicy from the tag.
    let image_volume = kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ImageVolume,
    );
    if let Some(img) = vol.image.as_mut().filter(|_| image_volume) {
        if is_unset_or_empty(&img.pull_policy) {
            img.pull_policy = Some(default_image_pull_policy(
                img.reference.as_deref().unwrap_or(""),
            ));
        }
    }
    // SetDefaults_PersistentVolumeClaimSpec runs on the ephemeral claim
    // template's spec.
    if let Some(t) = vol
        .ephemeral
        .as_mut()
        .and_then(|e| e.volume_claim_template.as_mut())
    {
        apply_pvc_spec_defaults(&mut t.spec);
        default_resource_list(&mut t.spec.resources.limits);
        default_resource_list(&mut t.spec.resources.requests);
    }
}

/// The `SetDefaults_ResourceList` calls of `SetObjectDefaults_Pod` on the
/// status (zz_generated.defaults.go:525-552): each container status and the
/// pod's own allocated and actual resources.
pub fn apply_pod_status_resource_defaults(
    status: &mut kubernetes_rs_common::resources::pod::PodStatus,
) {
    for list in [
        &mut status.init_container_statuses,
        &mut status.container_statuses,
        &mut status.ephemeral_container_statuses,
    ] {
        for cs in list.iter_mut().flatten() {
            default_resource_list(&mut cs.allocated_resources);
            if let Some(r) = cs.resources.as_mut() {
                default_resource_list(&mut r.limits);
                default_resource_list(&mut r.requests);
            }
        }
    }
    default_resource_list(&mut status.allocated_resources);
    if let Some(r) = status.resources.as_mut() {
        default_resource_list(&mut r.limits);
        default_resource_list(&mut r.requests);
    }
}

/// `SetDefaults_ObjectFieldSelector` (defaults.go:355-359).
fn default_field_selector(fr: &mut kubernetes_rs_common::resources::pod::ObjectFieldSelector) {
    if fr.api_version.as_deref().is_none_or(str::is_empty) {
        fr.api_version = Some("v1".to_string());
    }
}

/// `SetDefaults_ResourceList` (pkg/apis/core/v1/defaults.go:39-48): "We round
/// up resource values to milli scale to maintain API compatibility"
/// (`val.RoundUp(-3)`). A value that needs no rounding keeps its string, as
/// upstream's `RoundUp` only clears the cached string when it changes.
pub fn default_resource_list(list: &mut Option<std::collections::HashMap<String, String>>) {
    if let Some(list) = list.as_mut() {
        default_resource_map(list);
    }
}

/// The defaults of a `PersistentVolumeSpec`'s volume source and capacity,
/// which `SetObjectDefaults_PersistentVolume`
/// (pkg/apis/core/v1/zz_generated.defaults.go) and
/// `SetObjectDefaults_VolumeAttachment`'s `inlineVolumeSpec`
/// (pkg/apis/storage/v1/zz_generated.defaults.go:66-114) both apply.
pub fn default_persistent_volume_sources(
    spec: &mut kubernetes_rs_common::resources::volume::PersistentVolumeSpec,
) {
    if let Some(iscsi) = spec.iscsi.as_mut() {
        iscsi.set_defaults();
    }
    // SetDefaults_HostPathVolumeSource (pkg/apis/core/v1/defaults.go).
    if let Some(hp) = spec.host_path.as_mut() {
        hp.r#type
            .get_or_insert(kubernetes_rs_common::resources::volume::HostPathType::Unset);
    }
    spec.more_sources.apply_defaults();
    default_resource_map(&mut spec.capacity);
}

/// [`default_resource_list`] for a non-optional ResourceList (a Go map field
/// without a pointer, e.g. `PersistentVolumeSpec.Capacity`).
pub fn default_resource_map(list: &mut std::collections::HashMap<String, String>) {
    use kubernetes_rs_common::quantity::Quantity;
    const MILLI_SCALE: i32 = -3;
    for value in list.values_mut() {
        let Ok(mut q) = Quantity::parse(value) else {
            continue;
        };
        if q.mantissa == 0 || q.scale >= MILLI_SCALE {
            continue;
        }
        q.round_up(MILLI_SCALE);
        *value = q.canonical_string();
    }
}

/// `SetDefaults_ObjectFieldSelector` and the `fileKeyRef.optional = false`
/// default of the generated `SetObjectDefaults_Pod` env loop
/// (zz_generated.defaults.go:233-250, 305-320).
fn default_env_sources(envs: &mut Option<Vec<kubernetes_rs_common::resources::pod::EnvVar>>) {
    let Some(envs) = envs.as_mut() else { return };
    for env in envs.iter_mut() {
        let Some(source) = env.value_from.as_mut() else {
            continue;
        };
        if let Some(field_ref) = source.field_ref.as_mut() {
            if field_ref.api_version.as_deref().unwrap_or("").is_empty() {
                field_ref.api_version = Some("v1".to_string());
            }
        }
        if let Some(file_key_ref) = source.file_key_ref.as_mut() {
            if file_key_ref.optional.is_none() {
                file_key_ref.optional = Some(false);
            }
        }
    }
}

/// Apply K8s defaults to an EphemeralContainer. Mirrors the
/// `EphemeralContainerCommon`/`Container` shared defaulting in
/// SetDefaults_PodSpec: terminationMessagePath/Policy, imagePullPolicy and
/// port protocol. (Ephemeral containers have no probes.)
fn apply_ephemeral_container_defaults(
    ec: &mut kubernetes_rs_common::resources::pod::EphemeralContainer,
) {
    if is_unset_or_empty(&ec.termination_message_path) {
        ec.termination_message_path = Some("/dev/termination-log".to_string());
    }
    if is_unset_or_empty(&ec.termination_message_policy) {
        ec.termination_message_policy = Some("File".to_string());
    }
    if is_unset_or_empty(&ec.image_pull_policy) {
        ec.image_pull_policy = Some(default_image_pull_policy(&ec.image));
    }
    if let Some(ref mut ports) = ec.ports {
        for port in ports.iter_mut() {
            if port.protocol.is_empty() {
                port.protocol = "TCP".to_string();
            }
        }
    }
    default_env_sources(&mut ec.env);
    if let Some(r) = ec.resources.as_mut() {
        default_resource_list(&mut r.limits);
        default_resource_list(&mut r.requests);
    }
}

/// Apply K8s defaults to a Container.
/// Matches SetDefaults_Container from pkg/apis/core/v1/defaults.go
pub fn apply_container_defaults(container: &mut kubernetes_rs_common::resources::Container) {
    if is_unset_or_empty(&container.termination_message_path) {
        container.termination_message_path = Some("/dev/termination-log".to_string());
    }
    if is_unset_or_empty(&container.termination_message_policy) {
        container.termination_message_policy = Some("File".to_string());
    }
    if is_unset_or_empty(&container.image_pull_policy) {
        container.image_pull_policy = Some(default_image_pull_policy(&container.image));
    }

    // K8s: SetDefaults_ObjectFieldSelector — an env `valueFrom.fieldRef` with no
    // apiVersion defaults to "v1" (pkg/apis/core/v1/defaults.go). Real manifests
    // (e.g. flannel's downward-API env) omit it and rely on this defaulting;
    // without it the create-path validation rejects the pod with
    // "fieldRef.apiVersion: Required value".
    default_env_sources(&mut container.env);
    if let Some(r) = container.resources.as_mut() {
        default_resource_list(&mut r.limits);
        default_resource_list(&mut r.requests);
    }

    // K8s: SetDefaults_Container — default port protocol to TCP
    // K8s ref: pkg/apis/core/v1/defaults.go — SetDefaults_Container
    if let Some(ref mut ports) = container.ports {
        for port in ports.iter_mut() {
            if port.protocol.is_empty() {
                port.protocol = "TCP".to_string();
            }
        }
    }

    // K8s: SetDefaults_Probe (runs on all probes)
    if let Some(ref mut probe) = container.liveness_probe {
        apply_probe_defaults(probe);
    }
    if let Some(ref mut probe) = container.readiness_probe {
        apply_probe_defaults(probe);
    }
    if let Some(ref mut probe) = container.startup_probe {
        apply_probe_defaults(probe);
    }

    // K8s: SetDefaults_HTTPGetAction also runs on lifecycle hook httpGet actions.
    if let Some(ref mut lc) = container.lifecycle {
        if let Some(ref mut h) = lc.post_start {
            if let Some(ref mut hg) = h.http_get {
                apply_http_get_defaults(hg);
            }
        }
        if let Some(ref mut h) = lc.pre_stop {
            if let Some(ref mut hg) = h.http_get {
                apply_http_get_defaults(hg);
            }
        }
    }
}

/// Default an `HTTPGetAction`'s `path` (→ `/`) and `scheme` (→ `HTTP`).
/// Matches SetDefaults_HTTPGetAction from pkg/apis/core/v1/defaults.go.
fn apply_http_get_defaults(hg: &mut kubernetes_rs_common::resources::pod::HTTPGetAction) {
    if hg.path.as_deref().unwrap_or("").is_empty() {
        hg.path = Some("/".to_string());
    }
    if hg.scheme.as_deref().unwrap_or("").is_empty() {
        hg.scheme = Some("HTTP".to_string());
    }
}

/// Apply K8s defaults to a Probe.
/// Matches SetDefaults_Probe from pkg/apis/core/v1/defaults.go
fn apply_probe_defaults(probe: &mut kubernetes_rs_common::resources::pod::Probe) {
    if probe.timeout_seconds.is_none() || probe.timeout_seconds == Some(0) {
        probe.timeout_seconds = Some(1);
    }
    if probe.period_seconds.is_none() || probe.period_seconds == Some(0) {
        probe.period_seconds = Some(10);
    }
    if probe.success_threshold.is_none() || probe.success_threshold == Some(0) {
        probe.success_threshold = Some(1);
    }
    if probe.failure_threshold.is_none() || probe.failure_threshold == Some(0) {
        probe.failure_threshold = Some(3);
    }
    // `SetObjectDefaults_Pod` (pkg/apis/core/v1/zz_generated.defaults.go:328-333):
    // a gRPC probe's `service` is a pointer declared `+default=""`.
    if let Some(ref mut grpc) = probe.grpc {
        grpc.service.get_or_insert_with(String::new);
    }
    // SetDefaults_HTTPGetAction: default the probe's httpGet path/scheme.
    if let Some(ref mut hg) = probe.http_get {
        apply_http_get_defaults(hg);
    }
}

/// Apply the **Pod-only** K8s defaults — the ones upstream deliberately keeps
/// out of `SetDefaults_PodSpec` so they never touch an embedded
/// `PodTemplateSpec`.
///
/// Port of `SetDefaults_Pod` (`pkg/apis/core/v1/defaults.go:164-209`). Upstream
/// reaches it only from `SetObjectDefaults_Pod`
/// (`zz_generated.defaults.go:208`), whereas `SetDefaults_PodSpec` is reached
/// from every workload's `SetObjectDefaults_*` as well. Two things depend on
/// that separation:
///
/// - `enableServiceLinks` defaulting to true (`v1.DefaultEnableServiceLinks`)
///   on a template would change the bytes a ControllerRevision hashes;
/// - the requests-from-limits pass carries upstream's own explanation: "we only
///   want this defaulting semantic to take place on a v1.Pod and not a
///   v1.PodTemplate" (defaults.go:166-167).
///
/// The resource pass itself lives in `kubernetes_rs_common::defaults` because the
/// api-server is not the only decoder of a `v1.Pod` — the kubelet's static-pod
/// reader needs the identical defaulting, and upstream gets it there for free by
/// decoding through the scheme (`pkg/kubelet/config/common.go:122`).
///
/// Idempotent: the create path runs it before validation and again after
/// mutating webhooks, matching upstream's re-defaulting of the mutated object.
pub fn apply_pod_defaults(spec: &mut PodSpec) {
    if spec.enable_service_links.is_none() {
        spec.enable_service_links = Some(true);
    }
    kubernetes_rs_common::defaults::default_pod_requests_from_limits(spec);
    // `SetDefaults_Pod` (defaults.go:206-209): with host networking every
    // container port defaults hostPort to its containerPort. Pod-only.
    if spec.host_network == Some(true) {
        let ports = spec
            .containers
            .iter_mut()
            .chain(spec.init_containers.iter_mut().flatten())
            .filter_map(|c| c.ports.as_mut())
            .flatten();
        for p in ports {
            if p.host_port.is_none_or(|h| h == 0) {
                p.host_port = Some(p.container_port);
            }
        }
    }
}

/// Apply K8s defaults to a PodTemplateSpec (used by workload resources).
/// This is called for DaemonSet, Deployment, StatefulSet, ReplicaSet, Job, CronJob.
pub fn apply_pod_template_defaults(
    template: &mut kubernetes_rs_common::resources::PodTemplateSpec,
) {
    if let Some(metadata) = template.metadata.as_mut() {
        kubernetes_rs_common::defaults::drop_init_container_annotations(metadata);
    }
    apply_pod_spec_defaults(&mut template.spec);
}

/// Apply DaemonSet-specific defaults.
/// Matches SetDefaults_DaemonSet from pkg/apis/apps/v1/defaults.go
pub fn apply_daemonset_defaults(ds: &mut kubernetes_rs_common::resources::DaemonSet) {
    if ds.spec.update_strategy.is_none() {
        ds.spec.update_strategy = Some(DaemonSetUpdateStrategy {
            strategy_type: Some("RollingUpdate".to_string()),
            rolling_update: Some(RollingUpdateDaemonSet {
                max_unavailable: Some(IntOrString::Int(1)),
                max_surge: Some(IntOrString::Int(0)),
            }),
        });
    } else if let Some(ref mut strategy) = ds.spec.update_strategy {
        if strategy.strategy_type.is_none() {
            strategy.strategy_type = Some("RollingUpdate".to_string());
        }
        if strategy.strategy_type.as_deref() == Some("RollingUpdate") {
            if strategy.rolling_update.is_none() {
                strategy.rolling_update = Some(RollingUpdateDaemonSet {
                    max_unavailable: Some(IntOrString::Int(1)),
                    max_surge: Some(IntOrString::Int(0)),
                });
            } else if let Some(ref mut ru) = strategy.rolling_update {
                if ru.max_unavailable.is_none() {
                    ru.max_unavailable = Some(IntOrString::Int(1));
                }
                if ru.max_surge.is_none() {
                    ru.max_surge = Some(IntOrString::Int(0));
                }
            }
        }
    }
    if ds.spec.revision_history_limit.is_none() {
        ds.spec.revision_history_limit = Some(10);
    }
    apply_pod_template_defaults(&mut ds.spec.template);
}

/// Apply Deployment-specific defaults.
/// Matches SetDefaults_Deployment from pkg/apis/apps/v1/defaults.go
pub fn apply_deployment_defaults(deploy: &mut kubernetes_rs_common::resources::Deployment) {
    if deploy.spec.replicas.is_none() {
        deploy.spec.replicas = Some(1);
    }
    if deploy.spec.strategy.is_none() {
        deploy.spec.strategy = Some(DeploymentStrategy {
            strategy_type: "RollingUpdate".to_string(),
            rolling_update: Some(RollingUpdateDeployment {
                max_unavailable: Some(IntOrString::String("25%".to_string())),
                max_surge: Some(IntOrString::String("25%".to_string())),
            }),
        });
    } else if let Some(ref mut strategy) = deploy.spec.strategy {
        if strategy.strategy_type.is_empty() {
            strategy.strategy_type = "RollingUpdate".to_string();
        }
        if strategy.strategy_type == "RollingUpdate" {
            if strategy.rolling_update.is_none() {
                strategy.rolling_update = Some(RollingUpdateDeployment {
                    max_unavailable: Some(IntOrString::String("25%".to_string())),
                    max_surge: Some(IntOrString::String("25%".to_string())),
                });
            } else if let Some(ref mut ru) = strategy.rolling_update {
                if ru.max_unavailable.is_none() {
                    ru.max_unavailable = Some(IntOrString::String("25%".to_string()));
                }
                if ru.max_surge.is_none() {
                    ru.max_surge = Some(IntOrString::String("25%".to_string()));
                }
            }
        }
    }
    if deploy.spec.revision_history_limit.is_none() {
        deploy.spec.revision_history_limit = Some(10);
    }
    if deploy.spec.progress_deadline_seconds.is_none() {
        deploy.spec.progress_deadline_seconds = Some(600);
    }
    apply_pod_template_defaults(&mut deploy.spec.template);
}

/// Apply StatefulSet-specific defaults.
/// Matches SetDefaults_StatefulSet from pkg/apis/apps/v1/defaults.go
pub fn apply_statefulset_defaults(ss: &mut kubernetes_rs_common::resources::StatefulSet) {
    // SetObjectDefaults_StatefulSet: SetDefaults_PersistentVolumeClaim(Spec)
    // on every volumeClaimTemplate.
    for pvc in ss.spec.volume_claim_templates.iter_mut().flatten() {
        apply_pvc_defaults(pvc);
    }
    if ss.spec.pod_management_policy.is_none() {
        ss.spec.pod_management_policy = Some("OrderedReady".to_string());
    }
    if ss.spec.update_strategy.is_none() {
        ss.spec.update_strategy = Some(StatefulSetUpdateStrategy {
            strategy_type: Some("RollingUpdate".to_string()),
            rolling_update: Some(RollingUpdateStatefulSetStrategy {
                partition: Some(0),
                max_unavailable: None,
            }),
        });
    } else if let Some(ref mut strategy) = ss.spec.update_strategy {
        if strategy.strategy_type.is_none() {
            strategy.strategy_type = Some("RollingUpdate".to_string());
        }
        if strategy.strategy_type.as_deref() == Some("RollingUpdate") {
            if strategy.rolling_update.is_none() {
                strategy.rolling_update = Some(RollingUpdateStatefulSetStrategy {
                    partition: Some(0),
                    max_unavailable: None,
                });
            } else if let Some(ref mut ru) = strategy.rolling_update {
                if ru.partition.is_none() {
                    ru.partition = Some(0);
                }
            }
        }
    }
    if ss.spec.replicas.is_none() {
        ss.spec.replicas = Some(1);
    }
    if ss.spec.revision_history_limit.is_none() {
        ss.spec.revision_history_limit = Some(10);
    }
    // SetDefaults_StatefulSet: persistentVolumeClaimRetentionPolicy defaults to
    // a struct with whenDeleted=Retain and whenScaled=Retain.
    {
        use kubernetes_rs_common::resources::workloads::StatefulSetPersistentVolumeClaimRetentionPolicy;
        let policy = ss
            .spec
            .persistent_volume_claim_retention_policy
            .get_or_insert(StatefulSetPersistentVolumeClaimRetentionPolicy {
                when_deleted: None,
                when_scaled: None,
            });
        if policy.when_deleted.as_deref().unwrap_or("").is_empty() {
            policy.when_deleted = Some("Retain".to_string());
        }
        if policy.when_scaled.as_deref().unwrap_or("").is_empty() {
            policy.when_scaled = Some("Retain".to_string());
        }
    }
    apply_pod_template_defaults(&mut ss.spec.template);
}

/// Apply ReplicaSet-specific defaults.
/// Matches SetDefaults_ReplicaSet from pkg/apis/apps/v1/defaults.go
pub fn apply_replicaset_defaults(rs: &mut kubernetes_rs_common::resources::ReplicaSet) {
    // ReplicaSet.spec.replicas defaults via serde `default = "default_one_replica"`,
    // so no need to set here. Apply pod template defaults.
    apply_pod_template_defaults(&mut rs.spec.template);
}

/// Apply Job-specific defaults.
/// Matches SetDefaults_Job from pkg/apis/batch/v1/defaults.go
pub fn apply_job_defaults(job: &mut kubernetes_rs_common::resources::Job) {
    apply_job_defaults_to_spec(&mut job.spec);

    // `SetDefaults_Job` (pkg/apis/batch/v1/defaults.go:51-54):
    //   labels := obj.Spec.Template.Labels
    //   if labels != nil && len(obj.Labels) == 0 { obj.Labels = labels }
    // Upstream assigns the SAME map (the conversion to the internal type keeps
    // it, zz_generated.conversion.go `out.ObjectMeta = in.ObjectMeta`), so
    // `generateSelector` later writes into both. A non-nil but empty template
    // map counts. We copy and record the alias. Defaulting only ever sets the
    // marker; what clears it is a JSON round trip (a mutating webhook or
    // MutatingAdmissionPolicy patch), where upstream also rebuilds the objects
    // into fresh maps (webhook/mutating/dispatcher.go:381-390,
    // policy/mutating/dispatcher.go:260-274) and `Default` then finds the labels
    // already set and does not re-alias. The marker is the "alias is intact"
    // state: typed and in-process since `SetDefaults_Job`.
    if job.metadata.labels.as_ref().is_none_or(|l| l.is_empty()) {
        if let Some(labels) = job
            .spec
            .template
            .metadata
            .as_ref()
            .and_then(|m| m.labels.as_ref())
        {
            job.metadata.labels = Some(labels.clone());
            job.template_labels_alias = true;
        }
    }
}

/// Apply CronJob-specific defaults.
/// Matches SetDefaults_CronJob from pkg/apis/batch/v1/defaults.go
pub fn apply_cronjob_defaults(cj: &mut kubernetes_rs_common::resources::CronJob) {
    if is_unset_or_empty(&cj.spec.concurrency_policy) {
        cj.spec.concurrency_policy = Some("Allow".to_string());
    }
    if cj.spec.suspend.is_none() {
        cj.spec.suspend = Some(false);
    }
    if cj.spec.successful_jobs_history_limit.is_none() {
        cj.spec.successful_jobs_history_limit = Some(3);
    }
    if cj.spec.failed_jobs_history_limit.is_none() {
        cj.spec.failed_jobs_history_limit = Some(1);
    }
    // `SetObjectDefaults_CronJob` (batch/v1 zz_generated.defaults.go:42-): the
    // jobTemplate gets only the pod-template defaults and the podFailurePolicy
    // pattern status. `SetDefaults_Job` does NOT run on a JobTemplateSpec.
    let jt = &mut cj.spec.job_template.spec;
    default_pod_failure_policy_status(jt);
    apply_pod_template_defaults(&mut jt.template);
}

/// `SetDefaults_PodFailurePolicyOnPodConditionsPattern` (batch/v1
/// defaults.go:91-95): status defaults to `True`.
fn default_pod_failure_policy_status(spec: &mut kubernetes_rs_common::resources::JobSpec) {
    for rule in spec
        .pod_failure_policy
        .iter_mut()
        .flat_map(|p| p.rules.iter_mut().flatten())
    {
        for pat in rule.on_pod_conditions.iter_mut().flatten() {
            if pat.status.as_deref().is_none_or(str::is_empty) {
                pat.status = Some("True".to_string());
            }
        }
    }
}

/// Apply Job spec defaults (without the Job-level wrapper)
fn apply_job_defaults_to_spec(spec: &mut kubernetes_rs_common::resources::JobSpec) {
    if spec.completions.is_none() && spec.parallelism.is_none() {
        spec.completions = Some(1);
        spec.parallelism = Some(1);
    }
    if spec.parallelism.is_none() {
        spec.parallelism = Some(1);
    }
    if spec.backoff_limit.is_none() {
        // Upstream SetDefaults_Job: when backoffLimitPerIndex is set, the
        // overall backoffLimit defaults to MaxInt32 (per-index limits govern
        // instead); otherwise it defaults to 6.
        spec.backoff_limit = Some(if spec.backoff_limit_per_index.is_some() {
            i32::MAX
        } else {
            6
        });
    }
    if spec.completion_mode.is_none() {
        spec.completion_mode = Some("NonIndexed".to_string());
    }
    if spec.suspend.is_none() {
        spec.suspend = Some(false);
    }
    // Upstream SetDefaults_Job: manualSelector defaults to false.
    if spec.manual_selector.is_none() {
        spec.manual_selector = Some(false);
    }
    // Upstream SetDefaults_Job (JobPodReplacementPolicy, GA in 1.35):
    // podReplacementPolicy defaults to Failed when a podFailurePolicy is set,
    // otherwise TerminatingOrFailed.
    if spec.pod_replacement_policy.is_none() {
        spec.pod_replacement_policy = Some(if spec.pod_failure_policy.is_some() {
            "Failed".to_string()
        } else {
            "TerminatingOrFailed".to_string()
        });
    }
    default_pod_failure_policy_status(spec);
    apply_pod_template_defaults(&mut spec.template);
}

/// Apply SetDefaults_PersistentVolumeClaimSpec: `volumeMode` defaults to
/// `Filesystem` when unset. Upstream runs this on both create and update, so
/// callers must default on the update path too — otherwise the merged
/// volumeMode-immutability check would compare a defaulted old value against a
/// nil new value and falsely reject an update that omits volumeMode.
/// K8s ref: pkg/apis/core/v1/defaults.go SetDefaults_PersistentVolumeClaimSpec.
pub fn apply_pvc_spec_defaults(
    spec: &mut kubernetes_rs_common::resources::volume::PersistentVolumeClaimSpec,
) {
    if spec.volume_mode.is_none() {
        spec.volume_mode =
            Some(kubernetes_rs_common::resources::volume::PersistentVolumeMode::Filesystem);
    }
}

/// `SetDefaults_PersistentVolumeClaim` (`status.phase` defaults to `Pending`),
/// `SetDefaults_PersistentVolumeClaimSpec`, and the ResourceList rounding of
/// `SetObjectDefaults_PersistentVolumeClaim` (zz_generated.defaults.go:184-191).
/// Status is a struct upstream, so it is always there to default.
pub fn apply_pvc_defaults(
    pvc: &mut kubernetes_rs_common::resources::volume::PersistentVolumeClaim,
) {
    apply_pvc_spec_defaults(&mut pvc.spec);
    default_resource_list(&mut pvc.spec.resources.limits);
    default_resource_list(&mut pvc.spec.resources.requests);
    let status = pvc.status.get_or_insert_with(Default::default);
    default_resource_list(&mut status.capacity);
    default_resource_list(&mut status.allocated_resources);
}

/// `SetDefaults_LimitRangeItem` (pkg/apis/core/v1/defaults.go:360-390), for
/// every item. Only `Container` items are defaulted: a missing default limit
/// comes from `max`, a missing default request from the default limit, and
/// then from `min`.
pub fn apply_limit_range_defaults(lr: &mut kubernetes_rs_common::resources::LimitRange) {
    for item in &mut lr.spec.limits {
        if item.item_type == "Container" {
            apply_limit_range_container_defaults(item);
        }
        // SetObjectDefaults_LimitRange (zz_generated.defaults.go:90-100):
        // the ResourceList rounding runs for every item, after
        // SetDefaults_LimitRangeItem.
        default_resource_list(&mut item.max);
        default_resource_list(&mut item.min);
        default_resource_list(&mut item.default);
        default_resource_list(&mut item.default_request);
        default_resource_list(&mut item.max_limit_request_ratio);
    }
}

fn apply_limit_range_container_defaults(
    item: &mut kubernetes_rs_common::resources::LimitRangeItem,
) {
    {
        let default = item.default.get_or_insert_with(Default::default);
        for (key, value) in item.max.iter().flatten() {
            default.entry(key.clone()).or_insert_with(|| value.clone());
        }
        let default_request = item.default_request.get_or_insert_with(Default::default);
        for (key, value) in default.iter() {
            default_request
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
        for (key, value) in item.min.iter().flatten() {
            default_request
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
        // `json:"default,omitempty"`: an empty map is not serialized.
        if item.default_request.as_ref().is_some_and(|m| m.is_empty()) {
            item.default_request = None;
        }
        if item.default.as_ref().is_some_and(|m| m.is_empty()) {
            item.default = None;
        }
    }
}

/// `SetDefaults_ReplicationController` (pkg/apis/core/v1/defaults.go:50-65),
/// the declarative `replicas` default of 1, and the pod template's defaults.
/// An absent selector and absent labels come from the template's labels.
pub fn apply_replicationcontroller_defaults(
    rc: &mut kubernetes_rs_common::resources::ReplicationController,
) {
    if rc.spec.replicas.is_none() {
        rc.spec.replicas = Some(1);
    }
    // `if obj.Spec.Template != nil { labels = obj.Spec.Template.Labels }`
    // (SetDefaults_ReplicationController, core/v1/defaults.go:50-54).
    let template_labels = rc
        .spec
        .template
        .as_ref()
        .and_then(|t| t.metadata.as_ref())
        .and_then(|m| m.labels.clone());
    if let Some(labels) = template_labels {
        if rc.spec.selector.as_ref().is_none_or(|s| s.is_empty()) {
            rc.spec.selector = Some(labels.clone());
        }
        if rc.metadata.labels.as_ref().is_none_or(|l| l.is_empty()) {
            rc.metadata.labels = Some(labels);
        }
    }
    if let Some(template) = rc.spec.template.as_mut() {
        apply_pod_template_defaults(template);
    }
}

/// `v1.DefaultClientIPServiceAffinitySeconds` (api/core/v1/types.go).
const DEFAULT_CLIENT_IP_SERVICE_AFFINITY_SECONDS: i32 = 10800;

/// `SetDefaults_Service` (pkg/apis/core/v1/defaults.go:106-162).
pub fn apply_service_defaults(svc: &mut kubernetes_rs_common::resources::Service) {
    use kubernetes_rs_common::resources::{
        ClientIPConfig, ServiceExternalTrafficPolicy, ServiceInternalTrafficPolicy, ServiceType,
        SessionAffinityConfig,
    };
    let spec = &mut svc.spec;
    if spec.session_affinity.as_deref().unwrap_or("").is_empty() {
        spec.session_affinity = Some("None".to_string());
    }
    if spec.session_affinity.as_deref() == Some("None") {
        spec.session_affinity_config = None;
    }
    if spec.session_affinity.as_deref() == Some("ClientIP") {
        let has_timeout = spec
            .session_affinity_config
            .as_ref()
            .and_then(|c| c.client_ip.as_ref())
            .is_some_and(|c| c.timeout_seconds.is_some());
        if !has_timeout {
            spec.session_affinity_config = Some(SessionAffinityConfig {
                client_ip: Some(ClientIPConfig {
                    timeout_seconds: Some(DEFAULT_CLIENT_IP_SERVICE_AFFINITY_SECONDS),
                }),
            });
        }
    }
    if spec.service_type.is_none() {
        spec.service_type = Some(ServiceType::ClusterIP);
    }
    for sp in &mut spec.ports {
        if sp.protocol.is_empty() {
            sp.protocol = "TCP".to_string();
        }
        let unset = match &sp.target_port {
            None => true,
            Some(IntOrString::Int(0)) => true,
            Some(IntOrString::String(s)) => s.is_empty(),
            _ => false,
        };
        if unset {
            sp.target_port = Some(IntOrString::Int(i32::from(sp.port)));
        }
    }
    if kubernetes_rs_validation::service::externally_accessible(svc)
        && svc.spec.external_traffic_policy.is_none()
    {
        svc.spec.external_traffic_policy = Some(ServiceExternalTrafficPolicy::Cluster);
    }
    let spec = &mut svc.spec;
    if spec.internal_traffic_policy.is_none()
        && matches!(
            spec.service_type,
            Some(ServiceType::NodePort | ServiceType::LoadBalancer | ServiceType::ClusterIP)
        )
    {
        spec.internal_traffic_policy = Some(ServiceInternalTrafficPolicy::Cluster);
    }
    if matches!(spec.service_type, Some(ServiceType::LoadBalancer)) {
        if spec.allocate_load_balancer_node_ports.is_none() {
            spec.allocate_load_balancer_node_ports = Some(true);
        }
        let ingress = svc
            .status
            .as_mut()
            .and_then(|s| s.load_balancer.as_mut())
            .map(|lb| lb.ingress.iter_mut());
        for ing in ingress.into_iter().flatten() {
            if ing.ip.as_deref().is_some_and(|ip| !ip.is_empty()) && ing.ip_mode.is_none() {
                ing.ip_mode = Some("VIP".to_string());
            }
        }
    }
}

#[cfg(test)]
mod resource_list_tests {
    /// `dropInitContainerAnnotations` (pkg/apis/core/v1/conversion.go:517-548)
    /// runs for `PodTemplateSpec` in both conversion directions (:232-254).
    #[test]
    fn pod_template_drops_legacy_init_container_annotations() {
        let mut template: kubernetes_rs_common::resources::PodTemplateSpec =
            serde_json::from_value(serde_json::json!({
                "metadata": {"annotations": {
                    "pod.beta.kubernetes.io/init-containers": "[]",
                    "pod.alpha.kubernetes.io/init-containers": "[]",
                    "pod.beta.kubernetes.io/init-container-statuses": "[]",
                    "pod.alpha.kubernetes.io/init-container-statuses": "[]",
                    "keep": "me"
                }},
                "spec": {"containers": []}
            }))
            .unwrap();
        super::apply_pod_template_defaults(&mut template);
        let annotations = template.metadata.unwrap().annotations.unwrap();
        assert_eq!(annotations.keys().collect::<Vec<_>>(), ["keep"]);
    }

    use super::*;
    use std::collections::HashMap;

    fn rl(pairs: &[(&str, &str)]) -> Option<HashMap<String, String>> {
        Some(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    /// Container statuses, the pod status resources and the ephemeral claim
    /// template are rounded too (zz_generated.defaults.go:293-294, 525-552).
    #[test]
    fn pod_status_and_ephemeral_claim_resources_round_up_to_milli() {
        let mut pod: kubernetes_rs_common::resources::Pod =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p"},
                "spec": {"containers": [], "volumes": [{"name": "v", "ephemeral": {
                    "volumeClaimTemplate": {"spec": {"accessModes": ["ReadWriteOnce"],
                        "resources": {"requests": {"storage": "0.0001"}}}}}}]},
                "status": {
                    "allocatedResources": {"cpu": "0.0001"},
                    "resources": {"limits": {"cpu": "0.0001"}},
                    "containerStatuses": [{"name": "c", "image": "i", "imageID": "",
                        "ready": false, "restartCount": 0,
                        "allocatedResources": {"cpu": "0.0001"},
                        "resources": {"requests": {"cpu": "0.0001"}}}]}
            }))
            .unwrap();
        apply_pod_spec_defaults(pod.spec.as_mut().unwrap());
        apply_pod_status_resource_defaults(pod.status.as_mut().unwrap());
        let v = serde_json::to_value(&pod).unwrap();
        for path in [
            "/spec/volumes/0/ephemeral/volumeClaimTemplate/spec/resources/requests/storage",
            "/status/allocatedResources/cpu",
            "/status/resources/limits/cpu",
            "/status/containerStatuses/0/allocatedResources/cpu",
            "/status/containerStatuses/0/resources/requests/cpu",
        ] {
            assert_eq!(v.pointer(path).unwrap(), "1m", "{path}");
        }
    }

    /// `SetDefaults_ResourceList` rounds up to milli scale (defaults.go:39-48).
    #[test]
    fn resource_list_rounds_up_to_milli() {
        let mut l = rl(&[
            ("cpu", "0.0001"),
            ("memory", "1.5Gi"),
            ("a", "100m"),
            ("b", "2"),
            ("c", "1.0005"),
        ]);
        default_resource_list(&mut l);
        let l = l.unwrap();
        assert_eq!(l["cpu"], "1m");
        assert_eq!(l["a"], "100m");
        assert_eq!(l["b"], "2");
        assert_eq!(l["c"], "1001m");
        // No rounding needed: upstream RoundUp keeps the cached string.
        assert_eq!(l["memory"], "1.5Gi");
    }

    /// Generated `SetObjectDefaults_Pod`: `fileKeyRef.optional` defaults to
    /// false and fieldRef.apiVersion to v1, on ephemeral containers too.
    #[test]
    fn ephemeral_container_env_defaults() {
        let mut ec: kubernetes_rs_common::resources::pod::EphemeralContainer =
            serde_json::from_value(serde_json::json!({
                "name": "d", "image": "i",
                "env": [
                    {"name": "A", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
                    {"name": "B", "valueFrom": {"fileKeyRef": {"volumeName": "v", "path": "p", "key": "k"}}}
                ],
                "resources": {"limits": {"cpu": "0.0001"}}
            }))
            .unwrap();
        apply_ephemeral_container_defaults(&mut ec);
        let env = ec.env.unwrap();
        let src = |i: usize| env[i].value_from.as_ref().unwrap();
        assert_eq!(
            src(0).field_ref.as_ref().unwrap().api_version.as_deref(),
            Some("v1")
        );
        assert_eq!(src(1).file_key_ref.as_ref().unwrap().optional, Some(false));
        assert_eq!(ec.resources.unwrap().limits.unwrap()["cpu"], "1m");
    }
}
