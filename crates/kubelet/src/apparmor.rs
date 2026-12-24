//! The AppArmor admit handler (`lifecycle.NewAppArmorAdmitHandler`,
//! pkg/kubelet/lifecycle/handlers.go:188-215) and the validator behind it
//! (pkg/security/apparmor/validate.go, helpers.go).

use std::path::Path;

use kubernetes_rs_common::resources::pod::AppArmorProfile;
use kubernetes_rs_common::resources::{Pod, SecurityContext};
use kubernetes_rs_common::types::Phase;

/// `AppArmorNotAdmittedReason` (handlers.go:48).
pub const NOT_ADMITTED_REASON: &str = "AppArmor";

/// `v1.DeprecatedAppArmorBetaContainerAnnotationKeyPrefix`.
const ANNOTATION_PREFIX: &str = "container.apparmor.security.beta.kubernetes.io/";
const ANNOTATION_UNCONFINED: &str = "unconfined";

/// `validateHost` (validate.go:96-108) with libcontainer's `IsEnabled`, read
/// once at kubelet start. `sys` is `/sys`.
pub fn validate_host(sys: &Path) -> Result<(), String> {
    let enabled = sys.join("kernel/security/apparmor").exists()
        && std::fs::read(sys.join("module/apparmor/parameters/enabled"))
            .is_ok_and(|b| b.len() > 1 && b[0] == b'Y');
    if enabled {
        Ok(())
    } else {
        Err("AppArmor is not enabled on the host".to_string())
    }
}

/// `appArmorAdmitHandler.Admit`: only a pending pod is checked. The error is
/// the rejection message.
pub fn admit(pod: &Pod, host: &Result<(), String>) -> Result<(), String> {
    let phase = pod.status.as_ref().and_then(|s| s.phase.as_ref());
    if phase != Some(&Phase::Pending) {
        return Ok(());
    }
    validate(pod, host).map_err(|e| format!("Cannot enforce AppArmor: {e}"))
}

/// `validator.Validate` (validate.go:52-80).
fn validate(pod: &Pod, host: &Result<(), String>) -> Result<(), String> {
    if !is_required(pod) {
        return Ok(());
    }
    host.clone()?;
    for (name, security_context) in containers(pod) {
        let empty_localhost = profile(pod, name, security_context).is_some_and(|p| {
            p.type_ == "Localhost"
                && p.localhost_profile
                    .as_deref()
                    .is_none_or(|n| n.trim().is_empty())
        });
        if empty_localhost {
            return Err(format!(
                "invalid empty AppArmor profile name for container {name:?}"
            ));
        }
    }
    Ok(())
}

/// `podutil.AllContainers`: the name and security context of each.
fn containers(pod: &Pod) -> impl Iterator<Item = (&str, Option<&SecurityContext>)> {
    let spec = pod.spec.as_ref();
    let init = spec.and_then(|s| s.init_containers.as_deref());
    let app = spec.map(|s| s.containers.as_slice());
    let ephemeral = spec.and_then(|s| s.ephemeral_containers.as_deref());
    init.into_iter()
        .chain(app)
        .flatten()
        .map(|c| (c.name.as_str(), c.security_context.as_ref()))
        .chain(
            ephemeral
                .into_iter()
                .flatten()
                .map(|c| (c.name.as_str(), c.security_context.as_ref())),
        )
}

fn pod_profile(pod: &Pod) -> Option<&AppArmorProfile> {
    pod.spec
        .as_ref()?
        .security_context
        .as_ref()?
        .app_armor_profile
        .as_ref()
}

/// `isRequired` (helpers.go:28-55): any profile that is not unconfined.
/// Upstream decides by whichever AppArmor annotation its map iteration meets
/// first; here any confining one counts, so the answer does not vary.
fn is_required(pod: &Pod) -> bool {
    let confined = |p: &AppArmorProfile| p.type_ != "Unconfined";
    pod_profile(pod).is_some_and(confined)
        || containers(pod)
            .filter_map(|(_, sc)| sc?.app_armor_profile.as_ref())
            .any(confined)
        || pod
            .metadata
            .annotations
            .iter()
            .flatten()
            .any(|(k, v)| k.starts_with(ANNOTATION_PREFIX) && v != ANNOTATION_UNCONFINED)
}

/// `GetProfile` (helpers.go:58-77): the container's field, then its deprecated
/// annotation (static pods), then the pod's field.
fn profile(
    pod: &Pod,
    name: &str,
    security_context: Option<&SecurityContext>,
) -> Option<AppArmorProfile> {
    security_context
        .and_then(|sc| sc.app_armor_profile.clone())
        .or_else(|| annotation_profile(pod, name))
        .or_else(|| pod_profile(pod).cloned())
}

/// `getProfileFromPodAnnotations` (helpers.go:81-107).
fn annotation_profile(pod: &Pod, name: &str) -> Option<AppArmorProfile> {
    let value = pod
        .metadata
        .annotations
        .as_ref()?
        .get(&format!("{ANNOTATION_PREFIX}{name}"))?;
    let (type_, localhost_profile) = match value.as_str() {
        "runtime/default" => ("RuntimeDefault", None),
        ANNOTATION_UNCONFINED => ("Unconfined", None),
        other => (
            "Localhost",
            Some(other.strip_prefix("localhost/")?.to_string()),
        ),
    };
    Some(AppArmorProfile {
        type_: type_.to_string(),
        localhost_profile,
    })
}
