//! `validatePodHostName` and `validateLinux`.
//!
//! Port of `pkg/apis/core/validation/validation.go` `validatePodHostName`
//! (:3999-4025) and `validateLinux` (:4842-4857), release-1.35. The Windows
//! branch (`validateWindows`) is out of scope.

use crate::field::{Error, ErrorList, Path};
use crate::metav1::is_dns1123_subdomain;
use kubernetes_rs_resources::pod::PodSpec;

/// `validatePodHostName`: `spec.hostnameOverride` checks.
pub fn validate_pod_host_name(spec: &PodSpec, fld_path: &Path) -> ErrorList {
    let mut errs = Vec::new();
    let Some(hostname) = spec.hostname_override.as_deref() else {
        return errs;
    };
    let path = fld_path.child("hostnameOverride");

    // If SetHostnameAsFQDN is true, HostnameOverride must not be set.
    if spec.set_hostname_as_fqdn == Some(true) {
        errs.push(Error::forbidden(
            &path,
            "may not be specified when setHostnameAsFQDN is true",
        ));
    }
    // If HostNetwork is true, HostnameOverride must not be set.
    if spec.host_network == Some(true) {
        errs.push(Error::forbidden(
            &path,
            "may not be specified when hostNetwork is true",
        ));
    }
    if hostname.len() > 64 {
        errs.push(Error::too_long(&path, 64));
    }
    // `ValidateDNS1123Subdomain` (validation.go:185-191).
    for msg in is_dns1123_subdomain(hostname) {
        errs.push(
            Error::invalid(&path, hostname.to_string(), msg).with_origin("format=k8s-long-name"),
        );
    }
    errs
}

/// `validateLinux`: Windows options are forbidden on a Linux pod, on the pod
/// and on every container (init, regular, ephemeral, in
/// `VisitContainersWithPath` order, pkg/apis/core/pods/helpers.go:35).
pub fn validate_linux(spec: &PodSpec, fld_path: &Path) -> ErrorList {
    const DETAIL: &str = "windows options cannot be set for a linux pod";
    let mut errs = Vec::new();
    if spec
        .security_context
        .as_ref()
        .is_some_and(|sc| sc.windows_options.is_some())
    {
        errs.push(Error::forbidden(
            &fld_path.child("securityContext").child("windowsOptions"),
            DETAIL,
        ));
    }
    let mut check = |path: Path, sc: Option<&kubernetes_rs_resources::pod::SecurityContext>| {
        if sc.is_some_and(|sc| sc.windows_options.is_some()) {
            errs.push(Error::forbidden(
                &path.child("securityContext").child("windowsOptions"),
                DETAIL,
            ));
        }
    };
    for (i, c) in spec.init_containers.iter().flatten().enumerate() {
        check(
            fld_path.child("initContainers").index(i),
            c.security_context.as_ref(),
        );
    }
    for (i, c) in spec.containers.iter().enumerate() {
        check(
            fld_path.child("containers").index(i),
            c.security_context.as_ref(),
        );
    }
    for (i, c) in spec.ephemeral_containers.iter().flatten().enumerate() {
        check(
            fld_path.child("ephemeralContainers").index(i),
            c.security_context.as_ref(),
        );
    }
    errs
}

/// `validateWindows` (`pkg/apis/core/validation/validation.go:4858-4950`):
/// Linux-only security fields are forbidden on a Windows pod, on the pod and on
/// every container in `VisitContainersWithPath` order. Upstream's internal
/// `PodSecurityContext` is never nil after v1 conversion
/// (`pkg/apis/core/v1/conversion.go:362-369`) and also carries `hostPID`,
/// `hostIPC`, `shareProcessNamespace` and `hostUsers`, so those are checked
/// regardless of `spec.securityContext`.
pub fn validate_windows(spec: &PodSpec, fld_path: &Path) -> ErrorList {
    const DETAIL: &str = "cannot be set for a windows pod";
    let mut errs = Vec::new();
    let sc_path = fld_path.child("securityContext");
    let mut forbid = |p: Path| errs.push(Error::forbidden(&p, DETAIL));
    let sc = spec.security_context.as_ref();
    if sc.is_some_and(|s| s.app_armor_profile.is_some()) {
        forbid(sc_path.child("appArmorProfile"));
    }
    if sc.is_some_and(|s| s.se_linux_options.is_some()) {
        forbid(sc_path.child("seLinuxOptions"));
    }
    if spec.host_users.is_some() {
        forbid(fld_path.child("hostUsers"));
    }
    if spec.host_pid == Some(true) {
        forbid(fld_path.child("hostPID"));
    }
    if spec.host_ipc == Some(true) {
        forbid(fld_path.child("hostIPC"));
    }
    if sc.is_some_and(|s| s.seccomp_profile.is_some()) {
        forbid(sc_path.child("seccompProfile"));
    }
    if sc.is_some_and(|s| s.fs_group.is_some()) {
        forbid(sc_path.child("fsGroup"));
    }
    if sc.is_some_and(|s| s.fs_group_change_policy.is_some()) {
        forbid(sc_path.child("fsGroupChangePolicy"));
    }
    if sc.is_some_and(|s| s.sysctls.as_ref().is_some_and(|v| !v.is_empty())) {
        forbid(sc_path.child("sysctls"));
    }
    if spec.share_process_namespace.is_some() {
        forbid(fld_path.child("shareProcessNamespace"));
    }
    if sc.is_some_and(|s| s.run_as_user.is_some()) {
        forbid(sc_path.child("runAsUser"));
    }
    if sc.is_some_and(|s| s.run_as_group.is_some()) {
        forbid(sc_path.child("runAsGroup"));
    }
    if sc.is_some_and(|s| s.supplemental_groups.is_some()) {
        forbid(sc_path.child("supplementalGroups"));
    }
    if sc.is_some_and(|s| s.supplemental_groups_policy.is_some()) {
        forbid(sc_path.child("supplementalGroupsPolicy"));
    }
    if sc.is_some_and(|s| s.se_linux_change_policy.is_some()) {
        forbid(sc_path.child("seLinuxChangePolicy"));
    }

    let mut check = |path: Path, sc: Option<&kubernetes_rs_resources::pod::SecurityContext>| {
        let Some(sc) = sc else { return };
        let p = path.child("securityContext");
        let mut f = |c: &str| errs.push(Error::forbidden(&p.child(c), DETAIL));
        if sc.app_armor_profile.is_some() {
            f("appArmorProfile");
        }
        if sc.se_linux_options.is_some() {
            f("seLinuxOptions");
        }
        if sc.seccomp_profile.is_some() {
            f("seccompProfile");
        }
        if sc.capabilities.is_some() {
            f("capabilities");
        }
        if sc.read_only_root_filesystem.is_some() {
            f("readOnlyRootFilesystem");
        }
        if sc.privileged.is_some() {
            f("privileged");
        }
        if sc.allow_privilege_escalation.is_some() {
            f("allowPrivilegeEscalation");
        }
        if sc.proc_mount.is_some() {
            f("procMount");
        }
        if sc.run_as_user.is_some() {
            f("runAsUser");
        }
        if sc.run_as_group.is_some() {
            f("runAsGroup");
        }
    };
    for (i, c) in spec.init_containers.iter().flatten().enumerate() {
        check(
            fld_path.child("initContainers").index(i),
            c.security_context.as_ref(),
        );
    }
    for (i, c) in spec.containers.iter().enumerate() {
        check(
            fld_path.child("containers").index(i),
            c.security_context.as_ref(),
        );
    }
    for (i, c) in spec.ephemeral_containers.iter().flatten().enumerate() {
        check(
            fld_path.child("ephemeralContainers").index(i),
            c.security_context.as_ref(),
        );
    }
    errs
}
