//! Pure cgroup-name helpers: the internal `CgroupName` identifier and its
//! cgroupfs / systemd driver spellings, plus the QoS and pod cgroup names.
//!
//! Ported from `pkg/kubelet/cm/cgroup_manager_linux.go` (`CgroupName`,
//! `NewCgroupName`, `ToSystemd`, `ToCgroupfs`, `ParseSystemdToCgroupName`,
//! `ParseCgroupfsToCgroupName`, `getCPUWeight`), `cgroup_v2_manager_linux.go`
//! (`cpuWeightToCPUShares`), `helpers_linux.go` (`GetPodCgroupNameSuffix`,
//! `NodeAllocatableRoot`), `qos_container_manager_linux.go` (`Start`: QoS
//! class cgroup names) and `pod_container_manager_linux.go`
//! (`GetPodContainerName`, `IsPodCgroup`). No cgroup filesystem access.

use kubernetes_rs_common::qos::{get_pod_qos, QoSClass};
use kubernetes_rs_common::resources::Pod;

/// `systemdSuffix` (cgroup_manager_linux.go:41).
const SYSTEMD_SUFFIX: &str = ".slice";
/// `podCgroupNamePrefix` (pod_container_manager_linux.go:37).
const POD_CGROUP_NAME_PREFIX: &str = "pod";
/// `defaultNodeAllocatableCgroupName` (node_container_manager_linux.go:40).
pub const DEFAULT_NODE_ALLOCATABLE_CGROUP_NAME: &str = "kubepods";

/// Internal cgroup identifier: the list of path components, independent of the
/// cgroup driver (`type CgroupName []string`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CgroupName(pub Vec<String>);

impl CgroupName {
    /// `RootCgroupName`.
    pub fn root() -> Self {
        CgroupName(Vec::new())
    }

    /// `NewCgroupName`. Components may not contain `/` or `_` (a `_` is how
    /// systemd names escape `-`, so it must stay reversible); upstream panics,
    /// here the violation is returned as an error.
    pub fn new<S: AsRef<str>>(base: &CgroupName, components: &[S]) -> Result<Self, String> {
        for c in components {
            let c = c.as_ref();
            if c.contains('/') || c.contains('_') {
                return Err(format!(
                    "invalid character in component [{c:?}] of CgroupName"
                ));
            }
        }
        let mut v = base.0.clone();
        v.extend(components.iter().map(|c| c.as_ref().to_string()));
        Ok(CgroupName(v))
    }

    /// `ToSystemd`: e.g. `{kubepods, burstable, pod1234-abcd}` becomes
    /// `/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234_abcd.slice`.
    /// Always expands to the full cgroupfs form.
    ///
    /// Upstream panics when `ExpandSlice` fails
    /// (`cgroup_manager_linux.go:93-95`); a Rust port must not fall back to
    /// `/` (the root cgroup), so the error is returned for the caller to
    /// propagate.
    pub fn to_systemd(&self) -> Result<String, String> {
        if self.0.is_empty() || (self.0.len() == 1 && self.0[0].is_empty()) {
            return Ok("/".to_string());
        }
        let joined = self
            .0
            .iter()
            .map(|p| p.replace('-', "_"))
            .collect::<Vec<_>>()
            .join("-");
        expand_slice(&format!("{joined}{SYSTEMD_SUFFIX}")).map_err(|e| {
            format!(
                "error converting cgroup name [{:?}] to systemd format: {e}",
                self.0
            )
        })
    }

    /// `ToCgroupfs`: `"/" + path.Join(components...)`.
    pub fn to_cgroupfs(&self) -> String {
        format!("/{}", path_join(&self.0))
    }

    /// `ParseSystemdToCgroupName`.
    pub fn parse_systemd(name: &str) -> Self {
        let base = go_path_base(name);
        let base = base.strip_suffix(SYSTEMD_SUFFIX).unwrap_or(base);
        CgroupName(base.split('-').map(|p| p.replace('_', "-")).collect())
    }

    /// `ParseCgroupfsToCgroupName`.
    pub fn parse_cgroupfs(name: &str) -> Self {
        let trimmed = name.strip_prefix('/').unwrap_or(name);
        if trimmed.is_empty() {
            return CgroupName::root();
        }
        CgroupName(trimmed.split('/').map(str::to_string).collect())
    }

    /// `cgroupCommon.Name`: driver-specific literal cgroupfs path.
    pub fn name_for_driver(&self, use_systemd: bool) -> Result<String, String> {
        if use_systemd {
            self.to_systemd()
        } else {
            Ok(self.to_cgroupfs())
        }
    }

    /// `cgroupCommon.CgroupName`: inverse of [`Self::name_for_driver`].
    pub fn from_driver_name(name: &str, use_systemd: bool) -> Self {
        if use_systemd {
            Self::parse_systemd(name)
        } else {
            Self::parse_cgroupfs(name)
        }
    }
}

/// `IsSystemdStyleName`.
pub fn is_systemd_style_name(name: &str) -> bool {
    name.ends_with(SYSTEMD_SUFFIX)
}

/// Go `path.Join`: joins the non-empty elements with `/` and applies
/// [`go_path_clean`] (`path/path.go`, `Join`).
fn path_join(parts: &[String]) -> String {
    let joined = parts
        .iter()
        .filter(|p| !p.is_empty())
        .cloned()
        .collect::<Vec<_>>()
        .join("/");
    // Go: all-empty elements yield "" without cleaning.
    if joined.is_empty() {
        return joined;
    }
    go_path_clean(&joined)
}

/// Go `path.Clean` (`path/path.go`): lexical shortest equivalent path.
/// Collapses `//`, drops `.` and resolves `..`; `..` at the root of a
/// rooted path is dropped, and an empty result is `.`.
pub(crate) fn go_path_clean(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }
    let rooted = path.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for seg in path.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if matches!(out.last(), Some(l) if *l != "..") {
                    out.pop();
                } else if !rooted {
                    out.push("..");
                }
            }
            s => out.push(s),
        }
    }
    let body = out.join("/");
    match (rooted, body.is_empty()) {
        (true, _) => format!("/{body}"),
        (false, true) => ".".to_string(),
        (false, false) => body,
    }
}

/// Go `path.Base` (`path/path.go`): the last element after stripping
/// trailing slashes; `.` for an empty path, `/` for all slashes.
fn go_path_base(path: &str) -> &str {
    if path.is_empty() {
        return ".";
    }
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/";
    }
    trimmed.rsplit('/').next().unwrap_or(trimmed)
}

/// `systemd.ExpandSlice` (opencontainers/cgroups systemd/common.go:61):
/// `test-a-b.slice` -> `/test.slice/test-a.slice/test-a-b.slice`.
fn expand_slice(slice: &str) -> Result<String, String> {
    let bad = || format!("invalid slice name: {slice}");
    let name = slice.strip_suffix(SYSTEMD_SUFFIX).ok_or_else(bad)?;
    if slice.contains('/') {
        return Err(bad());
    }
    if name == "-" {
        return Ok("/".to_string());
    }
    let (mut path, mut prefix) = (String::new(), String::new());
    for component in name.split('-') {
        if component.is_empty() {
            return Err(bad());
        }
        path.push_str(&format!("/{prefix}{component}{SYSTEMD_SUFFIX}"));
        prefix.push_str(component);
        prefix.push('-');
    }
    Ok(path)
}

/// `getCPUWeight`: cgroup v1 shares range [2, 262144] to v2 weight [1, 10000].
pub fn get_cpu_weight(cpu_shares: Option<u64>) -> u64 {
    match cpu_shares {
        None => 0,
        Some(s) if s >= 262_144 => 10_000,
        Some(s) => 1 + ((s - 2) * 9999) / 262_142,
    }
}

/// `cpuWeightToCPUShares`: inverse of [`get_cpu_weight`].
pub fn cpu_weight_to_cpu_shares(cpu_weight: u64) -> u64 {
    ((cpu_weight - 1) * 262_142) / 9999 + 2
}

/// `GetPodCgroupNameSuffix`.
pub fn pod_cgroup_name_suffix(pod_uid: &str) -> String {
    format!("{POD_CGROUP_NAME_PREFIX}{pod_uid}")
}

/// `NodeAllocatableRoot`: literal cgroup path of the node allocatable cgroup.
pub fn node_allocatable_root(
    cgroup_root: &str,
    cgroups_per_qos: bool,
    cgroup_driver: &str,
) -> Result<String, String> {
    let mut root = CgroupName::parse_cgroupfs(cgroup_root);
    if cgroups_per_qos {
        root.0
            .push(DEFAULT_NODE_ALLOCATABLE_CGROUP_NAME.to_string());
    }
    root.name_for_driver(cgroup_driver == "systemd")
}

/// `QOSContainersInfo` (types.go) built as `qosContainerManagerImpl.Start`
/// does: Guaranteed pods live directly under the root, the other classes
/// under `<root>/burstable` and `<root>/besteffort`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QosContainersInfo {
    pub guaranteed: CgroupName,
    pub burstable: CgroupName,
    pub best_effort: CgroupName,
}

impl QosContainersInfo {
    pub fn new(root: &CgroupName) -> Self {
        let child = |n: &str| {
            let mut v = root.clone();
            v.0.push(n.to_string());
            v
        };
        QosContainersInfo {
            guaranteed: root.clone(),
            burstable: child("burstable"),
            best_effort: child("besteffort"),
        }
    }

    fn parent(&self, qos: QoSClass) -> &CgroupName {
        match qos {
            QoSClass::Guaranteed => &self.guaranteed,
            QoSClass::Burstable => &self.burstable,
            QoSClass::BestEffort => &self.best_effort,
        }
    }

    /// `podContainerManagerImpl.GetPodContainerName`: the pod's CgroupName and
    /// its literal cgroupfs form for the given driver.
    pub fn pod_container_name(
        &self,
        pod: &Pod,
        use_systemd: bool,
    ) -> Result<(CgroupName, String), String> {
        let uid = pod.metadata.uid.as_str();
        // `NewCgroupName(parentContainer, podContainer)`
        // (`pod_container_manager_linux.go`): the component is validated, so a
        // `/` or `_` in the pod UID is rejected under either cgroup driver.
        let name = CgroupName::new(
            self.parent(get_pod_qos(pod)),
            &[pod_cgroup_name_suffix(uid)],
        )?;
        let literal = name.name_for_driver(use_systemd)?;
        Ok((name, literal))
    }

    /// `podContainerManagerImpl.IsPodCgroup`: a pod cgroup is a direct child of
    /// a QoS node whose last component starts with `pod`; returns the UID.
    pub fn is_pod_cgroup(&self, cgroupfs: &str, use_systemd: bool) -> Option<String> {
        let name = CgroupName::from_driver_name(cgroupfs, use_systemd);
        let mut base = "";
        for q in [&self.best_effort, &self.burstable, &self.guaranteed] {
            if name.0.len() == q.0.len() + 1 {
                base = &name.0[q.0.len()];
            }
        }
        if base.is_empty() || !base.starts_with(POD_CGROUP_NAME_PREFIX) {
            return None;
        }
        let parts: Vec<&str> = base.split(POD_CGROUP_NAME_PREFIX).collect();
        if parts.len() != 2 {
            return None;
        }
        Some(parts[1].to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(base: &CgroupName, c: &[&str]) -> CgroupName {
        CgroupName::new(base, c).unwrap()
    }

    /// TestNewCgroupName (cgroup_manager_linux_test.go:29): #68416.
    #[test]
    fn new_cgroup_name_does_not_alias_base() {
        let a = CgroupName::parse_cgroupfs("/a/");
        let ab = n(&a, &["b"]);
        assert_eq!(ab.0, ["a", "", "b"]);
        let abc = n(&ab, &["c"]);
        assert_eq!(abc.0, ["a", "", "b", "c"]);
        let _ = n(&ab, &["d"]);
        assert_eq!(abc.0, ["a", "", "b", "c"]);
    }

    #[test]
    fn new_cgroup_name_rejects_invalid_components() {
        assert!(CgroupName::new(&CgroupName::root(), &["a_b"]).is_err());
        assert!(CgroupName::new(&CgroupName::root(), &["a/b"]).is_err());
    }

    /// TestCgroupNameToSystemdBasename (:52).
    #[test]
    fn to_systemd_basename() {
        let r = CgroupName::root();
        let cases: Vec<(CgroupName, &str)> = vec![
            (r.clone(), "/"),
            (n(&r, &["system"]), "system.slice"),
            (n(&r, &["system", "Burstable"]), "system-Burstable.slice"),
            (n(&r, &["Burstable", "pod-123"]), "Burstable-pod_123.slice"),
            (n(&r, &["test", "a", "b"]), "test-a-b.slice"),
            (
                n(&r, &["test", "a", "b", "Burstable"]),
                "test-a-b-Burstable.slice",
            ),
            (n(&r, &["Burstable"]), "Burstable.slice"),
            (
                n(
                    &r,
                    &["BestEffort", "pod-6c1a4e95-6bb6-11e6-bc26-28d2444e470d"],
                ),
                "BestEffort-pod_6c1a4e95_6bb6_11e6_bc26_28d2444e470d.slice",
            ),
        ];
        for (input, expected) in cases {
            let full = input.to_systemd().unwrap();
            assert_eq!(
                full.rsplit('/').next().unwrap_or(""),
                if expected == "/" { "" } else { expected }
            );
        }
    }

    /// TestCgroupNameToSystemd (:97).
    #[test]
    fn to_systemd_full() {
        let r = CgroupName::root();
        assert_eq!(r.to_systemd().unwrap(), "/");
        assert_eq!(
            n(&r, &["Burstable"]).to_systemd().unwrap(),
            "/Burstable.slice"
        );
        assert_eq!(
            n(&r, &["Burstable", "pod-123"]).to_systemd().unwrap(),
            "/Burstable.slice/Burstable-pod_123.slice"
        );
        assert_eq!(
            n(
                &r,
                &["BestEffort", "pod-6c1a4e95-6bb6-11e6-bc26-28d2444e470d"]
            )
            .to_systemd()
            .unwrap(),
            "/BestEffort.slice/BestEffort-pod_6c1a4e95_6bb6_11e6_bc26_28d2444e470d.slice"
        );
        assert_eq!(
            n(&r, &["kubepods"]).to_systemd().unwrap(),
            "/kubepods.slice"
        );
    }

    /// TestCgroupNameToCgroupfs (:130).
    #[test]
    fn to_cgroupfs() {
        let r = CgroupName::root();
        assert_eq!(r.to_cgroupfs(), "/");
        assert_eq!(n(&r, &["Burstable"]).to_cgroupfs(), "/Burstable");
    }

    /// A name ExpandSlice rejects must surface as an error, never as `/`.
    #[test]
    fn to_systemd_error_is_not_root() {
        // NewCgroupName rejects '/', so build the invalid name directly.
        let bad = CgroupName(vec!["a/b".to_string()]);
        assert!(bad.to_systemd().is_err());
        assert!(bad.name_for_driver(true).is_err());
    }

    /// Go `path.Join` / `path.Clean` semantics for `ToCgroupfs`.
    #[test]
    fn go_path_join_and_clean() {
        let j = |p: &[&str]| path_join(&p.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(j(&["a", "", "b"]), "a/b");
        assert_eq!(j(&["a", ".", "b"]), "a/b");
        assert_eq!(j(&["a", "..", "b"]), "b");
        assert_eq!(j(&["..", "a"]), "../a");
        assert_eq!(j(&[]), "");
        assert_eq!(go_path_clean("/../a"), "/a");
        assert_eq!(go_path_clean("//a//b/"), "/a/b");
        assert_eq!(go_path_clean("/"), "/");
    }

    /// Go `path.Base` semantics for `ParseSystemdToCgroupName`.
    #[test]
    fn go_path_base_cases() {
        assert_eq!(go_path_base("/kubepods.slice/"), "kubepods.slice");
        assert_eq!(
            go_path_base("/kubepods/burstable.slice/"),
            "burstable.slice"
        );
        assert_eq!(go_path_base("/"), "/");
        assert_eq!(go_path_base(""), ".");
        assert_eq!(go_path_base("a"), "a");
        assert_eq!(
            CgroupName::parse_systemd("/kubepods.slice/").0,
            ["kubepods"]
        );
    }

    /// TestParseSystemdToCgroupName (:151).
    #[test]
    fn parse_systemd() {
        assert_eq!(CgroupName::parse_systemd("/test").0, ["test"]);
        assert_eq!(CgroupName::parse_systemd("/test.slice").0, ["test"]);
    }

    #[test]
    fn systemd_roundtrip() {
        let name = n(
            &CgroupName::root(),
            &["kubepods", "burstable", "pod1234-abcd"],
        );
        let literal = name.to_systemd().unwrap();
        assert_eq!(
            literal,
            "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234_abcd.slice"
        );
        assert_eq!(CgroupName::parse_systemd(&literal), name);
        assert!(is_systemd_style_name("a.slice"));
    }

    #[test]
    fn parse_cgroupfs_root() {
        assert_eq!(CgroupName::parse_cgroupfs("/"), CgroupName::root());
        assert_eq!(CgroupName::parse_cgroupfs("/a/b").0, ["a", "b"]);
    }

    /// TestCpuWeightToCPUShares (:173).
    #[test]
    fn cpu_weight_to_shares() {
        for (w, s) in [
            (1, 2),
            (2, 28),
            (3, 54),
            (4, 80),
            (245, 6398),
            (10000, 262_144),
        ] {
            assert_eq!(cpu_weight_to_cpu_shares(w), s, "weight {w}");
        }
    }

    #[test]
    fn cpu_weight_from_shares() {
        assert_eq!(get_cpu_weight(None), 0);
        assert_eq!(get_cpu_weight(Some(2)), 1);
        assert_eq!(get_cpu_weight(Some(1024)), 39);
        assert_eq!(get_cpu_weight(Some(262_144)), 10_000);
    }

    #[test]
    fn node_allocatable_root_names() {
        assert_eq!(
            node_allocatable_root("/", true, "cgroupfs").unwrap(),
            "/kubepods"
        );
        assert_eq!(
            node_allocatable_root("/", true, "systemd").unwrap(),
            "/kubepods.slice"
        );
        assert_eq!(node_allocatable_root("/", false, "cgroupfs").unwrap(), "/");
        assert_eq!(
            node_allocatable_root("/a", true, "cgroupfs").unwrap(),
            "/a/kubepods"
        );
    }

    fn pod(uid: &str, with_requests: bool) -> Pod {
        let mut v = serde_json::json!({
            "metadata": {"name": "p", "uid": uid},
            "spec": {"containers": [{"name": "c", "image": "i"}]}
        });
        if with_requests {
            v["spec"]["containers"][0]["resources"] = serde_json::json!({"requests": {"cpu": "1"}});
        }
        serde_json::from_value(v).unwrap()
    }

    /// `NewCgroupName` rejects `/` and `_` in the pod component whatever the
    /// driver (`cgroup_manager_linux.go`), so a pod UID with either is an error.
    #[test]
    fn pod_container_name_rejects_invalid_uid() {
        let info = QosContainersInfo::new(&n(&CgroupName::root(), &["kubepods"]));
        for uid in ["a/b", "a_b"] {
            for systemd in [false, true] {
                assert!(
                    info.pod_container_name(&pod(uid, false), systemd).is_err(),
                    "{uid} systemd={systemd}"
                );
            }
        }
    }

    #[test]
    fn pod_container_name_and_is_pod_cgroup() {
        let root = n(&CgroupName::root(), &["kubepods"]);
        let info = QosContainersInfo::new(&root);
        assert_eq!(info.burstable.0, ["kubepods", "burstable"]);

        let (name, lit) = info
            .pod_container_name(&pod("abc-1", false), false)
            .unwrap();
        assert_eq!(name.0, ["kubepods", "besteffort", "podabc-1"]);
        assert_eq!(lit, "/kubepods/besteffort/podabc-1");
        assert_eq!(info.is_pod_cgroup(&lit, false).as_deref(), Some("abc-1"));

        let (name, lit) = info.pod_container_name(&pod("abc-1", true), true).unwrap();
        assert_eq!(name.0, ["kubepods", "burstable", "podabc-1"]);
        assert_eq!(
            lit,
            "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc_1.slice"
        );
        assert_eq!(info.is_pod_cgroup(&lit, true).as_deref(), Some("abc-1"));

        // Not a pod cgroup: QoS node itself, wrong depth, wrong prefix.
        assert_eq!(info.is_pod_cgroup("/kubepods/burstable", false), None);
        assert_eq!(info.is_pod_cgroup("/kubepods/burstable/x", false), None);
    }
}
