//! Container hugepage limits: `GetHugepageLimitsFromResources`
//! (`pkg/kubelet/kuberuntime/kuberuntime_container_linux.go:325-384`).

use std::collections::HashMap;
use std::sync::OnceLock;

use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::is_hugepage_resource_name;
use kubernetes_rs_common::resources::pod::{Container, Pod};
use kubernetes_rs_cri::v1::HugepageLimit;

/// `cgroups.HugePageSizes` (opencontainers/cgroups utils.go:309-328): the
/// kernel's page sizes, read once; none if the directory cannot be read.
pub fn host_page_sizes() -> &'static [String] {
    static SIZES: OnceLock<Vec<String>> = OnceLock::new();
    SIZES.get_or_init(|| {
        let names = std::fs::read_dir("/sys/kernel/mm/hugepages")
            .map(|dir| {
                dir.filter_map(|e| e.ok()?.file_name().into_string().ok())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        page_sizes_from_file_names(&names)
    })
}

/// `getHugePageSizeFromFilenames` (utils.go:330-373): `hugepages-2048kB` is
/// `2MB`; a name of any other shape is skipped.
pub fn page_sizes_from_file_names(names: &[String]) -> Vec<String> {
    names
        .iter()
        .filter_map(|name| {
            let kb = name.strip_prefix("hugepages-")?.strip_suffix("kB")?;
            let size: u64 = kb.parse().ok()?;
            Some(if size >= 1 << 20 {
                format!("{}GB", size >> 20)
            } else if size >= 1 << 10 {
                format!("{}MB", size >> 10)
            } else {
                format!("{kb}KB")
            })
        })
        .collect()
}

/// `HugePageUnitSizeFromByteSize` (pkg/apis/core/v1/helper/helpers.go:89-105).
fn unit_size_from_bytes(mut size: i128) -> Option<String> {
    const UNITS: [&str; 6] = ["B", "KB", "MB", "GB", "TB", "PB"];
    let mut unit = 0;
    while size % 1024 == 0 && unit < UNITS.len() - 1 {
        size /= 1024;
        unit += 1;
    }
    if size > 1024 && unit < UNITS.len() - 1 {
        return None;
    }
    Some(format!("{size}{}", UNITS[unit]))
}

/// One limit per page size in `page_sizes`, 0 unless the pod or the container
/// limits it; the container's limit wins over the pod-level one.
pub fn hugepage_limits(
    pod: &Pod,
    container: &Container,
    page_sizes: &[String],
) -> Vec<HugepageLimit> {
    let mut required: HashMap<String, u64> = HashMap::new();
    // Behind the gate (:341). `IsPodLevelResourcesSet` holds whenever the pod
    // limits hugepages.
    let pod_level = pod
        .spec
        .as_ref()
        .and_then(|s| s.resources.as_ref())
        .filter(|_| feature_gates::enabled(Feature::PodLevelResources));
    for resources in [pod_level, container.resources.as_ref()] {
        for (name, amount) in resources
            .and_then(|r| r.limits.as_ref())
            .into_iter()
            .flatten()
        {
            if !is_hugepage_resource_name(name) {
                continue;
            }
            let size = name
                .strip_prefix("hugepages-")
                .and_then(|s| Quantity::parse(s).ok())
                .and_then(|q| unit_size_from_bytes(q.value()));
            let (Some(size), Ok(amount)) = (size, Quantity::parse(amount)) else {
                tracing::info!(resource = %name, "Failed to read hugepage limit");
                continue;
            };
            required.insert(size, u64::try_from(amount.value()).unwrap_or(0));
        }
    }
    page_sizes
        .iter()
        .map(|size| HugepageLimit {
            page_size: size.clone(),
            limit: required.get(size).copied().unwrap_or(0),
        })
        .collect()
}
