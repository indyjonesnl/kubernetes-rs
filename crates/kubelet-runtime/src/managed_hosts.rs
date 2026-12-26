//! A pod's hostname and its `/etc/hosts`: `GeneratePodHostNameAndDomain`,
//! `ensureHostsFile` and what it calls (`pkg/kubelet/kubelet_pods.go`), and
//! `GetNodenameForKernel` (`pkg/kubelet/util/util.go`), release-1.35.

use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use kubernetes_rs_common::feature_gates::gate_enabled;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_validation_base::metav1::{is_dns1123_label, is_dns1123_subdomain};

/// `managedHostsHeader`.
const HEADER: &str = "# Kubernetes-managed hosts file.\n";
/// `managedHostsHeaderWithHostNetwork`.
const HOST_NETWORK_HEADER: &str = "# Kubernetes-managed hosts file (host network).\n";

/// `truncatePodHostnameIfNeeded`: at most 63 characters, not ending in `-` or
/// `.`.
fn truncate_hostname(pod_name: &str, hostname: &str) -> Result<String, String> {
    const HOSTNAME_MAX_LEN: usize = 63;
    if hostname.len() <= HOSTNAME_MAX_LEN {
        return Ok(hostname.to_string());
    }
    let cut = (0..=HOSTNAME_MAX_LEN)
        .rev()
        .find(|&i| hostname.is_char_boundary(i))
        .unwrap_or(0);
    let truncated = hostname[..cut].trim_end_matches(['-', '.']);
    tracing::error!(
        pod = pod_name,
        hostname = truncated,
        "Hostname for pod was too long, truncated it"
    );
    if truncated.is_empty() {
        return Err(format!(
            "hostname for pod \"{pod_name}\" was invalid: \"{hostname}\""
        ));
    }
    Ok(truncated.to_string())
}

/// `GeneratePodHostNameAndDomain`: the short hostname, and the domain
/// `<subdomain>.<namespace>.svc.<cluster-domain>` (empty without a subdomain).
pub fn pod_host_name_and_domain(
    pod: &Pod,
    cluster_domain: &str,
) -> Result<(String, String), String> {
    let spec = pod.spec.as_ref();
    let pod_name = pod.metadata.name.as_str();
    if let Some(hostname) = spec
        .and_then(|s| s.hostname_override.as_deref())
        .filter(|_| gate_enabled("HostnameOverride").unwrap_or(true))
    {
        let errs = is_dns1123_subdomain(hostname);
        if !errs.is_empty() {
            return Err(format!(
                "pod HostnameOverride \"{hostname}\" is not a valid DNS subdomain: {}",
                errs.join(";")
            ));
        }
        return Ok((truncate_hostname(pod_name, hostname)?, String::new()));
    }

    let mut hostname = pod_name;
    if let Some(h) = spec
        .and_then(|s| s.hostname.as_deref())
        .filter(|h| !h.is_empty())
    {
        let errs = is_dns1123_label(h);
        if !errs.is_empty() {
            return Err(format!(
                "pod Hostname \"{h}\" is not a valid DNS label: {}",
                errs.join(";")
            ));
        }
        hostname = h;
    }
    let hostname = truncate_hostname(pod_name, hostname)?;

    let mut domain = String::new();
    if let Some(s) = spec
        .and_then(|s| s.subdomain.as_deref())
        .filter(|s| !s.is_empty())
    {
        let errs = is_dns1123_label(s);
        if !errs.is_empty() {
            return Err(format!(
                "pod Subdomain \"{s}\" is not a valid DNS label: {}",
                errs.join(";")
            ));
        }
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        domain = format!("{s}.{namespace}.svc.{cluster_domain}");
    }
    Ok((hostname, domain))
}

/// `GetNodenameForKernel`: the nodename of the pod's `struct utsname`.
pub fn nodename_for_kernel(
    hostname: &str,
    domain: &str,
    set_hostname_as_fqdn: Option<bool>,
) -> Result<String, String> {
    const FQDN_MAX_LEN: usize = 64;
    if domain.is_empty() || set_hostname_as_fqdn != Some(true) {
        return Ok(hostname.to_string());
    }
    let fqdn = format!("{hostname}.{domain}");
    if fqdn.len() > FQDN_MAX_LEN {
        return Err(format!(
            "failed to construct FQDN from pod hostname and cluster domain, FQDN {fqdn} is too long ({FQDN_MAX_LEN} characters is the max, {} characters requested)",
            fqdn.len()
        ));
    }
    Ok(fqdn)
}

/// `hostsEntriesFromHostAliases`.
fn host_alias_entries(pod: &Pod) -> String {
    let aliases = pod
        .spec
        .as_ref()
        .and_then(|s| s.host_aliases.as_deref())
        .unwrap_or_default();
    if aliases.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n# Entries added by HostAliases.\n");
    for alias in aliases {
        let hostnames = alias.hostnames.as_deref().unwrap_or_default();
        out.push_str(&format!("{}\t{}\n", alias.ip, hostnames.join("\t")));
    }
    out
}

/// `nodeHostsFileContent`: a hostNetwork pod's file, from the node's hosts file
/// at `node_hosts_path`. Bytes, so the node's file need not be UTF-8.
fn node_hosts_content(pod: &Pod, node_hosts_path: &Path) -> io::Result<Vec<u8>> {
    let mut content = HOST_NETWORK_HEADER.as_bytes().to_vec();
    content.extend(std::fs::read(node_hosts_path)?);
    content.extend(host_alias_entries(pod).into_bytes());
    Ok(content)
}

/// `ensureHostsFile`: writes the pod's hosts file to `file_name`, mode 0644
/// whatever the umask. `false` when there is no file to mount (invalid names,
/// see [`build_managed_hosts_content`]).
pub fn ensure_hosts_file(
    file_name: &Path,
    node_hosts_path: &Path,
    pod: &Pod,
    pod_ip: Option<&str>,
    cluster_domain: &str,
) -> io::Result<bool> {
    let host_network = pod.spec.as_ref().and_then(|s| s.host_network) == Some(true);
    let content = if host_network {
        node_hosts_content(pod, node_hosts_path)?
    } else {
        match build_managed_hosts_content(pod, pod_ip, cluster_domain) {
            Some(content) => content.into_bytes(),
            None => return Ok(false),
        }
    };
    if let Some(parent) = file_name.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(file_name, content)?;
    std::fs::set_permissions(file_name, std::fs::Permissions::from_mode(0o644))?;
    Ok(true)
}

/// `managedHostsFileContent` for a pod with its own network: an entry for each
/// of `status.podIPs` (`pod_ip` when the list is empty). `None` for a
/// hostNetwork pod (see [`ensure_hosts_file`]) and for invalid names.
pub fn build_managed_hosts_content(
    pod: &Pod,
    pod_ip: Option<&str>,
    cluster_domain: &str,
) -> Option<String> {
    if pod.spec.as_ref()?.host_network == Some(true) {
        return None;
    }
    let (hostname, domain) = pod_host_name_and_domain(pod, cluster_domain)
        .inspect_err(|err| tracing::warn!(%err, "not writing the pod's hosts file"))
        .ok()?;

    let mut content = format!(
        "{HEADER}\
         127.0.0.1\tlocalhost\n\
         ::1\tlocalhost ip6-localhost ip6-loopback\n\
         fe00::0\tip6-localnet\n\
         fe00::0\tip6-mcastprefix\n\
         fe00::1\tip6-allnodes\n\
         fe00::2\tip6-allrouters\n"
    );
    let mut ips: Vec<&str> = pod
        .status
        .as_ref()
        .and_then(|s| s.pod_i_ps.as_ref())
        .into_iter()
        .flatten()
        .map(|p| p.ip.as_str())
        .collect();
    if ips.is_empty() {
        ips.extend(pod_ip);
    }
    for ip in ips {
        if domain.is_empty() {
            content.push_str(&format!("{ip}\t{hostname}\n"));
        } else {
            content.push_str(&format!("{ip}\t{hostname}.{domain}\t{hostname}\n"));
        }
    }
    content.push_str(&host_alias_entries(pod));
    Some(content)
}
