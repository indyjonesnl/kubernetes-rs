//! `GeneratePodHostNameAndDomain` and the hosts file
//! (pkg/kubelet/kubelet_pods.go), `GetNodenameForKernel`
//! (pkg/kubelet/util/util.go).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet_runtime::cri_runtime::CriContainerRuntime;
use kubernetes_rs_kubelet_runtime::managed_hosts::{
    build_managed_hosts_content, ensure_hosts_file, nodename_for_kernel, pod_host_name_and_domain,
};
use serde_json::{json, Value};

fn pod(spec: Value) -> Pod {
    let mut spec = spec;
    spec["containers"] = json!([{"name": "c", "image": "i"}]);
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "test-pod", "namespace": "default", "uid": "uid-h"},
        "spec": spec
    }))
    .unwrap()
}

/// `TestGeneratePodHostNameAndDomain` (kubelet_pods_test.go:7883).
#[test]
fn host_name_and_domain() {
    let domain = "my-subdomain.default.svc.cluster.local";
    for (spec, want) in [
        (json!({}), ("test-pod", "")),
        (
            json!({"hostname": "custom-hostname"}),
            ("custom-hostname", ""),
        ),
        (json!({"subdomain": "my-subdomain"}), ("test-pod", domain)),
        (
            json!({"hostname": "custom-hostname", "subdomain": "my-subdomain"}),
            ("custom-hostname", domain),
        ),
        (
            json!({"hostname": "h", "subdomain": "s", "hostnameOverride": "valid.hostname"}),
            ("valid.hostname", ""),
        ),
    ] {
        let got = pod_host_name_and_domain(&pod(spec.clone()), "cluster.local").unwrap();
        assert_eq!((got.0.as_str(), got.1.as_str()), want, "{spec}");
    }
    for (spec, want) in [
        (
            json!({"hostnameOverride": "Invalid-Hostname-!"}),
            "pod HostnameOverride \"Invalid-Hostname-!\" is not a valid DNS subdomain",
        ),
        (
            json!({"hostname": "Invalid-Hostname-!"}),
            "pod Hostname \"Invalid-Hostname-!\" is not a valid DNS label",
        ),
        (
            json!({"subdomain": "invalid_subdomain"}),
            "pod Subdomain \"invalid_subdomain\" is not a valid DNS label",
        ),
        (
            json!({"hostname": "a".repeat(64)}),
            "must be no more than 63 characters",
        ),
    ] {
        let err = pod_host_name_and_domain(&pod(spec), "cluster.local").unwrap_err();
        assert!(err.contains(want), "{err}");
    }
    let mut long = pod(json!({}));
    long.metadata.name = "a".repeat(65);
    assert_eq!(
        pod_host_name_and_domain(&long, "cluster.local").unwrap().0,
        "a".repeat(63)
    );
}

/// `TestGetNodenameForKernel` (util_test.go).
#[test]
fn nodename_for_the_kernel() {
    let domain = "domain.default.svc.cluster.local";
    assert_eq!(nodename_for_kernel("h", "", Some(true)).unwrap(), "h");
    assert_eq!(nodename_for_kernel("h", domain, Some(false)).unwrap(), "h");
    assert_eq!(nodename_for_kernel("h", domain, None).unwrap(), "h");
    assert_eq!(
        nodename_for_kernel("h", domain, Some(true)).unwrap(),
        format!("h.{domain}")
    );
    let err = nodename_for_kernel(&"h".repeat(33), domain, Some(true)).unwrap_err();
    assert!(
        err.contains("is too long (64 characters is the max"),
        "{err}"
    );
}

/// `generatePodSandboxConfig` (kuberuntime_sandbox.go:101-112).
#[tokio::test]
async fn sandbox_hostname() {
    let fake = kubernetes_rs_cri::fake::FakeCri::new();
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI")
        .with_cluster_dns("10.96.0.10", "cluster.local");
    for (spec, want) in [
        (json!({"subdomain": "sub"}), "test-pod"),
        (
            json!({"subdomain": "sub", "setHostnameAsFQDN": true}),
            "test-pod.sub.default.svc.cluster.local",
        ),
        (
            json!({"hostnameOverride": "other.example"}),
            "other.example",
        ),
        (json!({"hostNetwork": true, "setHostnameAsFQDN": true}), ""),
    ] {
        let config = runtime
            .pod_sandbox_config(&pod(spec.clone()))
            .await
            .unwrap();
        assert_eq!(config.hostname, want, "{spec}");
    }
    let err = runtime
        .pod_sandbox_config(&pod(
            json!({"subdomain": "s".repeat(40), "setHostnameAsFQDN": true}),
        ))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("is too long"), "{err:#}");
}

const STANDARD: &str = "# Kubernetes-managed hosts file.\n\
    127.0.0.1\tlocalhost\n\
    ::1\tlocalhost ip6-localhost ip6-loopback\n\
    fe00::0\tip6-localnet\n\
    fe00::0\tip6-mcastprefix\n\
    fe00::1\tip6-allnodes\n\
    fe00::2\tip6-allrouters\n";

/// `managedHostsFileContent`: one entry per pod IP, the FQDN before the short
/// name, and every host alias.
#[test]
fn managed_hosts_content() {
    let mut p = pod(json!({
        "subdomain": "sub",
        "hostAliases": [{"ip": "1.2.3.4", "hostnames": ["a", "b"]}]
    }));
    p.status = serde_json::from_value(json!({
        "podIP": "10.0.0.1",
        "podIPs": [{"ip": "10.0.0.1"}, {"ip": "fd00::1"}]
    }))
    .unwrap();
    let fqdn = "test-pod.sub.default.svc.cluster.local";
    assert_eq!(
        build_managed_hosts_content(&p, Some("10.0.0.1"), "cluster.local").unwrap(),
        format!(
            "{STANDARD}10.0.0.1\t{fqdn}\ttest-pod\nfd00::1\t{fqdn}\ttest-pod\n\
             \n# Entries added by HostAliases.\n1.2.3.4\ta\tb\n"
        )
    );
    assert_eq!(
        build_managed_hosts_content(&pod(json!({})), Some("10.0.0.2"), "cluster.local").unwrap(),
        format!("{STANDARD}10.0.0.2\ttest-pod\n")
    );
}

/// `ensureHostsFile` with `nodeHostsFileContent`: the node's file is read as
/// bytes, and failing to read it is an error.
#[test]
fn host_network_hosts_file() {
    let p = pod(json!({
        "hostNetwork": true,
        "hostAliases": [{"ip": "1.2.3.4", "hostnames": ["a"]}]
    }));
    let dir = tempfile::tempdir().unwrap();
    let (node, file) = (dir.path().join("node-hosts"), dir.path().join("etc-hosts"));

    let err = ensure_hosts_file(&file, &node, &p, None, "cluster.local").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    assert!(!file.exists());

    std::fs::write(&node, b"# \xff\n127.0.0.1\tlocalhost\n").unwrap();
    assert!(ensure_hosts_file(&file, &node, &p, None, "cluster.local").unwrap());
    assert_eq!(
        std::fs::read(&file).unwrap(),
        b"# Kubernetes-managed hosts file (host network).\n# \xff\n127.0.0.1\tlocalhost\n\
          \n# Entries added by HostAliases.\n1.2.3.4\ta\n"
    );
}
