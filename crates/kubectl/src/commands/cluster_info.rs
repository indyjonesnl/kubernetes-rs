//! `kubectl cluster-info` and `cluster-info dump`, ports of
//! `staging/src/k8s.io/kubectl/pkg/cmd/clusterinfo/clusterinfo.go` and
//! `clusterinfo_dump.go` (release-1.35).

use crate::commands::get::{evaluate_jsonpath, evaluate_jsonpath_with, OutputFormat};
use anyhow::{bail, Context, Result};
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde::Serialize;
use serde_json::Value;
use std::fs;
use std::io::Write;
use std::path::PathBuf;

/// `ClusterInfoOptions.Run` (`clusterinfo.go`): the control plane, then every
/// service labelled `kubernetes.io/cluster-service=true`. `namespace` is the
/// `--namespace` flag; without it the namespace is `kube-system`, whatever the
/// kubeconfig context says (`Complete`).
pub async fn execute(
    client: &ApiClient,
    namespace: Option<&str>,
    out: &mut dyn Write,
) -> Result<()> {
    let namespace = namespace.filter(|n| !n.is_empty()).unwrap_or("kube-system");
    let host = client.get_base_url();
    let path = format!(
        "/api/v1/namespaces/{namespace}/services?labelSelector=kubernetes.io%2Fcluster-service%3Dtrue"
    );
    let services = list(client, &path, "v1", "ServiceList").await;
    if let Ok(services) = &services {
        writeln!(out, "Kubernetes control plane is running at {host}")?;
        for service in services
            .get("items")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            print_service(host, service, out)?;
        }
    }
    writeln!(
        out,
        "\nTo further debug and diagnose cluster problems, use 'kubectl cluster-info dump'."
    )?;
    services.map(|_| ())
}

/// One service line of `Run`: the load balancer's URLs, else the apiserver
/// proxy URL `<scheme>:<service>:<port name>` (`JoinSchemeNamePort`).
fn print_service(host: &str, service: &Value, out: &mut dyn Write) -> Result<()> {
    let text = |v: &Value, pointer: &str| {
        v.pointer(pointer)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    let name = text(service, "/metadata/name");
    let ports = service
        .pointer("/spec/ports")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let port_number = |p: &Value| p.get("port").and_then(Value::as_i64).unwrap_or(0);
    let link = match service.pointer("/status/loadBalancer/ingress/0") {
        Some(ingress) => {
            let mut ip = text(ingress, "/ip");
            if ip.is_empty() {
                ip = text(ingress, "/hostname");
            }
            ports
                .iter()
                .map(|p| format!("http://{ip}:{} ", port_number(p)))
                .collect()
        }
        None => {
            let mut target = name.clone();
            if let Some(port) = ports.first() {
                let port_name = text(port, "/name");
                // "guess if the scheme is https"
                if port_name == "https" || port_number(port) == 443 {
                    target = format!("https:{name}:{port_name}");
                } else if !port_name.is_empty() {
                    target = format!("{name}:{port_name}");
                }
            }
            let namespace = text(service, "/metadata/namespace");
            format!("{host}/api/v1/namespaces/{namespace}/services/{target}/proxy")
        }
    };
    let mut label = text(service, "/metadata/labels/kubernetes.io~1name");
    if label.is_empty() {
        label = name;
    }
    writeln!(out, "{label} is running at {link}")?;
    Ok(())
}

/// Flags of `kubectl cluster-info dump` (`ClusterInfoDumpOptions`).
#[derive(Debug, Clone, Default)]
pub struct DumpArgs {
    /// `-o/--output`; `None` is `json` (`WithDefaultOutput`).
    pub output: Option<String>,
    /// `--output-directory`; empty or `-` is stdout.
    pub output_directory: String,
    /// `--namespaces`.
    pub namespaces: Vec<String>,
    /// `-A/--all-namespaces`; `--namespaces` is then ignored.
    pub all_namespaces: bool,
    /// The kubeconfig's (or `-n`) namespace.
    pub namespace: String,
    pub show_managed_fields: bool,
}

/// The `PrintFlags` printer, kept across objects like upstream's one instance.
struct Printer {
    format: OutputFormat,
    show_managed_fields: bool,
    /// `YAMLPrinter.printCount`: every object after the first is preceded by
    /// `---`, even in another file.
    printed: usize,
    /// Of the files `--output-directory` writes.
    extension: &'static str,
}

impl Printer {
    fn new(a: &DumpArgs) -> Result<Self> {
        let o = a.output.as_deref().filter(|o| !o.is_empty());
        // Typed lists from the client set.
        let format = OutputFormat::from_str(o.unwrap_or("json"))?.typed();
        if matches!(
            format,
            OutputFormat::Table
                | OutputFormat::Wide
                | OutputFormat::CustomColumns(_)
                | OutputFormat::CustomColumnsFile(_)
        ) {
            bail!(
                "unable to match a printer suitable for the output format \"{}\", allowed formats are: go-template,go-template-file,json,jsonpath,jsonpath-as-json,jsonpath-file,kyaml,name,template,templatefile,yaml",
                o.unwrap_or("")
            );
        }
        // `Run` picks the extension from the flag as given (clusterinfo_dump.go:179).
        let extension = match o.unwrap_or("json") {
            "json" => ".json",
            "yaml" => ".yaml",
            _ => ".txt",
        };
        Ok(Self {
            format,
            extension,
            show_managed_fields: a.show_managed_fields,
            printed: 0,
        })
    }

    fn print(&mut self, mut list: Value, out: &mut dyn Write) -> Result<()> {
        // `OmitManagedFieldsPrinter` wraps every printer but the name one.
        if !self.show_managed_fields && !matches!(self.format, OutputFormat::Name) {
            if let Some(items) = list.get_mut("items").and_then(Value::as_array_mut) {
                items
                    .iter_mut()
                    .for_each(crate::commands::diff::omit_managed_fields);
            }
        }
        match &self.format {
            OutputFormat::Json => {
                // `JSONPrinter` indents by four spaces.
                let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
                let mut ser = serde_json::Serializer::with_formatter(&mut *out, formatter);
                list.serialize(&mut ser)?;
                writeln!(out)?;
            }
            OutputFormat::Yaml => {
                if self.printed > 0 {
                    writeln!(out, "---")?;
                }
                write!(out, "{}", crate::printers::go_yaml::marshal(&list)?)?;
            }
            OutputFormat::Name => {
                let kind = list
                    .get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim_end_matches("List")
                    .to_lowercase();
                let group = list
                    .get("apiVersion")
                    .and_then(Value::as_str)
                    .and_then(|v| v.rsplit_once('/'))
                    .map(|(g, _)| format!(".{g}"))
                    .unwrap_or_default();
                for item in list
                    .get("items")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let name = item
                        .pointer("/metadata/name")
                        .and_then(Value::as_str)
                        .unwrap_or("<unknown>");
                    writeln!(out, "{kind}{group}/{name}")?;
                }
            }
            OutputFormat::GoTemplate(printer) => {
                crate::commands::get::write_go_template(&mut *out, printer, &list)?
            }
            OutputFormat::JsonPath(e) => write!(out, "{}", evaluate_jsonpath(&list, e)?)?,
            OutputFormat::JsonPathAsJson(e) => {
                write!(out, "{}", evaluate_jsonpath_with(&list, e, true)?)?
            }
            OutputFormat::KyamlTyped => {
                write!(out, "{}", crate::printers::kyaml::to_kyaml_typed(&list)?)?
            }
            // Rejected by `new`.
            _ => bail!("unsupported output format"),
        }
        self.printed += 1;
        Ok(())
    }
}

/// `setupOutputWriter`: `write` gets stdout, or the new file
/// `<dir>/<filename><extension>`.
fn with_writer(
    dir: &str,
    stdout: &mut dyn Write,
    filename: &[&str],
    extension: &str,
    write: impl FnOnce(&mut dyn Write) -> Result<()>,
) -> Result<()> {
    if dir.is_empty() || dir == "-" {
        return write(stdout);
    }
    let mut path: PathBuf = std::iter::once(dir)
        .chain(filename.iter().copied())
        .collect();
    path.as_mut_os_string().push(extension);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("mkdir {}", parent.display()))?;
    }
    let mut file = fs::File::create(&path).with_context(|| format!("open {}", path.display()))?;
    write(&mut file)
}

/// A typed client's `List`, with the type the `TypeSetter` printer adds.
async fn list(client: &ApiClient, path: &str, api_version: &str, kind: &str) -> Result<Value> {
    let mut list: Value = client.get(path).await.map_err(|e| match e {
        GetError::NotFound(s) => anyhow::Error::from(s),
        GetError::Other(e) => e,
    })?;
    if let Some(o) = list.as_object_mut() {
        o.insert("apiVersion".into(), api_version.into());
        o.insert("kind".into(), kind.into());
    }
    Ok(list)
}

/// The per-namespace lists of `Run`, in its order.
const NAMESPACED: [(&str, &str, &str, &str); 7] = [
    ("events", "events", "v1", "EventList"),
    (
        "replicationcontrollers",
        "replication-controllers",
        "v1",
        "ReplicationControllerList",
    ),
    ("services", "services", "v1", "ServiceList"),
    ("daemonsets", "daemonsets", "apps/v1", "DaemonSetList"),
    ("deployments", "deployments", "apps/v1", "DeploymentList"),
    ("replicasets", "replicasets", "apps/v1", "ReplicaSetList"),
    ("pods", "pods", "v1", "PodList"),
];

fn names<'a>(value: &'a Value, pointer: &str, name: &'a str) -> Vec<&'a str> {
    value
        .pointer(pointer)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|v| v.pointer(name).and_then(Value::as_str))
        .collect()
}

/// `printContainer`: a failed request is written into the dump, not returned.
async fn print_container(
    client: &ApiClient,
    namespace: &str,
    pod: &str,
    container: &str,
    out: &mut Vec<u8>,
) -> Result<()> {
    writeln!(
        out,
        "==== START logs for container {container} of pod {namespace}/{pod} ===="
    )?;
    let path = format!("/api/v1/namespaces/{namespace}/pods/{pod}/log?container={container}");
    let data = match client.get_stream(&path).await {
        Ok(response) => response.bytes().await.map_err(anyhow::Error::from),
        Err(GetError::NotFound(s)) => Err(s.into()),
        Err(GetError::Other(e)) => Err(e),
    };
    match data {
        Ok(data) => out.write_all(&data)?,
        Err(e) => writeln!(out, "Request log error: {e}")?,
    }
    writeln!(
        out,
        "==== END logs for container {container} of pod {namespace}/{pod} ===="
    )?;
    Ok(())
}

/// `ClusterInfoDumpOptions.Run`.
pub async fn dump(client: &ApiClient, a: &DumpArgs, out: &mut dyn Write) -> Result<()> {
    let mut printer = Printer::new(a)?;
    let dir = a.output_directory.as_str();
    let nodes = list(client, "/api/v1/nodes", "v1", "NodeList").await?;
    let extension = printer.extension;
    with_writer(dir, out, &["nodes"], extension, |w| printer.print(nodes, w))?;

    let namespaces: Vec<String> = if a.all_namespaces {
        let all = list(client, "/api/v1/namespaces", "v1", "NamespaceList").await?;
        names(&all, "/items", "/metadata/name")
            .into_iter()
            .map(String::from)
            .collect()
    } else if a.namespaces.is_empty() {
        vec!["kube-system".to_string(), a.namespace.clone()]
    } else {
        a.namespaces.clone()
    };

    for ns in &namespaces {
        let mut pods = Value::Null;
        for (resource, file, api_version, kind) in NAMESPACED {
            let prefix = match api_version {
                "v1" => "api/v1".to_string(),
                group_version => format!("apis/{group_version}"),
            };
            let path = format!("/{prefix}/namespaces/{ns}/{resource}");
            let objects = list(client, &path, api_version, kind).await?;
            if resource == "pods" {
                pods = objects.clone();
            }
            with_writer(dir, out, &[ns, file], extension, |w| {
                printer.print(objects, w)
            })?;
        }
        for pod in pods
            .get("items")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(name) = pod.pointer("/metadata/name").and_then(Value::as_str) else {
                continue;
            };
            let mut logs = Vec::new();
            let containers = names(pod, "/spec/initContainers", "/name")
                .into_iter()
                .chain(names(pod, "/spec/containers", "/name"));
            for container in containers {
                print_container(client, ns, name, container, &mut logs).await?;
            }
            with_writer(dir, out, &[ns, name, "logs"], ".txt", |w| {
                Ok(w.write_all(&logs)?)
            })?;
        }
    }
    if !dir.is_empty() && dir != "-" {
        writeln!(out, "Cluster info dumped to {dir}")?;
    }
    Ok(())
}
