//! kubectl's completion functions and where they are registered.
//!
//! Port of `staging/src/k8s.io/kubectl/pkg/util/completion/completion.go`
//! and the `ValidArgsFunction` / `RegisterFlagCompletionFunc` registrations
//! spread over `staging/src/k8s.io/kubectl/pkg/cmd/**`. What the functions
//! read from the cluster or the kubeconfig goes through [`CompletionEnv`],
//! so they run against a fake in tests.

use super::{DIRECTIVE_NO_FILE_COMP, DIRECTIVE_NO_SPACE};
use std::collections::HashMap;

/// The values of the flags parsed so far, by long name (cobra has bound them
/// into the factory by the time a completion function runs).
pub type FlagValues = HashMap<String, String>;

/// What completion needs from the cluster and the kubeconfig. Every method
/// returns an empty list on error, as upstream does (`CompGetFromTemplate`
/// ignores the error of `o.Run`).
pub trait CompletionEnv {
    /// The `PATH` searched for plugins and their completion executables.
    fn plugin_path(&self) -> String {
        String::new()
    }
    /// `compGetResourceList` (completion.go:315) before the prefix filter:
    /// `kubectl api-resources --verbs=get --cached -o name`, in its order.
    fn api_resources(&self, flags: &FlagValues) -> Vec<String>;
    /// `CompGetResource` (completion.go:206) before the prefix filter: the
    /// names of the objects of `resource` in the namespace of the kubeconfig
    /// (or `namespace`).
    fn object_names(
        &self,
        flags: &FlagValues,
        resource: &str,
        namespace: Option<&str>,
    ) -> Vec<String>;
    /// `{{ range .spec.initContainers }}{{ .name }}...{{ range .spec.containers }}`
    /// of a pod (`CompGetContainers`).
    fn containers(&self, flags: &FlagValues, pod: &str) -> Vec<String>;
    /// The `containerPort`s of a pod (`CompGetPodContainerPorts`).
    fn pod_ports(&self, flags: &FlagValues, pod: &str) -> Vec<String>;
    /// The `port`s of a service (`CompGetServicePorts`).
    fn service_ports(&self, flags: &FlagValues, service: &str) -> Vec<String>;
    /// `convertResourceNameToPodName` (completion.go:471) for `<type>/<name>`.
    fn pod_for_resource(&self, flags: &FlagValues, resource: &str) -> Option<String>;
    /// `ListContextsInConfig` before the prefix filter.
    fn contexts(&self, flags: &FlagValues) -> Vec<String>;
    /// `ListClustersInConfig` before the prefix filter.
    fn clusters(&self, flags: &FlagValues) -> Vec<String>;
    /// `ListUsersInConfig` before the prefix filter.
    fn users(&self, flags: &FlagValues) -> Vec<String>;
}

/// What a completion function sees: cobra's `cmd` (its flags) and the
/// environment.
pub struct FnCtx<'a> {
    pub env: &'a dyn CompletionEnv,
    pub flags: &'a FlagValues,
}

type Comp = (Vec<String>, u32);

/// A registered completion function.
#[derive(Clone, Copy, Debug)]
pub enum CompFn {
    /// `ResourceTypeAndNameCompletionFunc`.
    TypeAndName,
    /// `SpecifiedResourceTypeAndNameCompletionFunc(f, allowed)`.
    SpecifiedTypeAndName(&'static [&'static str]),
    /// `SpecifiedResourceTypeAndNameNoRepeatCompletionFunc(f, allowed)`.
    SpecifiedTypeAndNameNoRepeat(&'static [&'static str]),
    /// `ResourceNameCompletionFunc(f, type)`.
    Name(&'static str),
    /// `PodResourceNameCompletionFunc`.
    PodName,
    /// `PodResourceNameAndContainerCompletionFunc`.
    PodNameAndContainer,
    /// `ResourceAndPortCompletionFunc`.
    ResourceAndPort,
    /// `ContainerCompletionFunc`: the containers of the pod in the first
    /// argument.
    Container,
    /// `ContextCompletionFunc`.
    Context,
    /// `ClusterCompletionFunc`.
    Cluster,
    /// `UserCompletionFunc`.
    User,
    /// `cp`'s inline `ValidArgsFunction` (cp.go:103).
    Cp,
    /// A fixed list: `AddSubresourceFlags`, the `--output` formats.
    Fixed(&'static [&'static str]),
    /// `PrintFlags.AllowedFormats()` (get/get_flags.go:68).
    OutputFormats,
    /// `CompGetResource(f, type, toComplete)` + `NoFileComp`: the `--namespace`
    /// flag and friends.
    Resource(&'static str),
}

impl CompFn {
    pub fn run(&self, ctx: &FnCtx, args: &[String], to_complete: &str) -> Comp {
        let no_file = DIRECTIVE_NO_FILE_COMP;
        match self {
            CompFn::TypeAndName => type_and_name(ctx, &[], true, args, to_complete),
            CompFn::SpecifiedTypeAndName(allowed) => {
                type_and_name(ctx, allowed, true, args, to_complete)
            }
            CompFn::SpecifiedTypeAndNameNoRepeat(allowed) => {
                type_and_name(ctx, allowed, false, args, to_complete)
            }
            CompFn::Name(t) => {
                let comps = if args.is_empty() {
                    comp_get_resource(ctx, t, to_complete)
                } else {
                    Vec::new()
                };
                (comps, no_file)
            }
            CompFn::PodName => {
                if args.is_empty() {
                    do_pod_resource(ctx, to_complete)
                } else {
                    (Vec::new(), no_file)
                }
            }
            CompFn::PodNameAndContainer => match args.len() {
                0 => do_pod_resource(ctx, to_complete),
                1 => {
                    let pod = pod_name(ctx, &args[0]);
                    (comp_get_containers(ctx, &pod, to_complete), no_file)
                }
                _ => (Vec::new(), no_file),
            },
            CompFn::ResourceAndPort => match args.len() {
                0 => do_pod_resource(ctx, to_complete),
                1 => {
                    let t: Vec<&str> = args[0].split('/').collect();
                    // A bare name is a pod; otherwise the type is the part
                    // before the slash.
                    let resource_type = if t.len() == 1 { "pod" } else { t[0] };
                    let comps = if matches!(resource_type, "service" | "services" | "svc") {
                        // upstream indexes t[1]: a bare `svc` never gets here
                        // because a bare name is typed "pod".
                        let name = t.get(1).copied().unwrap_or_default();
                        comp_get_ports(ctx.env.service_ports(ctx.flags, name), to_complete)
                    } else {
                        let pod = pod_name(ctx, &args[0]);
                        comp_get_ports(ctx.env.pod_ports(ctx.flags, &pod), to_complete)
                    };
                    (comps, no_file)
                }
                _ => (Vec::new(), no_file),
            },
            CompFn::Container => {
                // The pod name must be in args[0], possibly `<type>/<name>`.
                let comps = match args.first() {
                    Some(a) => comp_get_containers(ctx, &pod_name(ctx, a), to_complete),
                    None => Vec::new(),
                };
                (comps, no_file)
            }
            CompFn::Context => (
                first_arg(args, || ctx.env.contexts(ctx.flags), to_complete),
                no_file,
            ),
            CompFn::Cluster => (
                first_arg(args, || ctx.env.clusters(ctx.flags), to_complete),
                no_file,
            ),
            CompFn::User => (
                first_arg(args, || ctx.env.users(ctx.flags), to_complete),
                no_file,
            ),
            // cp/cp.go:169 returns ShellCompDirectiveNoSpace.
            CompFn::Cp => (cp(ctx, args, to_complete), DIRECTIVE_NO_SPACE),
            CompFn::Fixed(list) => (
                list.iter()
                    .filter(|f| f.starts_with(to_complete))
                    .map(|f| f.to_string())
                    .collect(),
                no_file,
            ),
            CompFn::OutputFormats => {
                // JSONYaml, Name, Template (sorted), JSONPath (sorted),
                // CustomColumns (sorted), HumanReadable. `kyaml` is on unless
                // KUBECTL_KYAML=false (json_yaml_flags.go:36).
                let mut formats = vec!["json", "yaml"];
                if std::env::var("KUBECTL_KYAML").map(|v| v.to_lowercase()) != Ok("false".into()) {
                    formats.push("kyaml");
                }
                formats.extend([
                    "name",
                    "go-template",
                    "go-template-file",
                    "template",
                    "templatefile",
                    "jsonpath",
                    "jsonpath-as-json",
                    "jsonpath-file",
                    "custom-columns",
                    "custom-columns-file",
                    "wide",
                ]);
                (
                    formats
                        .into_iter()
                        .filter(|f| f.starts_with(to_complete))
                        .map(String::from)
                        .collect(),
                    no_file,
                )
            }
            CompFn::Resource(t) => (comp_get_resource(ctx, t, to_complete), no_file),
        }
    }
}

fn first_arg(
    args: &[String],
    list: impl FnOnce() -> Vec<String>,
    to_complete: &str,
) -> Vec<String> {
    if args.is_empty() {
        with_prefix(list(), to_complete)
    } else {
        Vec::new()
    }
}

fn with_prefix(list: Vec<String>, prefix: &str) -> Vec<String> {
    list.into_iter().filter(|r| r.starts_with(prefix)).collect()
}

/// `CompGetResource`: `CompGetFromTemplate` keeps non-empty results that start
/// with `toComplete`.
fn comp_get_resource(ctx: &FnCtx, resource: &str, to_complete: &str) -> Vec<String> {
    with_prefix(ctx.env.object_names(ctx.flags, resource, None), to_complete)
}

fn comp_get_containers(ctx: &FnCtx, pod: &str, to_complete: &str) -> Vec<String> {
    with_prefix(ctx.env.containers(ctx.flags, pod), to_complete)
}

/// `CompGetPodContainerPorts` / `CompGetServicePorts`: `<exposed>:<port>`,
/// where `<exposed>` is what the user typed before the first `:`, or the
/// port itself when nothing was typed.
fn comp_get_ports(ports: Vec<String>, to_complete: &str) -> Vec<String> {
    let typed = to_complete.split(':').next().unwrap_or_default();
    ports
        .into_iter()
        .map(|p| {
            let exposed = if to_complete.is_empty() {
                p.as_str()
            } else {
                typed
            };
            format!("{exposed}:{p}")
        })
        .filter(|c| c.starts_with(to_complete))
        .collect()
}

/// `compGetResourceList`: the prefix filter and the comma-list handling.
fn comp_get_resource_list(ctx: &FnCtx, to_complete: &str) -> Vec<String> {
    // Resources can be a comma-separated list; the last element is completed.
    let (prefix, suffix) = match to_complete.rfind(',') {
        Some(i) => (&to_complete[..=i], &to_complete[i + 1..]),
        None => ("", to_complete),
    };
    ctx.env
        .api_resources(ctx.flags)
        .into_iter()
        .filter(|r| !r.is_empty() && r.starts_with(suffix))
        .map(|r| format!("{prefix}{r}"))
        .collect()
}

/// `convertResourceNameToPodName`.
fn pod_name(ctx: &FnCtx, resource: &str) -> String {
    if !resource.contains('/') {
        return resource.to_string();
    }
    ctx.env
        .pod_for_resource(ctx.flags, resource)
        .unwrap_or_default()
}

/// `cmdutil.Difference`.
fn difference(full: Vec<String>, sub: &[String]) -> Vec<String> {
    full.into_iter().filter(|e| !sub.contains(e)).collect()
}

/// `resourceTypeAndNameCompletionFunc` (completion.go:365).
fn type_and_name(
    ctx: &FnCtx,
    allowed: &[&str],
    allow_repeat: bool,
    args: &[String],
    to_complete: &str,
) -> Comp {
    let mut comps: Vec<String> = Vec::new();
    let mut directive = DIRECTIVE_NO_FILE_COMP;

    if !args.is_empty() && !args[0].contains('/') {
        // The first argument is a <type>; the following ones are names.
        if allow_repeat || args.len() == 1 {
            comps = comp_get_resource(ctx, &args[0], to_complete);
            if args.len() > 1 {
                comps = difference(comps, &args[1..]);
            }
        }
    } else {
        match to_complete.find('/') {
            None => {
                if args.is_empty() {
                    // The first argument: suggest types, not <type>/<name>.
                    if allowed.is_empty() {
                        comps = comp_get_resource_list(ctx, to_complete);
                    } else {
                        comps = allowed
                            .iter()
                            .filter(|c| c.starts_with(to_complete))
                            .map(|c| c.to_string())
                            .collect();
                    }
                } else if allow_repeat {
                    // The first argument has a `/`: all others must too. No
                    // space after the completion, and add the `/`.
                    directive |= DIRECTIVE_NO_SPACE;
                    if allowed.is_empty() {
                        comps = comp_get_resource_list(ctx, to_complete)
                            .into_iter()
                            .map(|c| format!("{c}/"))
                            .collect();
                    } else {
                        comps = allowed
                            .iter()
                            .filter(|c| c.starts_with(to_complete))
                            .map(|c| format!("{c}/"))
                            .collect();
                    }
                }
            }
            Some(slash) => {
                // <type>/<name>, the `/` is there: complete the name.
                if allow_repeat || args.is_empty() {
                    let resource_type = &to_complete[..slash];
                    let name_prefix = &to_complete[slash + 1..];
                    comps = comp_get_resource(ctx, resource_type, name_prefix)
                        .into_iter()
                        .map(|c| format!("{resource_type}/{c}"))
                        .collect();
                    if !args.is_empty() {
                        comps = difference(comps, args);
                    }
                }
            }
        }
    }
    (comps, directive)
}

/// `doPodResourceCompletion` (completion.go:430).
fn do_pod_resource(ctx: &FnCtx, to_complete: &str) -> Comp {
    let mut comps: Vec<String>;
    let mut directive = DIRECTIVE_NO_FILE_COMP;
    match to_complete.find('/') {
        None => {
            comps = comp_get_resource(ctx, "pod", to_complete);
            // Resources that contain pods, for the <type>/<name> form.
            const RESOURCES_WITH_PODS: [&str; 8] = [
                "daemonsets",
                "deployments",
                "pods",
                "jobs",
                "replicasets",
                "replicationcontrollers",
                "services",
                "statefulsets",
            ];
            if comps.is_empty() {
                // Only `<type>/` is left to complete: no space after the `/`.
                directive |= DIRECTIVE_NO_SPACE;
            }
            for r in RESOURCES_WITH_PODS {
                if r.starts_with(to_complete) {
                    comps.push(format!("{r}/"));
                }
            }
        }
        Some(slash) => {
            let resource_type = &to_complete[..slash];
            let name_prefix = &to_complete[slash + 1..];
            comps = comp_get_resource(ctx, resource_type, name_prefix)
                .into_iter()
                .map(|c| format!("{resource_type}/{c}"))
                .collect();
        }
    }
    (comps, directive)
}

/// `cp`'s `ValidArgsFunction` (cp/cp.go:103-170).
fn cp(ctx: &FnCtx, args: &[String], to_complete: &str) -> Vec<String> {
    let mut comps: Vec<String> = Vec::new();
    if args.is_empty() {
        if to_complete.starts_with(['/', '.', '~']) {
            // Looks like a path: nothing.
        } else if to_complete.contains(':') {
            // TODO upstream: complete remote files in the pod.
        } else if let Some(idx) = to_complete.find('/').filter(|i| *i > 0) {
            // <namespace>/<pod>
            let namespace = &to_complete[..idx];
            comps = with_prefix(
                ctx.env
                    .object_names(ctx.flags, "pod", Some(namespace))
                    .into_iter()
                    .map(|n| format!("{namespace}/{n}:"))
                    .collect(),
                to_complete,
            );
        } else {
            // Namespaces followed by a `/`, pods followed by a `:`.
            for ns in comp_get_resource(ctx, "namespace", to_complete) {
                comps.push(format!("{ns}/"));
            }
            for pod in comp_get_resource(ctx, "pod", to_complete) {
                comps.push(format!("{pod}:"));
            }
            // Files, only when there are other completions and some input.
            if !comps.is_empty() && !to_complete.is_empty() {
                if let Ok(rd) = std::fs::read_dir(".") {
                    let mut files: Vec<String> = rd
                        .filter_map(|e| e.ok())
                        .filter_map(|e| {
                            let name = e.file_name().to_string_lossy().to_string();
                            if !name.starts_with(to_complete) {
                                return None;
                            }
                            let dir = e.file_type().map(|t| t.is_dir()).unwrap_or(false);
                            Some(if dir { format!("{name}/") } else { name })
                        })
                        .collect();
                    files.sort();
                    comps.extend(files);
                }
            } else if to_complete.is_empty() {
                // Hint that a path can also be used (cp/cp.go:156-159).
                comps.push("./".to_string());
                comps.push("/".to_string());
            }
        }
    }
    comps
}

/// `config set-context`/`use-context`/... and the rest: the `ValidArgsFunction`
/// registered for the command at `path` (the names below the root).
pub fn valid_args(path: &[&str]) -> Option<CompFn> {
    use CompFn::*;
    const ROLLOUT_DEPLOY: &[&str] = &["deployment"];
    const ROLLOUT_ALL: &[&str] = &["deployment", "daemonset", "statefulset"];
    const SCALABLE: &[&str] = &[
        "deployment",
        "replicaset",
        "replicationcontroller",
        "statefulset",
    ];
    const SET_IMAGE: &[&str] = &[
        "daemonsets",
        "deployments",
        "pods",
        "cronjobs",
        "replicasets",
        "replicationcontrollers",
        "statefulsets",
    ];
    // `exposeResources` (expose/expose.go): the first word of each entry.
    const EXPOSE: &[&str] = &[
        "pod",
        "service",
        "replicationcontroller",
        "deployment",
        "replicaset",
    ];
    Some(match path {
        // cmd.go:250-254
        ["get"] | ["debug"] => TypeAndName,
        ["apply", "edit-last-applied"] | ["apply", "view-last-applied"] => TypeAndName,
        ["patch"] | ["describe"] | ["label"] | ["edit"] | ["annotate"] | ["delete"] => TypeAndName,
        ["autoscale"] => SpecifiedTypeAndName(SCALABLE),
        ["scale"] => SpecifiedTypeAndName(SCALABLE),
        ["rollout", "status"] => SpecifiedTypeAndNameNoRepeat(ROLLOUT_ALL),
        ["rollout", "resume"] | ["rollout", "pause"] => SpecifiedTypeAndName(ROLLOUT_DEPLOY),
        ["rollout", "restart"] | ["rollout", "undo"] | ["rollout", "history"] => {
            SpecifiedTypeAndName(ROLLOUT_ALL)
        }
        ["expose"] => SpecifiedTypeAndName(EXPOSE),
        ["taint"] => SpecifiedTypeAndName(&["node"]),
        ["set", "image"] => SpecifiedTypeAndNameNoRepeat(SET_IMAGE),
        ["port-forward"] => ResourceAndPort,
        ["logs"] => PodNameAndContainer,
        ["exec"] | ["attach"] => PodName,
        ["cp"] => Cp,
        ["top", "node"] | ["drain"] | ["cordon"] | ["uncordon"] => Name("node"),
        ["top", "pod"] => Name("pod"),
        ["create", "token"] => Name("serviceaccount"),
        ["config", "use-context"]
        | ["config", "delete-context"]
        | ["config", "set-context"]
        | ["config", "rename-context"] => Context,
        ["config", "delete-cluster"] => Cluster,
        ["config", "delete-user"] => User,
        _ => return None,
    })
}

/// The flag completion functions (`RegisterFlagCompletionFunc`), keyed by
/// command path and flag name. The global ones (cmd.go:425-440) apply to
/// every command.
pub fn flag_completion(path: &[&str], flag: &str) -> Option<CompFn> {
    use CompFn::*;
    // `registerCompletionFuncForGlobalFlags` (cmd.go:425): root persistent
    // flags. `config set-context` has its own `--namespace` of the same kind.
    match flag {
        "namespace" => return Some(Resource("namespace")),
        "context" => return Some(Context),
        "cluster" => return Some(Cluster),
        "user" => return Some(User),
        _ => {}
    }
    match (path, flag) {
        // `AddSubresourceFlags` (cmd/util/helpers.go:553).
        (_, "subresource") => Some(Fixed(&["status", "scale", "resize"])),
        // `exec --container` (exec/exec.go).
        (["exec"], "container") => Some(Container),
        // `create clusterrolebinding` (create_clusterrolebinding.go:104).
        (["create", "clusterrolebinding"], "clusterrole") => Some(Resource("clusterrole")),
        // `PrintFlags.AddFlags` (get/get_flags.go:125).
        (_, "output") => Some(OutputFormats),
        _ => None,
    }
}
