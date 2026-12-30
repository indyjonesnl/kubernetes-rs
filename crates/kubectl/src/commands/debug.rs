use crate::commands::attach;
use crate::commands::get::path_segment;
use crate::commands::run_attach::{print_logs, wait_for_pod_until};
use crate::discovery::{ResourceMapping, RestMapper};
use crate::ops::get_value;
use crate::resource_builder::split_resource_type_name;
use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::patch::{apply_patch, PatchType};
use kubernetes_rs_common::resources::Container;
use kubernetes_rs_common::strategic_diff::diff_maps;
use serde_json::{json, Value};
use std::io::IsTerminal;
use std::time::Duration;

#[path = "debug_profiles.rs"]
pub mod profiles;

use profiles::{new_profile_applier, KeepFlags, ProfileApplier, Target, PROFILE_LEGACY};

/// The container-shaping flags of `kubectl debug` (debug.go `DebugOptions`:
/// `Interactive`, `TTY`, `TargetContainer`, `ArgsOnly`, `Env`, `PullPolicy`).
#[derive(Debug, Clone, Default)]
pub struct DebugContainerOptions {
    pub interactive: bool,
    /// `--attach`; `None` when the flag was not given, then it follows `-i`.
    pub attach: Option<bool>,
    pub tty: bool,
    pub target_container: Option<String>,
    /// `--arguments-only`: the trailing args become `args` instead of `command`.
    pub args_only: bool,
    /// Raw `--env` flag values, a cobra StringToString flag (debug.go:201):
    /// each occurrence is a comma-separated list of `key=value` pairs.
    pub env: Vec<String>,
    /// `--image-pull-policy`.
    pub pull_policy: String,
    /// `-c/--container`.
    pub container: String,
    /// `--copy-to`: debug a copy of the pod with this name.
    pub copy_to: String,
    /// `--replace`: delete the original pod.
    pub replace: bool,
    /// `--same-node`: keep the copy on the original's node.
    pub same_node: bool,
    /// Raw `--set-image` values (a StringToString flag); `*` is every
    /// container.
    pub set_images: Vec<String>,
    /// `--share-processes`, when given.
    pub share_processes: Option<bool>,
    /// `--profile`; empty is `legacy`.
    pub profile: String,
    /// `--keep-*`; `None` keeps only the init containers.
    pub keep: Option<KeepFlags>,
    /// `-q/--quiet`.
    pub quiet: bool,
    /// `--custom`: a file with a partial container spec; empty is none.
    pub custom: String,
    /// `-f/--filename`: the pods and nodes to debug.
    pub filenames: Vec<String>,
    /// `--namespace` was given, so the files must not name another one.
    pub enforce_namespace: bool,
}

/// pflag `stringToString` `Set` (vendor/github.com/spf13/pflag/string_to_string.go),
/// applied per flag occurrence: no `=` is an error, exactly one `=` keeps the
/// WHOLE value (commas included, surrounding `"` trimmed), two or more are
/// read as one CSV record. Each pair splits on the first `=`; repeated
/// occurrences merge and the last value of a key wins. Go map order is random,
/// so the result is key-sorted for determinism.
pub fn parse_string_to_string(
    values: &[String],
) -> Result<std::collections::BTreeMap<String, String>> {
    let mut out = std::collections::BTreeMap::new();
    for v in values {
        let pairs = match v.matches('=').count() {
            0 => anyhow::bail!("{} must be formatted as key=value", v),
            1 => vec![v.trim_matches('"').to_string()],
            _ => read_csv_record(v)?,
        };
        for pair in pairs {
            let Some((k, val)) = pair.split_once('=') else {
                anyhow::bail!("{} must be formatted as key=value", pair);
            };
            out.insert(k.to_string(), val.to_string());
        }
    }
    Ok(out)
}

/// Go `csv.NewReader(..).Read()` with default options (encoding/csv
/// reader.go `readLine`/`readRecord`): the first non-empty record only (later
/// lines are ignored); the line terminator is `\n` or `\r\n` (CRLF is
/// normalised to LF everywhere, including inside quoted fields, and a `\r`
/// right before EOF is dropped), a bare `\r` is ordinary data; `"` quoting
/// with `""` as an escaped quote; a bare quote in an unquoted field, text
/// after a closing quote, or an unterminated quote is a parse error.
pub(crate) fn read_csv_record(v: &str) -> Result<Vec<String>> {
    let mut norm = v.replace("\r\n", "\n");
    if !norm.ends_with('\n') && norm.ends_with('\r') {
        norm.pop();
    }
    let mut chars = norm.chars().peekable();
    // Skip empty lines before the record.
    while chars.peek() == Some(&'\n') {
        chars.next();
    }
    let mut fields = Vec::new();
    loop {
        let mut cur = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            loop {
                match chars.next() {
                    Some('"') if chars.peek() == Some(&'"') => {
                        chars.next();
                        cur.push('"');
                    }
                    Some('"') => break,
                    Some(c) => cur.push(c),
                    None => anyhow::bail!("parse error: extraneous or missing \" in quoted-field"),
                }
            }
            match chars.peek() {
                None | Some(',' | '\n') => {}
                Some(_) => anyhow::bail!("parse error: extraneous or missing \" in quoted-field"),
            }
        } else {
            while let Some(&c) = chars.peek() {
                if matches!(c, ',' | '\n') {
                    break;
                }
                if c == '"' {
                    anyhow::bail!("parse error: bare \" in non-quoted field");
                }
                cur.push(c);
                chars.next();
            }
        }
        fields.push(cur);
        match chars.next() {
            Some(',') => continue,
            _ => break,
        }
    }
    Ok(fields)
}

impl DebugContainerOptions {
    /// Option validation shared by pod and node debugging, run before any API
    /// call (debug.go `Validate`: TTY check at :387-390; `Complete` reads env).
    pub fn validate(&self) -> Result<()> {
        if self.tty && !self.interactive {
            anyhow::bail!("-i/--stdin is required for containers with -t/--tty=true");
        }
        parse_string_to_string(&self.env)?;
        Ok(())
    }

    /// The `--profile` applier (`NewProfileApplier` in `Complete`).
    fn applier(&self) -> Result<ProfileApplier> {
        let profile = match self.profile.as_str() {
            "" => PROFILE_LEGACY,
            p => p,
        };
        let keep = self.keep.unwrap_or(KeepFlags {
            init_containers: true,
            ..Default::default()
        });
        new_profile_applier(profile, keep).map_err(anyhow::Error::msg)
    }

    /// The flag checks of `Validate` (debug.go) that depend on `--copy-to`,
    /// the image and the arguments.
    fn validate_flags(&self, image: &str, args: &[String]) -> Result<()> {
        let set_images = parse_string_to_string(&self.set_images)?;
        if self.attach == Some(true) && image.is_empty() && self.container.is_empty() {
            anyhow::bail!("you must specify --container or create a new container using --image in order to attach.");
        }
        let container = !self.container.is_empty();
        if !self.copy_to.is_empty() {
            if image.is_empty() && set_images.is_empty() && args.is_empty() {
                anyhow::bail!("you must specify --image, --set-image or command arguments.");
            }
            if !args.is_empty() && !container && image.is_empty() {
                anyhow::bail!(
                    "you must specify an existing container or a new image when specifying args."
                );
            }
        } else if self.replace {
            anyhow::bail!("--replace may only be used with --copy-to.");
        } else if self.same_node {
            anyhow::bail!("--same-node may only be used with --copy-to.");
        } else if !set_images.is_empty() {
            anyhow::bail!("--set-image may only be used with --copy-to.");
        } else if image.is_empty() {
            anyhow::bail!("you must specify --image when not using --copy-to.");
        }
        let reference = regex::Regex::new(crate::commands::run::REFERENCE_PATTERN)?;
        if !image.is_empty() && !reference.is_match(image) {
            anyhow::bail!("invalid image name {image:?}: invalid reference format");
        }
        if !self.pull_policy.is_empty() {
            crate::commands::run::verify_image_pull_policy(&self.pull_policy)
                .map_err(|_| anyhow::anyhow!("invalid image pull policy: {}", self.pull_policy))?;
        }
        for (name, image) in &set_images {
            if !reference.is_match(image) {
                anyhow::bail!(
                    "invalid image name {image:?} for container {name:?}: invalid reference format"
                );
            }
        }
        if let Some(target) = self.target_container.as_deref().filter(|t| !t.is_empty()) {
            if !self.copy_to.is_empty() {
                anyhow::bail!(
                    "--target is incompatible with --copy-to. Use --share-processes instead."
                );
            }
            if !self.quiet {
                println!(
                    "Targeting container {target:?}. If you don't see processes from this \
                     container it may be because the container runtime doesn't support this \
                     feature."
                );
            }
        }
        self.validate()
    }
}

/// The `--custom` file as `Complete` reads it into a `corev1.Container`, with
/// the fields that marshalling it omits left out.
fn load_custom_profile(path: &str) -> Result<Option<Value>> {
    let bytes = std::fs::read(path).map_err(|e| {
        anyhow::anyhow!("must pass a container spec json file for custom profile: open {path}: {e}")
    })?;
    let invalid =
        |e: String| anyhow::anyhow!("{path} does not contain a valid container spec: {e}");
    // JSON is YAML too.
    let value: Value = serde_yaml::from_slice(&bytes).map_err(|e| invalid(e.to_string()))?;
    if value.is_null() {
        return Ok(None);
    }
    let container: Container = serde_json::from_value(value).map_err(|e| invalid(e.to_string()))?;
    let mut container = serde_json::to_value(container)?;
    if let Some(fields) = container.as_object_mut() {
        fields.retain(|key, value| match value {
            Value::Null => false,
            Value::String(s) => !s.is_empty(),
            Value::Array(a) => !a.is_empty(),
            // Not pointers upstream, so `false` is omitted.
            Value::Bool(b) => *b || !matches!(key.as_str(), "stdin" | "stdinOnce" | "tty"),
            _ => true,
        });
    }
    Ok(Some(container))
}

/// The check of `Validate`: what a custom profile cannot set.
fn validate_custom_profile(custom: &Value) -> Result<()> {
    let fields = ["name", "command", "image", "lifecycle", "volumeDevices"];
    if fields.iter().any(|f| custom.get(f).is_some()) {
        anyhow::bail!("name, command, image, lifecycle and volume devices are not modifiable via custom profile");
    }
    Ok(())
}

/// The `EphemeralContainer` of `generateDebugContainer` (debug.go:670-690):
/// stdin/TTY follow `-i`/`-t`, termination message policy `File`, env, pull
/// policy, target container, and `Command` or (with `--arguments-only`)
/// `Args`.
pub fn build_ephemeral_container(
    name: &str,
    image: &str,
    args: &[String],
    o: &DebugContainerOptions,
) -> Result<Value> {
    let mut ec = json!({
        "name": name,
        "image": image,
        "terminationMessagePolicy": "File",
    });
    if o.interactive {
        ec["stdin"] = json!(true);
    }
    if o.tty {
        ec["tty"] = json!(true);
    }
    if !o.pull_policy.is_empty() {
        crate::commands::run::verify_image_pull_policy(&o.pull_policy)
            .map_err(|_| anyhow::anyhow!("invalid image pull policy: {}", o.pull_policy))?;
        ec["imagePullPolicy"] = json!(o.pull_policy);
    }
    let env: Vec<Value> = parse_string_to_string(&o.env)?
        .into_iter()
        .map(|(k, v)| json!({"name": k, "value": v}))
        .collect();
    if !env.is_empty() {
        ec["env"] = json!(env);
    }
    if let Some(t) = o.target_container.as_deref().filter(|t| !t.is_empty()) {
        ec["targetContainerName"] = json!(t);
    }
    if !args.is_empty() {
        let key = if o.args_only { "args" } else { "command" };
        ec[key] = json!(args);
    }
    Ok(ec)
}

/// Create debugging sessions for troubleshooting workloads and nodes.
///
/// Adds an ephemeral container to a running pod for debugging.
/// Equivalent to `kubectl debug pod/nginx -it --image=busybox`
#[allow(clippy::too_many_arguments)]
pub async fn execute(
    client: &ApiClient,
    target: &str,
    namespace: &str,
    image: &str,
    container_name: Option<&str>,
    interactive: bool,
    tty: bool,
    target_container: Option<&str>,
    command: &[String],
) -> Result<()> {
    let opts = DebugContainerOptions {
        interactive,
        tty,
        target_container: target_container.map(str::to_string),
        ..Default::default()
    };
    execute_with(
        client,
        &[target.to_string()],
        namespace,
        image,
        container_name,
        command,
        &opts,
    )
    .await
}

/// `kubectl debug` with the container-shaping flags.
pub async fn execute_with(
    client: &ApiClient,
    targets: &[String],
    namespace: &str,
    image: &str,
    container_name: Option<&str>,
    command: &[String],
    opts: &DebugContainerOptions,
) -> Result<()> {
    let mut opts = opts.clone();
    if let Some(name) = container_name {
        opts.container = name.to_string();
    }
    let applier = opts.applier()?;
    let custom = match opts.custom.as_str() {
        "" => None,
        path => load_custom_profile(path)?,
    };
    opts.validate_flags(image, command)?;
    if targets.is_empty() && opts.filenames.is_empty() {
        anyhow::bail!("NAME or filename is required for debug");
    }
    if let Some(custom) = &custom {
        validate_custom_profile(custom)?;
    }
    if matches!(opts.profile.as_str(), "" | PROFILE_LEGACY) {
        eprintln!(
            "--profile=legacy is deprecated and will be removed in the future. It is \
             recommended to explicitly specify a profile, for example \"--profile=general\"."
        );
    }
    // The builder reports a malformed argument before it visits anything.
    let tuples = targets
        .iter()
        .map(|target| parse_target(target))
        .collect::<Result<Vec<_>>>()?;
    let mut session = Session {
        client,
        namespace: namespace.to_string(),
        image,
        command,
        opts: &opts,
        applier,
        custom,
    };

    if opts.filenames.is_empty() {
        // `resourceTupleMappings` (builder.go): every resource is resolved
        // before the first object is fetched.
        let mut mapper = RestMapper::from_server(client).await?;
        let mut targets = Vec::with_capacity(tuples.len());
        for (resource, name) in tuples {
            // `mappingFor` names the resource of `ParseGroupResource`.
            let mapping = mapper
                .resolve_or_refresh(client, &resource)
                .await
                .cloned()
                .ok_or_else(|| {
                    let bare = resource.split('.').next().unwrap_or_default();
                    anyhow::anyhow!("the server doesn't have a resource type \"{bare}\"")
                })?;
            targets.push((mapping, name));
        }
        for (mapping, name) in targets {
            session.visit_named(&mapping, name).await?;
        }
        return Ok(());
    }

    // `ResourceNames` turns the arguments into resource/name tuples, which
    // `visitByPaths` refuses; the objects are the files' own.
    if !targets.is_empty() {
        anyhow::bail!("resource/name arguments cannot be provided when a path is specified");
    }
    // One `FileVisitor` per file: the first error ends that file, the others
    // are still visited, and the first error of all is returned (`visitByPaths`
    // with `ConcurrentVisitorList`). No `Flatten`: a `List` is one object.
    let mut first_error = None;
    for file in crate::commands::apply::collect_files(&opts.filenames, false)? {
        let (objects, parse_error) = match crate::manifest::read_source(&file) {
            Ok(text) => crate::manifest::stream_documents(&text),
            Err(e) => (Vec::new(), Some(e)),
        };
        let mut result = Ok(());
        for object in objects {
            result = session.visit_object(object, namespace).await;
            if result.is_err() {
                break;
            }
        }
        if let (Ok(()), Some(e)) = (&result, parse_error) {
            result = Err(anyhow::anyhow!("error parsing {file}: {e:#}"));
        }
        if let Err(e) = result {
            first_error.get_or_insert(e);
        }
    }
    match first_error {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

pub fn parse_target(target: &str) -> Result<(String, &str)> {
    // `ResourceNames("pods", ...)` (builder.go): `splitResourceTypeName` for
    // `RESOURCE/NAME`, else the argument names a pod.
    if let Some((rtype, name)) = target.split_once('/') {
        split_resource_type_name(target)?;
        Ok((rtype.to_string(), name))
    } else {
        Ok(("pods".to_string(), target))
    }
}

/// `utilrand.String(5)`: no vowels, no look-alikes.
pub(crate) fn random_suffix() -> String {
    const ALPHABET: &[u8] = b"bcdfghjklmnpqrstvwxz2456789";
    uuid::Uuid::new_v4().as_bytes()[..5]
        .iter()
        .map(|b| char::from(ALPHABET[usize::from(*b) % ALPHABET.len()]))
        .collect()
}

/// `displayWarning`: a profile capability is no use to a non-root pod.
fn display_warning(container: Option<&Value>, pod: &Value) {
    let Some(security) = container.map(|c| &c["securityContext"]) else {
        return;
    };
    let non_root = |v: &Value| v.as_i64().is_some_and(|u| u != 0);
    if !non_root(&pod["spec"]["securityContext"]["runAsUser"])
        || !security.is_object()
        || security["runAsUser"].as_i64() == Some(0)
    {
        return;
    }
    let privileged = security["privileged"].as_bool() == Some(true);
    let added = security["capabilities"]["add"]
        .as_array()
        .is_some_and(|a| !a.is_empty());
    if privileged || added {
        eprintln!(
            "Warning: Non-root user is configured for the entire target Pod, and some \
             capabilities granted by debug profile may not work. Please consider using \
             \"--custom\" with a custom profile that specifies \"securityContext.runAsUser: 0\"."
        );
    }
}

/// The container of `pod` named `name`, in the list `list`.
/// `getContainerStatusByName`.
fn container_status<'a>(pod: &'a Value, name: &str) -> Option<&'a Value> {
    [
        "initContainerStatuses",
        "containerStatuses",
        "ephemeralContainerStatuses",
    ]
    .iter()
    .filter_map(|list| pod["status"][list].as_array())
    .flatten()
    .find(|status| status["name"] == name)
}

fn find_container<'a>(pod: &'a Value, list: &str, name: &str) -> Option<&'a Value> {
    pod["spec"][list]
        .as_array()?
        .iter()
        .find(|c| c["name"] == name)
}

/// What one `kubectl debug` run shares between its targets.
struct Session<'a> {
    client: &'a ApiClient,
    /// Of the object being debugged.
    namespace: String,
    image: &'a str,
    command: &'a [String],
    opts: &'a DebugContainerOptions,
    applier: ProfileApplier,
    /// The `--custom` container.
    custom: Option<Value>,
}

impl Session<'_> {
    /// The visit function of `DebugOptions.Run` for a `RESOURCE/NAME` target,
    /// which `RetrieveLazy` fetches as it is visited.
    async fn visit_named(&mut self, mapping: &ResourceMapping, name: &str) -> Result<()> {
        // `rest.Request.Name`.
        if name.is_empty() {
            anyhow::bail!("resource name may not be empty");
        }
        path_segment("resource name", name)?;
        let object = get_value(self.client, mapping, Some(&self.namespace), name).await?;
        // `info.Object.(type)`; anything else is named by its mapping.
        let debugged = match (mapping.group.as_str(), mapping.kind.as_str()) {
            ("", "Pod") => self.debug_pod(name, object).await?,
            ("", "Node") => self.debug_node(name).await?,
            (group, kind) => anyhow::bail!(
                "\"{group}/{}, Kind={kind}\" not supported by debug",
                mapping.version
            ),
        };
        self.follow(debugged).await
    }

    /// The visit function of `DebugOptions.Run` for an object of a file.
    async fn visit_object(&mut self, object: Value, namespace: &str) -> Result<()> {
        let api_version = object["apiVersion"].as_str().unwrap_or_default();
        let kind = object["kind"].as_str().unwrap_or_default();
        // A missing name is not refused here: the builder takes it, and
        // `generateNodeDebugPod` uses whatever the node has.
        let name = object["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let debugged = match (api_version, kind) {
            ("v1", "Pod") => {
                // `SetNamespace` and `RequireNamespace`.
                let own = object["metadata"]["namespace"]
                    .as_str()
                    .filter(|ns| !ns.is_empty());
                let enforced = self.opts.enforce_namespace;
                if let Some(own) = own.filter(|own| enforced && *own != namespace) {
                    anyhow::bail!("the namespace from the provided object \"{own}\" does not match the namespace \"{namespace}\". You must pass '--namespace={own}' to perform this operation.");
                }
                self.namespace = own.unwrap_or(namespace).to_string();
                let mut pod = object.clone();
                pod["metadata"]["namespace"] = json!(self.namespace);
                self.debug_pod(&name, pod).await?
            }
            ("v1", "Node") => {
                self.namespace = namespace.to_string();
                self.debug_node(&name).await?
            }
            _ => {
                // `GroupVersionKind.String`.
                let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
                anyhow::bail!("\"{group}/{version}, Kind={kind}\" not supported by debug");
            }
        };
        self.follow(debugged).await
    }

    /// `visitPod`.
    async fn debug_pod(&self, name: &str, pod: Value) -> Result<(String, String)> {
        if self.opts.copy_to.is_empty() {
            self.debug_by_ephemeral_container(name, pod).await
        } else {
            self.debug_by_copy(name, &pod).await
        }
    }

    /// Attaches to what was created: `--attach` defaults to `--stdin`.
    async fn follow(&self, (pod_name, container): (String, String)) -> Result<()> {
        if self.opts.attach.unwrap_or(self.opts.interactive) && !container.is_empty() {
            self.attach(&pod_name, &container).await?;
        }
        Ok(())
    }

    /// `computeDebugContainerName`.
    fn container_name(&self, pod: &Value) -> String {
        if !self.opts.container.is_empty() {
            return self.opts.container.clone();
        }
        let name = loop {
            let name = format!("debugger-{}", random_suffix());
            if ["containers", "initContainers", "ephemeralContainers"]
                .iter()
                .all(|list| find_container(pod, list, &name).is_none())
            {
                break name;
            }
        };
        if !self.opts.quiet {
            println!("Defaulting debug container name to {name}.");
        }
        name
    }

    /// `applyCustomProfile` and `applyCustomProfileEphemeral`: the `--custom`
    /// container strategically merged into the one called `name` in `list`.
    fn apply_custom_profile(&self, pod: &mut Value, list: &str, name: &str) -> Result<()> {
        let Some(custom) = &self.custom else {
            return Ok(());
        };
        let pod_name = pod["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let container = pod["spec"][list]
            .as_array_mut()
            .and_then(|cs| cs.iter_mut().find(|c| c["name"] == name));
        let Some(container) = container else {
            let kind = if list == "ephemeralContainers" {
                "ephemeral container"
            } else {
                "container"
            };
            anyhow::bail!("unable to find the {name} {kind} in the pod {pod_name}");
        };
        let mut custom = custom.clone();
        custom["name"] = json!(name);
        // The merge keys of a container's lists come from the pod's schema.
        let mut merged = apply_patch(
            &json!({"apiVersion": "v1", "kind": "Pod", "spec": {"containers": [container]}}),
            &json!({"spec": {"containers": [custom]}}),
            PatchType::StrategicMergePatch,
        )
        .map_err(|e| {
            anyhow::anyhow!("error creating three way patch to add debug container: {e}")
        })?;
        *container = merged["spec"]["containers"][0].take();
        Ok(())
    }

    /// `handleAttachPod`: wait for the container, attach to it, and print its
    /// logs when it has finished or cannot be attached to.
    async fn attach(&self, pod_name: &str, container: &str) -> Result<()> {
        let o = self.opts;
        let mut state = Value::Null;
        // `waitForContainer`.
        let pod = wait_for_pod_until(
            self.client,
            &self.namespace,
            pod_name,
            Duration::MAX,
            |event, pod| {
                if event == "DELETED" {
                    anyhow::bail!("pods \"\" not found");
                }
                let Some(status) = container_status(pod, container) else {
                    return Ok(false);
                };
                state = status["state"].clone();
                if state.get("running").is_some() || state.get("terminated").is_some() {
                    return Ok(true);
                }
                match state["waiting"]["message"].as_str() {
                    Some(message) if !o.quiet && !message.is_empty() => {
                        eprintln!("Warning: container {container}: {message}");
                    }
                    _ => {}
                }
                Ok(false)
            },
        )
        .await?;
        let logs = || {
            print_logs(
                self.client,
                &self.namespace,
                pod_name,
                &pod,
                container,
                // `defaultPodLogsTimeout`; the container already runs or ran.
                Duration::from_secs(20),
                o.quiet,
            )
        };
        if state.get("terminated").is_some() {
            return logs().await;
        }
        match attach::attach_pod(
            self.client,
            &pod,
            &self.namespace,
            Some(container),
            o.tty,
            o.interactive,
            o.quiet,
        )
        .await
        {
            Ok(()) => {
                // `reattachMessage` (attach.go).
                let raw = o.tty && std::io::stdin().is_terminal();
                if !o.quiet && o.interactive && raw && pod["spec"]["restartPolicy"] == "Always" {
                    if find_container(&pod, "ephemeralContainers", container).is_some() {
                        println!("Session ended, the ephemeral container will not be restarted but may be reattached using 'kubectl attach {pod_name} -c {container} -i -t' if it is still running");
                    } else {
                        println!("Session ended, resume using 'kubectl attach {pod_name} -c {container} -i -t' command when the pod is running");
                    }
                }
                Ok(())
            }
            Err(e) => {
                eprintln!(
                    "warning: couldn't attach to pod/{pod_name}, falling back to streaming logs: {e}"
                );
                logs().await
            }
        }
    }

    /// `debugByEphemeralContainer`.
    async fn debug_by_ephemeral_container(
        &self,
        pod_name: &str,
        pod: Value,
    ) -> Result<(String, String)> {
        let name = self.container_name(&pod);
        let ephemeral = build_ephemeral_container(&name, self.image, self.command, self.opts)?;
        let mut copied = pod.clone();
        let containers = &mut copied["spec"]["ephemeralContainers"];
        match containers.as_array_mut() {
            Some(list) => list.push(ephemeral),
            None => *containers = json!([ephemeral]),
        }
        self.applier
            .apply(&mut copied, &name, &Target::SamePod)
            .map_err(anyhow::Error::msg)?;
        self.apply_custom_profile(&mut copied, "ephemeralContainers", &name)?;
        display_warning(
            find_container(&copied, "ephemeralContainers", &name),
            &copied,
        );

        // `CreateTwoWayMergePatch`; only this list differs.
        let empty = serde_json::Map::new();
        let patch = diff_maps(
            pod.as_object().unwrap_or(&empty),
            copied.as_object().unwrap_or(&empty),
            "",
            |path| (path == "spec.ephemeralContainers").then_some(Some("name")),
        )
        .map_err(|e| anyhow::anyhow!("error creating patch to add debug container: {e}"))?;
        // `Request.Name`: a manifest without a name is refused here, not by
        // the builder.
        let target = path_segment("resource name", pod_name)?;
        let _: Value = self
            .client
            .patch(
                &format!(
                    "/api/v1/namespaces/{}/pods/{target}/ephemeralcontainers",
                    self.namespace
                ),
                &patch,
                "application/strategic-merge-patch+json",
            )
            .await
            .context("Failed to add ephemeral container to pod")?;
        Ok((pod_name.to_string(), name))
    }

    /// `generatePodCopyWithDebugContainer`: the copy and the name of its
    /// debug container, empty when `--set-image` is all there is to do.
    fn pod_copy(&self, pod: &Value) -> Result<(Value, String)> {
        let o = self.opts;
        let mut copied = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": o.copy_to, "namespace": self.namespace},
            "spec": pod["spec"],
        });
        for field in ["annotations", "labels"] {
            if let Some(v) = pod["metadata"].get(field) {
                copied["metadata"][field] = v.clone();
            }
        }
        let Some(spec) = copied["spec"].as_object_mut() else {
            anyhow::bail!("pod has no spec");
        };
        // A pod cannot be created with ephemeral containers.
        spec.remove("ephemeralContainers");
        if let Some(share) = o.share_processes {
            spec.insert("shareProcessNamespace".into(), json!(share));
        }
        if !o.same_node {
            spec.remove("nodeName");
        }
        let set_images = parse_string_to_string(&o.set_images)?;
        for c in spec
            .get_mut("containers")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            let image = c["name"]
                .as_str()
                .and_then(|n| set_images.get(n))
                .or_else(|| set_images.get("*"));
            if let Some(image) = image.filter(|i| !i.is_empty()) {
                c["image"] = json!(image);
            }
        }

        let mut name = o.container.clone();
        let existing = ["containers", "initContainers"]
            .into_iter()
            .find(|list| find_container(&copied, list, &name).is_some());
        let list = match existing {
            Some(list) => list,
            None => {
                if self.image.is_empty() {
                    if !set_images.is_empty() {
                        return Ok((copied, String::new()));
                    }
                    anyhow::bail!("you must specify image when creating new container");
                }
                name = self.container_name(&copied);
                let new = json!({"name": name, "terminationMessagePolicy": "File"});
                let containers = &mut copied["spec"]["containers"];
                match containers.as_array_mut() {
                    Some(list) => list.push(new),
                    None => *containers = json!([new]),
                }
                "containers"
            }
        };
        let env: Vec<Value> = parse_string_to_string(&o.env)?
            .into_iter()
            .map(|(k, v)| json!({"name": k, "value": v}))
            .collect();
        if let Some(c) = copied["spec"][list]
            .as_array_mut()
            .and_then(|cs| cs.iter_mut().find(|c| c["name"] == name.as_str()))
            .and_then(Value::as_object_mut)
        {
            if !self.command.is_empty() {
                if o.args_only {
                    c.insert("args".into(), json!(self.command));
                } else {
                    c.insert("command".into(), json!(self.command));
                    c.remove("args");
                }
            }
            if !env.is_empty() {
                c.insert("env".into(), json!(env));
            }
            if !self.image.is_empty() {
                c.insert("image".into(), json!(self.image));
            }
            if !o.pull_policy.is_empty() {
                c.insert("imagePullPolicy".into(), json!(o.pull_policy));
            }
            for (key, on) in [("stdin", o.interactive), ("tty", o.tty)] {
                if on {
                    c.insert(key.into(), json!(true));
                } else {
                    c.remove(key);
                }
            }
        }
        self.applier
            .apply(&mut copied, &name, &Target::PodCopy)
            .map_err(anyhow::Error::msg)?;
        self.apply_custom_profile(&mut copied, "containers", &name)?;
        Ok((copied, name))
    }

    /// `debugByCopy`.
    async fn debug_by_copy(&self, pod_name: &str, pod: &Value) -> Result<(String, String)> {
        let (copied, name) = self.pod_copy(pod)?;
        display_warning(find_container(&copied, "containers", &name), &copied);
        let pods = format!("/api/v1/namespaces/{}/pods", self.namespace);
        let _: Value = self.client.post(&pods, &copied).await?;
        if self.opts.replace {
            // `Request.Name`, after the copy has been created, as `debugByCopy`.
            let original = path_segment("resource name", pod_name)?;
            self.client
                .delete_checked(
                    &format!("{pods}/{original}"),
                    &json!({"apiVersion": "v1", "kind": "DeleteOptions",
                            "gracePeriodSeconds": 0}),
                )
                .await?;
        }
        Ok((self.opts.copy_to.clone(), name))
    }

    /// `generateNodeDebugPod` and the create of `visitNode`.
    async fn debug_node(&self, node_name: &str) -> Result<(String, String)> {
        let o = self.opts;
        let pod_name = format!("node-debugger-{node_name}-{}", random_suffix());
        let cname = if o.container.is_empty() {
            "debugger"
        } else {
            &o.container
        };
        if !o.quiet {
            println!(
                "Creating debugging pod {pod_name} with container {cname} on node {node_name}."
            );
        }
        let mut container = build_ephemeral_container(cname, self.image, self.command, o)?;
        if let Some(m) = container.as_object_mut() {
            m.remove("targetContainerName");
        }
        let mut pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "labels": {"app.kubernetes.io/managed-by": "kubectl-debug"},
            },
            "spec": {
                "containers": [container],
                "nodeName": node_name,
                "restartPolicy": "Never",
                "tolerations": [{"operator": "Exists"}],
            }
        });
        self.applier
            .apply(&mut pod, cname, &Target::Node)
            .map_err(anyhow::Error::msg)?;
        self.apply_custom_profile(&mut pod, "containers", cname)?;
        let _: Value = self
            .client
            .post(&format!("/api/v1/namespaces/{}/pods", self.namespace), &pod)
            .await
            .context("Failed to create node debug pod")?;
        Ok((pod_name, cname.to_string()))
    }
}

#[cfg(test)]
mod env_tty_tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn env_comma_list_repeated_last_wins() {
        let m = parse_string_to_string(&s(&["A=1,B=2", "B=3", "C="])).unwrap();
        let got: Vec<_> = m.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        assert_eq!(got, vec![("A", "1"), ("B", "3"), ("C", "")]);
    }

    #[test]
    fn env_single_equals_keeps_whole_value_with_commas() {
        let m = parse_string_to_string(&s(&["MY_VALUE=hello,world"])).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(m["MY_VALUE"], "hello,world");
    }

    #[test]
    fn env_single_equals_trims_surrounding_quotes() {
        let m = parse_string_to_string(&s(&["\"A=b c\""])).unwrap();
        assert_eq!(m["A"], "b c");
    }

    #[test]
    fn env_no_equals_is_error() {
        let e = parse_string_to_string(&s(&["ABC"])).unwrap_err();
        assert_eq!(e.to_string(), "ABC must be formatted as key=value");
    }

    #[test]
    fn env_csv_path_and_quoted_field_with_comma() {
        let m = parse_string_to_string(&s(&["A=x=y,B=2"])).unwrap();
        assert_eq!((m["A"].as_str(), m["B"].as_str()), ("x=y", "2"));
        let m = parse_string_to_string(&s(&["A=1,\"B=1,2\",C=3"])).unwrap();
        assert_eq!(m["B"], "1,2");
        assert_eq!(m["C"], "3");
    }

    #[test]
    fn env_csv_bare_quote_is_error() {
        let e = parse_string_to_string(&s(&["A=1,B=x\"y"])).unwrap_err();
        assert!(e.to_string().contains("bare"), "{e}");
        assert!(parse_string_to_string(&s(&["A=1,\"B=2\"x"])).is_err());
        assert!(parse_string_to_string(&s(&["A=1,\"B=2"])).is_err());
    }

    #[test]
    fn env_csv_bare_cr_is_data_and_crlf_normalised() {
        // Bare CR does not end the record: one pair, value keeps the CR.
        let m = parse_string_to_string(&s(&["A=x=y\rB=2"])).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(m["A"], "x=y\rB=2");
        // CRLF inside a quoted field becomes LF; a bare CR is kept.
        let m = parse_string_to_string(&s(&["A=1,\"B=a\r\nb\rc\""])).unwrap();
        assert_eq!(m["B"], "a\nb\rc");
        // Trailing CRLF / LF / lone CR terminators are accepted.
        for tail in ["\r\n", "\n", "\r"] {
            let m = parse_string_to_string(&s(&[&format!("A=1,B=2{tail}")])).unwrap();
            assert_eq!((m["A"].as_str(), m["B"].as_str()), ("1", "2"));
        }
        // Later lines are ignored, empty leading lines skipped.
        let m = parse_string_to_string(&s(&["\r\nA=1,B=2\r\nignored"])).unwrap();
        assert_eq!(m.len(), 2);
    }

    #[test]
    fn env_malformed_is_error() {
        let e = parse_string_to_string(&s(&["A=1,B=2,C"])).unwrap_err();
        assert_eq!(e.to_string(), "C must be formatted as key=value");
    }

    #[test]
    fn env_builds_sorted_env_vars() {
        let o = DebugContainerOptions {
            env: s(&["B=2,A=1"]),
            ..Default::default()
        };
        let ec = build_ephemeral_container("d", "img", &[], &o).unwrap();
        assert_eq!(
            ec["env"],
            json!([{"name":"A","value":"1"},{"name":"B","value":"2"}])
        );
    }

    #[test]
    fn tty_requires_stdin() {
        let o = DebugContainerOptions {
            tty: true,
            ..Default::default()
        };
        assert_eq!(
            o.validate().unwrap_err().to_string(),
            "-i/--stdin is required for containers with -t/--tty=true"
        );
        let ok = DebugContainerOptions {
            tty: true,
            interactive: true,
            ..Default::default()
        };
        assert!(ok.validate().is_ok());
    }
}
