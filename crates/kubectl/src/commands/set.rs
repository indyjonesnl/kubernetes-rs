//! `kubectl set`: `kubectl/pkg/cmd/set/set_{image,resources,selector,
//! serviceaccount,subject}.go` (release-1.35), and the helpers `set env` uses.

use super::pair_command::{infos, Info, Infos, PairArgs};
use super::patch::{print_object, printer};
use super::set_env::{pod_spec_pointer, strategic_patch, EnvOptions};
use crate::record::Recorder;
use crate::resource_builder::aggregate;
use crate::types::{SetCommands, SetFileArgs, SetFlags};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::label_selector::{LabelOperator, LabelSelector};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

/// `resource.LocalResourceError` (cli-runtime/pkg/resource/builder.go:125).
const LOCAL_RESOURCE_ERROR: &str =
    "error: you must specify resources by --filename when --local is set.
Example resource specifications include:
   '-f rsrc.yaml'
   '--filename=rsrc.json'";

/// Which objects a `set` subcommand changes, and what it does with them.
#[derive(Debug, Clone, Default)]
pub struct SetOptions {
    pub flags: SetFlags,
    pub files: SetFileArgs,
    pub selector: Option<String>,
    pub namespace: String,
    pub enforce_namespace: bool,
}

impl SetOptions {
    fn has_files(&self) -> bool {
        !self.flags.filename.is_empty() || self.files.kustomize.is_some()
    }

    fn all_and_selector(&self) -> bool {
        self.flags.all && self.selector.as_deref().is_some_and(|s| !s.is_empty())
    }

    /// `cmdutil.GetDryRunStrategy`.
    fn dry_run(&self) -> Result<&'static str> {
        super::label::validate_dry_run(&self.flags.dry_run).map_err(anyhow::Error::msg)
    }

    /// The `Validate` checks `resources`, `serviceaccount` and `subject` share.
    fn validate(&self) -> Result<&'static str> {
        let dry_run = self.dry_run()?;
        if self.flags.local && dry_run == "server" {
            bail!("{LOCAL_AND_SERVER}");
        }
        if self.all_and_selector() {
            bail!("{ALL_AND_SELECTOR}");
        }
        Ok(dry_run)
    }

    /// The builder chain of `Complete`.
    async fn find(&self, client: &ApiClient, resources: &[String]) -> Result<Infos> {
        if !self.has_files() && resources.is_empty() {
            bail!("{NO_RESOURCES}");
        }
        let builder = PairArgs {
            namespace: self.namespace.clone(),
            enforce_namespace: self.enforce_namespace,
            filenames: self.flags.filename.clone(),
            recursive: self.files.recursive,
            kustomize: self.files.kustomize.clone(),
            selector: self.selector.clone(),
            all: self.flags.all,
            local: self.flags.local,
            ..Default::default()
        };
        infos(client, &builder, resources).await
    }
}

const LOCAL_AND_SERVER: &str =
    "cannot specify --local and --dry-run=server - did you mean --dry-run=client?";
const ALL_AND_SELECTOR: &str = "cannot set --all and --selector at the same time";
const NO_RESOURCES: &str =
    "one or more resources must be specified as <resource> <name> or <resource>/<name>";

/// What the subcommands do differently in `Run`.
struct Patching {
    /// The printer's operation, e.g. `image updated`.
    operation: &'static str,
    /// Precedes the server's error.
    patch_failed: &'static str,
    /// `set selector` sends and prints an empty patch, and reports errors
    /// without the object's name.
    selector: bool,
    /// `--resource-version`: taken out of the original, so it is in the patch.
    resource_version: Option<String>,
}

/// `CalculatePatches` and the loop over them. `mutate` returns false for an
/// object it leaves out (`patch.After == nil`); errors it reports without
/// failing go into its second argument.
async fn run_patches(
    client: &ApiClient,
    o: &SetOptions,
    found: Vec<Info>,
    how: Patching,
    mut errors: Vec<anyhow::Error>,
    mut mutate: impl FnMut(&mut Value, &mut Vec<anyhow::Error>) -> Result<bool>,
) -> Result<()> {
    let dry_run = o.dry_run()?;
    let format = printer(o.flags.output.as_deref())?;
    let mut out = std::io::stdout();
    for Info { path, mut object } in found {
        let mut original = object.clone();
        if let Some(version) = &how.resource_version {
            if let Some(meta) = original["metadata"].as_object_mut() {
                meta.remove("resourceVersion");
            }
            object["metadata"]["resourceVersion"] = json!(version);
        }
        let patch = match mutate(&mut object, &mut errors) {
            Ok(false) => continue,
            Ok(true) => strategic_patch(&original, &object),
            Err(e) => Err(e),
        };
        let patch = match patch {
            Ok(patch) => patch,
            Err(e) if how.selector => {
                errors.push(e);
                continue;
            }
            Err(e) => {
                errors.push(anyhow!(
                    "error: {} {e}",
                    object_name(path.as_deref(), &object)
                ));
                continue;
            }
        };
        // no changes
        if patch == json!({}) && !how.selector {
            continue;
        }
        if let Some(path) = path.filter(|_| dry_run != "client") {
            let url = super::label::patch_url(&path, dry_run == "server", &o.flags.field_manager);
            match client
                .patch::<_, Value>(&url, &patch, "application/strategic-merge-patch+json")
                .await
            {
                Ok(patched) => object = patched,
                Err(e) => {
                    errors.push(anyhow!("{}{e}", how.patch_failed));
                    continue;
                }
            }
        }
        print_object(
            &mut out,
            format.as_ref(),
            object,
            how.operation,
            dry_run,
            o.flags.show_managed_fields,
        )?;
    }
    out.flush()?;
    aggregate(errors).map_or(Ok(()), Err)
}

/// `Info.ObjectName` (cli-runtime/pkg/resource/visitor.go:149).
fn object_name(path: Option<&str>, object: &Value) -> String {
    let resource = match path {
        Some(path) => path.rsplit('/').nth(1).unwrap_or_default().to_string(),
        None => object["kind"].as_str().unwrap_or_default().to_lowercase(),
    };
    let name = object
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    format!("{resource}/{name}")
}

/// Fails as `builder.Do().Infos()` does under `ContinueOnError`.
fn all_found(found: Infos) -> Result<Vec<Info>> {
    aggregate(found.errors).map_or(Ok(found.infos), Err)
}

/// Dispatch set subcommands.
pub async fn execute_set(
    client: &ApiClient,
    command: SetCommands,
    default_namespace: &str,
    enforce_namespace: bool,
    recorder: &Recorder,
) -> Result<()> {
    let options = |flags: SetFlags, files: SetFileArgs, selector: Option<String>| SetOptions {
        namespace: flags
            .namespace
            .clone()
            .unwrap_or_else(|| default_namespace.to_string()),
        enforce_namespace: enforce_namespace || flags.namespace.is_some(),
        flags,
        files,
        selector,
    };
    match command {
        SetCommands::Image {
            args,
            flags,
            files,
            selector,
            record: _,
        } => execute_image(client, &options(flags, files, selector), &args, recorder).await,
        SetCommands::Env {
            args,
            env,
            from,
            prefix,
            keys,
            overwrite,
            namespace,
            container,
            list,
            resolve,
            filename,
            recursive,
            kustomize,
            selector,
            all,
            local,
            dry_run,
            output,
            show_managed_fields,
            field_manager,
        } => {
            let options = EnvOptions {
                args,
                env,
                from,
                prefix,
                keys,
                overwrite,
                enforce_namespace: enforce_namespace || namespace.is_some(),
                namespace: namespace.unwrap_or_else(|| default_namespace.to_string()),
                container,
                list,
                resolve,
                filenames: filename,
                recursive,
                kustomize,
                selector,
                all,
                local,
                dry_run,
                output,
                show_managed_fields,
                field_manager,
            };
            super::set_env::run(client, &options, &mut std::io::stdout()).await
        }
        SetCommands::Resources {
            args,
            flags,
            files,
            selector,
            containers,
            limits,
            requests,
            record: _,
        } => {
            execute_resources(
                client,
                &options(flags, files, selector),
                &args,
                &containers,
                limits.as_deref().unwrap_or(""),
                requests.as_deref().unwrap_or(""),
                recorder,
            )
            .await
        }
        SetCommands::Selector {
            args,
            flags,
            recursive,
            resource_version,
            record: _,
        } => {
            let files = SetFileArgs {
                recursive,
                kustomize: None,
            };
            execute_selector(
                client,
                &options(flags, files, None),
                &args,
                resource_version.filter(|v| !v.is_empty()),
                recorder,
            )
            .await
        }
        SetCommands::ServiceAccount {
            args,
            flags,
            files,
            record: _,
        } => execute_serviceaccount(client, &options(flags, files, None), &args, recorder).await,
        SetCommands::Subject {
            args,
            flags,
            files,
            selector,
            serviceaccount,
            user,
            group,
        } => {
            let subjects = Subjects {
                users: user,
                groups: group,
                service_accounts: serviceaccount,
            };
            execute_subject(client, &options(flags, files, selector), &args, &subjects).await
        }
    }
}

/// `SetImageOptions.Complete`, `Validate` and `Run` (set_image.go).
pub async fn execute_image(
    client: &ApiClient,
    o: &SetOptions,
    args: &[String],
    recorder: &Recorder,
) -> Result<()> {
    o.dry_run()?;
    let (resources, image_args) = get_resources_and_pairs(args, "image")?;
    let images = parse_pairs(&image_args, "image")?;
    if o.flags.local && !resources.is_empty() {
        bail!("{LOCAL_RESOURCE_ERROR}");
    }
    validate_image_args(o, &resources, &images)?;
    let found = all_found(o.find(client, &resources).await?)?;
    let how = Patching {
        operation: "image updated",
        patch_failed: "failed to patch image update to pod template: ",
        selector: false,
        resource_version: None,
    };
    run_patches(client, o, found, how, Vec::new(), |object, errors| {
        let pointer = pod_spec_pointer(object)?;
        if let Some(spec) = object.pointer_mut(pointer) {
            errors.extend(update_images(spec, &images));
        }
        recorder.record(object);
        Ok(true)
    })
    .await
}

/// `cmdutil.GetResourcesAndPairs` (cmd/util/helpers.go:757): resources come
/// first, then `KEY=VALUE` / `KEY-` pairs.
pub fn get_resources_and_pairs(
    args: &[String],
    pair_type: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    let (mut resources, mut pairs) = (Vec::new(), Vec::new());
    let mut found_pair = false;
    for s in args {
        let non_resource =
            (s.contains('=') && !s.starts_with('=')) || (s.ends_with('-') && s != "-");
        match (found_pair, non_resource) {
            (false, true) => {
                found_pair = true;
                pairs.push(s.clone());
            }
            (true, true) => pairs.push(s.clone()),
            (false, false) => resources.push(s.clone()),
            (true, false) => {
                anyhow::bail!("all resources must be specified before {pair_type} changes: {s}")
            }
        }
    }
    Ok((resources, pairs))
}

/// `cmdutil.ParsePairs` with `supportRemove == false` (helpers.go:778). Later
/// pairs for the same key win, as map assignment does.
pub fn parse_pairs(
    pair_args: &[String],
    pair_type: &str,
) -> Result<std::collections::BTreeMap<String, String>> {
    let mut new_pairs = std::collections::BTreeMap::new();
    let mut invalid: Vec<&str> = Vec::new();
    for p in pair_args {
        match p.split_once('=') {
            Some((k, v)) if !p.starts_with('=') => {
                new_pairs.insert(k.to_string(), v.to_string());
            }
            _ => invalid.push(p),
        }
    }
    if !invalid.is_empty() {
        anyhow::bail!("invalid {pair_type} format: {}", invalid.join(", "));
    }
    Ok(new_pairs)
}

/// `cmdutil.ParsePairs` with `supportRemove == true`: `key=value` pairs, and
/// the keys of `key-` arguments.
pub fn parse_pairs_with_removals(
    pair_args: &[String],
    pair_type: &str,
) -> Result<(std::collections::BTreeMap<String, String>, Vec<String>)> {
    let (removals, pairs): (Vec<String>, Vec<String>) = pair_args
        .iter()
        .cloned()
        .partition(|p| !p.contains('=') && p.ends_with('-') && p != "-");
    let removals = removals.iter().map(|p| p[..p.len() - 1].to_string());
    Ok((parse_pairs(&pairs, pair_type)?, removals.collect()))
}

/// `SetImageOptions.Validate` (set_image.go:177).
pub fn validate_image_args(
    o: &SetOptions,
    resources: &[String],
    images: &BTreeMap<String, String>,
) -> Result<()> {
    let mut errors: Vec<&str> = Vec::new();
    if o.all_and_selector() {
        errors.push(ALL_AND_SELECTOR);
    }
    if resources.is_empty() && !o.has_files() {
        errors.push(NO_RESOURCES);
    }
    if images.is_empty() {
        errors.push("at least one image update is required");
    } else if images.len() > 1 && images.contains_key("*") {
        errors.push("all containers are already specified by *, but saw more than one container_name=container_image pairs");
    }
    if o.flags.local && o.dry_run()? == "server" {
        errors.push(LOCAL_AND_SERVER);
    }
    // utilerrors.NewAggregate: one error prints as is, several as "[a, b]".
    match errors.as_slice() {
        [] => Ok(()),
        [one] => bail!("{one}"),
        _ => bail!("[{}]", errors.join(", ")),
    }
}

/// `setImage` (set_image.go:277): set `image` on every container of
/// `containers` named `name` (or all, for `*`); whether any was found.
pub fn set_image(containers: &mut [Value], name: &str, image: &str) -> bool {
    let mut found = false;
    for c in containers.iter_mut() {
        if c.get("name").and_then(|n| n.as_str()) == Some(name) || name == "*" {
            found = true;
            c["image"] = Value::String(image.to_string());
        }
    }
    found
}

/// The body of `SetImageOptions.Run`'s patch function (set_image.go:211-232)
/// against one pod spec: the `unable to find container named` errors.
/// `ResolveImage` is the identity (`resolveImageFunc`, :334).
pub fn update_images(spec: &mut Value, images: &BTreeMap<String, String>) -> Vec<anyhow::Error> {
    let mut errors = Vec::new();
    for (name, image) in images {
        let mut found = false;
        for field in ["initContainers", "containers"] {
            if let Some(list) = spec.get_mut(field).and_then(Value::as_array_mut) {
                found |= set_image(list, name, image);
            }
        }
        if !found {
            errors.push(anyhow!("error: unable to find container named {name:?}"));
        }
    }
    errors
}

/// Update environment variables on a resource.
///
/// Usage: `kubectl set env deployment/registry STORAGE_DIR=/local`
///
/// [`super::set_env::run`] with the default flags.
pub async fn execute_env(
    client: &ApiClient,
    resource: &str,
    env_vars: &[String],
    namespace: &str,
    container_name: Option<&str>,
    list: bool,
) -> Result<()> {
    let options = EnvOptions {
        args: std::iter::once(resource.to_string())
            .chain(env_vars.iter().cloned())
            .collect(),
        namespace: namespace.to_string(),
        container: container_name.unwrap_or("*").to_string(),
        list,
        ..Default::default()
    };
    super::set_env::run(client, &options, &mut std::io::stdout()).await
}

/// `IsEnvironmentArgument` (cmd/set/env/env_parse.go:35): the regexp
/// `(?ms)^(.+)\=(.*)$` matches iff there is an `=` after at least one char.
pub fn is_environment_argument(s: &str) -> bool {
    s.char_indices().any(|(i, c)| c == '=' && i > 0)
}

/// `SplitEnvironmentFromResources` (env_parse.go:40): resources come first,
/// then environment arguments (`KEY=VALUE` or `KEY-`). `None` when a resource
/// follows an environment argument.
pub fn split_environment_from_resources(args: &[String]) -> Option<(Vec<String>, Vec<String>)> {
    let (mut resources, mut env_args) = (Vec::new(), Vec::new());
    let mut first = true;
    for s in args {
        let is_env = is_environment_argument(s) || s.ends_with('-');
        match (first, is_env) {
            (true, true) => {
                first = false;
                env_args.push(s.clone());
            }
            (false, true) => env_args.push(s.clone()),
            (true, false) => resources.push(s.clone()),
            (false, false) => return None,
        }
    }
    Some((resources, env_args))
}

fn env_var(name: &str, value: &str) -> Value {
    json!({"name": name, "value": value})
}

/// `readEnv` (env_parse.go:125): `KEY=VALUE` lines, `#` starts a comment.
fn read_env(r: &mut dyn std::io::Read) -> Result<Vec<Value>> {
    use std::io::BufRead;
    let mut env = Vec::new();
    for line in std::io::BufReader::new(r).lines() {
        let line = line?;
        let spec = line.split('#').next().unwrap_or("");
        if let Some((k, v)) = spec.split_once('=') {
            env.push(env_var(k, v));
        }
    }
    Ok(env)
}

/// `ParseEnv` (env_parse.go:108) via `parseIntoEnvVar` (:55): the variables to
/// set, the names to remove, and whether stdin was read (`-`). The same
/// variable cannot be both modified and removed.
pub fn parse_env(
    spec: &[String],
    mut default_reader: Option<&mut dyn std::io::Read>,
) -> Result<(Vec<Value>, Vec<String>, bool)> {
    const TYPE: &str = "environment variable";
    let mut env = Vec::new();
    let mut exists = std::collections::HashSet::new();
    let mut remove: Vec<String> = Vec::new();
    let mut used_stdin = false;
    for env_spec in spec {
        if env_spec == "-" {
            let Some(r) = default_reader.as_deref_mut() else {
                anyhow::bail!("when '-' is used, STDIN must be open");
            };
            env.extend(read_env(r)?);
            used_stdin = true;
        } else if let Some((k, v)) = env_spec.split_once('=') {
            let errs = kubernetes_rs_validation_base::metav1::is_env_var_name(k);
            if !errs.is_empty() {
                anyhow::bail!("{k:?} is not a valid key name: {}", errs.join(";"));
            }
            exists.insert(k.to_string());
            env.push(env_var(k, v));
        } else if let Some(key) = env_spec.strip_suffix('-') {
            remove.push(key.to_string());
        } else {
            anyhow::bail!("unknown {TYPE}: {env_spec}");
        }
    }
    if remove.iter().any(|r| exists.contains(r)) {
        anyhow::bail!("can not both modify and remove the same {TYPE} in the same command");
    }
    Ok((env, remove, used_stdin))
}

fn env_name(e: &Value) -> &str {
    e.get("name").and_then(|n| n.as_str()).unwrap_or("")
}

/// `findEnv` (cmd/set/helper.go:125).
pub fn find_env<'a>(env: &'a [Value], name: &str) -> Option<&'a Value> {
    env.iter().find(|e| env_name(e) == name)
}

/// `updateEnv` (helper.go:140): adds and deletes environment variables. An
/// added variable replaces every existing one of the same name; removing a
/// variable removes every existing one of that name; unrelated duplicates are
/// left intact; a removal wins over an addition.
pub fn update_env(existing: &[Value], env: &[Value], remove: &[String]) -> Vec<Value> {
    let mut out = Vec::new();
    let mut covered: std::collections::HashSet<String> = remove.iter().cloned().collect();
    for e in existing {
        if covered.contains(env_name(e)) {
            continue;
        }
        if let Some(newer) = find_env(env, env_name(e)) {
            covered.insert(env_name(e).to_string());
            out.push(newer.clone());
            continue;
        }
        out.push(e.clone());
    }
    for e in env {
        if covered.contains(env_name(e)) {
            continue;
        }
        covered.insert(env_name(e).to_string());
        out.push(e.clone());
    }
    out
}

/// `validateNoOverwrites` (set_env.go:186): without `--overwrite`, a variable
/// that already has a different value is an error.
pub fn validate_no_overwrites(existing: &[Value], env: &[Value]) -> Result<()> {
    for e in env {
        if let Some(current) = find_env(existing, env_name(e)) {
            let (cv, ev) = (current.get("value"), e.get("value"));
            if cv.and_then(|v| v.as_str()).unwrap_or("")
                != ev.and_then(|v| v.as_str()).unwrap_or("")
            {
                anyhow::bail!(
                    "'{}' already has a value ({}), and --overwrite is false",
                    env_name(current),
                    cv.and_then(|v| v.as_str()).unwrap_or("")
                );
            }
        }
    }
    Ok(())
}

/// `contains` (set_env.go:195): an empty key list contains every key.
pub fn env_keys_contain(key: &str, key_list: &[String]) -> bool {
    key_list.is_empty() || key_list.iter().any(|k| k == key)
}

/// `keyToEnvName` (set_env.go:208): upper-cased with every character outside
/// `[a-zA-Z0-9_]` replaced by `_`. The caller prints the
/// `key %s transferred to %s` warning when the result differs.
pub fn key_to_env_name(key: &str) -> String {
    key.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect::<String>()
        .to_uppercase()
}

/// `selectString` (cmd/set/helper.go:46): `spec` is a string with a non-greedy
/// `*` wildcard. Ported with its quirks (relative `pos`, `next < pos`).
pub fn select_string(s: &str, spec: &str) -> bool {
    if spec == "*" {
        return true;
    }
    if !spec.contains('*') {
        return s == spec;
    }
    let mut pos: i64 = 0;
    let parts: Vec<&str> = spec.split('*').collect();
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        let tail = s.get(pos as usize..).unwrap_or("");
        let next: i64 = tail.find(part).map_or(-1, |n| n as i64);
        if next < pos
            || (i == 0 && pos != 0)
            || (i == parts.len() - 1 && s.len() as i64 != part.len() as i64 + next)
        {
            return false;
        }
        pos = next;
    }
    true
}

/// `SetResourcesOptions.Complete`, `Validate` and `Run` (set_resources.go).
async fn execute_resources(
    client: &ApiClient,
    o: &SetOptions,
    args: &[String],
    containers: &str,
    limits: &str,
    requests: &str,
    recorder: &Recorder,
) -> Result<()> {
    o.dry_run()?;
    if o.flags.local && !args.is_empty() {
        bail!("{LOCAL_RESOURCE_ERROR}");
    }
    o.validate()?;
    if limits.is_empty() && requests.is_empty() {
        bail!(
            "you must specify an update to requests or limits (in the form of --requests/--limits)"
        );
    }
    let limits = parse_resource_spec(Some(limits))?;
    let requests = parse_resource_spec(Some(requests))?;
    let found = all_found(o.find(client, args).await?)?;
    let how = Patching {
        operation: "resource requirements updated",
        patch_failed: "failed to patch resources update to pod template ",
        selector: false,
        resource_version: None,
    };
    run_patches(client, o, found, how, Vec::new(), |object, errors| {
        let pointer = pod_spec_pointer(object)?;
        let matched = object
            .pointer_mut(pointer)
            .is_some_and(|spec| update_resources(spec, containers, &limits, &requests));
        if !matched {
            errors.push(anyhow!(
                "error: unable to find container named {containers}"
            ));
            return Ok(false);
        }
        recorder.record(object);
        Ok(true)
    })
    .await
}

/// The body of `SetResourcesOptions.Run`'s patch function (set_resources.go:
/// 214-238): set the limits and requests on every selected container, init
/// containers included; whether any container was selected.
pub fn update_resources(
    spec: &mut Value,
    selector: &str,
    limits: &BTreeMap<String, String>,
    requests: &BTreeMap<String, String>,
) -> bool {
    let mut matched = false;
    for field in ["containers", "initContainers"] {
        let list = spec.get_mut(field).and_then(Value::as_array_mut);
        for c in list.into_iter().flatten() {
            if !select_string(c["name"].as_str().unwrap_or(""), selector) {
                continue;
            }
            matched = true;
            for (key, want) in [("limits", limits), ("requests", requests)] {
                for (k, v) in want {
                    c["resources"][key][k] = json!(v);
                }
            }
        }
    }
    matched
}

/// `getResourcesAndSelector` (set_selector.go) and `ParseToLabelSelector`:
/// the `matchLabels`, or the `%v` of the match expressions.
fn parse_selector(selector: &str) -> Result<Result<BTreeMap<String, String>, String>> {
    let parsed = LabelSelector::parse(selector)
        .map_err(|e| anyhow!("couldn't parse the selector string \"{selector}\": {e}"))?;
    let (mut labels, mut expressions) = (BTreeMap::new(), Vec::new());
    for r in parsed.requirements {
        let mut values = r.values.unwrap_or_default();
        values.sort();
        let operator = match r.operator {
            LabelOperator::Equals | LabelOperator::DoubleEquals => {
                let [value] = values.as_slice() else {
                    bail!("equals operator must have exactly one value");
                };
                labels.insert(r.key, value.clone());
                continue;
            }
            LabelOperator::In => "In",
            LabelOperator::NotIn => "NotIn",
            LabelOperator::Exists => "Exists",
            LabelOperator::DoesNotExist => "DoesNotExist",
            LabelOperator::NotEquals => bail!("\"!=\" is not a valid label selector operator"),
            LabelOperator::GreaterThan => bail!("\"gt\" is not a valid label selector operator"),
            LabelOperator::LessThan => bail!("\"lt\" is not a valid label selector operator"),
        };
        expressions.push(format!("{{{} {operator} [{}]}}", r.key, values.join(" ")));
    }
    Ok(if expressions.is_empty() {
        Ok(labels)
    } else {
        Err(format!("[{}]", expressions.join(" ")))
    })
}

/// `SetSelectorOptions.Complete`, `Validate` and `RunSelector`
/// (set_selector.go).
async fn execute_selector(
    client: &ApiClient,
    o: &SetOptions,
    args: &[String],
    resource_version: Option<String>,
    recorder: &Recorder,
) -> Result<()> {
    o.dry_run()?;
    let Some((selector, resources)) = args.split_last() else {
        bail!("one selector is required");
    };
    let selector = parse_selector(selector)?;
    if o.flags.local && !resources.is_empty() {
        bail!("{LOCAL_RESOURCE_ERROR}");
    }
    // `--local` only changes what it prints; a server dry run has no server.
    let found = o.find(client, resources).await?;
    let how = Patching {
        operation: "selector updated",
        patch_failed: "",
        selector: true,
        resource_version,
    };
    // `RunSelector` visits with `ContinueOnError`: the others are still set.
    run_patches(client, o, found.infos, how, found.errors, |object, _| {
        if object["apiVersion"] != "v1" || object["kind"] != "Service" {
            bail!("setting a selector is only supported for Services");
        }
        let labels = selector.as_ref().map_err(|expressions| {
            anyhow!("match expression {expressions} not supported on this object")
        })?;
        if let Some(spec) = object["spec"].as_object_mut() {
            if labels.is_empty() {
                spec.remove("selector");
            } else {
                spec.insert("selector".into(), json!(labels));
            }
        } else {
            object["spec"]["selector"] = json!(labels);
        }
        recorder.record(object);
        Ok(true)
    })
    .await
}

/// `SetServiceAccountOptions.Complete` and `Run` (set_serviceaccount.go).
async fn execute_serviceaccount(
    client: &ApiClient,
    o: &SetOptions,
    args: &[String],
    recorder: &Recorder,
) -> Result<()> {
    o.validate()?;
    let Some((name, resources)) = args.split_last() else {
        bail!("serviceaccount is required");
    };
    // `--local` does not look at the resource arguments.
    let resources = if o.flags.local { &[] } else { resources };
    let found = all_found(o.find(client, resources).await?)?;
    let how = Patching {
        operation: "serviceaccount updated",
        patch_failed: "failed to patch ServiceAccountName ",
        selector: false,
        resource_version: None,
    };
    run_patches(client, o, found, how, Vec::new(), |object, _| {
        let pointer = pod_spec_pointer(object)?;
        if let Some(spec) = object.pointer_mut(pointer) {
            spec["serviceAccountName"] = json!(name);
        }
        recorder.record(object);
        Ok(true)
    })
    .await
}

/// `--user`, `--group` and `--serviceaccount` of `set subject`.
struct Subjects {
    users: Vec<String>,
    groups: Vec<String>,
    service_accounts: Vec<String>,
}

impl Subjects {
    /// The subjects to add, each list sorted and without duplicates
    /// (set_subject.go `Run`).
    fn targets(&self, namespace: &str) -> Vec<Value> {
        let set = |v: &[String]| v.iter().cloned().collect::<BTreeSet<_>>();
        let mut out = Vec::new();
        for (kind, names) in [("User", &self.users), ("Group", &self.groups)] {
            out.extend(set(names).into_iter().map(
                |name| json!({"kind": kind, "apiGroup": "rbac.authorization.k8s.io", "name": name}),
            ));
        }
        for account in set(&self.service_accounts) {
            let (ns, name) = account.split_once(':').unwrap_or(("", &account));
            let ns = if ns.is_empty() { namespace } else { ns };
            out.push(json!({"kind": "ServiceAccount", "namespace": ns, "name": name}));
        }
        out
    }
}

/// `rbacv1.Subject` equality, absent fields being empty.
fn same_subject(a: &Value, b: &Value) -> bool {
    ["kind", "apiGroup", "name", "namespace"]
        .iter()
        .all(|f| a[*f].as_str().unwrap_or("") == b[*f].as_str().unwrap_or(""))
}

/// `SubjectOptions.Complete`, `Validate` and `Run` (set_subject.go).
async fn execute_subject(
    client: &ApiClient,
    o: &SetOptions,
    args: &[String],
    subjects: &Subjects,
) -> Result<()> {
    o.dry_run()?;
    if o.flags.local && !args.is_empty() {
        bail!("{LOCAL_RESOURCE_ERROR}");
    }
    let found = all_found(o.find(client, args).await?)?;
    o.validate()?;
    if subjects.users.is_empty()
        && subjects.groups.is_empty()
        && subjects.service_accounts.is_empty()
    {
        bail!("you must specify at least one value of user, group or serviceaccount");
    }
    for account in &subjects.service_accounts {
        let tokens: Vec<&str> = account.split(':').collect();
        if tokens.len() != 2 || tokens[1].is_empty() {
            bail!("serviceaccount must be <namespace>:<name>");
        }
        if tokens[0].is_empty()
            && found
                .iter()
                .any(|i| i.object["kind"] == "ClusterRoleBinding")
        {
            bail!("serviceaccount must be <namespace>:<name>, namespace must be specified");
        }
    }
    let targets = subjects.targets(&o.namespace);
    let how = Patching {
        operation: "subjects updated",
        patch_failed: "failed to patch subjects to rolebinding: ",
        selector: false,
        resource_version: None,
    };
    run_patches(client, o, found, how, Vec::new(), |object, _| {
        if !matches!(
            object["kind"].as_str(),
            Some("RoleBinding" | "ClusterRoleBinding")
        ) {
            bail!("setting subjects is only supported for RoleBinding/ClusterRoleBinding");
        }
        let existing = object["subjects"].as_array().cloned().unwrap_or_default();
        let added: Vec<Value> = targets
            .iter()
            .filter(|t| !existing.iter().any(|e| same_subject(e, t)))
            .cloned()
            .collect();
        if added.is_empty() {
            return Ok(false);
        }
        object["subjects"] = Value::Array([existing, added].concat());
        Ok(true)
    })
    .await
}

/// `populateResourceListV1` (cmd/util/../generate/versioned/run.go:133):
/// `<resource>=<quantity>,...`, each quantity parsed with `ParseQuantity` and
/// printed in canonical form. Strict: a statement must have exactly one `=`.
pub fn parse_resource_spec(
    spec: Option<&str>,
) -> Result<std::collections::BTreeMap<String, String>> {
    let mut map = std::collections::BTreeMap::new();
    let Some(spec) = spec.filter(|s| !s.is_empty()) else {
        return Ok(map);
    };
    for statement in spec.split(',') {
        let parts: Vec<&str> = statement.split('=').collect();
        if parts.len() != 2 {
            anyhow::bail!("Invalid argument syntax {statement}, expected <resource>=<value>");
        }
        let q = kubernetes_rs_common::quantity::Quantity::parse(parts[1])
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        map.insert(parts[0].to_string(), q.to_string());
    }
    Ok(map)
}
