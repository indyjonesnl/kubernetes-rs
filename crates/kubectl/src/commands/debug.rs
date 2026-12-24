use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::{json, Value};

#[path = "debug_profiles.rs"]
pub mod profiles;

/// The container-shaping flags of `kubectl debug` (debug.go `DebugOptions`:
/// `Interactive`, `TTY`, `TargetContainer`, `ArgsOnly`, `Env`, `PullPolicy`).
#[derive(Debug, Clone, Default)]
pub struct DebugContainerOptions {
    pub interactive: bool,
    pub tty: bool,
    pub target_container: Option<String>,
    /// `--arguments-only`: the trailing args become `args` instead of `command`.
    pub args_only: bool,
    /// Raw `--env` flag values, a cobra StringToString flag (debug.go:201):
    /// each occurrence is a comma-separated list of `key=value` pairs.
    pub env: Vec<String>,
    /// `--image-pull-policy`.
    pub pull_policy: String,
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
        target,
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
    target: &str,
    namespace: &str,
    image: &str,
    container_name: Option<&str>,
    command: &[String],
    opts: &DebugContainerOptions,
) -> Result<()> {
    opts.validate()?;
    // Parse target: could be "pod/name" or just "name" (defaults to pod)
    let (resource_type, pod_name) = parse_target(target)?;

    match resource_type.as_str() {
        "pod" | "pods" | "po" => {
            debug_pod(
                client,
                pod_name,
                namespace,
                image,
                container_name,
                command,
                opts,
            )
            .await
        }
        "node" | "nodes" | "no" => {
            debug_node(client, pod_name, image, container_name, command, opts).await
        }
        _ => anyhow::bail!(
            "unsupported resource type for debug: {}. Supported: pod, node",
            resource_type
        ),
    }
}

pub fn parse_target(target: &str) -> Result<(String, &str)> {
    if let Some((rtype, name)) = target.split_once('/') {
        Ok((rtype.to_lowercase(), name))
    } else {
        // Default to pod
        Ok(("pod".to_string(), target))
    }
}

async fn debug_pod(
    client: &ApiClient,
    pod_name: &str,
    namespace: &str,
    image: &str,
    container_name: Option<&str>,
    command: &[String],
    opts: &DebugContainerOptions,
) -> Result<()> {
    // Verify the pod exists
    let pod_path = format!("/api/v1/namespaces/{}/pods/{}", namespace, pod_name);
    let pod: Value = client
        .get(&pod_path)
        .await
        .map_err(|e| anyhow::anyhow!("pod \"{}\" not found: {}", pod_name, e))?;

    // Generate a container name if not provided
    let debug_container_name = container_name
        .map(|s| s.to_string())
        .unwrap_or_else(|| generate_debug_container_name(&pod));

    // Build the ephemeral container spec (`generateDebugContainer`)
    let ephemeral_container =
        build_ephemeral_container(&debug_container_name, image, command, opts)?;

    // Get existing ephemeral containers
    let existing_ephemeral = pod
        .get("spec")
        .and_then(|s| s.get("ephemeralContainers"))
        .cloned()
        .unwrap_or_else(|| json!([]));

    let mut ephemeral_list = if let Some(arr) = existing_ephemeral.as_array() {
        arr.clone()
    } else {
        vec![]
    };
    ephemeral_list.push(ephemeral_container);

    // PATCH the pod's ephemeralcontainers subresource
    let patch = json!({
        "spec": {
            "ephemeralContainers": ephemeral_list,
        }
    });

    let patch_path = format!(
        "/api/v1/namespaces/{}/pods/{}/ephemeralcontainers",
        namespace, pod_name
    );

    let _result: Value = client
        .patch(
            &patch_path,
            &patch,
            "application/strategic-merge-patch+json",
        )
        .await
        .context("Failed to add ephemeral container to pod")?;

    println!(
        "Defaulting debug container name to {}.",
        debug_container_name
    );

    // Note: In a real implementation, we would attach to the container here
    // using websocket exec. For now, we just inform the user.
    eprintln!(
        "If you don't see a command prompt, try pressing enter.\n\
         Use 'kubectl attach {} -c {} -i -t' to connect to the debug container.",
        pod_name, debug_container_name
    );

    Ok(())
}

async fn debug_node(
    client: &ApiClient,
    node_name: &str,
    image: &str,
    container_name: Option<&str>,
    command: &[String],
    opts: &DebugContainerOptions,
) -> Result<()> {
    // Verify the node exists
    let node_path = format!("/api/v1/nodes/{}", node_name);
    let _node: Value = client
        .get(&node_path)
        .await
        .map_err(|e| anyhow::anyhow!("node \"{}\" not found: {}", node_name, e))?;

    let debug_pod_name = format!("node-debugger-{}-{}", node_name, generate_suffix());
    let cname = container_name.unwrap_or("debugger");
    // `generateNodeDebugPod` (debug.go:727-760): Stdin/TTY, Env, PullPolicy,
    // Command/Args follow the flags.
    let mut container = build_ephemeral_container(cname, image, command, opts)?;
    container["securityContext"] = json!({"privileged": true});
    container["volumeMounts"] = json!([{"name": "host-root", "mountPath": "/host"}]);
    if let Some(m) = container.as_object_mut() {
        m.remove("targetContainerName");
    }

    // Create a pod that runs in the node's host namespaces
    let pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": debug_pod_name,
            "namespace": "default",
            "labels": {"app.kubernetes.io/managed-by": "kubectl-debug"},
        },
        "spec": {
            "nodeName": node_name,
            "hostPID": true,
            "hostNetwork": true,
            "containers": [container],
            "volumes": [{
                "name": "host-root",
                "hostPath": {
                    "path": "/",
                },
            }],
            "tolerations": [{
                "operator": "Exists",
            }],
            "restartPolicy": "Never",
        }
    });

    let pod_path = "/api/v1/namespaces/default/pods";
    let _result: Value = client
        .post(pod_path, &pod)
        .await
        .context("Failed to create node debug pod")?;

    println!(
        "Creating debugging pod {} with container {} on node {}.",
        debug_pod_name, cname, node_name
    );
    eprintln!(
        "If you don't see a command prompt, try pressing enter.\n\
         Use 'kubectl attach {} -c {} -i -t' to connect.",
        debug_pod_name, cname
    );

    Ok(())
}

pub fn generate_debug_container_name(pod: &Value) -> String {
    let existing: Vec<String> = pod
        .get("spec")
        .and_then(|s| s.get("ephemeralContainers"))
        .and_then(|c| c.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|c| {
                    c.get("name")
                        .and_then(|n| n.as_str())
                        .map(|s| s.to_string())
                })
                .collect()
        })
        .unwrap_or_default();

    for i in 0u32.. {
        let name = if i == 0 {
            "debugger".to_string()
        } else {
            format!("debugger-{}", i)
        };
        if !existing.contains(&name) {
            return name;
        }
    }
    "debugger".to_string()
}

pub fn generate_suffix() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    format!("{}", ts % 100000)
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
