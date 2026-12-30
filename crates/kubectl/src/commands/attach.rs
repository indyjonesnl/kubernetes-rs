//! `kubectl attach` (release-1.35 `staging/src/k8s.io/kubectl/pkg/cmd/attach/attach.go`
//! `AttachOptions.Run`): `POD | TYPE/NAME | TYPE NAME` target resolved like `exec`
//! (`commands::exec::resolve_pod`), completed-pod check, container
//! defaulting, `-q` and `--pod-running-timeout`.

use crate::commands::exec::{check_pod_running, find_or_default_container, resolve_pod, Target};
use crate::websocket;
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::io::IsTerminal;

/// `defaultPodAttachTimeout`.
pub const DEFAULT_POD_ATTACH_TIMEOUT: &str = "1m0s";

/// `AttachOptions.Validate`'s argument count, and `Run`'s
/// `ResourceNames("pods", POD)` / `ResourceNames(TYPE, NAME)` as the one
/// `TYPE/NAME` (or pod name) that `resolve_pod` takes.
pub fn resource_name(args: &[String]) -> Result<String> {
    match args {
        [] => bail!("at least 1 argument is required for attach"),
        [name] => Ok(name.clone()),
        // A name in `TYPE/NAME` form carries its own type.
        [_, name] if name.contains('/') => Ok(name.clone()),
        [kind, _] if kind.contains('/') => {
            bail!("the server doesn't have a resource type \"{kind}\"")
        }
        [kind, name] => Ok(format!("{kind}/{name}")),
        more => bail!(
            "expected POD, TYPE/NAME, or TYPE NAME, (at most 2 arguments) saw {}: [{}]",
            more.len(),
            more.join(" ")
        ),
    }
}

/// `AttachOptions.reattachMessage`.
pub fn reattach_message(
    pod: &Value,
    container: &str,
    raw_tty: bool,
    stdin: bool,
    quiet: bool,
) -> Option<String> {
    if quiet || !stdin || !raw_tty || pod["spec"]["restartPolicy"] != "Always" {
        return None;
    }
    let name = pod["metadata"]["name"].as_str().unwrap_or_default();
    let ephemeral = pod["spec"]["ephemeralContainers"]
        .as_array()
        .is_some_and(|cs| cs.iter().any(|c| c["name"] == container));
    Some(if ephemeral {
        format!("Session ended, the ephemeral container will not be restarted but may be reattached using 'kubectl attach {name} -c {container} -i -t' if it is still running")
    } else {
        format!("Session ended, resume using 'kubectl attach {name} -c {container} -i -t' command when the pod is running")
    })
}

/// Attach to a running container in a pod.
///
/// This is similar to exec but attaches to the main process (PID 1)
/// of the container rather than running a new command.
pub async fn execute(
    client: &ApiClient,
    target: &Target<'_>,
    container: Option<&str>,
    tty: bool,
    stdin: bool,
    quiet: bool,
) -> Result<()> {
    let pod = resolve_pod(client, target, "attach").await?;
    check_pod_running(&pod, "attach")?;
    attach_pod(client, &pod, target.namespace, container, tty, stdin, quiet).await
}

/// `AttachOptions.Run` with the pod already in hand, as `run` and `debug`
/// attach to it.
pub(crate) async fn attach_pod(
    client: &ApiClient,
    pod: &Value,
    namespace: &str,
    container: Option<&str>,
    tty: bool,
    stdin: bool,
    quiet: bool,
) -> Result<()> {
    let container_name =
        find_or_default_container(pod, container.unwrap_or(""), quiet, &mut std::io::stderr())
            .map_err(|e| anyhow!("cannot attach to the container: {e}"))?;
    let pod_name = pod
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or("");
    let pod_ns = pod
        .pointer("/metadata/namespace")
        .and_then(Value::as_str)
        .unwrap_or(namespace);

    // attach.go AttachOptions.Run: the request follows the container's TTY.
    let container_tty = ["containers", "initContainers", "ephemeralContainers"]
        .iter()
        .filter_map(|list| pod["spec"][list].as_array())
        .flatten()
        .any(|c| c["name"] == container_name.as_str() && c["tty"] == true);
    let mut tty = tty;
    if tty && !container_tty {
        tty = false;
        if !quiet {
            eprintln!(
                "error: Unable to use a TTY - container {container_name} did not allocate one"
            );
        }
    } else if !tty && container_tty {
        tty = true;
    }
    // SetupTTY (cmd/exec/exec.go): a TTY needs stdin, and a terminal behind it.
    if !stdin {
        tty = false;
    } else if tty && !std::io::stdin().is_terminal() {
        tty = false;
        if !quiet {
            eprintln!("Unable to use a TTY - input is not a terminal or the right kind of file");
        }
    }

    // Build the attach URL path
    let mut url_path = format!("/api/v1/namespaces/{pod_ns}/pods/{pod_name}/attach");
    let mut query_params = vec![format!("container={container_name}")];
    query_params.push("stdout=true".to_string());
    // A raw TTY merges stderr into stdout (`DisableStderr`).
    if !tty {
        query_params.push("stderr=true".to_string());
    }
    if stdin {
        query_params.push("stdin=true".to_string());
    }
    if tty {
        query_params.push("tty=true".to_string());
    }
    url_path.push('?');
    url_path.push_str(&query_params.join("&"));

    if !quiet {
        eprintln!("All commands and output from this session will be recorded in container logs, including credentials and sensitive information passed through the command prompt.");
        eprintln!("If you don't see a command prompt, try pressing enter.");
    }

    // Execute with WebSocket streaming, through the client's own connection
    // settings (CA, client certificate, Authorization header).
    websocket::attach_stream(client, &url_path, stdin, tty).await?;

    if let Some(message) = reattach_message(pod, &container_name, tty, stdin, quiet) {
        println!("{message}");
    }
    Ok(())
}
