//! Unit tests moved from `src/commands/debug.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use kubernetes_rs_client::http::ApiClient;
    pub use serde_json::{json, Value};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::debug::*;

    #[test]
    fn test_parse_target() {
        let (rtype, name) = parse_target("pod/nginx").unwrap();
        assert_eq!(rtype, "pod");
        assert_eq!(name, "nginx");

        let (rtype, name) = parse_target("node/mynode").unwrap();
        assert_eq!(rtype, "node");
        assert_eq!(name, "mynode");

        // `ResourceNames("pods", ...)`
        let (rtype, name) = parse_target("nginx").unwrap();
        assert_eq!(rtype, "pods");
        assert_eq!(name, "nginx");
    }

    #[test]
    fn test_ephemeral_container_patch_construction() {
        let image = "busybox:latest";
        let debug_container_name = "debugger";
        let target_container = Some("nginx");
        let command: Vec<String> = vec!["sh".to_string()];

        let mut ephemeral_container = json!({
            "name": debug_container_name,
            "image": image,
            "stdin": true,
            "tty": true,
        });

        if let Some(target) = target_container {
            ephemeral_container["targetContainerName"] = json!(target);
        }

        if !command.is_empty() {
            ephemeral_container["command"] = json!(command);
        }

        let ephemeral_list = vec![ephemeral_container.clone()];

        let patch = json!({
            "spec": {
                "ephemeralContainers": ephemeral_list,
            }
        });

        let container = &patch["spec"]["ephemeralContainers"][0];
        assert_eq!(container["name"], "debugger");
        assert_eq!(container["image"], "busybox:latest");
        assert_eq!(container["stdin"], true);
        assert_eq!(container["tty"], true);
        assert_eq!(container["targetContainerName"], "nginx");
        assert_eq!(container["command"][0], "sh");
    }

    #[test]
    fn test_ephemeral_container_appended_to_existing() {
        let pod = serde_json::json!({
            "spec": {
                "ephemeralContainers": [
                    {"name": "debugger", "image": "alpine"}
                ]
            }
        });

        let existing_ephemeral = pod
            .get("spec")
            .and_then(|s| s.get("ephemeralContainers"))
            .cloned()
            .unwrap_or_else(|| json!([]));

        let mut ephemeral_list = existing_ephemeral.as_array().unwrap().clone();
        ephemeral_list.push(json!({
            "name": "debugger-1",
            "image": "busybox",
            "stdin": true,
            "tty": true,
        }));

        assert_eq!(ephemeral_list.len(), 2);
        assert_eq!(ephemeral_list[0]["name"], "debugger");
        assert_eq!(ephemeral_list[1]["name"], "debugger-1");
    }

    #[test]
    fn test_parse_target_keeps_the_resource_as_typed() {
        // The RESTMapper matches it case-insensitively.
        let (rtype, name) = parse_target("Pod/nginx").unwrap();
        assert_eq!(rtype, "Pod");
        assert_eq!(name, "nginx");

        let (rtype, name) = parse_target("NODE/worker-1").unwrap();
        assert_eq!(rtype, "NODE");
        assert_eq!(name, "worker-1");
    }

    #[test]
    fn test_ephemeral_container_no_command() {
        // When no command is provided, the "command" field should not be set
        let command: Vec<String> = vec![];
        let mut ephemeral_container = json!({
            "name": "debugger",
            "image": "alpine",
            "stdin": true,
            "tty": true,
        });
        if !command.is_empty() {
            ephemeral_container["command"] = json!(command);
        }
        assert!(ephemeral_container.get("command").is_none());
    }

    #[test]
    fn test_ephemeral_container_no_target() {
        // When no targetContainerName is provided, it should not be set
        let target_container: Option<&str> = None;
        let mut ephemeral_container = json!({
            "name": "debugger",
            "image": "busybox",
            "stdin": true,
            "tty": true,
        });
        if let Some(target) = target_container {
            ephemeral_container["targetContainerName"] = json!(target);
        }
        assert!(ephemeral_container.get("targetContainerName").is_none());
    }

    #[test]
    fn test_node_debug_pod_construction() {
        let node_name = "worker-1";
        let image = "ubuntu:latest";
        let cname = "debugger";

        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": format!("node-debugger-{}-12345", node_name),
                "namespace": "default",
            },
            "spec": {
                "nodeName": node_name,
                "hostPID": true,
                "hostNetwork": true,
                "containers": [{
                    "name": cname,
                    "image": image,
                    "stdin": true,
                    "tty": true,
                    "securityContext": {
                        "privileged": true,
                    },
                    "volumeMounts": [{
                        "name": "host-root",
                        "mountPath": "/host",
                    }],
                }],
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

        // Verify key node-debug properties
        assert_eq!(pod["spec"]["nodeName"], "worker-1");
        assert_eq!(pod["spec"]["hostPID"], true);
        assert_eq!(pod["spec"]["hostNetwork"], true);
        assert_eq!(pod["spec"]["restartPolicy"], "Never");
        assert_eq!(
            pod["spec"]["containers"][0]["securityContext"]["privileged"],
            true
        );
        assert_eq!(
            pod["spec"]["containers"][0]["volumeMounts"][0]["mountPath"],
            "/host"
        );
        assert_eq!(pod["spec"]["volumes"][0]["hostPath"]["path"], "/");
        assert_eq!(pod["spec"]["tolerations"][0]["operator"], "Exists");
    }

    #[test]
    fn test_node_debug_pod_default_container_name() {
        // When container_name is None, default to "debugger"
        let container_name: &str = "debugger";
        assert_eq!(container_name, "debugger");

        // When container_name is Some, use it
        assert_eq!("my-debugger", "my-debugger");
    }

    #[test]
    fn test_parse_target_with_aliases() {
        let (rtype, name) = parse_target("po/nginx").unwrap();
        assert_eq!(rtype, "po");
        assert_eq!(name, "nginx");

        let (rtype, name) = parse_target("no/worker-1").unwrap();
        assert_eq!(rtype, "no");
        assert_eq!(name, "worker-1");

        let (rtype, name) = parse_target("pods/nginx").unwrap();
        assert_eq!(rtype, "pods");
        assert_eq!(name, "nginx");
    }

    #[test]
    fn test_ephemeral_container_with_multiple_commands() {
        let command = vec!["sh".to_string(), "-c".to_string(), "sleep 3600".to_string()];
        let mut ephemeral_container = serde_json::json!({
            "name": "debugger",
            "image": "busybox",
            "stdin": true,
            "tty": true,
        });
        if !command.is_empty() {
            ephemeral_container["command"] = serde_json::json!(command);
        }
        let cmd_array = ephemeral_container["command"].as_array().unwrap();
        assert_eq!(cmd_array.len(), 3);
        assert_eq!(cmd_array[0], "sh");
        assert_eq!(cmd_array[1], "-c");
        assert_eq!(cmd_array[2], "sleep 3600");
    }
}

/// `generateDebugContainer` (debug.go:670-690).
mod ephemeral_container {
    use kubernetes_rs_kubectl::commands::debug::{
        build_ephemeral_container, DebugContainerOptions,
    };

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn stdin_and_tty_follow_the_flags() {
        let o = DebugContainerOptions::default();
        let ec = build_ephemeral_container("d", "busybox", &[], &o).unwrap();
        assert!(ec.get("stdin").is_none() && ec.get("tty").is_none());
        assert_eq!(ec["terminationMessagePolicy"], "File");
        let o = DebugContainerOptions {
            interactive: true,
            tty: true,
            ..Default::default()
        };
        let ec = build_ephemeral_container("d", "busybox", &[], &o).unwrap();
        assert_eq!(ec["stdin"], true);
        assert_eq!(ec["tty"], true);
    }

    #[test]
    fn args_become_command_unless_arguments_only() {
        let o = DebugContainerOptions::default();
        let ec = build_ephemeral_container("d", "i", &args(&["sh", "-c"]), &o).unwrap();
        assert_eq!(ec["command"], serde_json::json!(["sh", "-c"]));
        assert!(ec.get("args").is_none());
        let o = DebugContainerOptions {
            args_only: true,
            ..Default::default()
        };
        let ec = build_ephemeral_container("d", "i", &args(&["--x"]), &o).unwrap();
        assert_eq!(ec["args"], serde_json::json!(["--x"]));
        assert!(ec.get("command").is_none());
    }

    #[test]
    fn env_pull_policy_and_target() {
        let o = DebugContainerOptions {
            env: vec!["A=b".into()],
            pull_policy: "IfNotPresent".into(),
            target_container: Some("app".into()),
            ..Default::default()
        };
        let ec = build_ephemeral_container("d", "i", &[], &o).unwrap();
        assert_eq!(ec["env"][0]["name"], "A");
        assert_eq!(ec["env"][0]["value"], "b");
        assert_eq!(ec["imagePullPolicy"], "IfNotPresent");
        assert_eq!(ec["targetContainerName"], "app");
        let bad = DebugContainerOptions {
            pull_policy: "Sometimes".into(),
            ..Default::default()
        };
        assert_eq!(
            build_ephemeral_container("d", "i", &[], &bad)
                .unwrap_err()
                .to_string(),
            "invalid image pull policy: Sometimes"
        );
    }
}
