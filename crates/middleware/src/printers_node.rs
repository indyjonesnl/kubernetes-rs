//! Node table printer, ported from `printNode`
//! (`pkg/printers/internalversion/printers.go:1948-1998`) and
//! `nodeColumnDefinitions` (:191-202), with `findNodeRoles` (:2025),
//! `getNodeInternalIP` and `getNodeExternalIP` (:2000-2023).

use crate::table::{ColumnDefinition, OBJECT_META_CREATION_TIMESTAMP_DOC, OBJECT_META_NAME_DOC};
use serde_json::Value;
use std::collections::BTreeSet;

/// `labelNodeRolePrefix` and `nodeLabelRole` (printers.go:84-90).
const LABEL_NODE_ROLE_PREFIX: &str = "node-role.kubernetes.io/";
const NODE_LABEL_ROLE: &str = "kubernetes.io/role";

const ADDRESSES_DOC: &str = "List of addresses reachable to the node. Queried from cloud provider, if available. More info: https://kubernetes.io/docs/reference/node/node-status/#addresses Note: This field is declared as mergeable, but the merge key is not sufficiently unique, which can cause data corruption when it is merged. Callers should instead use a full-replacement patch. See https://pr.k8s.io/79391 for an example. Consumers should assume that addresses can change during the lifetime of a Node. However, there are some exceptions where this may not be possible, such as Pods that inherit a Node's address in its own status or consumers of the downward API (status.hostIP).";

pub fn columns() -> Vec<ColumnDefinition> {
    let c = |name: &str, format: &str, priority: i32, desc: &str| ColumnDefinition {
        name: name.into(),
        column_type: "string".into(),
        format: format.into(),
        description: desc.into(),
        priority,
    };
    vec![
        c("Name", "name", 0, OBJECT_META_NAME_DOC),
        c("Status", "", 0, "The status of the node"),
        c("Roles", "", 0, "The roles of the node"),
        c("Age", "", 0, OBJECT_META_CREATION_TIMESTAMP_DOC),
        c("Version", "", 0, "Kubelet Version reported by the node."),
        c("Internal-IP", "", 1, ADDRESSES_DOC),
        c("External-IP", "", 1, ADDRESSES_DOC),
        c(
            "OS-Image",
            "",
            1,
            "OS Image reported by the node from /etc/os-release (e.g. Debian GNU/Linux 7 (wheezy)).",
        ),
        c(
            "Kernel-Version",
            "",
            1,
            "Kernel Version reported by the node from 'uname -r' (e.g. 3.16.0-0.bpo.4-amd64).",
        ),
        c(
            "Container-Runtime",
            "",
            1,
            "ContainerRuntime Version reported by the node through runtime remote API (e.g. containerd://1.4.2).",
        ),
    ]
}

fn text<'a>(v: &'a Value, ptr: &str) -> &'a str {
    v.pointer(ptr).and_then(Value::as_str).unwrap_or("")
}

/// `findNodeRoles`: a sorted set, so a role named by both labels appears once.
fn find_node_roles(node: &Value) -> Vec<String> {
    let mut roles = BTreeSet::new();
    if let Some(labels) = node.pointer("/metadata/labels").and_then(Value::as_object) {
        for (k, v) in labels {
            if let Some(role) = k.strip_prefix(LABEL_NODE_ROLE_PREFIX) {
                if !role.is_empty() {
                    roles.insert(role.to_string());
                }
            } else if k == NODE_LABEL_ROLE {
                if let Some(role) = v.as_str().filter(|r| !r.is_empty()) {
                    roles.insert(role.to_string());
                }
            }
        }
    }
    roles.into_iter().collect()
}

/// First address of `kind`, else `<none>`.
fn address(node: &Value, kind: &str) -> String {
    node.pointer("/status/addresses")
        .and_then(Value::as_array)
        .and_then(|a| a.iter().find(|x| text(x, "/type") == kind))
        .map(|a| text(a, "/address").to_string())
        .unwrap_or_else(|| "<none>".into())
}

/// Row cells for a Node, in [`columns`] order (wide cells always present).
pub fn cells(node: &Value, name: &str, age: &str) -> Vec<Value> {
    let s = |v: &str| Value::String(v.to_string());

    // Only the Ready condition is considered (`NodeAllConditions`); the last
    // condition of a type wins (`conditionMap`).
    let ready = node
        .pointer("/status/conditions")
        .and_then(Value::as_array)
        .and_then(|c| c.iter().rfind(|c| text(c, "/type") == "Ready"));
    let mut status = vec![match ready {
        Some(c) if text(c, "/status") == "True" => "Ready",
        Some(_) => "NotReady",
        None => "Unknown",
    }];
    if node
        .pointer("/spec/unschedulable")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        status.push("SchedulingDisabled");
    }

    let roles = find_node_roles(node).join(",");
    let or_unknown = |p: &str| match text(node, p) {
        "" => "<unknown>".to_string(),
        v => v.to_string(),
    };
    vec![
        s(name),
        s(&status.join(",")),
        s(if roles.is_empty() { "<none>" } else { &roles }),
        s(age),
        s(text(node, "/status/nodeInfo/kubeletVersion")),
        s(&address(node, "InternalIP")),
        s(&address(node, "ExternalIP")),
        s(&or_unknown("/status/nodeInfo/osImage")),
        s(&or_unknown("/status/nodeInfo/kernelVersion")),
        s(&or_unknown("/status/nodeInfo/containerRuntimeVersion")),
    ]
}
