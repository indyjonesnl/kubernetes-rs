//! `kubectl create rolebinding` / `clusterrolebinding` against
//! `staging/src/k8s.io/kubectl/pkg/cmd/create/create_rolebinding.go` and
//! `create_clusterrolebinding.go`.

use kubernetes_rs_kubectl::commands::create::{build_cluster_role_binding, build_role_binding};

fn role_binding(
    clusterrole: Option<&str>,
    role: Option<&str>,
    serviceaccounts: &[String],
) -> anyhow::Result<serde_json::Value> {
    build_role_binding("r", "default", clusterrole, role, &[], &[], serviceaccounts)
}

/// `createRoleBinding` only appends to a nil slice, which `omitempty` drops.
#[test]
fn no_subjects_leaves_the_field_unset() {
    let binding = role_binding(None, Some("x"), &[]).unwrap();
    assert_eq!(binding.get("subjects"), None);
    let binding = build_cluster_role_binding("r", "x", &[], &[], &[]).unwrap();
    assert_eq!(binding.get("subjects"), None);
}

/// `RoleBindingOptions.Validate` compares lengths, so empty is unset.
#[test]
fn an_empty_reference_is_unset() {
    let binding = role_binding(Some(""), Some("x"), &[]).unwrap();
    assert_eq!(binding["roleRef"]["kind"], "Role");
    let binding = role_binding(Some("x"), Some(""), &[]).unwrap();
    assert_eq!(binding["roleRef"]["kind"], "ClusterRole");
    for (clusterrole, role) in [(None, None), (Some(""), Some("")), (Some("a"), Some("b"))] {
        assert_eq!(
            role_binding(clusterrole, role, &[])
                .unwrap_err()
                .to_string(),
            "exactly one of clusterrole or role must be specified"
        );
    }
}

#[test]
fn a_bad_service_account_is_refused_with_upstreams_text() {
    for account in ["foo", "a:", ":b", "a:b:c"] {
        assert_eq!(
            role_binding(None, Some("x"), &[account.to_string()])
                .unwrap_err()
                .to_string(),
            "serviceaccount must be <namespace>:<name>"
        );
    }
}
