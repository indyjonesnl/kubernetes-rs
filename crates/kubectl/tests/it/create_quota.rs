//! `kubectl create quota` against
//! `staging/src/k8s.io/kubectl/pkg/cmd/create/create_quota.go`.

use kubernetes_rs_kubectl::commands::create::build_quota;
use serde_json::json;

fn hard(spec: &str) -> serde_json::Value {
    build_quota("q", "default", Some(spec)).unwrap()["spec"]["hard"].clone()
}

fn error(spec: &str) -> String {
    build_quota("q", "default", Some(spec))
        .unwrap_err()
        .to_string()
}

/// `populateResourceListV1`: `resource.ParseQuantity`, names taken as typed.
#[test]
fn hard_values_are_quantities_in_canonical_form() {
    assert_eq!(
        hard("cpu=1000m,memory=1024Mi,pods=10"),
        json!({"cpu": "1", "memory": "1Gi", "pods": "10"})
    );
    assert_eq!(
        hard("pods=1, services=2"),
        json!({"pods": "1", " services": "2"})
    );
}

#[test]
fn a_bad_statement_is_refused() {
    for spec in ["pods", "a=1=2", "pods=1,"] {
        let statement = if spec == "pods=1," { "" } else { spec };
        assert_eq!(
            error(spec),
            format!("Invalid argument syntax {statement}, expected <resource>=<value>")
        );
    }
    assert!(error("memory=abc").starts_with("quantities must match the regular expression"));
}

/// An empty `--hard` is a nil `ResourceList`.
#[test]
fn no_hard_leaves_it_unset() {
    for spec in [None, Some("")] {
        let quota = build_quota("q", "default", spec).unwrap();
        assert_eq!(quota["spec"], json!({}));
    }
}
