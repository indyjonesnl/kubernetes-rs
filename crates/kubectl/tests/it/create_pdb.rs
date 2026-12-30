//! `kubectl create poddisruptionbudget` against
//! `staging/src/k8s.io/kubectl/pkg/cmd/create/create_pdb.go`.

use kubernetes_rs_kubectl::commands::create::build_pdb;
use serde_json::json;

fn run(args: &[&str]) -> std::process::Output {
    crate::kubectl()
        .args(["--server", "http://127.0.0.1:1"])
        .args(["create", "poddisruptionbudget", "p", "--dry-run=client"])
        .args(args)
        .env("KUBECONFIG", "/dev/null")
        .output()
        .unwrap()
}

fn error(selector: &str, min: Option<&str>, max: Option<&str>) -> String {
    build_pdb("p", "default", selector, min, max)
        .unwrap_err()
        .to_string()
}

/// `ParseToLabelSelector` (apimachinery meta/v1/helpers.go:107).
#[test]
fn set_based_requirements_become_match_expressions() {
    let pdb = build_pdb(
        "p",
        "default",
        "app=x,env in (b,a),tier notin (db),has,!hasnt",
        Some("1"),
        None,
    )
    .unwrap();
    assert_eq!(
        pdb["spec"]["selector"],
        json!({
            "matchLabels": {"app": "x"},
            "matchExpressions": [
                {"key": "env", "operator": "In", "values": ["a", "b"]},
                {"key": "has", "operator": "Exists"},
                {"key": "hasnt", "operator": "DoesNotExist"},
                {"key": "tier", "operator": "NotIn", "values": ["db"]},
            ]
        })
    );
}

#[test]
fn unsupported_operators_are_refused() {
    assert_eq!(
        error("a!=b", Some("1"), None),
        "\"!=\" is not a valid label selector operator"
    );
    assert_eq!(
        error("a>1", Some("1"), None),
        "\"gt\" isn't supported in label selectors"
    );
    assert!(
        error("a in", Some("1"), None).starts_with("couldn't parse the selector string \"a in\": ")
    );
}

/// `PodDisruptionBudgetOpts.Validate`.
#[test]
fn options_are_validated_in_upstream_order() {
    assert_eq!(error("", None, None), "a selector must be specified");
    assert_eq!(
        error("a=b", None, None),
        "one of min-available or max-unavailable must be specified"
    );
    assert_eq!(
        error("a=b", Some("1"), Some("1")),
        "min-available and max-unavailable cannot be both specified"
    );
    for value in ["10Gi", "-1", "%", "1.5"] {
        assert_eq!(
            error("a=b", Some(value), None),
            "invalid format specified for min-available"
        );
        assert_eq!(
            error("a=b", None, Some(value)),
            "invalid format specified for max-unavailable"
        );
    }
}

/// `intstr.Parse`: an int32 or else the string.
#[test]
fn values_parse_as_int_or_string() {
    for (value, want) in [
        ("2", json!(2)),
        ("50%", json!("50%")),
        ("3000000000", json!("3000000000")),
    ] {
        let pdb = build_pdb("p", "default", "a=b", Some(value), Some("")).unwrap();
        assert_eq!(pdb["spec"]["minAvailable"], want, "{value}");
        assert_eq!(pdb["spec"].get("maxUnavailable"), None);
    }
}

#[test]
fn a_missing_selector_is_a_validation_error() {
    let out = run(&["--min-available=1"]);
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "error: a selector must be specified\n"
    );
    assert_eq!(out.status.code(), Some(1));
}
