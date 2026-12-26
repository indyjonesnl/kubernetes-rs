//! `TestCreateIngressValidation` and `TestCreateIngress`
//! (staging/src/k8s.io/kubectl/pkg/cmd/create/create_ingress_test.go).

use kubernetes_rs_kubectl::commands::create::{build_ingress, validate_ingress};
use serde_json::{json, Value};

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

fn invalid_rule(rule: &str) -> String {
    format!(
        "rule {rule} is invalid and should be in format host/path=svcname:svcport[,tls[=secret]]"
    )
}

#[test]
fn test_create_ingress_validation() {
    let missing = "not enough information provided: every ingress has to either specify a \
                   default-backend (which catches all traffic) or a list of rules (which catch \
                   specific paths)";
    let backend_format = "default-backend should be in format servicename:serviceport";
    type Case<'a> = (
        Option<&'a str>,
        &'a [&'a str],
        &'a [&'a str],
        Option<String>,
    );
    let cases: &[Case] = &[
        (None, &[], &[], Some(missing.into())),
        (Some(""), &[], &[], Some(missing.into())),
        (Some("xpto,4444"), &[], &[], Some(backend_format.into())),
        (Some("xpto"), &[], &[], Some(backend_format.into())),
        (Some("xpto:4444"), &[], &[], None),
        (
            Some("xpto:4444"),
            &[],
            &["key1=value1", "key2"],
            Some("annotation key2 is invalid and should be in format key=[value]".into()),
        ),
        (Some("xpto:4444"), &[], &["key1=value1", "key2="], None),
        (
            None,
            &["foo.com/path*=svc:8080", "bar.com/admin*=svc2:http"],
            &[],
            None,
        ),
        (
            None,
            &[
                "foo.com=svc:redis,tls",
                "foo.com/path/subpath*=othersvc:8080",
                "foo.com/*=svc:8080,tls=secret1",
            ],
            &[],
            Some(invalid_rule("foo.com=svc:redis,tls")),
        ),
        (
            None,
            &["foo.com/=svc,tls"],
            &[],
            Some(invalid_rule("foo.com/=svc,tls")),
        ),
        (None, &["foo.com/=svc:http,tls="], &[], None),
        (None, &["foo.com/=svc:http,tls=secret123"], &[], None),
        (None, &["foo.com/admin*=svc:8080"], &[], None),
        (None, &["*.foo.com/admin*=svc:8080"], &[], None),
        (
            None,
            &["*.foo.com/path,svc:8080"],
            &[],
            Some(invalid_rule("*.foo.com/path,svc:8080")),
        ),
        (
            None,
            &[
                "foo.com/path/subpath*=svc:redis,tls=blo",
                "foo.com=othersvc:8080",
                "foo.com/admin=svc,tls=secret1",
            ],
            &[],
            Some(invalid_rule("foo.com=othersvc:8080")),
        ),
        (None, &["/path/subpath*=svc:redis,tls=blo"], &[], None),
        // Go's `\w` is ASCII only.
        (
            None,
            &["föö.com/=svc:80"],
            &[],
            Some(invalid_rule("föö.com/=svc:80")),
        ),
    ];
    for (backend, rules, annotations, want) in cases {
        let got = validate_ingress(&strings(rules), *backend, &strings(annotations))
            .err()
            .map(|e| e.to_string());
        assert_eq!(&got, want, "{backend:?} {rules:?} {annotations:?}");
    }
}

fn spec(class: Option<&str>, backend: Option<&str>, rules: &[&str]) -> Value {
    build_ingress("test-ingress", "", class, &strings(rules), backend, &[]).unwrap()["spec"].take()
}

fn path(path: &str, path_type: &str, service: &str, port: Value) -> Value {
    json!({"path": path, "pathType": path_type,
        "backend": {"service": {"name": service, "port": port}}})
}

#[test]
fn test_create_ingress() {
    assert_eq!(
        spec(
            Some("nginx"),
            Some("service1:https"),
            &["/=catchall:8080,tls="]
        ),
        json!({
            "ingressClassName": "nginx",
            "defaultBackend": {"service": {"name": "service1", "port": {"name": "https"}}},
            "rules": [{"http": {"paths": [
                path("/", "Exact", "catchall", json!({"number": 8080}))]}}],
        })
    );
    // `ServiceBackendPort.Number` is `omitempty`; a value past int32 is a name.
    for (port, want) in [
        ("0", json!({})),
        ("2147483648", json!({"name": "2147483648"})),
    ] {
        assert_eq!(
            spec(None, Some(&format!("s:{port}")), &[])["defaultBackend"]["service"]["port"],
            want
        );
    }
    assert_eq!(
        spec(None, None, &["/path*=catchall:8080,tls=secret1"])["tls"],
        json!([{"secretName": "secret1"}])
    );
    let mixed = spec(
        None,
        Some("service2:8080"),
        &[
            "foo.com/=foo-svc:8080,tls=",
            "foo.com/admin=foo-admin-svc:http,tls=",
            "bar.com/prefix*=bar-svc:8080,tls=bar-secret",
            "bar.com/noprefix=barnp-svc:8443,tls",
            "foobar.com/*=foobar-svc:https",
            "foobar1.com/*=foobar1-svc:https,tls=bar-secret",
        ],
    );
    assert_eq!(
        mixed["tls"],
        json!([
            {"hosts": ["foo.com"]},
            {"hosts": ["bar.com", "foobar1.com"], "secretName": "bar-secret"},
        ])
    );
    assert_eq!(
        mixed["rules"],
        json!([
            {"host": "foo.com", "http": {"paths": [
                path("/", "Exact", "foo-svc", json!({"number": 8080})),
                path("/admin", "Exact", "foo-admin-svc", json!({"name": "http"}))]}},
            {"host": "bar.com", "http": {"paths": [
                path("/prefix", "Prefix", "bar-svc", json!({"number": 8080})),
                path("/noprefix", "Exact", "barnp-svc", json!({"number": 8443}))]}},
            {"host": "foobar.com", "http": {"paths": [
                path("/", "Prefix", "foobar-svc", json!({"name": "https"}))]}},
            {"host": "foobar1.com", "http": {"paths": [
                path("/", "Prefix", "foobar1-svc", json!({"name": "https"}))]}},
        ])
    );
    let annotated = build_ingress(
        "test-ingress",
        "",
        None,
        &strings(&[
            "foo.com/=svc:8080,tls=secret1",
            "foo.com/subpath*=othersvc:8080,tls=secret1",
        ]),
        None,
        &strings(&["a/one=bla", "a/two=b=c"]),
    )
    .unwrap();
    assert_eq!(
        annotated["metadata"]["annotations"],
        json!({"a/one": "bla", "a/two": "b=c"})
    );
    assert_eq!(
        annotated["spec"]["tls"],
        json!([{"hosts": ["foo.com"], "secretName": "secret1"}])
    );
}

/// `ruleRegex` has no `$`, and `buildTLSRules` takes any second comma field
/// for the TLS one.
#[test]
fn a_rule_is_read_as_upstream_reads_it() {
    let rules = strings(&["foo.com/=svc:80,other=s"]);
    validate_ingress(&rules, None, &[]).unwrap();
    assert_eq!(
        spec(None, None, &["foo.com/=svc:80,other=s"])["tls"],
        json!([{"hosts": ["foo.com"], "secretName": "s"}])
    );
    // Upstream panics on these; here they are refused.
    for rule in ["foo.com/a,b=svc:80", "foo.com/a=b=svc:80"] {
        let err = build_ingress("i", "", None, &strings(&[rule]), None, &[]).unwrap_err();
        assert_eq!(err.to_string(), invalid_rule(rule));
    }
}

/// An empty `--default-backend` or `--class` is an unset one
/// (`len(o.DefaultBackend) > 0`, `len(o.IngressClass) > 0`).
#[test]
fn empty_flags_are_unset() {
    let got = spec(Some(""), Some(""), &["/=svc:80"]);
    assert_eq!(
        got.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["rules"]
    );
}
