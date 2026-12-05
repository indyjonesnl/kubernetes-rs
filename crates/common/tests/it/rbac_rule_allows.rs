//! `RuleAllows` and its matchers, table-driven from upstream
//! `pkg/apis/rbac/v1/evaluation_helpers.go` (`VerbMatches`, `APIGroupMatches`,
//! `ResourceMatches`, `ResourceNameMatches`, `NonResourceURLMatches`) and
//! `plugin/pkg/auth/authorizer/rbac/rbac.go:178`. Upstream's lists are
//! "any of": an absent or empty `apiGroups`/`resources` matches nothing, `*`
//! in `resourceNames` is NOT a wildcard, and a non-resource URL rule matches
//! only exactly, as `*`, or as a trailing-`*` prefix.

use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{rule_allows, RequestAttributes};
use kubernetes_rs_common::resources::PolicyRule;

fn user() -> UserInfo {
    UserInfo {
        username: "u".into(),
        uid: String::new(),
        groups: vec![],
        extra: Default::default(),
    }
}

fn rule(
    verbs: &[&str],
    groups: Option<&[&str]>,
    resources: Option<&[&str]>,
    names: Option<&[&str]>,
    urls: Option<&[&str]>,
) -> PolicyRule {
    let v = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    PolicyRule {
        verbs: v(verbs),
        api_groups: groups.map(v),
        resources: resources.map(v),
        resource_names: names.map(v),
        non_resource_urls: urls.map(v),
    }
}

fn res(verb: &str, group: &str, resource: &str, sub: &str, name: &str) -> RequestAttributes {
    let mut a = RequestAttributes::new(user(), verb, resource);
    a.api_group = group.into();
    a.subresource = Some(sub.to_string()).filter(|s| !s.is_empty());
    a.name = Some(name.to_string()).filter(|s| !s.is_empty());
    a
}

fn nonres(verb: &str, path: &str) -> RequestAttributes {
    RequestAttributes::new_non_resource(user(), verb, path)
}

#[test]
fn non_resource_urls_match_exactly_star_or_trailing_star_prefix() {
    let r = |u: &str| rule(&["get"], None, None, None, Some(&[u]));
    for (rule_url, path, want) in [
        ("/healthz", "/healthz", true),
        ("/healthz", "/healthz/ping", false), // no implicit prefix match
        ("/health", "/healthz", false),
        ("/healthz/*", "/healthz/ping", true),
        ("/healthz/*", "/healthz", false),
        ("/healthz*", "/healthzz", true),
        ("*", "/anything", true),
        ("/*", "/anything", true),
        ("/*", "", false),
        ("/a*/b", "/ax/b", false), // `*` only as the final character
        ("/api*", "/api/v1", true),
    ] {
        assert_eq!(
            rule_allows(&r(rule_url), &nonres("get", path)),
            want,
            "rule {rule_url:?} path {path:?}"
        );
    }
}

#[test]
fn non_resource_request_ignores_resource_fields_and_checks_the_verb() {
    let r = rule(
        &["get"],
        Some(&[""]),
        Some(&["pods"]),
        None,
        Some(&["/healthz"]),
    );
    assert!(rule_allows(&r, &nonres("get", "/healthz")));
    assert!(!rule_allows(&r, &nonres("post", "/healthz")));
    // A rule with no non-resource URLs never allows a non-resource request.
    let only_res = rule(&["*"], Some(&["*"]), Some(&["*"]), None, None);
    assert!(!rule_allows(&only_res, &nonres("get", "/healthz")));
}

#[test]
fn resource_request_needs_group_and_resource_lists_to_match() {
    // Absent or empty lists match nothing (a `for` over no elements).
    for r in [
        rule(&["get"], None, Some(&["pods"]), None, None),
        rule(&["get"], Some(&[]), Some(&["pods"]), None, None),
        rule(&["get"], Some(&[""]), None, None, None),
        rule(&["get"], Some(&[""]), Some(&[]), None, None),
    ] {
        assert!(!rule_allows(&r, &res("get", "", "pods", "", "")), "{r:?}");
    }
    let ok = rule(&["get"], Some(&[""]), Some(&["pods"]), None, None);
    assert!(rule_allows(&ok, &res("get", "", "pods", "", "")));
}

#[test]
fn resource_names_are_exact_and_star_is_not_a_wildcard() {
    let names = |n: &[&str]| rule(&["get"], Some(&[""]), Some(&["pods"]), Some(n), None);
    assert!(rule_allows(
        &names(&["a", "b"]),
        &res("get", "", "pods", "", "a")
    ));
    assert!(!rule_allows(
        &names(&["a", "b"]),
        &res("get", "", "pods", "", "c")
    ));
    // A named rule does not allow a request that names nothing (list).
    assert!(!rule_allows(
        &names(&["a"]),
        &res("get", "", "pods", "", "")
    ));
    // `*` is a literal name here.
    assert!(!rule_allows(
        &names(&["*"]),
        &res("get", "", "pods", "", "a")
    ));
    assert!(rule_allows(
        &names(&["*"]),
        &res("get", "", "pods", "", "*")
    ));
    // An empty resourceNames list is "no restriction".
    assert!(rule_allows(&names(&[]), &res("get", "", "pods", "", "a")));
}

#[test]
fn subresources_need_the_combined_name_or_a_star_slash_subresource() {
    let r = |res_: &str| rule(&["get"], Some(&[""]), Some(&[res_]), None, None);
    for (rule_res, sub, want) in [
        ("pods", "", true),
        ("pods", "log", false),
        ("pods/log", "log", true),
        ("pods/log", "", false),
        ("*/log", "log", true),
        ("*/log", "", false),
        ("*/log", "exec", false),
        ("pods/*", "log", false), // not a wildcard form upstream
        ("*", "log", true),
    ] {
        assert_eq!(
            rule_allows(&r(rule_res), &res("get", "", "pods", sub, "")),
            want,
            "rule {rule_res:?} subresource {sub:?}"
        );
    }
}

#[test]
fn verbs_and_groups_wildcards() {
    let r = rule(&["*"], Some(&["*"]), Some(&["pods"]), None, None);
    assert!(rule_allows(&r, &res("frobnicate", "apps", "pods", "", "")));
    let r = rule(&["GET"], Some(&[""]), Some(&["pods"]), None, None);
    assert!(
        !rule_allows(&r, &res("get", "", "pods", "", "")),
        "verbs are case-sensitive"
    );
    let r = rule(&[], Some(&[""]), Some(&["pods"]), None, None);
    assert!(!rule_allows(&r, &res("get", "", "pods", "", "")));
}
