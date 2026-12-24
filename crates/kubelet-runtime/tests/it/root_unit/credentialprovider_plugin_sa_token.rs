//! Ported from `pkg/credentialprovider/plugin/plugin_test.go`: the
//! `[service account mode]` cases of `Test_ProvideWithCoordinates`,
//! `TestSingleflightProvide`, the service account half of
//! `Test_getCachedCredentials_pluginUsingServiceAccount` (through `provide`,
//! the lookup itself is private) and the service account case of
//! `Test_encodeRequest`.

use kubernetes_rs_kubelet_core::token_manager::{TokenRequest, TokenRequestStatus};
use kubernetes_rs_kubelet_runtime::credentialprovider::{
    AuthConfig, CredentialSource, ServiceAccountCoordinates,
};
use kubernetes_rs_kubelet_runtime::credentialprovider_plugin::*;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MIN: i64 = 60_000_000_000;
const V1: &str = "credentialprovider.kubelet.k8s.io/v1";

type Seen = Arc<Mutex<Vec<(String, BTreeMap<String, String>)>>>;

/// `fakeExecPlugin` / `countingFakeExecPlugin`, recording the token and
/// annotations of every call.
struct Fake {
    cache_key_type: String,
    password: String,
    delay: Duration,
    calls: Arc<AtomicUsize>,
    seen: Seen,
}

#[async_trait::async_trait]
impl Plugin for Fake {
    async fn exec_plugin(
        &self,
        image: &str,
        token: &str,
        annotations: &BTreeMap<String, String>,
    ) -> Result<CredentialProviderResponse, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.seen
            .lock()
            .unwrap()
            .push((token.to_string(), annotations.clone()));
        tokio::time::sleep(self.delay).await;
        Ok(CredentialProviderResponse {
            cache_key_type: self.cache_key_type.clone(),
            cache_duration: Some(MIN),
            auth: BTreeMap::from([(image.to_string(), ("user".into(), self.password.clone()))]),
        })
    }
}

fn annotated_sa(annotations: &[(&str, &str)]) -> GetServiceAccountFn {
    let data = ServiceAccountData {
        uid: "sa-uid".into(),
        annotations: annotations
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    };
    Arc::new(move |_, _| {
        let data = data.clone();
        Box::pin(async move { Ok(data) })
    })
}

fn token_fn(
    f: impl Fn() -> Result<String, String> + Send + Sync + 'static,
) -> GetServiceAccountTokenFn {
    let f = Arc::new(f);
    Arc::new(move |_, _, _| {
        let r = f();
        Box::pin(async move {
            r.map(|token| TokenRequest {
                status: TokenRequestStatus {
                    token,
                    ..Default::default()
                },
                ..Default::default()
            })
            .map_err(|e| anyhow::anyhow!(e))
        })
    })
}

struct Setup {
    provider: Arc<PluginProvider>,
    calls: Arc<AtomicUsize>,
    seen: Seen,
}

fn setup(
    cache_key_type: &str,
    password: &str,
    delay: Duration,
    sap: Option<ServiceAccountProvider>,
) -> Setup {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen: Seen = Arc::default();
    let cp = CredentialProvider {
        name: "test-plugin".into(),
        match_images: vec!["test.registry.io".into()],
        api_version: V1.into(),
        ..Default::default()
    };
    let provider = PluginProvider::with_plugin(
        &cp,
        Box::new(Fake {
            cache_key_type: cache_key_type.into(),
            password: password.into(),
            delay,
            calls: calls.clone(),
            seen: seen.clone(),
        }),
    )
    .with_service_account_provider(sap);
    Setup {
        provider: Arc::new(provider),
        calls,
        seen,
    }
}

fn sap(
    require: bool,
    required: &[&str],
    optional: &[&str],
    cache_type: &str,
    get_sa: GetServiceAccountFn,
    get_token: GetServiceAccountTokenFn,
) -> Option<ServiceAccountProvider> {
    Some(ServiceAccountProvider {
        audience: "audience".into(),
        require_service_account: require,
        get_service_account: get_sa,
        get_service_account_token: get_token,
        required_service_account_annotation_keys: required.iter().map(|s| s.to_string()).collect(),
        optional_service_account_annotation_keys: optional.iter().map(|s| s.to_string()).collect(),
        cache_type: cache_type.into(),
    })
}

fn pod(sa: &str) -> PodInfo {
    PodInfo {
        namespace: "ns".into(),
        name: "pod-name".into(),
        uid: "pod-uid".into(),
        service_account_name: sa.into(),
    }
}

fn user(image: &str, password: &str) -> Vec<(String, AuthConfig)> {
    vec![(
        image.to_string(),
        AuthConfig {
            username: "user".into(),
            password: password.into(),
            email: String::new(),
        },
    )]
}

const IMAGE: &str = "test.registry.io/foo/bar";

#[tokio::test]
async fn sa_name_required_but_empty_skips_the_plugin() {
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(
            true,
            &[],
            &[],
            "",
            annotated_sa(&[]),
            token_fn(|| Ok("t".into())),
        ),
    );
    let got = s
        .provider
        .provide_with_coordinates(IMAGE, &pod(""))
        .await
        .unwrap();
    assert_eq!(got, (Vec::new(), None));
    assert_eq!(s.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn empty_sa_name_without_require_runs_the_plugin_without_a_token() {
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(
            false,
            &[],
            &[],
            "",
            annotated_sa(&[]),
            token_fn(|| Ok("t".into())),
        ),
    );
    let (cfg, coords) = s
        .provider
        .provide_with_coordinates(IMAGE, &pod(""))
        .await
        .unwrap();
    assert_eq!(cfg, user(IMAGE, "password"));
    assert_eq!(coords, None);
    assert_eq!(s.seen.lock().unwrap()[0], (String::new(), BTreeMap::new()));
}

#[tokio::test]
async fn sa_without_required_annotations_skips_the_plugin() {
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(
            true,
            &["domain.io/identity-id"],
            &[],
            "",
            annotated_sa(&[]),
            token_fn(|| Ok("t".into())),
        ),
    );
    let got = s
        .provider
        .provide_with_coordinates(IMAGE, &pod("sa-name"))
        .await
        .unwrap();
    assert_eq!(got, (Vec::new(), None));
    assert_eq!(s.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failing_token_request_is_an_error() {
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(
            true,
            &["domain.io/identity-id"],
            &["domain.io/identity-type"],
            "",
            annotated_sa(&[("domain.io/identity-id", "id")]),
            token_fn(|| Err("failed to get token".into())),
        ),
    );
    let err = s
        .provider
        .provide_with_coordinates(IMAGE, &pod("sa-name"))
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "failed to get service account token: failed to get token"
    );
    // The per-pod wrapper logs it and hands back an empty config.
    let per_pod = PerPodPluginProvider {
        provider: s.provider.clone(),
        pod: pod("sa-name"),
    };
    assert_eq!(
        per_pod.provide_with_coordinates(IMAGE).await,
        (Vec::new(), None)
    );
    assert_eq!(s.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failing_service_account_lookup_is_an_error() {
    let get_sa: GetServiceAccountFn =
        Arc::new(|_, _| Box::pin(async { Err(anyhow::anyhow!("not found")) }));
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(true, &[], &[], "", get_sa, token_fn(|| Ok("t".into()))),
    );
    let err = s
        .provider
        .provide_with_coordinates(IMAGE, &pod("sa-name"))
        .await
        .unwrap_err();
    assert_eq!(err, "failed to get service account: not found");
}

#[tokio::test]
async fn echoed_token_is_rejected_unless_cache_type_is_token() {
    for (cache_type, ok) in [("", false), ("ServiceAccount", false), ("Token", true)] {
        let s = setup(
            "Image",
            "token", // the plugin echoes the service account token back
            Duration::ZERO,
            sap(
                true,
                &[],
                &[],
                cache_type,
                annotated_sa(&[]),
                token_fn(|| Ok("token".into())),
            ),
        );
        let r = s
            .provider
            .provide_with_coordinates(IMAGE, &pod("sa-name"))
            .await;
        if ok {
            assert!(r.is_ok(), "{cache_type}");
        } else {
            assert_eq!(
                r.unwrap_err(),
                "credential provider plugin returned the service account token as the password which is not allowed when service account cache type is not set to 'Token'",
                "{cache_type}"
            );
        }
    }
}

#[tokio::test]
async fn sa_mode_exact_image_match_returns_coordinates_and_passes_token() {
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(
            true,
            &["domain.io/identity-id"],
            &["domain.io/identity-type", "domain.io/absent"],
            "",
            annotated_sa(&[
                ("domain.io/identity-id", "id"),
                ("domain.io/identity-type", "type"),
                ("domain.io/other", "ignored"),
            ]),
            token_fn(|| Ok("token".into())),
        ),
    );
    let (cfg, coords) = s
        .provider
        .provide_with_coordinates(IMAGE, &pod("sa-name"))
        .await
        .unwrap();
    assert_eq!(cfg, user(IMAGE, "password"));
    assert_eq!(
        coords,
        Some(ServiceAccountCoordinates {
            uid: "sa-uid".into(),
            namespace: "ns".into(),
            name: "sa-name".into(),
        })
    );
    let seen = s.seen.lock().unwrap();
    assert_eq!(seen[0].0, "token");
    assert_eq!(
        seen[0].1,
        BTreeMap::from([
            ("domain.io/identity-id".to_string(), "id".to_string()),
            ("domain.io/identity-type".to_string(), "type".to_string()),
        ])
    );
}

#[tokio::test]
async fn token_request_is_bound_to_the_pod_for_the_audience() {
    let captured: Arc<Mutex<Option<(String, String, TokenRequest)>>> = Arc::default();
    let c = captured.clone();
    let get_token: GetServiceAccountTokenFn = Arc::new(move |ns, name, tr| {
        *c.lock().unwrap() = Some((ns, name, tr.clone()));
        Box::pin(async move { Ok(tr) })
    });
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(true, &[], &[], "", annotated_sa(&[]), get_token),
    );
    s.provider
        .provide_with_coordinates(IMAGE, &pod("sa-name"))
        .await
        .unwrap();
    let (ns, name, tr) = captured.lock().unwrap().clone().unwrap();
    assert_eq!((ns.as_str(), name.as_str()), ("ns", "sa-name"));
    assert_eq!(tr.uid, "sa-uid");
    assert_eq!(tr.spec.audiences, vec!["audience".to_string()]);
    assert_eq!(tr.spec.expiration_seconds, None);
    let b = tr.spec.bound_object_ref.unwrap();
    assert_eq!(
        (
            b.api_version.as_str(),
            b.kind.as_str(),
            b.name.as_str(),
            b.uid.as_str()
        ),
        ("v1", "Pod", "pod-name", "pod-uid")
    );
}

#[tokio::test]
async fn singleflight_is_per_token_in_sa_mode() {
    // TestSingleflightProvide.
    async fn run(s: &Setup) {
        let mut tasks = Vec::new();
        for _ in 0..5 {
            let p = PerPodPluginProvider {
                provider: s.provider.clone(),
                pod: pod("service-account-name"),
            };
            tasks.push(tokio::spawn(async move {
                p.provide_with_coordinates("test.registry.io").await
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    }

    // Same (empty) token: one exec for five concurrent callers.
    let s = setup(
        "Registry",
        "password",
        Duration::from_millis(100),
        sap(
            false,
            &[],
            &[],
            "",
            annotated_sa(&[]),
            token_fn(|| Ok(String::new())),
        ),
    );
    run(&s).await;
    assert_eq!(s.calls.load(Ordering::SeqCst), 1);

    // A different token per request: every caller execs.
    let n = Arc::new(AtomicUsize::new(0));
    let s = setup(
        "Registry",
        "password",
        Duration::from_millis(100),
        sap(
            false,
            &[],
            &[],
            "",
            annotated_sa(&[]),
            token_fn(move || Ok(format!("token-{}", n.fetch_add(1, Ordering::SeqCst)))),
        ),
    );
    run(&s).await;
    assert_eq!(s.calls.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn cache_is_keyed_by_service_account_and_token_when_cache_type_is_token() {
    // Test_getCachedCredentials_pluginUsingServiceAccount, through provide.
    for (cache_type, want_execs) in [("ServiceAccount", 1), ("Token", 2)] {
        let n = Arc::new(AtomicUsize::new(0));
        let s = setup(
            "Registry",
            "password",
            Duration::ZERO,
            sap(
                false,
                &[],
                &[],
                cache_type,
                annotated_sa(&[]),
                token_fn(move || Ok(format!("token-{}", n.fetch_add(1, Ordering::SeqCst)))),
            ),
        );
        s.provider
            .provide_with_coordinates("test.registry.io", &pod("sa-a"))
            .await
            .unwrap();
        s.provider
            .provide_with_coordinates("test.registry.io", &pod("sa-a"))
            .await
            .unwrap();
        assert_eq!(s.calls.load(Ordering::SeqCst), want_execs, "{cache_type}");
        // Another service account never shares the entry.
        s.provider
            .provide_with_coordinates("test.registry.io", &pod("sa-b"))
            .await
            .unwrap();
        assert_eq!(
            s.calls.load(Ordering::SeqCst),
            want_execs + 1,
            "{cache_type}"
        );
    }
}

#[test]
fn service_account_provider_needs_gate_and_audience() {
    let mk = |audience: &str| CredentialProvider {
        token_attributes: Some(ServiceAccountTokenAttributes {
            service_account_token_audience: audience.into(),
            require_service_account: Some(true),
            cache_type: "Token".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let n = |p: &CredentialProvider, gate| {
        new_service_account_provider(p, gate, annotated_sa(&[]), token_fn(|| Ok(String::new())))
    };
    assert!(n(&mk("aud"), false).is_none());
    assert!(n(&mk(""), true).is_none());
    assert!(n(&CredentialProvider::default(), true).is_none());
    let p = n(&mk("aud"), true).unwrap();
    assert_eq!(p.audience, "aud");
    assert!(p.require_service_account);
    assert_eq!(p.cache_type, "Token");
}

#[tokio::test]
async fn token_manager_source_serves_tokens_from_the_manager() {
    use kubernetes_rs_kubelet_core::token_manager::{Manager, TokenRequest, TokenRequestStatus};
    let get_token: kubernetes_rs_kubelet_core::token_manager::GetTokenFn =
        Arc::new(|_, _, mut tr| {
            tr.status = TokenRequestStatus {
                token: "from-manager".into(),
                expiration_timestamp: chrono::Utc::now() + chrono::Duration::hours(1),
            };
            Box::pin(async move { Ok::<TokenRequest, anyhow::Error>(tr) })
        });
    let f = token_manager_source(Manager::new(get_token));
    let tr = f("ns".into(), "sa".into(), TokenRequest::default())
        .await
        .unwrap();
    assert_eq!(tr.status.token, "from-manager");
}

#[tokio::test]
async fn request_carries_token_and_annotations_only_for_v1() {
    // Test_encodeRequest: `serviceAccountToken`/`serviceAccountAnnotations`
    // are v1 fields and omitted when empty.
    let d = tempfile::tempdir().unwrap();
    let out = d.path().join("request.json");
    let f = d.path().join("plug");
    std::fs::write(
        &f,
        format!(
            "#!/bin/sh\ncat > {}\necho '{{\"kind\":\"CredentialProviderResponse\",\"apiVersion\":\"VER\",\"cacheKeyType\":\"Global\"}}'\n",
            out.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o755)).unwrap();
    let annotations = BTreeMap::from([("domain.io/annotation1".to_string(), "value1".to_string())]);
    for (version, token, anns, want) in [
        (
            V1,
            "",
            BTreeMap::new(),
            r#"{"apiVersion":"credentialprovider.kubelet.k8s.io/v1","image":"test.registry.io/foobar","kind":"CredentialProviderRequest"}"#,
        ),
        (
            V1,
            "service-account-token",
            annotations.clone(),
            r#"{"apiVersion":"credentialprovider.kubelet.k8s.io/v1","image":"test.registry.io/foobar","kind":"CredentialProviderRequest","serviceAccountAnnotations":{"domain.io/annotation1":"value1"},"serviceAccountToken":"service-account-token"}"#,
        ),
        (
            "credentialprovider.kubelet.k8s.io/v1beta1",
            "service-account-token",
            annotations.clone(),
            r#"{"apiVersion":"credentialprovider.kubelet.k8s.io/v1beta1","image":"test.registry.io/foobar","kind":"CredentialProviderRequest"}"#,
        ),
    ] {
        // The response must echo the request's apiVersion.
        let body = std::fs::read_to_string(&f).unwrap().replace("VER", version);
        std::fs::write(&f, body).unwrap();
        let e = ExecPlugin {
            name: "plug".into(),
            api_version: version.into(),
            plugin_bin_dir: d.path().into(),
            args: vec![],
            env_vars: vec![],
            timeout: Duration::from_secs(10),
        };
        e.exec_plugin("test.registry.io/foobar", token, &anns)
            .await
            .unwrap();
        let got: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap();
        let want: serde_json::Value = serde_json::from_str(want).unwrap();
        assert_eq!(got, want, "{version}");
        std::fs::write(
            &f,
            std::fs::read_to_string(&f).unwrap().replace(version, "VER"),
        )
        .unwrap();
    }
}

/// `externalCredentialProviderKeyring.Lookup` (`plugins.go:94-108`): the pod
/// reaches the plugin, and the credential remembers its service account.
#[tokio::test]
async fn keyring_for_a_pod_tracks_the_service_account() {
    let s = setup(
        "Image",
        "password",
        Duration::ZERO,
        sap(
            true,
            &[],
            &[],
            "",
            annotated_sa(&[]),
            token_fn(|| Ok("t".into())),
        ),
    );
    let keyring =
        ExternalCredentialProviderKeyring::for_pod(vec![s.provider.clone()], &pod("sa-name"));
    let got = keyring.lookup_tracked(IMAGE).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].auth.password, "password");
    assert_eq!(
        got[0].source,
        Some(CredentialSource::ServiceAccount(
            ServiceAccountCoordinates {
                uid: "sa-uid".into(),
                namespace: "ns".into(),
                name: "sa-name".into(),
            }
        ))
    );
    assert_eq!(s.seen.lock().unwrap()[0].0, "t");

    // Without a pod the plugin that requires a service account is skipped.
    let keyring = ExternalCredentialProviderKeyring::from_providers(vec![s.provider.clone()]);
    assert_eq!(keyring.lookup_tracked(IMAGE).await, Vec::new());
    assert_eq!(s.calls.load(Ordering::SeqCst), 1);
}
