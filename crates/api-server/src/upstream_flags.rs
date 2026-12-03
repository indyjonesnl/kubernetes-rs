//! kube-apiserver flags that kubeadm and Talos pass, accepted for argv
//! compatibility (#3908 / #1882).
//!
//! Policy for flags whose feature is not implemented:
//! - security-relevant and would change what the operator thinks is enforced
//!   (`--encryption-provider-config`): refuse to start, never silently store
//!   plaintext;
//! - everything else: accept and log a WARN naming the flag.
//!   `--tls-min-version`, `--tls-cipher-suites` and `--anonymous-auth` are
//!   enforced.
//!
//! Flag names/types: apiserver/pkg/server/options/{serving,etcd,feature,
//! api_enablement}.go, cmd/kube-apiserver/app/options/options.go,
//! pkg/kubeapiserver/options/authentication.go,
//! pkg/controlplane/apiserver/options/options.go.

use anyhow::{bail, Context, Result};
use clap::Args as ClapArgs;
use kubernetes_rs_storage::EtcdTlsConfig;
use std::net::IpAddr;

/// `SecureServingOptions.BindPort` default for kube-apiserver
/// (cmd/kube-apiserver/app/options/options.go `SecurePort`: 6443).
pub const DEFAULT_SECURE_PORT: u16 = 6443;

#[derive(ClapArgs, Debug, Default)]
pub struct UpstreamCompatArgs {
    /// The port on which to serve HTTPS (`--secure-port`, serving.go:166,
    /// default 6443; 0 is invalid because serving is required). Overrides the
    /// port of `--bind-address`.
    #[arg(long)]
    pub secure_port: Option<u16>,

    /// `--encryption-provider-config` (etcd.go:186). Encryption at rest is
    /// not implemented, so a value is a startup error.
    #[arg(long)]
    pub encryption_provider_config: Option<String>,

    /// `--anonymous-auth` (authentication.go:359, default true). Enforced via
    /// [`Self::anonymous_enabled`].
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub anonymous_auth: Option<bool>,

    /// `--tls-min-version` (serving.go:193). Enforced on the listener via
    /// [`Self::tls_policy`].
    #[arg(long)]
    pub tls_min_version: Option<String>,

    /// `--tls-cipher-suites` (serving.go:186). Enforced via [`Self::tls_policy`].
    #[arg(long, value_delimiter = ',')]
    pub tls_cipher_suites: Vec<String>,

    /// `--enable-bootstrap-token-auth` (authentication.go:367): Secrets of type
    /// `bootstrap.kubernetes.io/token` in `kube-system` authenticate bearer tokens.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub enable_bootstrap_token_auth: Option<bool>,

    /// `--authentication-config` (authentication.go:349): structured
    /// `AuthenticationConfiguration` file; mutually exclusive with `--oidc-*`.
    #[arg(long)]
    pub authentication_config: Option<String>,

    /// `--oidc-issuer-url` (authentication.go:377). Requires `--oidc-client-id`.
    #[arg(long)]
    pub oidc_issuer_url: Option<String>,

    /// `--oidc-client-id` (authentication.go:382): the audience of accepted tokens.
    #[arg(long)]
    pub oidc_client_id: Option<String>,

    /// `--oidc-ca-file` (authentication.go:386): CA bundle for the issuer's TLS.
    #[arg(long)]
    pub oidc_ca_file: Option<String>,

    /// `--oidc-username-claim` (authentication.go:391, default `sub`).
    #[arg(long)]
    pub oidc_username_claim: Option<String>,

    /// `--oidc-username-prefix` (authentication.go:397); `-` means none.
    #[arg(long)]
    pub oidc_username_prefix: Option<String>,

    /// `--oidc-groups-claim` (authentication.go:403).
    #[arg(long)]
    pub oidc_groups_claim: Option<String>,

    /// `--oidc-groups-prefix` (authentication.go:409).
    #[arg(long)]
    pub oidc_groups_prefix: Option<String>,

    /// `--oidc-signing-algs` (authentication.go:414, default `RS256`).
    #[arg(long, value_delimiter = ',')]
    pub oidc_signing_algs: Vec<String>,

    /// `--oidc-required-claim` `key=value` (authentication.go:420), repeatable.
    #[arg(long)]
    pub oidc_required_claim: Vec<String>,

    /// `--authentication-token-webhook-config-file`
    /// (pkg/kubeapiserver/options/authentication.go:478): kubeconfig of the
    /// webhook that validates bearer tokens with a `TokenReview`.
    #[arg(long, default_value = "")]
    pub authentication_token_webhook_config_file: String,

    /// `--authentication-token-webhook-version` (authentication.go:482):
    /// `v1` or `v1beta1`.
    #[arg(long, default_value = "v1")]
    pub authentication_token_webhook_version: String,

    /// `--authentication-token-webhook-cache-ttl` (authentication.go:485,
    /// default 2m, `WithWebHook`).
    #[arg(
        long,
        default_value = "2m",
        value_parser = kubernetes_rs_api_server::authorization_webhook::parse_go_duration
    )]
    pub authentication_token_webhook_cache_ttl: std::time::Duration,

    /// `--allow-privileged` (options.go:107). Enforced by
    /// [`kubernetes_rs_common::capabilities`] — applied at startup by
    /// [`UpstreamCompatArgs::apply_allow_privileged`].
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub allow_privileged: Option<bool>,

    /// `--kubelet-client-certificate` (options.go:143). Enforced by
    /// [`kubernetes_rs_streamproxy::set_kubelet_client_paths`] — applied at
    /// startup by [`UpstreamCompatArgs::apply_kubelet_client_paths`].
    #[arg(long)]
    pub kubelet_client_certificate: Option<String>,

    /// `--kubelet-client-key` (options.go:146). Enforced, see above.
    #[arg(long)]
    pub kubelet_client_key: Option<String>,

    /// `--kubelet-certificate-authority` (cmd/kube-apiserver/app/options/options.go:149):
    /// the CA the kubelet serving certificate is verified against
    /// (`kubernetes_rs_streamproxy::set_kubelet_certificate_authority`). Unset: not verified.
    #[arg(long)]
    pub kubelet_certificate_authority: Option<String>,

    /// `--kubelet-preferred-address-types` (options.go:129): the order of node
    /// address types the kubelet connection uses; applied by
    /// `handlers::node_conn::set_preferred_address_types`.
    #[arg(long, value_delimiter = ',')]
    pub kubelet_preferred_address_types: Vec<String>,

    /// `--proxy-client-cert-file` (controlplane options.go:174): the aggregator's
    /// proxy client certificate, reloaded on change.
    #[arg(long)]
    pub proxy_client_cert_file: Option<String>,

    /// `--proxy-client-key-file` (controlplane options.go): its key, see above.
    #[arg(long)]
    pub proxy_client_key_file: Option<String>,

    /// `--etcd-cafile` (etcd.go:183). Enforced via [`Self::etcd_tls`].
    #[arg(long)]
    pub etcd_cafile: Option<String>,

    /// `--etcd-certfile` (etcd.go). Enforced via [`Self::etcd_tls`].
    #[arg(long)]
    pub etcd_certfile: Option<String>,

    /// `--etcd-keyfile` (etcd.go). Enforced via [`Self::etcd_tls`].
    #[arg(long)]
    pub etcd_keyfile: Option<String>,

    /// `--profiling` (feature.go:54). No pprof handlers are served.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub profiling: Option<bool>,

    /// `--contention-profiling` (feature.go). Accepted, ignored.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub contention_profiling: Option<bool>,

    /// `--runtime-config` (api_enablement.go:49), a `cliflag.ConfigurationMap`
    /// (comma separated `key=value`, repeatable). Parsed, validated and merged
    /// by [`UpstreamCompatArgs::apply_runtime_config`].
    #[arg(long)]
    pub runtime_config: Vec<String>,

    /// `--cloud-provider` (options.go). Accepted, ignored.
    #[arg(long)]
    pub cloud_provider: Option<String>,
}

/// The decision the kubelet client flags amount to.
#[derive(Debug, PartialEq, Eq)]
pub enum KubeletClientFlags {
    /// Neither flag: use the env/default resolution.
    Unset,
    /// Both flags: the explicit identity.
    Pair(std::path::PathBuf, std::path::PathBuf),
    /// Exactly one flag: no client certificate authentication. The supplied
    /// file is still read when the transport is built (see
    /// [`UpstreamCompatArgs::apply_kubelet_client_paths`]).
    NoCertAuth {
        cert: Option<std::path::PathBuf>,
        key: Option<std::path::PathBuf>,
    },
}

impl UpstreamCompatArgs {
    /// Startup errors for flags that must not be silently ignored.
    pub fn validate(&self) -> Result<()> {
        if self.secure_port == Some(0) {
            bail!("--secure-port 0 is invalid: HTTPS serving cannot be switched off");
        }
        if let Some(p) = &self.encryption_provider_config {
            bail!(
                "--encryption-provider-config={p} is not supported: encryption at rest is not \
                 implemented, and starting would store Secrets unencrypted"
            );
        }
        Ok(())
    }

    /// `APIEnablementOptions.Validate` + `ApplyTo` (api_enablement.go): parse
    /// `--runtime-config`, refuse unknown groups, merge it over the default
    /// resource config and hand the result to the discovery evaluator
    /// (`c.MergedResourceConfig`). Does nothing when the flag is unset.
    ///
    /// The merged config feeds the resource-expiration evaluator only: serving
    /// is not yet gated by it (see the tracking issue), so the flag is
    /// validated but does not enable or disable groups.
    pub fn apply_runtime_config(&self) -> Result<()> {
        use kubernetes_rs_common::resource_encoding::Scheme;
        use kubernetes_rs_discovery::resource_config as rc;
        if self.runtime_config.is_empty() {
            return Ok(());
        }
        let mut overrides = rc::ConfigurationMap::new();
        for value in &self.runtime_config {
            rc::parse_configuration_map(value, &mut overrides);
        }
        let registry = Scheme::legacy();
        let errs = rc::validate_runtime_config(&overrides, &registry);
        if !errs.is_empty() {
            bail!("invalid --runtime-config: {}", errs.join("; "));
        }
        // Default: every GA version the scheme registers is on
        // (DefaultAPIResourceConfigSource, pkg/controlplane/instance.go, is not
        // ported; it only matters once serving is gated).
        let mut default = rc::ResourceConfig::new();
        default.enable_versions(
            &rc::GroupVersionRegistry::prioritized_versions_all_groups(&registry)
                .into_iter()
                .filter(|(_, v)| {
                    v.strip_prefix('v')
                        .is_some_and(|d| d.bytes().all(|b| b.is_ascii_digit()))
                })
                .collect::<Vec<_>>(),
        );
        let merged = rc::merge_api_resource_configs(default, &overrides, &registry)
            .map_err(|e| anyhow::anyhow!(e))?;
        kubernetes_rs_discovery::set_runtime_config(Some(merged));
        kubernetes_rs_discovery::check_runtime_config_against_emulation_version()
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(())
    }

    /// Whether any `--oidc-*` flag was given (`OIDC.FlagsSet`).
    fn oidc_flags_set(&self) -> bool {
        self.oidc_issuer_url.is_some()
            || self.oidc_client_id.is_some()
            || self.oidc_ca_file.is_some()
            || self.oidc_username_claim.is_some()
            || self.oidc_username_prefix.is_some()
            || self.oidc_groups_claim.is_some()
            || self.oidc_groups_prefix.is_some()
            || !self.oidc_signing_algs.is_empty()
            || !self.oidc_required_claim.is_empty()
    }

    /// `--authentication-config`: load, validate (`ValidateAuthenticationConfiguration`)
    /// and install one JWT authenticator per `jwt` entry. Features not
    /// implemented yet (CEL expressions, `extra`, `uid.expression`,
    /// `discoveryURL`, egress selector, `anonymous`) are startup errors rather
    /// than silently ignored.
    pub fn apply_authentication_config(&self) -> Result<()> {
        use kubernetes_rs_api_server::authentication_config as ac;
        use kubernetes_rs_api_server::oidc_authenticator as oidc;
        let Some(path) = &self.authentication_config else {
            return Ok(());
        };
        if self.oidc_flags_set() {
            bail!("authentication-config file and oidc-* flags are mutually exclusive");
        }
        let (cfg, _) = ac::load_from_file(path).map_err(|e| anyhow::anyhow!(e))?;
        let errs = ac::validate_authentication_configuration(&cfg);
        if !errs.is_empty() {
            bail!("invalid authentication config: {}", errs.join(", "));
        }
        let unsupported = |what: &str| {
            anyhow::anyhow!("invalid authentication config: {what} is not supported yet")
        };
        if cfg.anonymous.is_some() {
            return Err(unsupported("anonymous"));
        }
        let mut auths: Vec<
            std::sync::Arc<dyn kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator>,
        > = vec![];
        for j in &cfg.jwt {
            let m = &j.claim_mappings;
            if j.issuer
                .discovery_url
                .as_deref()
                .is_some_and(|d| !d.is_empty())
                || !j.issuer.egress_selector_type.is_empty()
            {
                return Err(unsupported("issuer.discoveryURL / egressSelectorType"));
            }
            if !m.username.expression.is_empty()
                || !m.groups.expression.is_empty()
                || !m.uid.expression.is_empty()
                || !m.extra.is_empty()
                || j.claim_validation_rules
                    .iter()
                    .any(|r| !r.expression.is_empty())
                || !j.user_validation_rules.is_empty()
            {
                return Err(unsupported("CEL claim mapping / validation expressions"));
            }
            let opts =
                oidc::OidcOptions::from_jwt_authenticator(j).map_err(|e| anyhow::anyhow!(e))?;
            auths.push(std::sync::Arc::new(
                oidc::OidcAuthenticator::from_options(opts).map_err(|e| anyhow::anyhow!(e))?,
            ));
        }
        if !auths.is_empty() {
            kubernetes_rs_middleware::set_oidc_token_authenticator(std::sync::Arc::new(
                oidc::UnionTokenAuthenticator(auths),
            ));
        }
        Ok(())
    }

    /// `validateOIDCOptions` (authentication.go:851-860) +
    /// `ToAuthenticationConfig` (:529-586): with an issuer and client ID,
    /// install the JWT authenticator in the chain. Does nothing when no
    /// `--oidc-*` flag is set.
    pub fn apply_oidc_authenticator(&self) -> Result<()> {
        if !self.oidc_flags_set() {
            return Ok(());
        }
        let issuer = self.oidc_issuer_url.clone().unwrap_or_default();
        let client = self.oidc_client_id.clone().unwrap_or_default();
        if issuer.is_empty() || client.is_empty() {
            bail!("oidc-issuer-url and oidc-client-id must be specified together when any oidc-* flags are set");
        }
        let algs = if self.oidc_signing_algs.is_empty() {
            vec!["RS256".to_string()]
        } else {
            self.oidc_signing_algs.clone()
        };
        let opts = kubernetes_rs_api_server::oidc_authenticator::OidcOptions::from_flags(
            &issuer,
            &client,
            self.oidc_username_claim.as_deref().unwrap_or("sub"),
            self.oidc_username_prefix.as_deref().unwrap_or(""),
            self.oidc_groups_claim.as_deref().unwrap_or(""),
            self.oidc_groups_prefix.as_deref().unwrap_or(""),
            self.oidc_ca_file.as_deref().unwrap_or(""),
            &algs,
            &self.oidc_required_claim,
        )
        .map_err(|e| anyhow::anyhow!(e))?;
        let a = kubernetes_rs_api_server::oidc_authenticator::OidcAuthenticator::from_options(opts)
            .map_err(|e| anyhow::anyhow!(e))?;
        kubernetes_rs_middleware::set_oidc_token_authenticator(std::sync::Arc::new(a));
        Ok(())
    }

    /// `newWebhookTokenAuthenticator` (pkg/kubeapiserver/authenticator/config.go:195-201,
    /// 402-416): with `--authentication-token-webhook-config-file`, install
    /// the cached webhook token authenticator in the chain. `Ok` and does
    /// nothing when the flag is unset.
    pub fn apply_webhook_token_authenticator(&self) -> Result<()> {
        if self.authentication_token_webhook_config_file.is_empty() {
            return Ok(());
        }
        let auth =
            kubernetes_rs_middleware::secure_serving::authn::new_webhook_token_authenticator(
                &self.authentication_token_webhook_config_file,
                &self.authentication_token_webhook_version,
                self.authentication_token_webhook_cache_ttl,
                // DefaultAuthWebhookRetryBackoff (authentication.go:46-53)
                kubernetes_rs_middleware::secure_serving::webhook::Backoff::default_auth_webhook(),
            )
            .map_err(|e| anyhow::anyhow!("invalid authentication config: {e}"))?;
        kubernetes_rs_middleware::set_webhook_token_authenticator(auth);
        Ok(())
    }

    /// `--allow-privileged` (options.go:107, server.go:212): `capabilities.Setup`.
    /// Applies the flag value (default `false`, upstream default) to the
    /// process-wide capabilities registry so validators can enforce the
    /// privileged-container rejection. Once-only like upstream's `Initialize`
    /// (later calls are ignored); never fails.
    pub fn apply_allow_privileged(&self) {
        kubernetes_rs_common::capabilities::setup(self.allow_privileged.unwrap_or(false));
    }

    /// Notes for flags that were accepted but only partly honoured.
    pub fn partial_flags(&self) -> Vec<String> {
        if self.runtime_config.is_empty() {
            return vec![];
        }
        vec![
            "--runtime-config is parsed and validated but does not yet enable or disable \
              API groups, versions or resources at serving time"
                .into(),
        ]
    }

    /// `--anonymous-auth` (authentication.go:359, :600): whether
    /// unauthenticated requests are admitted as `system:anonymous`. Upstream
    /// default: true. `false` rejects them with 401.
    pub fn anonymous_enabled(&self) -> bool {
        self.anonymous_auth.unwrap_or(true)
    }

    /// What the `--kubelet-client-certificate` / `--kubelet-client-key` flags
    /// ask for (options.go:143-146, `KubeletClientConfig.TLSClientConfig`
    /// CertFile/KeyFile, kubelet_client.go:118-119). An empty string is unset
    /// (upstream's default).
    pub fn kubelet_client_flags(&self) -> KubeletClientFlags {
        let cert = self
            .kubelet_client_certificate
            .as_deref()
            .filter(|s| !s.is_empty());
        let key = self.kubelet_client_key.as_deref().filter(|s| !s.is_empty());
        match (cert, key) {
            (None, None) => KubeletClientFlags::Unset,
            (Some(c), Some(k)) => KubeletClientFlags::Pair(c.into(), k.into()),
            // client-go `HasCertAuth()` needs both the certificate and the key.
            _ => KubeletClientFlags::NoCertAuth {
                cert: cert.map(Into::into),
                key: key.map(Into::into),
            },
        }
    }

    /// Apply [`Self::kubelet_client_flags`]: a pair becomes the explicit
    /// in-process identity (unreadable files then fail the server, like
    /// upstream's `NewNodeConnectionInfoGetter` -> `transport.New`); less than
    /// a pair is no certificate authentication, and stays so (the env vars and
    /// kubeadm default files must not substitute an identity the operator did
    /// not name); neither flag leaves the env/default resolution in place.
    ///
    /// Returns `Ok(true)` when an explicit identity was configured.
    pub fn apply_kubelet_client_paths(&self) -> Result<bool, String> {
        match self.kubelet_client_flags() {
            KubeletClientFlags::Pair(c, k) => {
                kubernetes_rs_streamproxy::set_kubelet_client_paths(c, k)?;
                Ok(true)
            }
            KubeletClientFlags::NoCertAuth { cert, key } => {
                // `NewNodeConnectionInfoGetter` builds two transports
                // (kubelet_client.go:161-168); `makeTransport` sets
                // `TLS.Insecure = true` for the insecure one (:92-95) and
                // `transportConfig()` does so whenever there is no CA
                // (:114-127). `TLSConfigFor` (transport/transport.go:78-86) then
                // always runs `loadTLSFiles`, which reads CertFile and KeyFile
                // independently (:213-232): an unreadable file fails startup
                // even though the half pair authenticates nobody.
                for (what, path) in [
                    ("--kubelet-client-certificate", cert),
                    ("--kubelet-client-key", key),
                ] {
                    if let Some(path) = path {
                        std::fs::read(&path)
                            .map_err(|e| format!("{what} {}: {e}", path.display()))?;
                    }
                }
                kubernetes_rs_streamproxy::disable_kubelet_client_identity();
                Ok(false)
            }
            KubeletClientFlags::Unset => Ok(false),
        }
    }

    /// `--tls-min-version` / `--tls-cipher-suites` as the serving policy
    /// (serving.go:186-193; `cliflag.TLSVersion` / `cliflag.TLSCipherSuites`
    /// from component-base ciphersuites_flag.go). `None` when neither flag is
    /// given. A bad value is an error (the flag parse fails upstream).
    pub fn tls_policy(&self) -> Result<Option<kubernetes_rs_common::tls::TlsPolicy>, String> {
        use kubernetes_rs_middleware::secure_serving::serve::{
            tls_cipher_suites, tls_version, TlsVersion,
        };
        if self.tls_min_version.is_none() && self.tls_cipher_suites.is_empty() {
            return Ok(None);
        }
        let version = tls_version(self.tls_min_version.as_deref().unwrap_or(""))?;
        Ok(Some(kubernetes_rs_common::tls::TlsPolicy {
            tls13_only: version == TlsVersion::Tls13,
            cipher_suites: tls_cipher_suites(&self.tls_cipher_suites)?,
        }))
    }

    /// Flags that were given, accepted, and have no effect (message per flag).
    pub fn ignored_flags(&self) -> Vec<String> {
        let given = [
            (self.profiling == Some(true), "--profiling"),
            (
                self.contention_profiling == Some(true),
                "--contention-profiling",
            ),
            (self.cloud_provider.is_some(), "--cloud-provider"),
        ];
        let out: Vec<String> = given
            .into_iter()
            .filter(|(g, _)| *g)
            .map(|(_, n)| {
                format!(
                    "{n} is accepted for upstream argv compatibility and ignored (not implemented)"
                )
            })
            .collect();
        out
    }

    /// `--etcd-cafile` / `--etcd-certfile` / `--etcd-keyfile` (etcd.go:177-183).
    /// Built once at startup and passed to
    /// [`kubernetes_rs_storage::StorageConfig::Etcd`].
    ///
    /// Fails startup (upstream builds the transport config eagerly:
    /// `TLSInfo.ClientConfig()`, `tlsutil.NewCert`, `tlsutil.NewCertPool`) when:
    /// - any file is unreadable;
    /// - a half-set cert/key pair is given (`baseConfig()`: "KeyFile and
    ///   CertFile must both be present", client/pkg/v3/transport/listener.go:370);
    /// - the CA file holds no certificate, the certificate file holds none,
    ///   the key file holds no private key, or the key does not match the
    ///   certificate (`tls.X509KeyPair`).
    ///
    /// Which endpoints the credentials apply to (`http://` drops them,
    /// `https://`/`unixs:` require them, `unix:`/bare `host:port` use them if
    /// supplied: endpoint.go `schemeToCredsRequirement`) is decided by the
    /// storage layer, which owns the connection.
    ///
    /// Returns `None` when no flag is given at all (plain connection).
    pub fn etcd_tls(&self) -> Result<Option<EtcdTlsConfig>> {
        if self.etcd_cafile.is_none() && self.etcd_certfile.is_none() && self.etcd_keyfile.is_none()
        {
            return Ok(None);
        }
        let read_file = |flag: &str, path: &str| -> Result<Vec<u8>> {
            std::fs::read(path).with_context(|| format!("reading --{flag} {path}"))
        };
        let cert_pem = match &self.etcd_certfile {
            Some(path) => Some(read_file("etcd-certfile", path)?),
            None => None,
        };
        let key_pem = match &self.etcd_keyfile {
            Some(path) => Some(read_file("etcd-keyfile", path)?),
            None => None,
        };
        let ca_pem = match &self.etcd_cafile {
            Some(path) => Some(read_file("etcd-cafile", path)?),
            None => None,
        };
        let tls = EtcdTlsConfig::from_parts(cert_pem, key_pem, ca_pem)?;
        if tls.is_none() {
            return Ok(None);
        }
        if let Some(t) = &tls {
            validate_etcd_pems(t)?;
        }
        Ok(tls)
    }
}

/// Resolve `--bind-address` and `--secure-port` into the `host:port` socket
/// address the server binds. Upstream `--bind-address` is an IP
/// (serving.go:155) and the port comes from `--secure-port`; the native flag
/// is a `host:port` socket address, which is still accepted. A `--secure-port`
/// always overrides the port; with neither, the port is 6443.
pub fn resolve_bind_address(bind: &str, secure_port: Option<u16>) -> Result<String> {
    let (ip, port): (IpAddr, Option<u16>) = if let Ok(sa) = bind.parse::<std::net::SocketAddr>() {
        (sa.ip(), Some(sa.port()))
    } else if let Ok(ip) = bind.parse::<IpAddr>() {
        (ip, None)
    } else {
        bail!("invalid --bind-address {bind:?}: expected an IP address (or host:port)");
    };
    let port = secure_port.or(port).unwrap_or(DEFAULT_SECURE_PORT);
    Ok(std::net::SocketAddr::new(ip, port).to_string())
}

/// Upstream serves TLS whenever certificates are configured; the native
/// `--tls` switch is opt-in. A serving cert/key pair given without `--tls`
/// (kubeadm and Talos never pass `--tls`) must not leave the port plaintext.
pub fn implies_tls(cert: &Option<String>, key: &Option<String>) -> bool {
    cert.is_some() && key.is_some()
}

/// `tlsutil.NewCert` / `tlsutil.NewCertPool` (etcd client/pkg/v3/tlsutil):
/// the CA must contribute at least one certificate, and the client
/// certificate/key must parse and form a pair (`tls.X509KeyPair`).
fn validate_etcd_pems(tls: &EtcdTlsConfig) -> Result<()> {
    if let Some(ca) = &tls.ca_pem {
        let certs = rustls_pemfile::certs(&mut ca.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("--etcd-cafile: invalid PEM")?;
        if certs.is_empty() {
            bail!("--etcd-cafile: failed to append certificates: no certificate found");
        }
    }
    if let (Some(cert), Some(key)) = (&tls.cert_pem, &tls.key_pem) {
        let certs = rustls_pemfile::certs(&mut cert.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("--etcd-certfile: invalid PEM")?;
        if certs.is_empty() {
            bail!("--etcd-certfile: tls: failed to find any PEM data in certificate input");
        }
        let key = rustls_pemfile::private_key(&mut key.as_slice())
            .context("--etcd-keyfile: invalid PEM")?
            .context("--etcd-keyfile: tls: failed to find any PEM data in key input")?;
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let signing = provider.key_provider.load_private_key(key).map_err(|e| {
            anyhow::anyhow!("--etcd-keyfile: tls: failed to parse private key: {e}")
        })?;
        rustls::sign::CertifiedKey::new(certs, signing)
            .keys_match()
            .map_err(|e| {
                anyhow::anyhow!(
                    "--etcd-certfile/--etcd-keyfile: tls: private key does not match public key: {e}"
                )
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Args;
    use clap::Parser;

    fn argv(text: &str) -> Vec<String> {
        text.lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(String::from)
            .collect()
    }

    #[test]
    fn anonymous_auth_is_enforced() {
        let parse = |v: &[&str]| {
            let mut argv = vec!["api-server".to_string()];
            argv.extend(v.iter().map(|s| s.to_string()));
            Args::try_parse_from(argv).unwrap().upstream
        };
        // Absent: upstream default, anonymous allowed.
        assert!(parse(&[]).anonymous_enabled());
        // Explicit true.
        assert!(parse(&["--anonymous-auth=true"]).anonymous_enabled());
        // Bare flag: default_missing_value = "true".
        assert!(parse(&["--anonymous-auth"]).anonymous_enabled());
        // Explicit false: unauthenticated requests are rejected.
        assert!(!parse(&["--anonymous-auth=false"]).anonymous_enabled());
    }

    #[test]
    fn kubeadm_kube_apiserver_argv_parses() {
        let a = Args::try_parse_from(argv(include_str!(
            "../tests/fixtures/kubeadm-kube-apiserver.args"
        )))
        .expect("kubeadm argv must parse");
        a.upstream.validate().unwrap();
        assert_eq!(a.upstream.secure_port, Some(6443));
        assert_eq!(a.etcd_servers, "https://127.0.0.1:2379");
        assert_eq!(a.service_cluster_ip_range, "10.96.0.0/12");
        assert_eq!(
            a.tls_key_file.as_deref(),
            Some("/etc/kubernetes/pki/apiserver.key")
        );
        assert!(implies_tls(&a.tls_cert_file, &a.tls_key_file));
        assert_eq!(
            resolve_bind_address(&a.bind_address, a.upstream.secure_port).unwrap(),
            "0.0.0.0:6443"
        );
        // Accepted-but-inert flags are reported, never silent.
        // Enforced now, so no longer reported as ignored: --allow-privileged,
        // --kubelet-client-certificate, --kubelet-client-key. The kubeadm argv
        // gives none of the remaining inert flags, so nothing is reported.
        assert_eq!(a.upstream.ignored_flags().len(), 0);
        let ignored = a.upstream.ignored_flags().join("\n");
        assert!(!ignored.contains("--etcd-cafile"));
        assert!(!ignored.contains("--etcd-certfile"));
        assert!(!ignored.contains("--etcd-keyfile"));
        assert!(!a
            .upstream
            .ignored_flags()
            .join("\n")
            .contains("--allow-privileged"));
        assert!(!a
            .upstream
            .ignored_flags()
            .join("\n")
            .contains("--kubelet-client-certificate"));
        assert!(!a
            .upstream
            .ignored_flags()
            .join("\n")
            .contains("--kubelet-client-key"));
    }

    #[test]
    fn kubelet_client_paths_wiring() {
        use KubeletClientFlags::*;
        let parse = |v: &[&str]| {
            let mut argv = vec!["api-server".to_string()];
            argv.extend(v.iter().map(|s| s.to_string()));
            Args::try_parse_from(argv).unwrap().upstream
        };
        // Unset (or empty strings, upstream's default): env/default resolution.
        assert_eq!(parse(&[]).kubelet_client_flags(), Unset);
        assert_eq!(
            parse(&["--kubelet-client-certificate=", "--kubelet-client-key="])
                .kubelet_client_flags(),
            Unset
        );
        assert_eq!(
            parse(&[
                "--kubelet-client-certificate=/c.crt",
                "--kubelet-client-key=/c.key"
            ])
            .kubelet_client_flags(),
            Pair("/c.crt".into(), "/c.key".into())
        );
        // Less than a pair is no cert auth (`HasCertAuth()` needs both), and
        // must not fall back to the env vars / default files.
        assert_eq!(
            parse(&["--kubelet-client-certificate=/x.crt"]).kubelet_client_flags(),
            NoCertAuth {
                cert: Some("/x.crt".into()),
                key: None
            }
        );
        assert_eq!(
            parse(&["--kubelet-client-key=/x.key"]).kubelet_client_flags(),
            NoCertAuth {
                cert: None,
                key: Some("/x.key".into())
            }
        );
        // Upstream's loadTLSFiles reads each supplied file even though a half
        // pair authenticates nobody (Insecure is always set on one of the two
        // transports): unreadable fails, with or without a CA.
        for extra in [None, Some("--kubelet-certificate-authority=/ca.crt")] {
            let mut v = vec!["--kubelet-client-certificate=/nonexistent/x.crt"];
            v.extend(extra);
            let e = parse(&v).apply_kubelet_client_paths().unwrap_err();
            assert!(e.contains("--kubelet-client-certificate"), "{e}");
            let mut v = vec!["--kubelet-client-key=/nonexistent/x.key"];
            v.extend(extra);
            let e = parse(&v).apply_kubelet_client_paths().unwrap_err();
            assert!(e.contains("--kubelet-client-key"), "{e}");
        }
        // The applying side effects configure process-wide state in
        // `kubernetes-rs-streamproxy`, so they are not run in this shared test
        // binary; streamproxy's own tests cover them.
        // Neither flag is reported as ignored.
        let a = parse(&["--kubelet-client-key=/x.key"]);
        assert!(!a
            .ignored_flags()
            .join("\n")
            .contains("--kubelet-client-key"));
    }

    #[test]
    fn runtime_config_is_parsed_validated_and_unset_is_a_noop() {
        let parse = |v: &[&str]| {
            let mut argv = vec!["api-server".to_string()];
            argv.extend(v.iter().map(|s| s.to_string()));
            Args::try_parse_from(argv).unwrap().upstream
        };
        // Unset: nothing happens (the default must not change behaviour).
        assert!(parse(&[]).apply_runtime_config().is_ok());
        assert!(parse(&[]).partial_flags().is_empty());
        // Repeated flags accumulate, as ConfigurationMap.Set does.
        let ok = parse(&[
            "--runtime-config=apps/v1=true",
            "--runtime-config=api/beta=false,batch/v1",
        ]);
        assert_eq!(ok.runtime_config.len(), 2);
        assert!(ok.apply_runtime_config().is_ok());
        assert_eq!(ok.partial_flags().len(), 1);
        // Validate(): unknown group, api/all=false alone, malformed bool.
        let err = |v: &str| {
            parse(&[&format!("--runtime-config={v}")])
                .apply_runtime_config()
                .unwrap_err()
                .to_string()
        };
        assert!(err("nope/v1=true").contains("unknown api groups nope"));
        assert!(err("api/all=false").contains("invalid key with only api/all=false"));
        assert!(err("apps/v1=maybe").contains("invalid value of apps/v1"));
        assert!(err("apps/v9=true").contains("has not been registered"));
        kubernetes_rs_discovery::set_runtime_config(None);
    }

    #[test]
    fn talos_kube_apiserver_argv_parses() {
        let a = Args::try_parse_from(argv(include_str!(
            "../tests/fixtures/talos-kube-apiserver.args"
        )))
        .expect("talos argv must parse");
        a.upstream.validate().unwrap();
        // `--bind-address=0.0.0.0` is a bare IP upstream.
        assert_eq!(
            resolve_bind_address(&a.bind_address, a.upstream.secure_port).unwrap(),
            "0.0.0.0:6443"
        );
        let ignored = a.upstream.ignored_flags().join("\n");
        // Enforced now, so it is not reported as ignored.
        assert!(!ignored.contains("--anonymous-auth"));
        // Enforced now, so no longer reported as ignored.
        assert!(!ignored.contains("--tls-min-version"));
        // --profiling=false is a no-op, not a warning.
        assert!(!ignored.contains("--profiling"));
    }

    #[test]
    #[serial_test::serial]
    fn allow_privileged_is_enforced_not_ignored() {
        let parse = |v: &[&str]| {
            let mut argv = vec!["api-server".to_string()];
            argv.extend(v.iter().map(|s| s.to_string()));
            Args::try_parse_from(argv).unwrap().upstream
        };
        // Unset: default enforced behavior (no allow-privileged arm).
        let a = parse(&[]);
        assert_eq!(a.allow_privileged, None);
        kubernetes_rs_common::capabilities::reset_for_test();
        a.apply_allow_privileged();
        assert!(!kubernetes_rs_common::capabilities::get().allow_privileged);
        assert!(!a.ignored_flags().join("\n").contains("--allow-privileged"));
        // Given true: applied to the registry and dropped from ignored_flags.
        let b = parse(&["--allow-privileged=true"]);
        assert_eq!(b.allow_privileged, Some(true));
        assert!(!b.ignored_flags().join("\n").contains("--allow-privileged"));
        kubernetes_rs_common::capabilities::reset_for_test();
        b.apply_allow_privileged();
        assert!(kubernetes_rs_common::capabilities::get().allow_privileged);
        // Once-only (`sync.Once`): a second apply is ignored.
        let c = parse(&["--allow-privileged=false"]);
        c.apply_allow_privileged();
        assert!(kubernetes_rs_common::capabilities::get().allow_privileged);
        // Given false: explicitly disabled.
        kubernetes_rs_common::capabilities::reset_for_test();
        c.apply_allow_privileged();
        assert!(!kubernetes_rs_common::capabilities::get().allow_privileged);
        kubernetes_rs_common::capabilities::reset_for_test();
    }

    #[test]
    fn webhook_token_authn_flags_default_and_reject_bad_version() {
        let a = Args::try_parse_from(["api-server"]).unwrap().upstream;
        assert_eq!(a.authentication_token_webhook_version, "v1");
        assert_eq!(
            a.authentication_token_webhook_cache_ttl,
            std::time::Duration::from_secs(120)
        );
        // unset: nothing installed, no error
        assert!(a.apply_webhook_token_authenticator().is_ok());
        let dir = std::env::temp_dir().join(format!("wh-kc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let kc = dir.join("kc");
        std::fs::write(
            &kc,
            "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster: {server: \"http://127.0.0.1:1/auth\"}\nusers:\n- name: u\n  user: {}\ncontexts:\n- name: x\n  context: {cluster: c, user: u}\ncurrent-context: x\n",
        )
        .unwrap();
        let bad = Args::try_parse_from([
            "api-server".to_string(),
            format!(
                "--authentication-token-webhook-config-file={}",
                kc.display()
            ),
            "--authentication-token-webhook-version=v2".to_string(),
        ])
        .unwrap()
        .upstream;
        let e = bad.apply_webhook_token_authenticator().unwrap_err();
        assert!(
            e.to_string()
                .contains("unsupported authentication webhook version"),
            "{e}"
        );
    }

    #[test]
    fn oidc_flags_require_issuer_and_client_together() {
        let a = Args::try_parse_from(["api-server"]).unwrap().upstream;
        assert!(a.apply_oidc_authenticator().is_ok());
        let a = Args::try_parse_from(["api-server", "--oidc-issuer-url=https://i.example"])
            .unwrap()
            .upstream;
        let e = a.apply_oidc_authenticator().unwrap_err();
        assert!(e.to_string().contains("must be specified together"), "{e}");
        let a = Args::try_parse_from(["api-server", "--oidc-groups-claim=groups"])
            .unwrap()
            .upstream;
        assert!(a.apply_oidc_authenticator().is_err());
    }

    #[test]
    fn authentication_config_flag_rules() {
        let a = Args::try_parse_from(["api-server"]).unwrap().upstream;
        assert!(a.apply_authentication_config().is_ok());
        let a = Args::try_parse_from([
            "api-server",
            "--authentication-config=/nonexistent",
            "--oidc-groups-claim=g",
        ])
        .unwrap()
        .upstream;
        let e = a.apply_authentication_config().unwrap_err();
        assert!(e.to_string().contains("mutually exclusive"), "{e}");
        let dir = std::env::temp_dir().join(format!("authn-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("c.yaml");
        std::fs::write(
            &f,
            "apiVersion: apiserver.config.k8s.io/v1\nkind: AuthenticationConfiguration\njwt:\n- issuer: {url: 'https://a.example.com', audiences: [a]}\n  claimMappings: {username: {expression: 'claims.sub'}}\n",
        )
        .unwrap();
        let a = Args::try_parse_from([
            "api-server".to_string(),
            format!("--authentication-config={}", f.display()),
        ])
        .unwrap()
        .upstream;
        let e = a.apply_authentication_config().unwrap_err();
        assert!(e.to_string().contains("CEL claim mapping"), "{e}");
    }

    #[test]
    fn encryption_provider_config_is_a_startup_error() {
        let a = Args::try_parse_from([
            "kube-apiserver",
            "--encryption-provider-config=/etc/kubernetes/enc.yaml",
        ])
        .unwrap();
        let e = a.upstream.validate().unwrap_err().to_string();
        assert!(e.contains("encryption at rest is not implemented"), "{e}");
    }

    #[test]
    fn secure_port_zero_rejected() {
        let a = Args::try_parse_from(["kube-apiserver", "--secure-port=0"]).unwrap();
        assert!(a.upstream.validate().is_err());
    }

    #[test]
    fn bind_address_forms() {
        let r = resolve_bind_address;
        assert_eq!(r("0.0.0.0:6443", None).unwrap(), "0.0.0.0:6443");
        assert_eq!(r("127.0.0.1", None).unwrap(), "127.0.0.1:6443");
        assert_eq!(r("127.0.0.1", Some(8443)).unwrap(), "127.0.0.1:8443");
        assert_eq!(r("0.0.0.0:6443", Some(443)).unwrap(), "0.0.0.0:443");
        assert_eq!(r("::", Some(6443)).unwrap(), "[::]:6443");
        assert!(r("not-an-ip", None).is_err());
    }

    #[test]
    fn tls_private_key_file_is_the_native_key_flag() {
        let a = Args::try_parse_from([
            "kube-apiserver",
            "--tls-cert-file=/c",
            "--tls-private-key-file=/k",
        ])
        .unwrap();
        assert_eq!(a.tls_key_file.as_deref(), Some("/k"));
    }

    #[test]
    fn tls_min_version_policy_from_flags() {
        let mut a = Args::try_parse_from(["api-server"]).unwrap();
        assert!(a.upstream.tls_policy().unwrap().is_none());
        a.upstream.tls_min_version = Some("VersionTLS13".into());
        let p = a.upstream.tls_policy().unwrap().unwrap();
        assert!(p.tls13_only);
        a.upstream.tls_min_version = Some("VersionTLS12".into());
        assert!(!a.upstream.tls_policy().unwrap().unwrap().tls13_only);
        a.upstream.tls_min_version = Some("VersionTLS99".into());
        assert_eq!(
            a.upstream.tls_policy().unwrap_err(),
            "unknown tls version \"VersionTLS99\""
        );
        a.upstream.tls_min_version = None;
        a.upstream.tls_cipher_suites = vec!["TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384".into()];
        assert_eq!(
            a.upstream
                .tls_policy()
                .unwrap()
                .unwrap()
                .cipher_suites
                .len(),
            1
        );
        a.upstream.tls_cipher_suites = vec!["TLS_BOGUS".into()];
        assert_eq!(
            a.upstream.tls_policy().unwrap_err(),
            "Cipher suite TLS_BOGUS not supported or doesn't exist"
        );
    }

    fn expect_err<T>(result: Result<T>) -> String {
        match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected an error, got Ok"),
        }
    }

    fn write_tmp(dir: &tempfile::TempDir, name: &str, bytes: &[u8]) -> String {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes).expect("write temp file");
        path.to_string_lossy().into_owned()
    }

    /// A CA plus a client leaf (cert, key) signed by it, as PEM.
    fn pki() -> (String, String, String) {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
        let ca_key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(Vec::new()).unwrap();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = p.self_signed(&ca_key).unwrap();
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["client".into()])
            .unwrap()
            .signed_by(&key, &ca, &ca_key)
            .unwrap();
        (ca.pem(), cert.pem(), key.serialize_pem())
    }

    #[test]
    fn etcd_tls_unset_is_none() {
        let a = Args::try_parse_from(["api-server"]).unwrap();
        assert!(a.upstream.etcd_tls().unwrap().is_none());
    }

    #[test]
    fn etcd_tls_cafile_only_loads() {
        // A cafile-only set is a valid connection (RootCAs, no identity).
        let dir = tempfile::tempdir().unwrap();
        let (ca_pem, _, _) = pki();
        let ca = write_tmp(&dir, "ca.crt", ca_pem.as_bytes());
        let a = Args::try_parse_from(["api-server", "--etcd-cafile", &ca]).unwrap();
        let tls = a.upstream.etcd_tls().unwrap().expect("cafile-only is Some");
        assert_eq!(tls.ca_pem.as_deref(), Some(ca_pem.as_bytes()));
        assert!(tls.cert_pem.is_none() && tls.key_pem.is_none());
    }

    #[test]
    fn etcd_tls_half_set_pair_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (_, cert_pem, _) = pki();
        let cert = write_tmp(&dir, "cert.crt", cert_pem.as_bytes());
        let a = Args::try_parse_from(["api-server", "--etcd-certfile", &cert]).unwrap();
        let e = expect_err(a.upstream.etcd_tls());
        assert!(e.contains("KeyFile and CertFile"), "{e}");
    }

    #[test]
    fn etcd_tls_full_pair_loads_and_validates() {
        let dir = tempfile::tempdir().unwrap();
        let (ca_pem, cert_pem, key_pem) = pki();
        let cert = write_tmp(&dir, "cert.crt", cert_pem.as_bytes());
        let key = write_tmp(&dir, "key.key", key_pem.as_bytes());
        let ca = write_tmp(&dir, "ca.crt", ca_pem.as_bytes());
        let a = Args::try_parse_from([
            "api-server",
            "--etcd-certfile",
            &cert,
            "--etcd-keyfile",
            &key,
            "--etcd-cafile",
            &ca,
        ])
        .unwrap();
        let tls = a.upstream.etcd_tls().unwrap().expect("full pair is Some");
        assert_eq!(tls.cert_pem.as_deref(), Some(cert_pem.as_bytes()));
        assert_eq!(tls.key_pem.as_deref(), Some(key_pem.as_bytes()));
        assert_eq!(tls.ca_pem.as_deref(), Some(ca_pem.as_bytes()));
    }

    /// `tlsutil.NewCertPool` / `tls.X509KeyPair` fail at construction, so
    /// malformed PEM or a mismatched pair stops startup, not the first connect.
    #[test]
    fn etcd_tls_invalid_pem_and_mismatched_pair_fail_at_startup() {
        let dir = tempfile::tempdir().unwrap();
        let (ca_pem, cert_pem, key_pem) = pki();
        let (_, _, other_key) = pki();
        let ca = write_tmp(&dir, "ca.crt", ca_pem.as_bytes());
        let cert = write_tmp(&dir, "cert.crt", cert_pem.as_bytes());
        let key = write_tmp(&dir, "key.key", key_pem.as_bytes());
        let other = write_tmp(&dir, "other.key", other_key.as_bytes());
        let junk = write_tmp(&dir, "junk.pem", b"not pem");
        let run = |argv: &[&str]| {
            let mut v = vec!["api-server".to_string()];
            v.extend(argv.iter().map(|s| s.to_string()));
            expect_err(Args::try_parse_from(v).unwrap().upstream.etcd_tls())
        };
        assert!(run(&["--etcd-cafile", &junk]).contains("--etcd-cafile"));
        assert!(
            run(&["--etcd-certfile", &junk, "--etcd-keyfile", &key]).contains("--etcd-certfile")
        );
        assert!(
            run(&["--etcd-certfile", &cert, "--etcd-keyfile", &junk]).contains("--etcd-keyfile")
        );
        let e = run(&[
            "--etcd-certfile",
            &cert,
            "--etcd-keyfile",
            &other,
            "--etcd-cafile",
            &ca,
        ]);
        assert!(e.contains("does not match"), "{e}");
    }

    #[test]
    fn etcd_tls_missing_file_is_an_error_with_context() {
        let a = Args::try_parse_from([
            "api-server",
            "--etcd-certfile",
            "/definitely/not/here.crt",
            "--etcd-keyfile",
            "/definitely/not/here.key",
        ])
        .unwrap();
        let e = expect_err(a.upstream.etcd_tls());
        assert!(e.contains("reading --etcd-certfile"), "{e}");

        let a = Args::try_parse_from(["api-server", "--etcd-cafile", "/definitely/not/here.crt"])
            .unwrap();
        let e = expect_err(a.upstream.etcd_tls());
        assert!(e.contains("reading --etcd-cafile"), "{e}");
    }
}
