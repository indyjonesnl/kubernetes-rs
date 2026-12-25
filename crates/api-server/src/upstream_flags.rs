//! kube-apiserver flags that kubeadm and Talos pass, accepted for argv
//! compatibility (#3908 / #1882).
//!
//! Policy for flags whose feature is not implemented:
//! - security-relevant and would change what the operator thinks is enforced:
//!   refuse to start rather than run without it (`--encryption-provider-config`
//!   is enforced by the storage layer; the etcd backend refuses it, never
//!   silently storing plaintext);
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
use kubernetes_rs_apiserver_registry::generic::store::{set_rest_options, RestOptions};
use kubernetes_rs_storage::EtcdTlsConfig;
use std::net::IpAddr;

/// `SecureServingOptions.BindPort` default for kube-apiserver
/// (cmd/kube-apiserver/app/options/options.go `SecurePort`: 6443).
pub const DEFAULT_SECURE_PORT: u16 = 6443;

/// The resolved `AnonymousAuthConfig`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AnonymousAuth {
    pub enabled: bool,
    /// `conditions[].path`; empty means every path.
    pub paths: Vec<String>,
}

#[derive(ClapArgs, Debug, Default)]
pub struct UpstreamCompatArgs {
    /// The port on which to serve HTTPS (`--secure-port`, serving.go:166,
    /// default 6443; 0 is invalid because serving is required). Overrides the
    /// port of `--bind-address`.
    #[arg(long)]
    pub secure_port: Option<u16>,

    /// `--encryption-provider-config` (etcd.go:186). Loaded by
    /// `encryption_config` and applied by the etcd, SQLite and Redis storage
    /// backends.
    #[arg(long)]
    pub encryption_provider_config: Option<String>,

    /// `--encryption-provider-config-automatic-reload` (etcd.go:189): reload
    /// `--encryption-provider-config` when its content changes
    /// (`encryption_reload`). Must be set with `--encryption-provider-config`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub encryption_provider_config_automatic_reload: Option<bool>,

    /// `--anonymous-auth` (authentication.go:359, default true). Enforced via
    /// [`Self::anonymous_enabled`].
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub anonymous_auth: Option<bool>,

    /// Set by [`Self::apply_authorization`].
    #[arg(skip)]
    anonymous_refused: bool,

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

    /// `--goaway-chance` (server_run_options.go:367-371).
    #[arg(
        long,
        help = "To prevent HTTP/2 clients from getting stuck on a single apiserver, randomly close a connection (GOAWAY). The client's other in-flight requests won't be affected, and the client will reconnect, likely landing on a different apiserver after going through the load balancer again. This argument sets the fraction of requests that will be sent a GOAWAY. Clusters with single apiservers, or which don't use a load balancer, should NOT enable this. Min is 0 (off), Max is .02 (1/50 requests); .001 (1/1000) is a recommended starting point."
    )]
    pub goaway_chance: Option<f64>,

    /// `--disable-http2-serving` (options/serving.go:168): no `h2` in ALPN.
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        help = "If true, HTTP2 serving will be disabled [default=false]"
    )]
    pub disable_http2_serving: Option<bool>,

    /// `--http2-max-streams-per-connection` (options/serving.go:208).
    #[arg(
        long = "http2-max-streams-per-connection",
        allow_negative_numbers = true,
        help = "The limit that the server gives to clients for the maximum number of streams in an HTTP/2 connection. Zero means to use golang's default."
    )]
    pub http2_max_streams_per_connection: Option<i32>,

    /// `--token-auth-file` (authentication.go): CSV of `token,user,uid[,groups]`
    /// static bearer tokens (`tokenfile.NewCSV`).
    #[arg(long)]
    pub token_auth_file: Option<String>,

    /// `--tracing-config-file` (options/tracing.go:60): apiserver tracing
    /// configuration. Read and validated at startup
    /// ([`crate::tracing_config`]); span export is not implemented.
    #[arg(long)]
    pub tracing_config_file: Option<String>,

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
        value_parser = crate::authorization_webhook::parse_go_duration
    )]
    pub authentication_token_webhook_cache_ttl: std::time::Duration,

    /// `--min-request-timeout` (server_run_options.go:378, default 1800
    /// seconds): a watch with no `timeoutSeconds` is served for a random
    /// duration between this and twice this.
    #[arg(long, allow_negative_numbers = true)]
    pub min_request_timeout: Option<i64>,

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

    /// `--max-connection-bytes-per-sec` (pkg/controlplane/apiserver/options/options.go:170):
    /// when non-zero, throttle each exec/attach/port-forward connection to this
    /// many bytes/sec (`capabilities.PerConnectionBandwidthLimitBytesPerSec`;
    /// `kubernetes_rs_streamproxy::set_max_bytes_per_sec`).
    #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
    pub max_connection_bytes_per_sec: i64,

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

    /// `--etcd-prefix` (options/etcd.go:174, default
    /// `kubeoptions.DefaultEtcdPathPrefix` = `/registry`): "The prefix to
    /// prepend to all resource paths in etcd." Applied to the etcd backend by
    /// `EtcdStorage::with_key_prefix`; other backends ignore it.
    #[arg(long, default_value = "/registry")]
    pub etcd_prefix: String,

    /// `--lease-reuse-duration-seconds` (etcd.go:208): "The time in seconds
    /// that each lease is reused." Applied to the etcd backend; other
    /// backends grant no leases.
    #[arg(long, default_value_t = 60, allow_negative_numbers = true)]
    pub lease_reuse_duration_seconds: i64,

    /// `--etcd-servers-overrides` (options/etcd.go:132): per-resource etcd
    /// servers, `group/resource#servers` with `;`-separated servers. Parsed and
    /// validated by [`Self::etcd_servers_overrides`] and applied to the etcd
    /// backend by `StorageBackend::with_etcd_server_overrides`.
    #[arg(long, value_delimiter = ',')]
    pub etcd_servers_overrides: Vec<String>,

    /// `--cors-allowed-origins` (server_run_options.go:178): comma separated
    /// regular expressions; a request whose `Origin` matches one gets the
    /// CORS headers (`WithCORS`). Empty: no CORS support.
    #[arg(long, value_delimiter = ',')]
    pub cors_allowed_origins: Vec<String>,

    /// `--strict-transport-security-directives` (serving.go:178): the
    /// `Strict-Transport-Security` directives, joined with `; ` (`WithHSTS`).
    #[arg(long, value_delimiter = ',')]
    pub strict_transport_security_directives: Vec<String>,

    /// `--profiling` (feature.go:54). Default upstream is
    /// `EnableProfiling: true` (config.go:440). Installs `/debug/pprof` and
    /// `/debug/flags`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub profiling: Option<bool>,

    /// `--contention-profiling` (feature.go:57). Default upstream is
    /// `false` (no `EnableContentionProfiling` default in NewConfig). Logged
    /// and otherwise inert (no block profile in Rust).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub contention_profiling: Option<bool>,

    /// `--debug-socket-path` (feature.go:58, `DebugSocketPath`): the path of an
    /// unprotected unix-domain socket (no authn/authz) serving `/debug/pprof`
    /// and `/debug/flags`. Unset: no socket is served.
    #[arg(long)]
    pub debug_socket_path: Option<String>,

    /// `--livez-grace-period` (server_run_options.go:373, default 0): until
    /// it elapses, `/livez` assumes unfinished post-start hooks will succeed.
    #[arg(
        long,
        allow_hyphen_values = true,
        value_parser = kubernetes_rs_common::go_duration::parse_go_duration
    )]
    pub livez_grace_period: Option<i64>,

    /// `--storage-initialization-timeout` (server_run_options.go:384, default
    /// 1m): how long the `storage-readiness` hook waits for storage before
    /// the server is declared ready anyway.
    #[arg(
        long,
        default_value = "1m0s",
        allow_hyphen_values = true,
        value_parser = kubernetes_rs_common::go_duration::parse_go_duration
    )]
    pub storage_initialization_timeout: i64,

    /// `--runtime-config` (api_enablement.go:49), a `cliflag.ConfigurationMap`
    /// (comma separated `key=value`, repeatable). Parsed, validated and merged
    /// by [`UpstreamCompatArgs::apply_runtime_config`].
    #[arg(long)]
    pub runtime_config: Vec<String>,

    /// `--watch-cache` (etcd.go:149, default true). Validated with the sizes;
    /// see [`UpstreamCompatArgs::apply_watch_cache`].
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub watch_cache: Option<bool>,

    /// `--default-watch-cache-size` (etcd.go:152, default 100, deprecated:
    /// "watch caches are sized automatically"). Accepted, ignored.
    #[arg(long)]
    pub default_watch_cache_size: Option<i64>,

    /// `--watch-cache-sizes` (etcd.go:158): `resource[.group]#size`, comma
    /// separated. Parsed with `ParseWatchCacheSizes`; only a size of zero is
    /// meaningful (disables the cache for that resource).
    #[arg(long, value_delimiter = ',')]
    pub watch_cache_sizes: Vec<String>,

    /// `--delete-collection-workers` (etcd.go:142, default 1): the workers of
    /// one DeleteCollection call. Applied by
    /// [`UpstreamCompatArgs::apply_rest_options`].
    #[arg(long, default_value_t = 1, allow_negative_numbers = true)]
    pub delete_collection_workers: i64,

    /// `--enable-garbage-collector` (etcd.go:145, default true): "MUST be
    /// synced with the corresponding flag of the kube-controller-manager".
    #[arg(long, default_value_t = true, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    pub enable_garbage_collector: bool,

    /// `--storage-media-type` (options/etcd.go `StorageMediaType`): the media
    /// type objects are persisted with, `application/json` or
    /// `application/vnd.kubernetes.protobuf`. Applied by
    /// [`UpstreamCompatArgs::apply_storage_media_type`].
    #[arg(long, default_value = kubernetes_rs_storage::codec::MEDIA_TYPE_PROTOBUF)]
    pub storage_media_type: String,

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
    /// Validate `--storage-media-type` and install it as the media type the
    /// storage backends write with.
    ///
    /// `EtcdOptions.Validate` (`options/etcd.go:119-121`): an empty value is
    /// accepted (the default stays in force); anything outside
    /// `storageMediaTypes` (`etcd.go:91`, json, protobuf, yaml) is rejected with
    /// `--storage-media-type %q invalid, allowed values: ...`.
    pub fn apply_storage_media_type(&self) -> Result<()> {
        if self.storage_media_type.is_empty() {
            return Ok(());
        }
        let media_type =
            kubernetes_rs_storage::codec::StorageMediaType::parse(&self.storage_media_type)
                .map_err(|_| {
                    anyhow::anyhow!(
                        "--storage-media-type {:?} invalid, allowed values: {}, {}, {}",
                        self.storage_media_type,
                        kubernetes_rs_storage::codec::MEDIA_TYPE_JSON,
                        kubernetes_rs_storage::codec::MEDIA_TYPE_PROTOBUF,
                        kubernetes_rs_storage::codec::MEDIA_TYPE_YAML,
                    )
                })?;
        kubernetes_rs_storage::codec::set_storage_media_type(media_type);
        Ok(())
    }

    /// Startup errors for flags that must not be silently ignored.
    pub fn validate(&self) -> Result<()> {
        if self.secure_port == Some(0) {
            bail!("--secure-port 0 is invalid: HTTPS serving cannot be switched off");
        }
        if let Some(f) = &self.tracing_config_file {
            crate::tracing_config::validate_tracing_config_file(f)
                .map_err(|e| anyhow::anyhow!(e))?;
        }
        // server_run_options.go:208 `Validate`.
        if let Some(c) = self.goaway_chance {
            if !(0.0..=0.02).contains(&c) {
                bail!("--goaway-chance can not be less than 0 or greater than 0.02");
            }
        }
        // EtcdOptions.Validate (etcd.go:115).
        if self.encryption_provider_config.is_none()
            && self.encryption_provider_config_automatic_reload == Some(true)
        {
            bail!(
                "--encryption-provider-config-automatic-reload must be set with --encryption-provider-config"
            );
        }
        Ok(())
    }

    /// [`apply_runtime_config`] over `--runtime-config`.
    ///
    /// Per-version legacy `APIResourceList` documents are not yet filtered.
    pub fn apply_runtime_config(&self) -> Result<()> {
        apply_runtime_config(&self.runtime_config)
    }

    /// `--watch-cache` and `--watch-cache-sizes` as
    /// `StorageFactoryRestOptionsFactory.GetRESTOptions` reads them
    /// (etcd.go:440-458): `ParseWatchCacheSizes` runs only when the cache is
    /// enabled.
    pub fn watch_cache_options(
        &self,
    ) -> Result<kubernetes_rs_apiserver_core::watch_cache::WatchCacheOptions> {
        let enabled = self.watch_cache.unwrap_or(true);
        let sizes = if enabled {
            parse_watch_cache_sizes(&self.watch_cache_sizes).map_err(|e| anyhow::anyhow!(e))?
        } else {
            Default::default()
        };
        Ok(kubernetes_rs_apiserver_core::watch_cache::WatchCacheOptions::new(enabled, sizes))
    }

    /// `ServerRunOptions.Validate` (server_run_options.go:193) and `ApplyTo`
    /// for `--livez-grace-period`.
    pub fn apply_livez_grace_period(&self) -> Result<()> {
        let nanos = u64::try_from(self.livez_grace_period.unwrap_or(0))
            .map_err(|_| anyhow::anyhow!("--livez-grace-period can not be a negative value"))?;
        kubernetes_rs_apiserver_core::post_start_hooks::global()
            .set_livez_grace_period(std::time::Duration::from_nanos(nanos));
        Ok(())
    }

    /// `ServerRunOptions.Validate` (server_run_options.go:216) and `ApplyTo`
    /// for `--storage-initialization-timeout`.
    pub fn apply_storage_initialization_timeout(&self) -> Result<()> {
        let nanos = u64::try_from(self.storage_initialization_timeout).map_err(|_| {
            anyhow::anyhow!("--storage-initialization-timeout can not be negative value")
        })?;
        kubernetes_rs_apiserver_plumbing::storage_readiness_hook::set_storage_initialization_timeout(
            std::time::Duration::from_nanos(nanos),
        );
        Ok(())
    }

    /// The etcd options every registry Store takes (etcd.go:429-430).
    pub fn rest_options(&self) -> RestOptions {
        RestOptions {
            enable_garbage_collection: self.enable_garbage_collector,
            delete_collection_workers: self.delete_collection_workers,
        }
    }

    pub fn apply_rest_options(&self) {
        set_rest_options(self.rest_options());
    }

    /// [`apply_min_request_timeout`] for this command line.
    pub fn apply_min_request_timeout(&self) -> Result<()> {
        apply_min_request_timeout(self.min_request_timeout)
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

    /// `--authentication-config`: load, validate (`ValidateAuthenticationConfiguration`,
    /// with `--service-account-issuer` as the disallowed issuers)
    /// and install one JWT authenticator per `jwt` entry, reloaded when the
    /// file changes (authentication.go:754-830). An issuer with an
    /// `egressSelectorType` is dialed through `egress_selector`
    /// (`authenticatorConfig.EgressLookup`, authentication.go:737-744).
    ///
    /// Returns the anonymous authenticator's configuration: the file's
    /// `anonymous` section, else `--anonymous-auth` (authentication.go:589-600).
    pub fn apply_authentication_config(
        &self,
        service_account_issuers: &[String],
        egress_selector: Option<std::sync::Arc<crate::egress_selector::EgressSelector>>,
        api_server_id: &str,
    ) -> Result<AnonymousAuth> {
        use crate::authentication_config as ac;
        use crate::authentication_reload::AuthenticationConfigReloader;
        let mut anonymous = AnonymousAuth {
            enabled: self.anonymous_enabled(),
            paths: vec![],
        };
        let Some(path) = &self.authentication_config else {
            return Ok(anonymous);
        };
        if self.oidc_flags_set() {
            bail!("authentication-config file and oidc-* flags are mutually exclusive");
        }
        let (cfg, data) = ac::load_from_file(path).map_err(|e| anyhow::anyhow!(e))?;
        let errs = ac::validate_authentication_configuration(&cfg, service_account_issuers);
        if !errs.is_empty() {
            bail!("invalid authentication config: {}", errs.join(", "));
        }
        if let Some(file) = &cfg.anonymous {
            if self.anonymous_auth.is_some() {
                bail!("anonymous: Forbidden: --anonymous-auth flag cannot be set when anonymous field is configured in authentication configuration file");
            }
            anonymous = AnonymousAuth {
                enabled: file.enabled,
                paths: file.conditions.iter().map(|c| c.path.clone()).collect(),
            };
        }
        // Installed even without a `jwt` entry: a reload may add one.
        let reloader = AuthenticationConfigReloader::new(
            path.clone(),
            api_server_id.to_string(),
            &cfg,
            data,
            service_account_issuers.to_vec(),
            egress_selector,
        )
        .map_err(|e| anyhow::anyhow!(e))?;
        kubernetes_rs_middleware::set_oidc_token_authenticator(reloader.authenticator());
        // Stopped once the in-flight requests have drained
        // (pkg/controlplane/apiserver/config.go:211-214, `DrainedNotify`).
        let drained = &crate::lifecycle::lifecycle()
            .signals
            .in_flight_requests_drained;
        reloader.spawn(drained.signaled());
        Ok(anonymous)
    }

    /// `validateOIDCOptions` (authentication.go:851-860) +
    /// `ToAuthenticationConfig` (:529-586): with an issuer and client ID,
    /// install the JWT authenticator in the chain. Does nothing when no
    /// `--oidc-*` flag is set.
    pub fn apply_oidc_authenticator(
        &self,
        service_account_issuers: &[String],
        api_server_id: &str,
    ) -> Result<()> {
        if !self.oidc_flags_set() {
            return Ok(());
        }
        let issuer = self.oidc_issuer_url.clone().unwrap_or_default();
        let client = self.oidc_client_id.clone().unwrap_or_default();
        if issuer.is_empty() || client.is_empty() {
            bail!("oidc-issuer-url and oidc-client-id must be specified together when any oidc-* flags are set");
        }
        // `oidc.New` (oidc.go:275) validates the authenticator
        // `ToAuthenticationConfig` built from the flags (authentication.go:546).
        let opts_errs = self.validate_oidc_flags(&issuer, &client, service_account_issuers)?;
        match opts_errs.as_slice() {
            [] => {}
            // `ErrorList.ToAggregate`.
            [e] => bail!("{e}"),
            errs => bail!("[{}]", errs.join(", ")),
        }
        let algs = if self.oidc_signing_algs.is_empty() {
            vec!["RS256".to_string()]
        } else {
            self.oidc_signing_algs.clone()
        };
        let mut opts = crate::oidc_authenticator::OidcOptions::from_flags(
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
        opts.api_server_id = api_server_id.to_string();
        let a = crate::oidc_authenticator::OidcAuthenticator::from_options(opts)
            .map_err(|e| anyhow::anyhow!(e))?;
        kubernetes_rs_middleware::set_oidc_token_authenticator(std::sync::Arc::new(a));
        Ok(())
    }

    /// The `JWTAuthenticator` of `ToAuthenticationConfig`
    /// (authentication.go:530-583), run through
    /// `CompileAndValidateJWTAuthenticator`. The username prefix does not
    /// affect validation beyond being set.
    fn validate_oidc_flags(
        &self,
        issuer: &str,
        client: &str,
        service_account_issuers: &[String],
    ) -> Result<Vec<String>> {
        use crate::authentication_config as ac;
        let mut jwt = ac::JwtAuthenticator::default();
        jwt.issuer.url = issuer.to_string();
        jwt.issuer.audiences = vec![client.to_string()];
        if let Some(ca) = self.oidc_ca_file.as_deref().filter(|f| !f.is_empty()) {
            jwt.issuer.certificate_authority = std::fs::read_to_string(ca)?;
        }
        jwt.claim_mappings.username.claim = self
            .oidc_username_claim
            .clone()
            .unwrap_or_else(|| "sub".into());
        jwt.claim_mappings.username.prefix = Some(String::new());
        if let Some(c) = self.oidc_groups_claim.as_deref().filter(|c| !c.is_empty()) {
            jwt.claim_mappings.groups.claim = c.to_string();
            jwt.claim_mappings.groups.prefix = Some(String::new());
        }
        for kv in &self.oidc_required_claim {
            // A malformed entry is reported by `OidcOptions::from_flags`.
            if let Some((claim, value)) = kv.split_once('=') {
                jwt.claim_validation_rules.retain(|r| r.claim != claim);
                jwt.claim_validation_rules.push(ac::ClaimValidationRule {
                    claim: claim.to_string(),
                    required_value: value.to_string(),
                    ..Default::default()
                });
            }
        }
        Ok(ac::compile_and_validate_jwt_authenticator(
            &jwt,
            service_account_issuers,
        ))
    }

    /// `newWebhookTokenAuthenticator` (pkg/kubeapiserver/authenticator/config.go:195-201,
    /// 402-416): with `--authentication-token-webhook-config-file`, install
    /// the cached webhook token authenticator in the chain. `Ok` and does
    /// nothing when the flag is unset.
    pub fn apply_webhook_token_authenticator(&self, api_audiences: &[String]) -> Result<()> {
        if self.authentication_token_webhook_config_file.is_empty() {
            return Ok(());
        }
        let auth = kubernetes_rs_apiserver_core::token_webhook::new_webhook_token_authenticator(
            &self.authentication_token_webhook_config_file,
            &self.authentication_token_webhook_version,
            self.authentication_token_webhook_cache_ttl,
            // DefaultAuthWebhookRetryBackoff (authentication.go:46-53)
            kubernetes_rs_middleware::secure_serving::webhook::Backoff::default_auth_webhook(),
            // `config.APIAudiences` (config.go:404-410), the webhook's `implicitAuds`.
            api_audiences.to_vec(),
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

    /// pflag `MarkDeprecated` output for flags that were explicitly set:
    /// `Flag --x has been deprecated, <msg>` (spf13/pflag `flag.go` parseArgs).
    /// Upstream: etcd.go:155 `fs.MarkDeprecated("default-watch-cache-size", ...)`.
    pub fn deprecation_notices(&self) -> Vec<String> {
        let mut notes = vec![];
        if self.default_watch_cache_size.is_some() {
            notes.push(
                "Flag --default-watch-cache-size has been deprecated, watch caches are sized \
                 automatically and this flag will be removed in a future version"
                    .into(),
            );
        }
        notes
    }

    /// Notes for flags that were accepted but only partly honoured.
    pub fn partial_flags(&self) -> Vec<String> {
        let mut notes = vec![];
        if !self.runtime_config.is_empty() {
            notes.push(
                "--runtime-config is applied over upstream's default resource config only when \
                  the flag is given; without it nothing is gated"
                    .into(),
            );
        }
        notes
    }

    /// `--anonymous-auth` (authentication.go:359, :600): whether
    /// unauthenticated requests are admitted as `system:anonymous`. Upstream
    /// default: true. `false` rejects them with 401.
    pub fn anonymous_enabled(&self) -> bool {
        !self.anonymous_refused && self.anonymous_auth.unwrap_or(true)
    }

    /// `ApplyAuthorization` (authentication.go:832-846), called with the
    /// completed modes (options.go:266-269). Only the flag's value changes:
    /// an `anonymous` section in `--authentication-config` still applies.
    pub fn apply_authorization(&mut self, modes: &[String]) {
        self.anonymous_refused =
            !crate::authorizer::apply_authorization_to_anonymous(self.anonymous_enabled(), modes);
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

    /// `WithCORS`'s set-up (`None` when `--cors-allowed-origins` is empty).
    /// An invalid pattern is upstream's fatal "Invalid CORS allowed origin".
    pub fn cors(&self) -> Result<Option<kubernetes_rs_middleware::cors::Cors>, String> {
        // server_run_options.go Validate -> validateCorsAllowedOriginList.
        kubernetes_rs_middleware::cors::validate_cors_allowed_origin_list(
            &self.cors_allowed_origins,
        )?;
        kubernetes_rs_middleware::cors::Cors::new(
            &self.cors_allowed_origins,
            None,
            None,
            None,
            "true",
        )
    }

    /// `WithHSTS`'s header value (`None` when no directive is configured).
    pub fn hsts(&self) -> Result<Option<axum::http::HeaderValue>, String> {
        kubernetes_rs_middleware::hsts::validate_hsts_directives(
            &self.strict_transport_security_directives,
        )?;
        Ok(kubernetes_rs_middleware::hsts::hsts_header_value(
            &self.strict_transport_security_directives,
        ))
    }

    /// Install `WithCORS` and `WithHSTS` from the serving flags on the state
    /// the router is built from (`DefaultBuildHandlerChain`,
    /// server/config.go:1056-1079).
    pub fn apply_cors_and_hsts(
        &self,
        state: crate::state::ApiServerState,
    ) -> Result<crate::state::ApiServerState, String> {
        Ok(state.with_cors(self.cors()?).with_hsts(self.hsts()?))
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

    /// `--profiling` (feature.go:54). Default upstream is `true`
    /// (config.go:440).
    pub fn profiling_enabled(&self) -> bool {
        self.profiling.unwrap_or(true)
    }

    /// `--contention-profiling` (feature.go:57). Default upstream is `false`.
    pub fn contention_profiling_enabled(&self) -> bool {
        self.contention_profiling.unwrap_or(false)
    }

    /// Flags that were given, accepted, and have no effect (message per flag).
    pub fn ignored_flags(&self) -> Vec<String> {
        let given = [(self.cloud_provider.is_some(), "--cloud-provider")];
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
    /// `ParseEtcdServersOverrides` (options/etcd.go:563): `group/resource#servers`
    /// entries, each server non-empty, split on `;`. Returns
    /// `(group, resource, servers)` triples.
    pub fn etcd_servers_overrides(&self) -> Result<Vec<(String, String, Vec<String>)>> {
        parse_etcd_servers_overrides(&self.etcd_servers_overrides)
    }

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

/// `APIEnablementOptions.Validate` + `ApplyTo` (api_enablement.go): parse
/// `--runtime-config`, refuse unknown groups, merge it over
/// `controlplane.DefaultAPIResourceConfigSource()` and hand the result to the
/// discovery evaluator (`c.MergedResourceConfig`). `NewConfig`
/// (cmd/kube-apiserver/app/config.go) passes that default unconditionally, so
/// with no flag the stable versions are served and beta and alpha are not.
///
/// The merged config feeds the resource-expiration evaluator, the group list /
/// aggregated discovery and a 404 gate on disabled group/version/resource
/// request paths (`router::runtime_config_gate`).
pub fn apply_runtime_config(runtime_config: &[String]) -> Result<()> {
    use kubernetes_rs_common::resource_encoding::Scheme;
    use kubernetes_rs_discovery::resource_config as rc;
    let mut overrides = rc::ConfigurationMap::new();
    for value in runtime_config {
        rc::parse_configuration_map(value, &mut overrides);
    }
    let registry = Scheme::legacy();
    let errs = rc::validate_runtime_config(&overrides, &registry);
    if !errs.is_empty() {
        bail!("invalid --runtime-config: {}", errs.join("; "));
    }
    let default = rc::default_api_resource_config_source();
    let merged = rc::merge_api_resource_configs(default, &overrides, &registry)
        .map_err(|e| anyhow::anyhow!(e))?;
    kubernetes_rs_discovery::set_runtime_config(Some(merged));
    kubernetes_rs_discovery::check_runtime_config_against_emulation_version()
        .map_err(|e| anyhow::anyhow!(e))?;
    Ok(())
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

/// `errOverridesInvalid` (options/etcd.go:561).
const ERR_OVERRIDES_INVALID: &str = "--etcd-servers-overrides invalid, must be of format: group/resource#servers, where servers are URLs, semicolon separated";

/// `ParseEtcdServersOverrides` (options/etcd.go:563-585).
pub fn parse_etcd_servers_overrides(
    overrides: &[String],
) -> Result<Vec<(String, String, Vec<String>)>> {
    let mut out = Vec::new();
    for o in overrides {
        let tokens: Vec<&str> = o.split('#').collect();
        if tokens.len() != 2 {
            anyhow::bail!(ERR_OVERRIDES_INVALID);
        }
        let gr: Vec<&str> = tokens[0].split('/').collect();
        if gr.len() != 2 {
            anyhow::bail!(ERR_OVERRIDES_INVALID);
        }
        let servers: Vec<String> = tokens[1].split(';').map(str::to_string).collect();
        if servers.iter().any(|s| s.is_empty()) {
            anyhow::bail!(ERR_OVERRIDES_INVALID);
        }
        out.push((gr[0].to_string(), gr[1].to_string(), servers));
    }
    Ok(out)
}

/// `ParseWatchCacheSizes` (staging/src/k8s.io/apiserver/pkg/server/options/
/// etcd.go:463): `resource[.group]#size` entries to `resource[.group] -> size`.
/// Keys are normalised like `schema.ParseGroupResource` (`resource.group`, the
/// group being everything after the first dot). Error strings match upstream.
pub fn parse_watch_cache_sizes(
    cache_sizes: &[String],
) -> Result<std::collections::BTreeMap<String, i64>, String> {
    let mut out = std::collections::BTreeMap::new();
    for c in cache_sizes {
        let tokens: Vec<&str> = c.split('#').collect();
        if tokens.len() != 2 {
            return Err(format!("invalid value of watch cache size: {c}"));
        }
        let size: i64 = tokens[1]
            .parse()
            .map_err(|_| format!("invalid size of watch cache size: {c}"))?;
        if size < 0 {
            return Err(format!("watch cache size cannot be negative: {c}"));
        }
        out.insert(
            tokens[0].strip_suffix('.').unwrap_or(tokens[0]).to_string(),
            size,
        );
    }
    Ok(out)
}

/// `ServerRunOptions.Validate` (server_run_options.go:212) and `ApplyTo`
/// (`:155`) for `--min-request-timeout`, shared with the all-in-one binary.
pub fn apply_min_request_timeout(secs: Option<i64>) -> Result<()> {
    let Some(secs) = secs else {
        return Ok(());
    };
    let secs = u64::try_from(secs)
        .map_err(|_| anyhow::anyhow!("--min-request-timeout can not be negative value"))?;
    kubernetes_rs_apiserver_handlers_core::watch::set_min_request_timeout(
        std::time::Duration::from_secs(secs),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::Args;
    use clap::Parser;

    fn argv(text: &str) -> Vec<String> {
        text.lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(String::from)
            .collect()
    }

    /// `TestParseWatchCacheSizes` (etcd_test.go:212).
    /// `s.Metrics.AddFlags` (pkg/controlplane/apiserver/options/options.go).
    #[test]
    fn metrics_flags_are_accepted() {
        let args = Args::try_parse_from([
            "api-server",
            "--disabled-metrics=a_total,b_total",
            "--disabled-metrics",
            "c_total",
            "--show-hidden-metrics-for-version=1.34",
        ])
        .unwrap();
        assert_eq!(
            args.metrics.disabled_metrics,
            ["a_total", "b_total", "c_total"]
        );
        assert!(args.metrics.validate().is_empty());
    }

    #[test]
    fn parse_watch_cache_sizes_matches_upstream() {
        let v = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let e = parse_watch_cache_sizes(&v(&["deployments.apps#65536", "replicasets.extensions"]));
        assert!(e.unwrap_err().contains("invalid value of watch cache size"));
        let e = parse_watch_cache_sizes(&v(&[
            "deployments.apps#65536",
            "replicasets.extensions#655d1",
        ]));
        assert!(e.unwrap_err().contains("invalid size of watch cache size"));
        let e = parse_watch_cache_sizes(&v(&[
            "deployments.apps#65536",
            "replicasets.extensions#-65536",
        ]));
        assert!(e
            .unwrap_err()
            .contains("watch cache size cannot be negative"));
        let ok = parse_watch_cache_sizes(&v(&[
            "deployments.apps#65536",
            "replicasets.extensions#65536",
        ]))
        .unwrap();
        assert_eq!(ok["deployments.apps"], 65536);
        assert_eq!(ok["replicasets.extensions"], 65536);
    }

    /// `AddFlags` / `NewEtcdOptions` (etcd.go:82-83, :142-147).
    #[test]
    fn delete_collection_workers_and_garbage_collector_flags() {
        let parse = |v: &[&str]| {
            let argv = std::iter::once("api-server").chain(v.iter().copied());
            Args::try_parse_from(argv).unwrap().upstream.rest_options()
        };
        assert_eq!(parse(&[]), RestOptions::default());
        let set = parse(&[
            "--delete-collection-workers",
            "-1",
            "--enable-garbage-collector=false",
        ]);
        assert_eq!(set.delete_collection_workers, -1);
        assert!(!set.enable_garbage_collection);
        assert!(parse(&["--enable-garbage-collector"]).enable_garbage_collection);
    }

    #[test]
    fn watch_cache_flags_parse_and_validate() {
        let parse = |v: &[&str]| {
            let mut argv = vec!["api-server".to_string()];
            argv.extend(v.iter().map(|s| s.to_string()));
            Args::try_parse_from(argv).unwrap().upstream
        };
        assert!(parse(&[]).watch_cache_options().is_ok());
        let a = parse(&[
            "--watch-cache-sizes=pods#0,nodes#10",
            "--default-watch-cache-size=5",
        ]);
        assert_eq!(a.watch_cache_sizes.len(), 2);
        assert!(a.watch_cache_options().is_ok());
        assert!(parse(&["--watch-cache-sizes=pods"])
            .watch_cache_options()
            .is_err());
        // Duplicate entries: last wins (map assignment, etcd.go:478).
        let d = parse_watch_cache_sizes(&["pods#5".to_string(), "pods#7".to_string()]).unwrap();
        assert_eq!(d["pods"], 7);
        // Explicit --default-watch-cache-size prints the pflag deprecation.
        assert!(parse(&[]).deprecation_notices().is_empty());
        assert_eq!(
            a.deprecation_notices(),
            vec!["Flag --default-watch-cache-size has been deprecated, watch caches are sized automatically and this flag will be removed in a future version".to_string()]
        );
        // Global and per-resource disable are reported unsupported; a plain size is not.
        assert!(parse(&["--watch-cache=false", "--watch-cache-sizes=pods"])
            .watch_cache_options()
            .is_ok());
    }

    /// `fs.Int64Var(..., "max-connection-bytes-per-sec")` (options.go:170):
    /// signed; zero or negative means unlimited (`MaxBytesPerSec > 0`).
    #[test]
    fn max_connection_bytes_per_sec_is_signed() {
        let parse = |v: &[&str]| {
            let mut argv = vec!["api-server".to_string()];
            argv.extend(v.iter().map(|s| s.to_string()));
            Args::try_parse_from(argv)
                .unwrap()
                .upstream
                .max_connection_bytes_per_sec
        };
        assert_eq!(parse(&[]), 0);
        assert_eq!(parse(&["--max-connection-bytes-per-sec=4096"]), 4096);
        assert_eq!(parse(&["--max-connection-bytes-per-sec=-1"]), -1);
        assert_eq!(parse(&["--max-connection-bytes-per-sec", "-5"]), -5);
    }

    #[test]
    fn cors_and_hsts_flags_parse() {
        let parse = |v: &[&str]| {
            let mut argv = vec!["api-server".to_string()];
            argv.extend(v.iter().map(|s| s.to_string()));
            Args::try_parse_from(argv).unwrap().upstream
        };
        let a = parse(&[
            "--cors-allowed-origins=^https://a\\.io$,^b\\.io$",
            "--strict-transport-security-directives=max-age=1,includeSubDomains",
        ]);
        assert_eq!(a.cors_allowed_origins.len(), 2);
        assert!(a.cors().unwrap().is_some());
        assert_eq!(a.hsts().unwrap().unwrap(), "max-age=1; includeSubDomains");
        assert!(parse(&[]).cors().unwrap().is_none());
        assert!(parse(&[]).hsts().unwrap().is_none());
        assert!(parse(&["--strict-transport-security-directives=bogus"])
            .hsts()
            .is_err());
        assert!(parse(&["--cors-allowed-origins=(unclosed"]).cors().is_err());
        assert!(parse(&["--cors-allowed-origins=a\\.io"]).cors().is_err());
    }

    /// The vanilla-swap recipe (`ci/vanilla-swap/kind/apiserver-patch.yaml`)
    /// stands in for kubeadm's kube-apiserver manifest. kubeadm passes
    /// `--allow-privileged=true` (cmd/kubeadm/app/phases/controlplane/
    /// manifests.go:200); without it the restored kube-proxy DaemonSet is
    /// rejected ("disallowed by cluster policy") and no kube-proxy runs.
    #[test]
    fn vanilla_swap_recipe_args_parse_and_allow_privileged() {
        let recipe = include_str!("../../../ci/vanilla-swap/kind/apiserver-patch.yaml");
        let mut argv = vec!["api-server".to_string()];
        argv.extend(recipe.lines().filter_map(|l| {
            let l = l.trim().strip_prefix("- \"")?;
            let l = l.strip_suffix('"')?;
            l.starts_with("--").then(|| l.to_string())
        }));
        let a = Args::try_parse_from(argv).expect("recipe argv must parse");
        assert_eq!(a.upstream.allow_privileged, Some(true));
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
    #[serial_test::serial]
    fn min_request_timeout_is_applied_and_validated() {
        use kubernetes_rs_apiserver_handlers_core::watch::{
            set_min_request_timeout, watch_timeout,
        };
        let parse = |v: &str| Args::try_parse_from(["api-server", v]).unwrap().upstream;
        parse("--min-request-timeout=7")
            .apply_min_request_timeout()
            .unwrap();
        let got = watch_timeout(None).as_secs();
        assert!((7..14).contains(&got), "{got}");
        set_min_request_timeout(std::time::Duration::from_secs(1800));
        let err = parse("--min-request-timeout=-1")
            .apply_min_request_timeout()
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "--min-request-timeout can not be negative value"
        );
    }

    #[test]
    fn debug_socket_path_is_parsed_and_honoured() {
        // Unset: no socket is served.
        let a = Args::try_parse_from(["api-server"]).unwrap();
        assert!(a.upstream.debug_socket_path.is_none());
        // Set: passed through verbatim; honored, so not listed as ignored.
        let a = Args::try_parse_from(["api-server", "--debug-socket-path=/tmp/apiserver.sock"])
            .unwrap();
        assert_eq!(
            a.upstream.debug_socket_path.as_deref(),
            Some("/tmp/apiserver.sock")
        );
        assert!(!a
            .upstream
            .ignored_flags()
            .iter()
            .any(|f| f.contains("--debug-socket-path")));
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
        assert!(a.apply_webhook_token_authenticator(&[]).is_ok());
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
        let e = bad.apply_webhook_token_authenticator(&[]).unwrap_err();
        assert!(
            e.to_string()
                .contains("unsupported authentication webhook version"),
            "{e}"
        );
    }

    #[test]
    fn oidc_flags_require_issuer_and_client_together() {
        let a = Args::try_parse_from(["api-server"]).unwrap().upstream;
        assert!(a.apply_oidc_authenticator(&[], "").is_ok());
        let a = Args::try_parse_from(["api-server", "--oidc-issuer-url=https://i.example"])
            .unwrap()
            .upstream;
        let e = a.apply_oidc_authenticator(&[], "").unwrap_err();
        assert!(e.to_string().contains("must be specified together"), "{e}");
        let a = Args::try_parse_from(["api-server", "--oidc-groups-claim=groups"])
            .unwrap()
            .upstream;
        assert!(a.apply_oidc_authenticator(&[], "").is_err());
    }

    /// `oidc.New` runs `CompileAndValidateJWTAuthenticator` with the
    /// `--service-account-issuer` values on the flag-built authenticator
    /// (oidc.go:275, validation.go:158-184).
    #[test]
    fn oidc_flags_validate_the_issuer_url() {
        let flags = |issuer: &str| {
            Args::try_parse_from([
                "api-server".to_string(),
                format!("--oidc-issuer-url={issuer}"),
                "--oidc-client-id=c".to_string(),
            ])
            .unwrap()
            .upstream
        };
        let sa = vec!["https://sa.example".to_string()];
        let e = flags("https://sa.example")
            .apply_oidc_authenticator(&sa, "")
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "issuer.url: Invalid value: \"https://sa.example\": URL must not overlap with disallowed issuers: [https://sa.example]"
        );
        let e = flags("http://i.example?q=1")
            .apply_oidc_authenticator(&sa, "")
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "[issuer.url: Invalid value: \"http://i.example?q=1\": URL scheme must be https, \
             issuer.url: Invalid value: \"http://i.example?q=1\": URL must not contain a query]"
        );
    }

    #[tokio::test]
    async fn authentication_config_flag_rules() {
        let a = Args::try_parse_from(["api-server"]).unwrap().upstream;
        assert!(a.apply_authentication_config(&[], None, "id").is_ok());
        let a = Args::try_parse_from([
            "api-server",
            "--authentication-config=/nonexistent",
            "--oidc-groups-claim=g",
        ])
        .unwrap()
        .upstream;
        let e = a.apply_authentication_config(&[], None, "id").unwrap_err();
        assert!(e.to_string().contains("mutually exclusive"), "{e}");
        let dir = std::env::temp_dir().join(format!("authn-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("c.yaml");
        std::fs::write(
            &f,
            "apiVersion: apiserver.config.k8s.io/v1\nkind: AuthenticationConfiguration\njwt:\n- issuer: {url: 'https://a.example.com', audiences: [a], egressSelectorType: cluster}\n  claimMappings: {username: {claim: sub, prefix: ''}}\n",
        )
        .unwrap();
        let a = Args::try_parse_from([
            "api-server".to_string(),
            format!("--authentication-config={}", f.display()),
        ])
        .unwrap()
        .upstream;
        let e = a.apply_authentication_config(&[], None, "id").unwrap_err();
        assert_eq!(
            e.to_string(),
            r#"oidc: egress lookup required with egress selector type "cluster""#
        );
    }

    /// authentication.go:589-600: the file's `anonymous` section replaces
    /// `--anonymous-auth`, and giving both is an error.
    #[tokio::test]
    async fn authentication_config_anonymous_section() {
        let dir = std::env::temp_dir().join(format!("authn-anon-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("c.yaml");
        std::fs::write(
            &f,
            "apiVersion: apiserver.config.k8s.io/v1\nkind: AuthenticationConfiguration\nanonymous:\n  enabled: true\n  conditions: [{path: /healthz}, {path: /livez}]\n",
        )
        .unwrap();
        let file = format!("--authentication-config={}", f.display());
        let a = Args::try_parse_from(["api-server", file.as_str()])
            .unwrap()
            .upstream;
        assert_eq!(
            a.apply_authentication_config(&[], None, "id").unwrap(),
            AnonymousAuth {
                enabled: true,
                paths: vec!["/healthz".into(), "/livez".into()],
            }
        );
        for flag in ["--anonymous-auth=true", "--anonymous-auth=false"] {
            let a = Args::try_parse_from(["api-server", file.as_str(), flag])
                .unwrap()
                .upstream;
            let e = a.apply_authentication_config(&[], None, "id").unwrap_err();
            assert!(
                e.to_string().contains("cannot be set when anonymous"),
                "{e}"
            );
        }
        let a = Args::try_parse_from(["api-server", "--anonymous-auth=false"])
            .unwrap()
            .upstream;
        assert!(
            !a.apply_authentication_config(&[], None, "id")
                .unwrap()
                .enabled
        );
    }

    /// `ApplyAuthorization` (authentication.go:832-846): `AlwaysAllow` turns
    /// the flag's anonymous authenticator off, not the file's.
    #[tokio::test]
    async fn always_allow_disables_anonymous_auth() {
        let modes = |m: &[&str]| m.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        for (flags, authz, want) in [
            (vec![], modes(&["AlwaysAllow"]), false),
            (
                vec!["--anonymous-auth=true"],
                modes(&["RBAC", "AlwaysAllow"]),
                false,
            ),
            (vec![], modes(&["Node", "RBAC"]), true),
            // `--authorization-config` leaves the modes empty.
            (vec![], modes(&[]), true),
        ] {
            let argv = std::iter::once("api-server").chain(flags.iter().copied());
            let mut a = Args::try_parse_from(argv).unwrap().upstream;
            a.apply_authorization(&authz);
            assert_eq!(a.anonymous_enabled(), want, "{flags:?} {authz:?}");
            assert_eq!(
                a.apply_authentication_config(&[], None, "id")
                    .unwrap()
                    .enabled,
                want
            );
        }

        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("c.yaml");
        std::fs::write(
            &f,
            "apiVersion: apiserver.config.k8s.io/v1\nkind: AuthenticationConfiguration\nanonymous:\n  enabled: true\n",
        )
        .unwrap();
        let file = format!("--authentication-config={}", f.display());
        let mut a = Args::try_parse_from(["api-server", file.as_str()])
            .unwrap()
            .upstream;
        a.apply_authorization(&modes(&["AlwaysAllow"]));
        assert!(
            a.apply_authentication_config(&[], None, "id")
                .unwrap()
                .enabled
        );
    }

    #[test]
    fn encryption_provider_config_is_accepted() {
        let a = Args::try_parse_from([
            "kube-apiserver",
            "--encryption-provider-config=/etc/kubernetes/enc.yaml",
        ])
        .unwrap();
        a.upstream.validate().unwrap();
        assert_eq!(
            a.upstream.encryption_provider_config.as_deref(),
            Some("/etc/kubernetes/enc.yaml")
        );
    }

    #[test]
    fn disable_http2_serving_flag_parses() {
        let a = Args::try_parse_from(["kube-apiserver"]).unwrap();
        assert_eq!(a.upstream.disable_http2_serving, None);
        let a = Args::try_parse_from(["kube-apiserver", "--disable-http2-serving"]).unwrap();
        assert_eq!(a.upstream.disable_http2_serving, Some(true));
        let a = Args::try_parse_from(["kube-apiserver", "--disable-http2-serving=false"]).unwrap();
        assert_eq!(a.upstream.disable_http2_serving, Some(false));
    }

    #[test]
    fn goaway_chance_range_validated() {
        // server_run_options.go:208: [0, 0.02].
        for (v, ok) in [
            ("0", true),
            ("0.02", true),
            ("0.001", true),
            ("0.03", false),
            ("-0.1", false),
        ] {
            let a =
                Args::try_parse_from(["kube-apiserver", &format!("--goaway-chance={v}")]).unwrap();
            assert_eq!(a.upstream.validate().is_ok(), ok, "{v}");
        }
    }

    /// `etcd_test.go` `TestEtcdOptionsValidate`: empty and recognised media
    /// types validate, an unrecognised one is rejected with upstream's message.
    #[test]
    fn storage_media_type_flag() {
        let a = Args::try_parse_from(["kube-apiserver"]).unwrap();
        assert_eq!(
            a.upstream.storage_media_type,
            "application/vnd.kubernetes.protobuf"
        );
        for ok in [
            "",
            "application/json",
            "application/yaml",
            "application/vnd.kubernetes.protobuf",
        ] {
            let a = Args::try_parse_from(["kube-apiserver", &format!("--storage-media-type={ok}")])
                .unwrap();
            a.upstream.apply_storage_media_type().unwrap();
        }
        let a = Args::try_parse_from(["kube-apiserver", "--storage-media-type=foo/bar"]).unwrap();
        assert_eq!(
            a.upstream.apply_storage_media_type().unwrap_err().to_string(),
            "--storage-media-type \"foo/bar\" invalid, allowed values: application/json, application/vnd.kubernetes.protobuf, application/yaml"
        );
        // Leave the process-wide setting at its default for other tests.
        kubernetes_rs_storage::codec::set_storage_media_type(
            kubernetes_rs_storage::codec::StorageMediaType::Json,
        );
    }

    #[test]
    fn automatic_reload_requires_encryption_provider_config() {
        let a = Args::try_parse_from([
            "kube-apiserver",
            "--encryption-provider-config-automatic-reload",
        ])
        .unwrap();
        let err = a.upstream.validate().unwrap_err().to_string();
        assert!(
            err.contains("must be set with --encryption-provider-config"),
            "{err}"
        );
        let b = Args::try_parse_from([
            "kube-apiserver",
            "--encryption-provider-config=/etc/enc.yaml",
            "--encryption-provider-config-automatic-reload=true",
        ])
        .unwrap();
        b.upstream.validate().unwrap();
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

    fn parse_args(extra: &[&str]) -> Args {
        let mut v = vec!["api-server"];
        v.extend_from_slice(extra);
        Args::try_parse_from(v).unwrap()
    }

    /// `defaultLeaseReuseDurationSeconds` (etcd3/lease_manager.go:29).
    #[test]
    fn lease_reuse_duration_seconds_defaults_to_60() {
        assert_eq!(parse_args(&[]).upstream.lease_reuse_duration_seconds, 60);
        assert_eq!(
            parse_args(&["--lease-reuse-duration-seconds=5"])
                .upstream
                .lease_reuse_duration_seconds,
            5
        );
    }

    /// `--storage-initialization-timeout` (server_run_options.go:216, :384):
    /// default 1m, not negative, and it is the storage-readiness hook's wait.
    #[test]
    fn storage_initialization_timeout_flag() {
        use kubernetes_rs_apiserver_plumbing::storage_readiness_hook::storage_initialization_timeout;
        let flags = |a: &[&str]| parse_args(a).upstream;
        assert_eq!(flags(&[]).storage_initialization_timeout, 60_000_000_000);
        assert_eq!(
            storage_initialization_timeout(),
            std::time::Duration::from_secs(60)
        );
        let e = flags(&["--storage-initialization-timeout=-1s"])
            .apply_storage_initialization_timeout()
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "--storage-initialization-timeout can not be negative value"
        );
        flags(&["--storage-initialization-timeout=5s"])
            .apply_storage_initialization_timeout()
            .unwrap();
        assert_eq!(
            storage_initialization_timeout(),
            std::time::Duration::from_secs(5)
        );
    }

    #[test]
    fn etcd_prefix_defaults_to_registry() {
        assert_eq!(parse_args(&[]).upstream.etcd_prefix, "/registry");
        assert_eq!(
            parse_args(&["--etcd-prefix=/tenant"]).upstream.etcd_prefix,
            "/tenant"
        );
    }

    /// Cases of upstream `ParseEtcdServersOverrides` (options/etcd.go:563).
    #[test]
    fn etcd_servers_overrides_parse_and_reject() {
        let a = parse_args(&["--etcd-servers-overrides=/pods#http://a:2379;http://b:2379,apps/deployments#http://c:2379"]);
        let got = a.upstream.etcd_servers_overrides().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].1, "pods");
        assert_eq!(got[0].2.len(), 2);
        assert_eq!(got[1].1, "deployments");
        for bad in [
            "pods#http://a",
            "/pods",
            "/pods#",
            "/pods#a;;b",
            "a/b/c#x",
            "/pods#x#y",
        ] {
            let a = parse_args(&[&format!("--etcd-servers-overrides={bad}")]);
            let e = a.upstream.etcd_servers_overrides().unwrap_err().to_string();
            assert!(e.contains("--etcd-servers-overrides invalid"), "{bad}: {e}");
        }
    }
}
