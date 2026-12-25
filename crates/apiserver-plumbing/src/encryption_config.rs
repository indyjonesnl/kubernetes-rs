//! `--encryption-provider-config`: EncryptionConfiguration loading, validation
//! and transformer construction.
//!
//! Ports `staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/config.go`
//! (`LoadEncryptionConfig` :226, `loadConfig` :524,
//! `getTransformerOverridesAndKMSPluginProbes` :270,
//! `prefixTransformersAndProbes` :564, `aesPrefixTransformer` :620,
//! `secretboxPrefixTransformer` :673) and
//! `staging/src/k8s.io/apiserver/pkg/apis/apiserver/validation/validation_encryption.go`
//! (`ValidateEncryptionConfiguration`).
//!
//! `kmsPrefixTransformer` (:777) builds the KMS providers, the deprecated v1
//! ones behind the `KMSv1` gate; their probes are in `encryption_kms`. The file-hash reload controller
//! (`encryptionconfig/controller`) is in `encryption_reload`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::authorization_config::{each_item, unknown_fields};
use crate::egress_selector::parse_yaml_strict;
use crate::encryption_kms::{
    prime_and_probe, HealthProbe, PluginProbe, ProbeTimings, V1PluginProbe,
};
use crate::kmsv1;
use crate::kmsv2::{new_envelope_transformer, GrpcService};
use base64::Engine;
use kubernetes_rs_common::feature_gates::gate_enabled;
use kubernetes_rs_common::go_duration::{format_go_duration, parse_go_duration};
use kubernetes_rs_common::storage_value::{
    self, aes, aescbc, new_prefix_transformers, secretbox, Context, PrefixTransformer, Read,
    Transformer, Write,
};
use kubernetes_rs_storage::transform::{GroupResource, StaticTransformers};
use serde::Deserialize;

const AESGCM_PREFIX_V1: &str = "k8s:enc:aesgcm:v1:";
const AESCBC_PREFIX_V1: &str = "k8s:enc:aescbc:v1:";
const SECRETBOX_PREFIX_V1: &str = "k8s:enc:secretbox:v1:";
const KMS_PREFIX_V1: &str = "k8s:enc:kms:v1:";
const KMS_PREFIX_V2: &str = "k8s:enc:kms:v2:";

/// `SetDefaults_KMSConfiguration` (apis/apiserver/v1/defaults.go:38).
const DEFAULT_KMS_API_VERSION: &str = "v1";
const DEFAULT_KMS_TIMEOUT: Duration = Duration::from_secs(3);
const DEFAULT_KMS_CACHE_SIZE: i32 = 1000;

/// `apiserver.EncryptionConfiguration` (`apiserver.config.k8s.io/v1`).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EncryptionConfiguration {
    #[serde(default)]
    pub api_version: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub resources: Vec<ResourceConfiguration>,
}

#[derive(Debug, Deserialize)]
pub struct ResourceConfiguration {
    #[serde(default)]
    pub resources: Vec<String>,
    #[serde(default)]
    pub providers: Vec<ProviderConfiguration>,
}

#[derive(Debug, Deserialize)]
pub struct ProviderConfiguration {
    pub aesgcm: Option<KeysConfiguration>,
    pub aescbc: Option<KeysConfiguration>,
    pub secretbox: Option<KeysConfiguration>,
    pub identity: Option<serde_yaml::Value>,
    pub kms: Option<KmsConfiguration>,
}

/// `KMSConfiguration`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KmsConfiguration {
    #[serde(default)]
    pub api_version: String,
    #[serde(default)]
    pub name: String,
    #[serde(default, rename = "cachesize")]
    pub cache_size: Option<i32>,
    #[serde(default)]
    pub endpoint: String,
    /// `metav1.Duration`, in nanoseconds.
    #[serde(default, deserialize_with = "go_duration")]
    pub timeout: Option<i64>,
}

fn go_duration<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    Option::<String>::deserialize(d)?
        .map(|s| parse_go_duration(&s).map_err(serde::de::Error::custom))
        .transpose()
}

impl KmsConfiguration {
    fn set_defaults(&mut self) {
        if self.api_version.is_empty() {
            self.api_version = DEFAULT_KMS_API_VERSION.to_string();
        }
        // cacheSize is relevant only for kms v1
        if self.cache_size.is_none() && self.api_version == "v1" {
            self.cache_size = Some(DEFAULT_KMS_CACHE_SIZE);
        }
    }

    /// Nanoseconds; the default when unset.
    fn timeout_nanos(&self) -> i64 {
        self.timeout
            .unwrap_or(DEFAULT_KMS_TIMEOUT.as_nanos() as i64)
    }

    fn timeout(&self) -> Duration {
        Duration::from_nanos(self.timeout_nanos().max(0) as u64)
    }
}

#[derive(Debug, Deserialize)]
pub struct KeysConfiguration {
    #[serde(default)]
    pub keys: Vec<Key>,
}

#[derive(Debug, Deserialize)]
pub struct Key {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub secret: String,
}

/// The fields of `apiserver/pkg/apis/apiserver/v1/types_encryption.go`,
/// for the strict decoder.
const TOP_KEYS: [&str; 3] = ["apiVersion", "kind", "resources"];
const RESOURCE_KEYS: [&str; 2] = ["resources", "providers"];
const PROVIDER_KEYS: [&str; 5] = ["aesgcm", "aescbc", "secretbox", "identity", "kms"];
const KMS_KEYS: [&str; 5] = ["apiVersion", "name", "cachesize", "endpoint", "timeout"];

/// The unknown fields `serializer.EnableStrict` reports (config.go:145).
fn strict_errors(doc: &serde_yaml::Value) -> Vec<String> {
    let mut out = Vec::new();
    unknown_fields(doc, "", &TOP_KEYS, &mut out, |key, val, full, out| {
        if key != "resources" {
            return;
        }
        each_item(val, full, out, |conf, path, out| {
            unknown_fields(conf, path, &RESOURCE_KEYS, out, |key, val, full, out| {
                if key != "providers" {
                    return;
                }
                each_item(val, full, out, provider_strict_errors);
            });
        });
    });
    out
}

fn provider_strict_errors(provider: &serde_yaml::Value, path: &str, out: &mut Vec<String>) {
    unknown_fields(
        provider,
        path,
        &PROVIDER_KEYS,
        out,
        |key, val, full, out| match key {
            "aesgcm" | "aescbc" | "secretbox" => {
                unknown_fields(val, full, &["keys"], out, |_, val, full, out| {
                    each_item(val, full, out, |k, p, out| {
                        unknown_fields(k, p, &["name", "secret"], out, |_, _, _, _| {});
                    });
                });
            }
            "kms" => unknown_fields(val, full, &KMS_KEYS, out, |_, _, _, _| {}),
            // `IdentityConfiguration` is an empty struct.
            "identity" => unknown_fields(val, full, &[], out, |_, _, _, _| {}),
            _ => {}
        },
    );
}

/// `schema.ParseGroupResource`: `resource.group`, or a bare core resource.
fn parse_group_resource(s: &str) -> GroupResource {
    match s.split_once('.') {
        Some((resource, group)) => (group.to_string(), resource.to_string()),
        None => (String::new(), s.to_string()),
    }
}

/// `grYAMLString`.
fn gr_yaml_string(gr: &GroupResource) -> String {
    if gr.0.is_empty() && gr.1 == "*" {
        "*.".to_string()
    } else if gr.0.is_empty() {
        gr.1.clone()
    } else {
        format!("{}.{}", gr.1, gr.0)
    }
}

fn required(path: &str, detail: &str) -> String {
    format!("{path}: Required value: {detail}")
}

fn invalid(path: &str, value: &str, detail: &str) -> String {
    format!("{path}: Invalid value: {value}: {detail}")
}

/// `ValidateEncryptionConfiguration(c, reload)`, on a defaulted `c`.
pub fn validate(c: &EncryptionConfiguration, reload: bool) -> Vec<String> {
    let mut errs = Vec::new();
    let mut kms_names = HashSet::new();
    if c.resources.is_empty() {
        errs.push(required("resources", "at least one resources is required"));
        return errs;
    }
    for (i, conf) in c.resources.iter().enumerate() {
        let r = format!("resources[{i}].resources");
        let p = format!("resources[{i}].providers");
        if conf.resources.is_empty() {
            errs.push(required(&r, &format!("at least one {r} is required")));
        }
        validate_resource_overlap(&conf.resources, &r, &mut errs);
        validate_resource_names(&conf.resources, &r, &mut errs);
        if conf.providers.is_empty() {
            errs.push(required(&p, &format!("at least one {p} is required")));
        }
        for (j, provider) in conf.providers.iter().enumerate() {
            let path = format!("{p}[{j}]");
            let found = [
                provider.kms.is_some(),
                provider.aesgcm.is_some(),
                provider.aescbc.is_some(),
                provider.secretbox.is_some(),
                provider.identity.is_some(),
            ]
            .iter()
            .filter(|b| **b)
            .count();
            if found == 0 {
                errs.push(invalid(
                    &path,
                    "{}",
                    "provider does not contain any of the expected providers: KMS, AESGCM, AESCBC, Secretbox, Identity",
                ));
                continue;
            }
            if found > 1 {
                errs.push(invalid(
                    &path,
                    "{...}",
                    "more than one provider specified in a single element, should split into different list elements",
                ));
                continue;
            }
            if let Some(kms) = &provider.kms {
                validate_kms(kms, &format!("{path}.kms"), &kms_names, reload, &mut errs);
                kms_names.insert(kms.name.clone());
            } else if let Some(k) = &provider.aesgcm {
                validate_keys(
                    &k.keys,
                    &format!("{path}.aesgcm.keys"),
                    &[16, 24, 32],
                    &mut errs,
                );
            } else if let Some(k) = &provider.aescbc {
                validate_keys(
                    &k.keys,
                    &format!("{path}.aescbc.keys"),
                    &[16, 24, 32],
                    &mut errs,
                );
            } else if let Some(k) = &provider.secretbox {
                validate_keys(&k.keys, &format!("{path}.secretbox.keys"), &[32], &mut errs);
            }
        }
    }
    errs
}

/// `validateKMSConfiguration`.
fn validate_kms(
    c: &KmsConfiguration,
    path: &str,
    names: &HashSet<String>,
    reload: bool,
    errs: &mut Vec<String>,
) {
    let name_path = format!("{path}.name");
    let name = format!("{:?}", c.name);
    if c.name.is_empty() {
        errs.push(required(
            &name_path,
            "name is a mandatory field for a provider",
        ));
    }
    if c.api_version != "v1" && c.name.contains(':') {
        errs.push(invalid(
            &name_path,
            &name,
            &format!("invalid KMS provider name {}, must not contain ':'", c.name),
        ));
    }
    if (reload || c.api_version != "v1") && names.contains(&c.name) {
        errs.push(invalid(
            &name_path,
            &name,
            &format!(
                "duplicate KMS provider name {}, names must be unique",
                c.name
            ),
        ));
    }
    if c.timeout_nanos() <= 0 {
        errs.push(invalid(
            &format!("{path}.timeout"),
            &format!("{:?}", format_go_duration(c.timeout_nanos())),
            "timeout should be a positive value",
        ));
    }
    let endpoint_path = format!("{path}.endpoint");
    let endpoint = format!("{:?}", c.endpoint);
    if c.endpoint.is_empty() {
        errs.push(invalid(
            &endpoint_path,
            "\"\"",
            "endpoint is a mandatory field for a kms",
        ));
    } else {
        match url::Url::parse(&c.endpoint) {
            Err(e) => errs.push(invalid(
                &endpoint_path,
                &endpoint,
                &format!("invalid endpoint for kms provider, error: {e}"),
            )),
            Ok(u) if u.scheme() != "unix" => errs.push(invalid(
                &endpoint_path,
                &endpoint,
                &format!(
                    "unsupported scheme {:?} for KMS provider, only unix is supported",
                    u.scheme()
                ),
            )),
            Ok(_) => {}
        }
    }
    let cache_path = format!("{path}.cachesize");
    if let Some(size) = c.cache_size {
        if c.api_version != "v1" {
            errs.push(invalid(
                &cache_path,
                &size.to_string(),
                "cachesize is not supported in v2",
            ));
        }
        if c.api_version == "v1" && size == 0 {
            errs.push(invalid(
                &cache_path,
                "0",
                "cachesize should be a positive value, or negative to disable",
            ));
        }
    }
    if c.api_version != "v1" && c.api_version != "v2" {
        errs.push(invalid(
            &format!("{path}.apiVersion"),
            &format!("{:?}", c.api_version),
            "unsupported apiVersion apiVersion for KMS provider, only v1 and v2 are supported",
        ));
    }
}

/// `validateResourceOverlap`.
fn validate_resource_overlap(resources: &[String], path: &str, errs: &mut Vec<String>) {
    if resources.len() < 2 {
        return;
    }
    let r: Vec<GroupResource> = resources.iter().map(|s| parse_group_resource(s)).collect();
    let (mut has_overlap, mut has_duplicate) = (false, false);
    for (i, r1) in r.iter().enumerate() {
        for (j, r2) in r.iter().enumerate() {
            if i == j {
                continue;
            }
            if r1 == r2 && !has_duplicate {
                has_duplicate = true;
                continue;
            }
            if has_overlap {
                continue;
            }
            if r1.0 == "*" && r1.1 == "*" {
                has_overlap = true;
                continue;
            }
            if r1.0 != r2.0 {
                continue;
            }
            if r1.1 == "*" || r2.1 == "*" {
                has_overlap = true;
            }
        }
    }
    let list = format!("{resources:?}");
    if has_duplicate {
        errs.push(invalid(
            path,
            &list,
            "the same resource cannot be specified multiple times",
        ));
    }
    if has_overlap {
        errs.push(invalid(
            path,
            &list,
            "using overlapping resources such as 'secrets' and '*.' in the same resource list is not allowed as they will be masked",
        ));
    }
}

/// `validateResourceNames`.
fn validate_resource_names(resources: &[String], path: &str, errs: &mut Vec<String>) {
    for (j, res) in resources.iter().enumerate() {
        let jj = format!("{path}[{j}]");
        let v = format!("\"{res}\"");
        if res.chars().any(|c| c.is_uppercase()) {
            errs.push(invalid(
                &jj,
                &v,
                "resource name should not contain capital letters",
            ));
            continue;
        }
        if res == "*" {
            errs.push(invalid(
                &jj,
                &v,
                "use '*.' to encrypt all the resources from core API group or *.* to encrypt all resources",
            ));
            continue;
        }
        if matches!(
            res.as_str(),
            "apiserveripinfo" | "serviceipallocations" | "servicenodeportallocations"
        ) {
            errs.push(invalid(
                &jj,
                &v,
                "resources which do not have REST API/s cannot be encrypted",
            ));
            continue;
        }
        let gr = parse_group_resource(res);
        if gr.0 == "events.k8s.io" {
            errs.push(invalid(
                &jj,
                &v,
                "'*.events.k8s.io' objects are stored using the 'events' API group in etcd. Use 'events' instead in the config file",
            ));
            continue;
        }
        if gr.0 == "extensions" {
            errs.push(invalid(
                &jj,
                &v,
                "'extensions' group has been removed and cannot be used for encryption",
            ));
            continue;
        }
        if gr.0 == "*" && gr.1 != "*" {
            errs.push(invalid(
                &jj,
                &v,
                "encrypting the same resource across groups is not supported",
            ));
        }
    }
}

/// `validateKeys` / `validateKey`.
fn validate_keys(keys: &[Key], path: &str, expected: &[usize], errs: &mut Vec<String>) {
    if keys.is_empty() {
        errs.push(required(path, "at least one keys is required"));
        return;
    }
    for (i, key) in keys.iter().enumerate() {
        let p = format!("{path}[{i}]");
        if key.name.is_empty() {
            errs.push(required(
                &format!("{p}.name"),
                "name is a mandatory field for a key",
            ));
        }
        if key.secret.is_empty() {
            errs.push(required(
                &format!("{p}.secret"),
                "secret is a mandatory field for a key",
            ));
            continue;
        }
        let Ok(secret) = base64::engine::general_purpose::STANDARD.decode(&key.secret) else {
            errs.push(invalid(
                &format!("{p}.secret"),
                "\"REDACTED\"",
                "secrets must be base64 encoded",
            ));
            continue;
        };
        if !expected.contains(&secret.len()) {
            errs.push(invalid(
                &format!("{p}.secret"),
                "\"REDACTED\"",
                &format!(
                    "secret is not of the expected length, got {}, expected one of {:?}",
                    secret.len(),
                    expected
                ),
            ));
        }
    }
}

/// Aggregate like `field.ErrorList.ToAggregate()`: the message alone for one
/// error, `[a, b]` for several.
fn aggregate(errs: Vec<String>) -> String {
    if errs.len() == 1 {
        errs.into_iter().next().unwrap_or_default()
    } else {
        format!("[{}]", errs.join(", "))
    }
}

fn decode_key(secret: &str, name: &str) -> Result<Vec<u8>, String> {
    base64::engine::general_purpose::STANDARD
        .decode(secret)
        .map_err(|e| format!("could not obtain secret for named key {name}: {e}"))
}

/// `aesPrefixTransformer` (config.go:620).
fn aes_prefix_transformer(
    cfg: &KeysConfiguration,
    gcm: bool,
    prefix: &str,
) -> Result<PrefixTransformer, String> {
    if cfg.keys.is_empty() {
        return Err("aes provider has no valid keys".into());
    }
    let mut key_transformers = Vec::new();
    for k in &cfg.keys {
        let key = decode_key(&k.secret, &k.name)?;
        let block = aes::new_cipher(&key)
            .map_err(|e| format!("error while creating cipher for named key {}: {e}", k.name))?;
        let transformer: Box<dyn Transformer> = if gcm {
            aes::new_gcm_transformer(&block).map_err(|e| {
                format!(
                    "error while creating transformer for named key {}: {e}",
                    k.name
                )
            })?
        } else {
            aescbc::new_cbc_transformer(&block)
        };
        key_transformers.push(PrefixTransformer {
            prefix: format!("{}:", k.name).into_bytes(),
            transformer,
        });
    }
    Ok(PrefixTransformer {
        prefix: prefix.as_bytes().to_vec(),
        transformer: new_prefix_transformers(
            Some(storage_value::Error::new(
                "no matching key was found for the provided AES transformer",
            )),
            key_transformers,
        ),
    })
}

/// `secretboxPrefixTransformer` (config.go:673).
fn secretbox_prefix_transformer(cfg: &KeysConfiguration) -> Result<PrefixTransformer, String> {
    if cfg.keys.is_empty() {
        return Err("secretbox provider has no valid keys".into());
    }
    let mut key_transformers = Vec::new();
    for k in &cfg.keys {
        let key = decode_key(&k.secret, &k.name)?;
        let arr: [u8; 32] = key.as_slice().try_into().map_err(|_| {
            format!(
                "expected key size 32 for secretbox provider, got {}",
                key.len()
            )
        })?;
        key_transformers.push(PrefixTransformer {
            prefix: format!("{}:", k.name).into_bytes(),
            transformer: secretbox::new_secretbox_transformer(arr),
        });
    }
    Ok(PrefixTransformer {
        prefix: SECRETBOX_PREFIX_V1.as_bytes().to_vec(),
        transformer: new_prefix_transformers(
            Some(storage_value::Error::new(
                "no matching key was found for the provided Secretbox transformer",
            )),
            key_transformers,
        ),
    })
}

/// One provider's transformer, shared by the resources of its entry.
struct Shared(Arc<dyn Transformer>);

impl Read for Shared {
    fn transform_from_storage(
        &self,
        data: &[u8],
        data_ctx: &dyn Context,
    ) -> Result<(Vec<u8>, bool), storage_value::Error> {
        self.0.transform_from_storage(data, data_ctx)
    }
}

impl Write for Shared {
    fn transform_to_storage(
        &self,
        data: &[u8],
        data_ctx: &dyn Context,
    ) -> Result<Vec<u8>, storage_value::Error> {
        self.0.transform_to_storage(data, data_ctx)
    }
}

/// `kmsPrefixTransformer` (config.go:777). The transformer owns the provider's
/// poll loop, through its state function.
fn kms_prefix_transformer(
    cfg: &KmsConfiguration,
    api_server_id: &str,
) -> Result<(PrefixTransformer, Arc<dyn HealthProbe>), String> {
    let name = &cfg.name;
    match cfg.api_version.as_str() {
        "v1" if gate_enabled("KMSv1") != Some(true) => Err("KMSv1 is deprecated and will only receive security updates going forward. Use KMSv2 instead.  Set --feature-gates=KMSv1=true to use the deprecated KMSv1 feature.".into()),
        "v1" => {
            tracing::info!("KMSv1 is deprecated and will only receive security updates going forward. Use KMSv2 instead.");
            let service = kmsv1::GrpcService::new(&cfg.endpoint, cfg.timeout()).map_err(|e| {
                format!("could not configure KMSv1-Plugin's probe {name:?}, error: {e}")
            })?;
            let service = Arc::new(service);
            let probe = V1PluginProbe::new(name, service.clone(), ProbeTimings::default());
            // `SetDefaults_KMSConfiguration` sets the size of a v1 provider.
            let cache_size = cfg.cache_size.unwrap_or(DEFAULT_KMS_CACHE_SIZE);
            Ok((
                PrefixTransformer {
                    prefix: format!("{KMS_PREFIX_V1}{name}:").into_bytes(),
                    transformer: kmsv1::new_envelope_transformer(service, cache_size),
                },
                Arc::new(probe),
            ))
        }
        "v2" => {
            let service = GrpcService::new(&cfg.endpoint, name, cfg.timeout()).map_err(|e| {
                format!("could not configure KMSv2-Plugin's probe {name:?}, error: {e}")
            })?;
            let service = Arc::new(service);
            let probe = Arc::new(PluginProbe::new(
                name,
                service.clone(),
                api_server_id,
                ProbeTimings::default(),
            ));
            let polls = prime_and_probe(probe.clone());
            let state = probe.clone();
            let transformer = new_envelope_transformer(
                service,
                name,
                Arc::new(move || {
                    let _polls = &polls;
                    state.current_state()
                }),
                api_server_id,
            );
            Ok((
                PrefixTransformer {
                    prefix: format!("{KMS_PREFIX_V2}{name}:").into_bytes(),
                    transformer,
                },
                probe,
            ))
        }
        other => Err(format!(
            "could not configure KMS plugin {name:?}, unsupported KMS API version {other:?}"
        )),
    }
}

/// A provider's storage prefix and transformer.
type Provider = (Vec<u8>, Arc<dyn Transformer>);

/// `prefixTransformersAndProbes` (config.go:564).
fn prefix_transformers(
    rc: &ResourceConfiguration,
    api_server_id: &str,
    probes: &mut Vec<Arc<dyn HealthProbe>>,
) -> Result<Vec<Provider>, String> {
    let mut out = Vec::new();
    for p in &rc.providers {
        let t = if let Some(c) = &p.aesgcm {
            aes_prefix_transformer(c, true, AESGCM_PREFIX_V1)?
        } else if let Some(c) = &p.aescbc {
            aes_prefix_transformer(c, false, AESCBC_PREFIX_V1)?
        } else if let Some(c) = &p.secretbox {
            secretbox_prefix_transformer(c)?
        } else if let Some(c) = &p.kms {
            let (transformer, probe) = kms_prefix_transformer(c, api_server_id)?;
            probes.push(probe);
            transformer
        } else if p.identity.is_some() {
            PrefixTransformer {
                prefix: Vec::new(),
                transformer: storage_value::identity::new_encrypt_check_transformer(),
            }
        } else {
            return Err("provider does not contain any of the expected providers: KMS, AESGCM, AESCBC, Secretbox, Identity".into());
        };
        out.push((t.prefix, Arc::from(t.transformer)));
    }
    Ok(out)
}

/// `getTransformerOverridesAndKMSPluginProbes` (config.go:270): one prefix
/// transformer chain per `GroupResource`, rejecting resources masked by an
/// earlier `*.group` or `*.*` rule.
fn build_transformers(
    c: &EncryptionConfiguration,
    api_server_id: &str,
) -> Result<(StaticTransformers, Vec<Arc<dyn HealthProbe>>), String> {
    let mut by_resource: HashMap<GroupResource, Vec<Provider>> = HashMap::new();
    let mut probes = Vec::new();
    for rc in &c.resources {
        let providers = prefix_transformers(rc, api_server_id, &mut probes)?;
        for resource in &rc.resources {
            let gr = parse_group_resource(resource);
            let any_in_group = (gr.0.clone(), "*".to_string());
            let any_any = ("*".to_string(), "*".to_string());
            for earlier in [any_in_group, any_any] {
                if by_resource.contains_key(&earlier) {
                    return Err(format!(
                        "resource {:?} is masked by earlier rule {:?}",
                        gr_yaml_string(&gr),
                        gr_yaml_string(&earlier)
                    ));
                }
            }
            by_resource
                .entry(gr)
                .or_default()
                .extend(providers.iter().cloned());
        }
    }

    let overrides = by_resource
        .into_iter()
        .map(|(gr, providers)| {
            let chain = providers
                .into_iter()
                .map(|(prefix, transformer)| PrefixTransformer {
                    prefix,
                    transformer: Box::new(Shared(transformer)),
                })
                .collect();
            let transformer = new_prefix_transformers(
                Some(storage_value::Error::new("no matching prefix found")),
                chain,
            );
            (gr, Arc::from(transformer))
        })
        .collect();
    Ok((StaticTransformers::new(overrides), probes))
}

/// `loadDataAndHash` (config.go:535): the file's bytes and
/// `computeEncryptionConfigHash` of them.
fn load_data_and_hash(path: &str) -> Result<(Vec<u8>, String), String> {
    let data = std::fs::read(path).map_err(|e| {
        format!("error reading encryption provider configuration file {path:?}: {e}")
    })?;
    if data.is_empty() {
        return Err(format!(
            "encryption provider configuration file {path:?} is empty"
        ));
    }
    let hash = compute_encryption_config_hash(&data);
    Ok((data, hash))
}

/// `computeEncryptionConfigHash` (config.go:913).
pub fn compute_encryption_config_hash(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("sha256:{:x}", Sha256::digest(data))
}

/// `GetEncryptionConfigHash` (config.go:556): the cheap "has the file
/// changed" check, with no decoding.
pub fn get_encryption_config_hash(path: &str) -> Result<String, String> {
    load_data_and_hash(path).map(|(_, hash)| hash)
}

/// `encryptionconfig.EncryptionConfiguration`: a loaded configuration.
pub struct LoadedEncryptionConfiguration {
    pub transformers: StaticTransformers,
    /// The KMS plugins behind the health check.
    pub kms_probes: Vec<Arc<dyn HealthProbe>>,
    /// Whether they are one `kms-providers` check (config.go:237).
    pub kms_combined_check: bool,
    /// `EncryptionFileContentHash`.
    pub content_hash: String,
    /// `KMSCloseGracePeriod`.
    pub kms_close_grace_period: Duration,
}

/// `LoadEncryptionConfig` (config.go:226) for a file path. `reload` is
/// whether automatic reload is on. KMS plugins are called while loading.
pub fn load_encryption_config(
    path: &str,
    reload: bool,
    api_server_id: &str,
) -> Result<LoadedEncryptionConfiguration, String> {
    let (data, hash) = load_data_and_hash(path)
        .map_err(|e| format!("error while parsing file: error while loading file: {e}"))?;
    let mut loaded = parse_and_build(&data, path, reload, api_server_id)?;
    loaded.content_hash = hash;
    Ok(loaded)
}

/// Decode + validate + build, for already-read bytes.
pub fn parse_and_build(
    data: &[u8],
    path: &str,
    reload: bool,
    api_server_id: &str,
) -> Result<LoadedEncryptionConfiguration, String> {
    let decode_error = |e: String| {
        format!("error while parsing file: error decoding encryption provider configuration file {path:?}: {e}")
    };
    // YAML to a document first (`yaml.YAMLToJSONStrict`: no repeated keys),
    // as the universal decoder does.
    let doc = parse_yaml_strict(&String::from_utf8_lossy(data)).map_err(decode_error)?;
    let unknown = strict_errors(&doc);
    let mut config: EncryptionConfiguration =
        serde_yaml::from_value(doc).map_err(|e| decode_error(e.to_string()))?;
    if config.kind != "EncryptionConfiguration"
        || config.api_version != "apiserver.config.k8s.io/v1"
    {
        return Err(format!(
            "error while parsing file: got unexpected config type: {}, Kind={}",
            config.api_version, config.kind
        ));
    }
    if !unknown.is_empty() {
        return Err(decode_error(format!(
            "strict decoding error: {}",
            unknown.join(", ")
        )));
    }
    for resource in &mut config.resources {
        for provider in &mut resource.providers {
            if let Some(kms) = &mut provider.kms {
                kms.set_defaults();
            }
        }
    }
    let errs = validate(&config, reload);
    if !errs.is_empty() {
        return Err(format!("error while parsing file: {}", aggregate(errs)));
    }
    let (transformers, kms_probes) = build_transformers(&config, api_server_id)
        .map_err(|e| format!("error while building transformers: {e}"))?;
    // Twice the sum of the KMS timeouts: the providers are probed serially. A
    // v1 probe is two calls, so its timeout counts twice.
    let kms_timeouts = config
        .resources
        .iter()
        .flat_map(|r| &r.providers)
        .filter_map(|p| p.kms.as_ref())
        .map(|kms| match kms.api_version.as_str() {
            "v1" => kms.timeout() * 2,
            _ => kms.timeout(),
        })
        .sum::<Duration>();
    let versions: Vec<&str> = config
        .resources
        .iter()
        .flat_map(|r| &r.providers)
        .filter_map(|p| p.kms.as_ref())
        .map(|kms| kms.api_version.as_str())
        .collect();
    Ok(LoadedEncryptionConfiguration {
        transformers,
        kms_probes,
        kms_combined_check: reload || (versions.contains(&"v2") && !versions.contains(&"v1")),
        content_hash: compute_encryption_config_hash(data),
        kms_close_grace_period: kms_timeouts * 2,
    })
}

#[cfg(test)]
mod tests {
    //! Ports of `encryptionconfig/config_test.go` (`TestEncryptionProviderConfigCorrect`,
    //! `TestCBCKeyRotationWithOverlappingProviders`, masking cases) and
    //! `validation_encryption_test.go` messages.
    use super::*;
    use kubernetes_rs_storage::transform::ResourceTransformers;

    // 32-byte keys, base64.
    const K1: &str = "c2VjcmV0IGlzIHNlY3VyZQ==";
    const K32A: &str = "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=";
    const K32B: &str = "QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkI=";

    fn cfg(resources: &str, providers: &str) -> String {
        format!(
            "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n  - resources: [{resources}]\n    providers:\n{providers}"
        )
    }

    fn load(data: &[u8]) -> Result<StaticTransformers, String> {
        parse_and_build(data, "t", false, "").map(|loaded| loaded.transformers)
    }

    fn ctx(key: &str) -> storage_value::DefaultContext {
        storage_value::DefaultContext::new(key.as_bytes())
    }

    fn write(set: &StaticTransformers, res: &str, key: &str, data: &[u8]) -> Vec<u8> {
        set.transformer_for_resource("", res)
            .transform_to_storage(data, &ctx(key))
            .unwrap()
    }

    fn read(set: &StaticTransformers, res: &str, key: &str, data: &[u8]) -> (Vec<u8>, bool) {
        set.transformer_for_resource("", res)
            .transform_from_storage(data, &ctx(key))
            .unwrap()
    }

    /// `serializer.EnableStrict` (config.go:145): config_test.go's
    /// `invalid-typo.yaml` case.
    #[test]
    fn unknown_fields_are_a_strict_decoding_error() {
        let yaml = cfg(
            "secrets",
            "      - identity: {}\n      - kms:\n          apiVersion: v2\n          name: p\n          endpoint: unix:///tmp/p.sock\n          timeout: 10s\n          pandas: are the best\n",
        );
        let err = load(yaml.as_bytes()).err().unwrap();
        assert!(
            err.contains(r#"error decoding encryption provider configuration file "t": strict decoding error: unknown field "resources[0].providers[1].kms.pandas""#),
            "{err}"
        );

        let typo = "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresource: []\nresources:\n  - resources: [secrets]\n    provider: []\n    providers:\n      - aescbc:\n          key: []\n          keys:\n            - name: k\n              secrets: x\n      - secretbox: {kees: []}\n      - identity: {a: 1}\n";
        let err = load(typo.as_bytes()).err().unwrap();
        for field in [
            "resource",
            "resources[0].provider",
            "resources[0].providers[0].aescbc.key",
            "resources[0].providers[0].aescbc.keys[0].secrets",
            "resources[0].providers[1].secretbox.kees",
            "resources[0].providers[2].identity.a",
        ] {
            assert!(
                err.contains(&format!("unknown field \"{field}\"")),
                "{field}: {err}"
            );
        }
    }

    /// `yaml.YAMLToJSONStrict`: a repeated key, known or not.
    #[test]
    fn duplicate_keys_are_a_strict_decoding_error() {
        let yaml = cfg("secrets", "      - identity: {}\n        identity: {}\n");
        let err = load(yaml.as_bytes()).err().unwrap();
        assert!(
            err.contains("strict decoding error: ")
                && err.contains(r#"key "identity" already set in map"#),
            "{err}"
        );
    }

    #[test]
    fn writes_use_first_provider_prefix_and_round_trip() {
        for (provider, prefix) in [
            ("aescbc", "k8s:enc:aescbc:v1:key1:"),
            ("aesgcm", "k8s:enc:aesgcm:v1:key1:"),
            ("secretbox", "k8s:enc:secretbox:v1:key1:"),
        ] {
            let yaml = cfg(
                "secrets",
                &format!(
                    "      - {provider}:\n          keys:\n            - name: key1\n              secret: {K32A}\n      - identity: {{}}\n"
                ),
            );
            let set = load(yaml.as_bytes()).unwrap();
            let stored = write(&set, "secrets", "/registry/secrets/ns/a", b"hello");
            assert!(stored.starts_with(prefix.as_bytes()), "{provider}");
            let (plain, stale) = read(&set, "secrets", "/registry/secrets/ns/a", &stored);
            assert_eq!(plain, b"hello");
            assert!(!stale);
            // not-configured resources store plaintext
            assert_eq!(
                write(&set, "configmaps", "/registry/configmaps/ns/a", b"x"),
                b"x"
            );
        }
    }

    #[test]
    fn key_rotation_with_overlapping_providers_marks_old_data_stale() {
        // TestCBCKeyRotationWithOverlappingProviders: new key first, old key
        // second under the same provider type.
        let old = cfg(
            "secrets",
            &format!("      - aescbc:\n          keys:\n            - name: key1\n              secret: {K32A}\n"),
        );
        let new = cfg(
            "secrets",
            &format!("      - aescbc:\n          keys:\n            - name: key2\n              secret: {K32B}\n            - name: key1\n              secret: {K32A}\n"),
        );
        let old_set = load(old.as_bytes()).unwrap();
        let new_set = load(new.as_bytes()).unwrap();
        let stored = write(&old_set, "secrets", "/registry/secrets/ns/a", b"v");
        let (plain, _stale) = read(&new_set, "secrets", "/registry/secrets/ns/a", &stored);
        assert_eq!(plain, b"v");
        let restored = write(&new_set, "secrets", "/registry/secrets/ns/a", b"v");
        assert!(restored.starts_with(b"k8s:enc:aescbc:v1:key2:"));
    }

    #[test]
    fn identity_first_then_encryption_reads_old_ciphertext_and_writes_plaintext() {
        let yaml = cfg(
            "secrets",
            &format!("      - identity: {{}}\n      - aesgcm:\n          keys:\n            - name: key1\n              secret: {K32A}\n"),
        );
        let set = load(yaml.as_bytes()).unwrap();
        assert_eq!(write(&set, "secrets", "/registry/secrets/ns/a", b"p"), b"p");
        let enc_yaml = cfg(
            "secrets",
            &format!("      - aesgcm:\n          keys:\n            - name: key1\n              secret: {K32A}\n"),
        );
        let enc = load(enc_yaml.as_bytes()).unwrap();
        let stored = write(&enc, "secrets", "/registry/secrets/ns/a", b"p");
        let (plain, stale) = read(&set, "secrets", "/registry/secrets/ns/a", &stored);
        assert_eq!(plain, b"p");
        assert!(
            stale,
            "not the first provider, so the object must be rewritten"
        );
    }

    #[test]
    fn ciphertext_is_bound_to_its_key() {
        let yaml = cfg(
            "secrets",
            &format!("      - aesgcm:\n          keys:\n            - name: key1\n              secret: {K32A}\n"),
        );
        let set = load(yaml.as_bytes()).unwrap();
        let stored = write(&set, "secrets", "/registry/secrets/ns/a", b"p");
        assert!(set
            .transformer_for_resource("", "secrets")
            .transform_from_storage(&stored, &ctx("/registry/secrets/ns/b"))
            .is_err());
    }

    #[test]
    fn wildcards_and_masking() {
        let aes = |k: &str| {
            format!("      - aesgcm:\n          keys:\n            - name: {k}\n              secret: {K32A}\n")
        };
        // *. covers core resources; *.* covers everything else (config.go:1033).
        let yaml = format!(
            "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n  - resources: ['*.']\n    providers:\n{}\n  - resources: ['*.*']\n    providers:\n{}",
            aes("core"),
            aes("all"),
        );
        let set = load(yaml.as_bytes()).unwrap();
        let core = set
            .transformer_for_resource("", "configmaps")
            .transform_to_storage(b"x", &ctx("k"))
            .unwrap();
        assert!(core.starts_with(b"k8s:enc:aesgcm:v1:core:"));
        let other = set
            .transformer_for_resource("apps", "deployments")
            .transform_to_storage(b"x", &ctx("k"))
            .unwrap();
        assert!(other.starts_with(b"k8s:enc:aesgcm:v1:all:"));

        // a rule after *.* is masked
        let masked = format!(
            "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n  - resources: ['*.*']\n    providers:\n{}\n  - resources: [secrets]\n    providers:\n{}",
            aes("a"),
            aes("b"),
        );
        let e = load(masked.as_bytes()).err().unwrap();
        assert!(
            e.contains("resource \"secrets\" is masked by earlier rule \"*.*\""),
            "{e}"
        );
    }

    #[test]
    fn validation_messages() {
        let bad = |resources: &str, providers: &str| {
            load(cfg(resources, providers).as_bytes()).err().unwrap()
        };
        let e = bad("secrets", "      - aescbc:\n          keys:\n            - name: k\n              secret: c2hvcnQ=\n");
        assert!(e.contains("resources[0].providers[0].aescbc.keys[0].secret: Invalid value: \"REDACTED\": secret is not of the expected length, got 5, expected one of [16, 24, 32]"), "{e}");
        let e = bad("secrets", &format!("      - secretbox:\n          keys:\n            - name: k\n              secret: {K1}\n"));
        assert!(e.contains("expected one of [32]"), "{e}");
        let e = bad(
            "secrets",
            "      - aescbc:\n          keys:\n            - name: k\n              secret: '!!'\n",
        );
        assert!(e.contains("secrets must be base64 encoded"), "{e}");
        let e = bad("Secrets", "      - identity: {}\n");
        assert!(
            e.contains("resource name should not contain capital letters"),
            "{e}"
        );
        let e = bad("'*'", "      - identity: {}\n");
        assert!(e.contains("use '*.' to encrypt all the resources from core API group or *.* to encrypt all resources"), "{e}");
        let e = bad("secrets, secrets", "      - identity: {}\n");
        assert!(
            e.contains("the same resource cannot be specified multiple times"),
            "{e}"
        );
        let e = bad("'secrets', '*.'", "      - identity: {}\n");
        assert!(e.contains("overlapping resources"), "{e}");
        let e = bad("events.events.k8s.io", "      - identity: {}\n");
        assert!(e.contains("Use 'events' instead in the config file"), "{e}");
        let e = bad("secrets", "      - {}\n");
        assert!(
            e.contains("provider does not contain any of the expected providers"),
            "{e}"
        );
    }

    /// `validateKMSConfiguration`, after `SetDefaults_KMSConfiguration`.
    #[test]
    fn kms_validation_messages() {
        let bad = |providers: &str, reload: bool| {
            parse_and_build(cfg("secrets", providers).as_bytes(), "t", reload, "")
                .err()
                .unwrap()
        };
        let e = bad(
            "      - kms:\n          apiVersion: v2\n          name: 'a:b'\n          endpoint: tcp://x\n          timeout: 0s\n          cachesize: 1\n",
            false,
        );
        for want in [
            "resources[0].providers[0].kms.name: Invalid value: \"a:b\": invalid KMS provider name a:b, must not contain ':'",
            "resources[0].providers[0].kms.timeout: Invalid value: \"0s\": timeout should be a positive value",
            "resources[0].providers[0].kms.endpoint: Invalid value: \"tcp://x\": unsupported scheme \"tcp\" for KMS provider, only unix is supported",
            "resources[0].providers[0].kms.cachesize: Invalid value: 1: cachesize is not supported in v2",
        ] {
            assert!(e.contains(want), "{want}\n{e}");
        }
        let e = bad("      - kms:\n          apiVersion: v3\n", false);
        for want in [
            "kms.name: Required value: name is a mandatory field for a provider",
            "kms.endpoint: Invalid value: \"\": endpoint is a mandatory field for a kms",
            "kms.apiVersion: Invalid value: \"v3\": unsupported apiVersion apiVersion for KMS provider, only v1 and v2 are supported",
        ] {
            assert!(e.contains(want), "{want}\n{e}");
        }
        let two = "      - kms:\n          apiVersion: v2\n          name: p\n          endpoint: unix:///@a\n      - kms:\n          apiVersion: v2\n          name: p\n          endpoint: unix:///@a\n";
        let e = bad(two, false);
        assert!(
            e.contains("duplicate KMS provider name p, names must be unique"),
            "{e}"
        );
        // The API version defaults to v1, which is off by default.
        let e = bad(
            "      - kms:\n          name: p\n          endpoint: unix:///@a\n",
            false,
        );
        assert_eq!(
            e,
            "error while building transformers: KMSv1 is deprecated and will only receive security updates going forward. Use KMSv2 instead.  Set --feature-gates=KMSv1=true to use the deprecated KMSv1 feature."
        );
    }

    #[test]
    fn rejects_wrong_kind_empty_and_missing_file() {
        let e = load(b"apiVersion: v1\nkind: Pod\n").err().unwrap();
        assert!(e.contains("got unexpected config type"), "{e}");
        let e = load_encryption_config("/nonexistent/enc.yaml", false, "")
            .err()
            .unwrap();
        assert!(
            e.contains("error reading encryption provider configuration file"),
            "{e}"
        );
        let e = load(b"apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\n")
            .err()
            .unwrap();
        assert!(e.contains("at least one resources is required"), "{e}");
    }
}
