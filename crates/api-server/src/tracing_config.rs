//! `--tracing-config-file`: load and validate the apiserver tracing
//! configuration.
//!
//! Ported from:
//! * `staging/src/k8s.io/apiserver/pkg/server/options/tracing.go`
//!   (`TracingOptions.Validate`, `ApplyTo`, `ReadTracingConfiguration`)
//! * `staging/src/k8s.io/component-base/tracing/api/v1/config.go`
//!   (`ValidateTracingConfiguration`, `validateSamplingRate`, `validateEndpoint`)
//! * `staging/src/k8s.io/apiserver/pkg/apis/apiserver/v1beta1/types.go`
//!   (`TracingConfiguration`, `apiserver.config.k8s.io`)
//!
//! Slice 1 of the tracing gap: the file is read, strictly decoded and
//! validated, and a bad file fails startup exactly as upstream's `ApplyTo`
//! does. Exporting spans over OTLP (`tracing.NewProvider`, the loopback client
//! wrapper, the request/etcd/webhook spans) is not part of this slice.
//! `APIServerTracing` is GA and locked on at 1.35 (kube_features.go:320), so
//! `ApplyTo`'s "feature is not enabled" check cannot fail and is omitted.

use serde::Deserialize;

const MAX_SAMPLING_RATE_PER_MILLION: i32 = 1_000_000;

/// `apiserver.TracingConfiguration` (TypeMeta inline + component-base
/// `TracingConfiguration` inline). Unknown fields are an error:
/// `serializer.EnableStrict`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TracingConfiguration {
    pub api_version: Option<String>,
    pub kind: Option<String>,
    /// Collector endpoint; unset means the OTLP gRPC default `localhost:4317`.
    pub endpoint: Option<String>,
    /// Samples per million spans; unset means respect the parent's sampling.
    pub sampling_rate_per_million: Option<i32>,
}

/// `ReadTracingConfiguration` (tracing.go:150): decode json/yaml into the
/// versioned type. Only the `apiserver.config.k8s.io` `v1alpha1`/`v1beta1`
/// `TracingConfiguration` kind is registered, so any other apiVersion/kind is
/// a decode error.
pub fn read_tracing_configuration(path: &str) -> Result<TracingConfiguration, String> {
    if path.is_empty() {
        return Err("tracing config file was empty".to_string());
    }
    let data = std::fs::read_to_string(path)
        .map_err(|e| format!("unable to read tracing configuration from {path:?}: {e}"))?;
    parse_tracing_configuration(&data)
}

pub fn parse_tracing_configuration(data: &str) -> Result<TracingConfiguration, String> {
    let cfg: TracingConfiguration = serde_yaml::from_str(data)
        .map_err(|e| format!("unable to decode tracing configuration data: {e}"))?;
    match (cfg.api_version.as_deref(), cfg.kind.as_deref()) {
        (
            Some("apiserver.config.k8s.io/v1beta1" | "apiserver.config.k8s.io/v1alpha1"),
            Some("TracingConfiguration"),
        ) => Ok(cfg),
        (v, k) => Err(format!(
            "unable to decode tracing configuration data: no kind {:?} is registered for version {:?}",
            k.unwrap_or(""),
            v.unwrap_or("")
        )),
    }
}

/// `ValidateTracingConfiguration` (config.go:33). Each error reads like
/// `field.Invalid`: `<path>: Invalid value: <value>: <detail>`.
pub fn validate_tracing_configuration(cfg: &TracingConfiguration) -> Vec<String> {
    let mut errs = Vec::new();
    if let Some(rate) = cfg.sampling_rate_per_million {
        errs.extend(validate_sampling_rate(rate, "samplingRatePerMillion"));
    }
    if let Some(endpoint) = &cfg.endpoint {
        errs.extend(validate_endpoint(endpoint, "endpoint"));
    }
    errs
}

/// `validateSamplingRate` (config.go:48).
fn validate_sampling_rate(rate: i32, path: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if rate < 0 {
        errs.push(format!(
            "{path}: Invalid value: {rate}: sampling rate must be positive"
        ));
    }
    if rate > MAX_SAMPLING_RATE_PER_MILLION {
        errs.push(format!(
            "{path}: Invalid value: {rate}: sampling rate per million must be less than or equal to one million"
        ));
    }
    errs
}

/// `validateEndpoint` (config.go:65): a bare endpoint is a `dns://` target;
/// only the `dns`, `unix` and `unix-abstract` gRPC naming schemes are valid.
fn validate_endpoint(endpoint: &str, path: &str) -> Vec<String> {
    let endpoint = if endpoint.contains("//") {
        endpoint.to_string()
    } else {
        format!("dns://{endpoint}")
    };
    let url = match url::Url::parse(&endpoint) {
        Ok(u) => u,
        Err(e) => return vec![format!("{path}: Invalid value: {endpoint:?}: {e}")],
    };
    match url.scheme() {
        "dns" | "unix" | "unix-abstract" => Vec::new(),
        other => vec![format!(
            "{path}: Invalid value: {endpoint:?}: unsupported scheme: {other}.  Options are none, dns, unix, or unix-abstract.  See https://github.com/grpc/grpc/blob/master/doc/naming.md"
        )],
    }
}

/// `TracingOptions.Validate` (tracing.go:136): the file must exist.
pub fn validate_tracing_config_file(path: &str) -> Result<(), String> {
    if path.is_empty() {
        return Ok(());
    }
    match std::fs::metadata(path) {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err(format!("tracing-config-file {path} does not exist"))
        }
        Err(e) => Err(format!(
            "error checking if tracing-config-file {path} exists: {e}"
        )),
    }
}

/// `TracingOptions.ApplyTo` without the exporter (see the module docs): read,
/// validate, and fail startup on an invalid file.
pub fn load_tracing_config(path: &str) -> Result<TracingConfiguration, String> {
    let cfg = read_tracing_configuration(path)
        .map_err(|e| format!("failed to read tracing config: {e}"))?;
    let errs = validate_tracing_configuration(&cfg);
    if !errs.is_empty() {
        return Err(format!(
            "failed to validate tracing configuration: {}",
            if errs.len() == 1 {
                errs[0].clone()
            } else {
                format!("[{}]", errs.join(", "))
            }
        ));
    }
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(endpoint: Option<&str>, rate: Option<i32>) -> TracingConfiguration {
        TracingConfiguration {
            endpoint: endpoint.map(str::to_string),
            sampling_rate_per_million: rate,
            ..Default::default()
        }
    }

    /// `TestValidateTracingConfiguration` (component-base config_test.go:25).
    #[test]
    fn validate_tracing_configuration_cases() {
        let cases = [
            ("sampling-rate-valid", cfg(None, Some(12378)), false),
            ("sampling-rate-negative", cfg(None, Some(-1)), true),
            ("sampling-rate-too-high", cfg(None, Some(1_000_001)), true),
            ("default Endpoint", cfg(Some("localhost:4317"), None), false),
            (
                "dns Endpoint",
                cfg(Some("dns://google.com:4317"), None),
                false,
            ),
            (
                "unix Endpoint",
                cfg(Some("unix://path/to/socket"), None),
                false,
            ),
            (
                "invalid Endpoint",
                cfg(Some("http://localhost:4317"), None),
                true,
            ),
            (
                "invalid url",
                cfg(Some("dn%2s://localhost:4317"), None),
                true,
            ),
        ];
        for (name, c, want_err) in cases {
            assert_eq!(
                !validate_tracing_configuration(&c).is_empty(),
                want_err,
                "{name}"
            );
        }
    }

    #[test]
    fn parses_v1beta1_and_rejects_unknown_fields_and_kinds() {
        let ok = "apiVersion: apiserver.config.k8s.io/v1beta1\nkind: TracingConfiguration\nendpoint: localhost:4317\nsamplingRatePerMillion: 100\n";
        let c = parse_tracing_configuration(ok).unwrap();
        assert_eq!(c.endpoint.as_deref(), Some("localhost:4317"));
        assert_eq!(c.sampling_rate_per_million, Some(100));

        let unknown = format!("{ok}bogus: 1\n");
        assert!(parse_tracing_configuration(&unknown).is_err());
        let wrong_kind = "apiVersion: apiserver.config.k8s.io/v1beta1\nkind: Other\n";
        assert!(parse_tracing_configuration(wrong_kind).is_err());
    }

    #[test]
    fn load_reports_validation_errors_like_apply_to() {
        let dir = std::env::temp_dir().join(format!("tracing-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.yaml");
        std::fs::write(
            &p,
            "apiVersion: apiserver.config.k8s.io/v1beta1\nkind: TracingConfiguration\nsamplingRatePerMillion: 2000000\n",
        )
        .unwrap();
        let e = load_tracing_config(p.to_str().unwrap()).unwrap_err();
        assert!(
            e.starts_with("failed to validate tracing configuration: samplingRatePerMillion"),
            "{e}"
        );
        assert!(validate_tracing_config_file("/nonexistent/x.yaml").is_err());
        assert!(validate_tracing_config_file("").is_ok());
        std::fs::remove_dir_all(dir).ok();
    }
}
