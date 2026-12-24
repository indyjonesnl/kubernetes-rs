//! `kubectl version`, ported from `kubectl/pkg/cmd/version` (release-1.35),
//! and `discovery.MatchesServerVersion` for `--match-server-version`.

use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::compatibility::{base_version_get, parse_semantic, VersionInfo};
use serde::Serialize;

/// `kustomizeVersion` (version.go:41).
const KUSTOMIZE_VERSION: &str = "v5.7.1";

/// `supportedMinorVersionSkew` (skew_warning.go:30).
const SUPPORTED_MINOR_VERSION_SKEW: u32 = 1;

/// `Version` (version.go:44-49).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Version {
    client_version: VersionInfo,
    kustomize_version: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_version: Option<VersionInfo>,
}

/// `getVersionSkewWarning` (skew_warning.go:35-58).
pub fn skew_warning(client: &VersionInfo, server: &VersionInfo) -> Result<Option<String>> {
    let c =
        parse_semantic(&client.git_version).map_err(|e| anyhow!("client version error: {e}"))?;
    let s =
        parse_semantic(&server.git_version).map_err(|e| anyhow!("server version error: {e}"))?;
    if c.major() == s.major() && c.minor().abs_diff(s.minor()) <= SUPPORTED_MINOR_VERSION_SKEW {
        return Ok(None);
    }
    Ok(Some(format!(
        "version difference between client ({}.{}) and server ({}.{}) exceeds the supported minor version skew of +/-{SUPPORTED_MINOR_VERSION_SKEW}",
        c.major(), c.minor(), s.major(), s.minor()
    )))
}

async fn server_version(client: &ApiClient) -> Result<VersionInfo> {
    client.get("/version").await.map_err(|e| match e {
        GetError::NotFound(_) => anyhow!("the server could not find the requested resource"),
        GetError::Other(e) => e,
    })
}

/// Go's `%#v` of a `version.Info`, as `MatchesServerVersion` prints it: the
/// fields in declaration order (apimachinery/pkg/version/types.go).
fn go_syntax(info: &VersionInfo) -> String {
    let fields = [
        ("Major", &info.major),
        ("Minor", &info.minor),
        ("EmulationMajor", &info.emulation_major),
        ("EmulationMinor", &info.emulation_minor),
        ("MinCompatibilityMajor", &info.min_compatibility_major),
        ("MinCompatibilityMinor", &info.min_compatibility_minor),
        ("GitVersion", &info.git_version),
        ("GitCommit", &info.git_commit),
        ("GitTreeState", &info.git_tree_state),
        ("BuildDate", &info.build_date),
        ("GoVersion", &info.go_version),
        ("Compiler", &info.compiler),
        ("Platform", &info.platform),
    ];
    let fields: Vec<String> = fields
        .iter()
        .map(|(name, value)| format!("{name}:{value:?}"))
        .collect();
    format!("version.Info{{{}}}", fields.join(", "))
}

/// `MatchesServerVersion` (client-go discovery/helper.go:52-66).
pub async fn matches_server_version(client: &ApiClient) -> Result<()> {
    let ours = base_version_get();
    let theirs = server_version(client)
        .await
        .map_err(|e| anyhow!("couldn't read version from server: {e}"))?;
    if ours.git_version != theirs.git_version
        || ours.git_commit != theirs.git_commit
        || ours.git_tree_state != theirs.git_tree_state
    {
        bail!(
            "server version (&{}) differs from client version ({})",
            go_syntax(&theirs),
            go_syntax(&ours)
        );
    }
    Ok(())
}

/// `Options.Validate` and `Options.Run` (version.go:114-192).
pub async fn execute(
    client: &ApiClient,
    client_only: bool,
    output: Option<&str>,
    warnings_as_errors: bool,
) -> Result<()> {
    let output = output.unwrap_or_default();
    if !matches!(output, "" | "yaml" | "json") {
        bail!("--output must be 'yaml' or 'json'");
    }
    let mut info = Version {
        client_version: base_version_get(),
        kustomize_version: KUSTOMIZE_VERSION,
        server_version: None,
    };
    // A server error is returned only after the client version is printed.
    let mut server_error = None;
    if !client_only {
        match server_version(client).await {
            Ok(v) => info.server_version = Some(v),
            Err(e) => server_error = Some(e),
        }
    }

    match output {
        "json" => println!("{}", serde_json::to_string_pretty(&info)?),
        // `sigs.k8s.io/yaml` goes through JSON, which sorts the keys.
        "yaml" => println!("{}", serde_yaml::to_string(&serde_json::to_value(&info)?)?),
        _ => {
            println!("Client Version: {}", info.client_version.git_version);
            println!("Kustomize Version: {}", info.kustomize_version);
            if let Some(server) = &info.server_version {
                println!("Server Version: {}", server.git_version);
            }
        }
    }

    if let Some(server) = &info.server_version {
        if let Some(warning) = skew_warning(&info.client_version, server)? {
            if warnings_as_errors {
                bail!(warning);
            }
            eprintln!("Warning: {warning}");
        }
    }
    server_error.map_or(Ok(()), Err)
}
