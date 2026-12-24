//! `pkg/util/parsers/parsers.go` `ParseImageName` over
//! `github.com/distribution/reference` (`normalize.go`, `reference.go`,
//! `regexp.go`) and `github.com/opencontainers/go-digest` (`digest.go`,
//! `algorithm.go`). Shared by the kubelet (pull policy, image manager) and
//! the api-server (`SetDefaults_Container` image pull policy). Checked against
//! the Go code by `conformance/oracle/imagename/`.

use once_cell::sync::Lazy;
use regex::Regex;

/// What `parsers.ParseImageName` returns.
#[derive(Debug)]
pub struct ParsedImage {
    pub repo: String,
    pub tag: String,
    pub digest: String,
}

// regexp.go. Go's `\w` is ASCII, spelled out here.
const DOMAIN_NAME_COMPONENT: &str = r"(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9])";
const PATH_COMPONENT: &str = r"[a-z0-9]+(?:(?:[._]|__|[-]+)[a-z0-9]+)*";
const TAG: &str = r"[0-9A-Za-z_][0-9A-Za-z_.-]{0,127}";
const DIGEST: &str = r"[A-Za-z][A-Za-z0-9]*(?:[-_+.][A-Za-z][A-Za-z0-9]*)*[:][[:xdigit:]]{32,}";

fn domain_and_port() -> String {
    let domain_name = format!(r"{DOMAIN_NAME_COMPONENT}(?:\.{DOMAIN_NAME_COMPONENT})*");
    format!(r"(?:{domain_name}|\[(?:[a-fA-F0-9:]+)\])(?::[0-9]+)?")
}

fn remote_name() -> String {
    format!("{PATH_COMPONENT}(?:/{PATH_COMPONENT})*")
}

fn compile(pattern: String) -> Regex {
    Regex::new(&pattern).expect("a constant pattern")
}

static REFERENCE: Lazy<Regex> = Lazy::new(|| {
    let name = format!("(?:{}/)?{}", domain_and_port(), remote_name());
    compile(format!("^({name})(?::({TAG}))?(?:@({DIGEST}))?$"))
});
static ANCHORED_NAME: Lazy<Regex> = Lazy::new(|| {
    compile(format!(
        "^(?:({})/)?({})$",
        domain_and_port(),
        remote_name()
    ))
});
static IDENTIFIER: Lazy<Regex> = Lazy::new(|| compile("^([a-f0-9]{64})$".to_string()));
/// go-digest `DigestRegexpAnchored`.
static GO_DIGEST: Lazy<Regex> =
    Lazy::new(|| compile("^[a-z0-9]+(?:[.+_-][a-z0-9]+)*:[a-zA-Z0-9=_-]+$".to_string()));

/// `RepositoryNameTotalLengthMax` (reference.go).
const NAME_TOTAL_LENGTH_MAX: usize = 255;

/// `splitDockerDomain` (normalize.go).
fn split_docker_domain(name: &str) -> (&str, String) {
    const DEFAULT_DOMAIN: &str = "docker.io";
    const OFFICIAL_REPO_PREFIX: &str = "library/";
    let Some((maybe_domain, maybe_remote)) = name.split_once('/') else {
        return (DEFAULT_DOMAIN, format!("{OFFICIAL_REPO_PREFIX}{name}"));
    };
    let (domain, mut remote) = match maybe_domain {
        "localhost" => (maybe_domain, maybe_remote.to_string()),
        "index.docker.io" => (DEFAULT_DOMAIN, maybe_remote.to_string()),
        d if d.contains(['.', ':']) || d.to_lowercase() != d => (d, maybe_remote.to_string()),
        _ => (DEFAULT_DOMAIN, name.to_string()),
    };
    if domain == DEFAULT_DOMAIN && !remote.contains('/') {
        remote = format!("{OFFICIAL_REPO_PREFIX}{remote}");
    }
    (domain, remote)
}

/// `Digest.Validate` (go-digest digest.go) and `Algorithm.Validate`
/// (algorithm.go), with sha256, sha384 and sha512 available.
fn validate_digest(digest: &str) -> Result<(), &'static str> {
    const INVALID_FORMAT: &str = "invalid checksum digest format";
    let Some((algorithm, encoded)) = digest
        .split_once(':')
        .filter(|(a, e)| !a.is_empty() && !e.is_empty())
    else {
        return Err(INVALID_FORMAT);
    };
    let size = match algorithm {
        "sha256" => 32,
        "sha384" => 48,
        "sha512" => 64,
        _ if !GO_DIGEST.is_match(digest) => return Err(INVALID_FORMAT),
        _ => return Err("unsupported digest algorithm"),
    };
    if encoded.len() != size * 2 {
        return Err("invalid checksum digest length");
    }
    if !encoded
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(INVALID_FORMAT);
    }
    Ok(())
}

/// `ParseNormalizedNamed` (normalize.go) and the `Parse` (reference.go) it
/// ends in.
fn parse_normalized_named(image: &str) -> Result<ParsedImage, String> {
    if IDENTIFIER.is_match(image) {
        return Err(format!(
            "invalid repository name ({image}), cannot specify 64-byte hexadecimal strings"
        ));
    }
    let (domain, remainder) = split_docker_domain(image);
    let remote = remainder.split(':').next().unwrap_or_default();
    if remote.to_lowercase() != remote {
        return Err(format!(
            "invalid reference format: repository name ({remote}) must be lowercase"
        ));
    }
    let full = format!("{domain}/{remainder}");
    let Some(matches) = REFERENCE.captures(&full) else {
        return Err(if REFERENCE.is_match(&full.to_lowercase()) {
            "repository name must be lowercase".to_string()
        } else {
            "invalid reference format".to_string()
        });
    };
    let name = &matches[1];
    let path = ANCHORED_NAME
        .captures(name)
        .and_then(|m| m.get(2))
        .map_or(name, |m| m.as_str());
    if path.len() > NAME_TOTAL_LENGTH_MAX {
        return Err(format!(
            "repository name must not be more than {NAME_TOTAL_LENGTH_MAX} characters"
        ));
    }
    let digest = matches.get(3).map_or("", |m| m.as_str());
    if !digest.is_empty() {
        validate_digest(digest)?;
    }
    Ok(ParsedImage {
        repo: name.to_string(),
        tag: matches.get(2).map_or("", |m| m.as_str()).to_string(),
        digest: digest.to_string(),
    })
}

/// `ParseImageName` (pkg/util/parsers/parsers.go): with neither a tag nor a
/// digest the tag is `latest`.
pub fn parse_image_name(image: &str) -> Result<ParsedImage, String> {
    let mut parsed = parse_normalized_named(image)
        .map_err(|e| format!("couldn't parse image name {image:?}: {e}"))?;
    if parsed.tag.is_empty() && parsed.digest.is_empty() {
        parsed.tag = "latest".to_string();
    }
    Ok(parsed)
}
