//! `pkg/util/parsers/parsers.go` `ParseImageName`: the tag/digest facts of an
//! image reference. Shared by the kubelet (pull policy, image manager) and the
//! api-server (`SetDefaults_Container` image pull policy).

/// The tag/digest facts `parsers.ParseImageName` reports.
pub struct ParsedImage {
    pub tag: String,
    pub digest: String,
}

fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// `[a-z0-9]+(?:(?:[._]|__|[-]+)[a-z0-9]+)*` (`distribution/reference`
/// `pathComponentRegexp`).
fn valid_path_component(s: &str) -> bool {
    let lower = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    let b: Vec<char> = s.chars().collect();
    if b.is_empty() || !lower(b[0]) || !lower(*b.last().unwrap()) {
        return false;
    }
    let mut i = 0;
    while i < b.len() {
        if lower(b[i]) {
            i += 1;
            continue;
        }
        // A separator run: `.`, `_`, `__` or `-+`, always between alnum runs.
        let start = i;
        while i < b.len() && !lower(b[i]) {
            i += 1;
        }
        let sep: String = b[start..i].iter().collect();
        let ok = sep == "." || sep == "_" || sep == "__" || sep.chars().all(|c| c == '-');
        if !ok {
            return false;
        }
    }
    true
}

/// `domainNameComponent(\.domainNameComponent)*(:[0-9]+)?` with
/// `[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9]` components; an IPv6
/// `[..]` host is hex digits and colons only.
fn valid_domain(s: &str) -> bool {
    let host = match s.rsplit_once(':') {
        Some((h, port)) if !s.ends_with(']') => {
            if port.is_empty() || !port.chars().all(|c| c.is_ascii_digit()) {
                return false;
            }
            h
        }
        _ => s,
    };
    if host.starts_with('[') && host.ends_with(']') {
        // `ipv6address = \[(?:[a-fA-F0-9:]+)\]` (distribution/reference
        // regexp.go:91).
        let inner = &host[1..host.len() - 1];
        return !inner.is_empty() && inner.chars().all(|c| c.is_ascii_hexdigit() || c == ':');
    }
    !host.is_empty()
        && host.split('.').all(|c| {
            !c.is_empty()
                && c.chars().all(|x| x.is_ascii_alphanumeric() || x == '-')
                && !c.starts_with('-')
                && !c.ends_with('-')
        })
}

/// `reference.ParseNormalizedNamed` grammar, reduced to the facts
/// `ParseImageName` returns (`pkg/util/parsers/parsers.go:31-52`).
pub fn parse_image_name(image: &str) -> Result<ParsedImage, String> {
    let invalid = || format!("couldn't parse image name {image:?}: invalid reference format");
    if image.is_empty() {
        return Err(invalid());
    }
    let (rest, digest) = match image.split_once('@') {
        Some((r, d)) => (r, d),
        None => (image, ""),
    };
    if !digest.is_empty() {
        let (algo, hex) = digest.split_once(':').ok_or_else(invalid)?;
        // `digestPat` (reference/regexp.go:81) then `digest.Parse` ->
        // `Digest.Validate` (go-digest digest.go:103-117): only sha256,
        // sha384 and sha512 are available, each with lower-case hex of
        // exactly `Size()*2` characters.
        let algo_ok = !algo.is_empty()
            && algo.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
            && algo
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_+.".contains(c));
        let want_len = match algo {
            "sha256" => Some(64),
            "sha384" => Some(96),
            "sha512" => Some(128),
            _ => None,
        };
        let hex_ok = want_len.is_some_and(|n| {
            hex.len() == n && hex.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'))
        });
        if !algo_ok || !hex_ok {
            return Err(invalid());
        }
    } else if image.contains('@') {
        return Err(invalid());
    }
    let last_slash = rest.rfind('/').map_or(0, |i| i + 1);
    let (name, tag) = match rest[last_slash..].rfind(':') {
        Some(i) => (&rest[..last_slash + i], &rest[last_slash + i + 1..]),
        None => (rest, ""),
    };
    if rest[last_slash..].contains(':') {
        let tag_ok = !tag.is_empty()
            && tag.len() <= 128
            && tag.chars().next().is_some_and(is_word)
            && tag.chars().all(|c| is_word(c) || c == '.' || c == '-');
        if !tag_ok {
            return Err(invalid());
        }
    }
    if name.is_empty() {
        return Err(invalid());
    }
    // `splitDockerDomain`: the first component is a domain only when it looks
    // like one.
    let remainder = match name.split_once('/') {
        Some((d, r)) if d.contains(['.', ':']) || d == "localhost" || d.to_lowercase() != d => {
            if !valid_domain(d) {
                return Err(invalid());
            }
            r
        }
        _ => name,
    };
    // `NameTotalLengthMax` is 255 on the normalised name.
    if name.len() > 255 || !remainder.split('/').all(valid_path_component) {
        return Err(invalid());
    }
    let tagged = rest[last_slash..].contains(':');
    let tag = if tagged {
        tag.to_string()
    } else if digest.is_empty() {
        "latest".to_string()
    } else {
        String::new()
    };
    Ok(ParsedImage {
        tag,
        digest: digest.to_string(),
    })
}
