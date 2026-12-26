//! `env[].valueFrom.fileKeyRef` (`EnvFiles`): the env file parser of
//! `pkg/kubelet/util/env/env_util.go`, and `securejoin.SecureJoin`
//! (`github.com/cyphar/filepath-securejoin`, `join.go`), which keeps the
//! referenced path inside its volume.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};

/// `bufio.MaxScanTokenSize`: the longest line, newline included, that
/// upstream's `bufio.Scanner` reads.
const MAX_SCAN_TOKEN_SIZE: usize = 64 * 1024;

/// `consts.MaxSymlinkLimit` of filepath-securejoin.
const MAX_SYMLINK_LIMIT: usize = 255;

/// `bufio.Scanner` with `ScanLines`: the next line without its `\n` or
/// `\r\n`, `None` at the end of the file.
fn scan(reader: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let read = reader
        .take(MAX_SCAN_TOKEN_SIZE as u64)
        .read_until(b'\n', &mut line)?;
    if read == 0 {
        return Ok(None);
    }
    if line.last() == Some(&b'\n') {
        line.pop();
    } else if read == MAX_SCAN_TOKEN_SIZE {
        return Err(io::Error::other("bufio.Scanner: token too long"));
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    Ok(Some(line))
}

fn trim_left(s: &[u8]) -> &[u8] {
    let start = s.iter().position(|&b| b != b' ' && b != b'\t');
    &s[start.unwrap_or(s.len())..]
}

/// `ParseEnv` (env_util.go:39-133): the value of `key`, empty when the file
/// does not set it. Values are `VAR='value'`, literal, and may span lines.
pub fn parse_env(path: &Path, key: &str) -> Result<Vec<u8>, String> {
    let shown = path.display();
    let file = File::open(path)
        .map_err(|e| format!("failed to open environment variable file \"{shown}\": {e}"))?;
    let read_error = |e| format!("error reading environment variable file \"{shown}\": {e}");
    let mut reader = BufReader::new(file);
    let invalid = |line: usize, why: &str| {
        Err(format!(
            "invalid environment variable format at line {line}: {why}"
        ))
    };

    let mut line_num = 0;
    while let Some(line) = scan(&mut reader).map_err(read_error)? {
        line_num += 1;
        let line = trim_left(&line);
        if line.is_empty() || line.starts_with(b"#") {
            continue;
        }
        let Some(eq) = line.iter().position(|&b| b == b'=') else {
            return invalid(line_num, "missing '='");
        };
        let name = &line[..eq];
        if name.iter().all(|&b| b == b' ' || b == b'\t') {
            return invalid(line_num, "empty variable name");
        }
        if name.ends_with(b" ") || name.ends_with(b"\t") {
            return invalid(line_num, "whitespace before '=' is not allowed");
        }
        let value = &line[eq + 1..];
        // As in a shell, `KEY= 'value'` assigns the empty string.
        if trim_left(value).len() != value.len() {
            if name == key.as_bytes() {
                return Ok(Vec::new());
            }
            continue;
        }
        let Some(quoted) = value.strip_prefix(b"'") else {
            return invalid(line_num, "value must be enclosed in single quotes");
        };

        let start_line = line_num;
        let mut parsed = Vec::new();
        let mut rest = quoted.to_vec();
        loop {
            if let Some(closing) = rest.iter().position(|&b| b == b'\'') {
                parsed.extend_from_slice(&rest[..closing]);
                let after = trim_left(&rest[closing + 1..]);
                if !after.is_empty() && !after.starts_with(b"#") {
                    return invalid(line_num, "unexpected content after closing quote");
                }
                if name == key.as_bytes() {
                    return Ok(parsed);
                }
                break;
            }
            parsed.extend_from_slice(&rest);
            parsed.push(b'\n');
            // A scanner error ends `Scan` too, so it reads as unclosed.
            let Ok(Some(next)) = scan(&mut reader) else {
                return Err(format!(
                    "invalid environment variable format starting at line {start_line}: unclosed single quote"
                ));
            };
            line_num += 1;
            rest = next;
        }
    }
    Ok(Vec::new())
}

fn components(path: &[u8]) -> impl DoubleEndedIterator<Item = OsString> + '_ {
    path.split(|&b| b == b'/')
        .map(|part| OsString::from_vec(part.to_vec()))
}

/// `securejoin.SecureJoin` (join.go `SecureJoinVFS`): `unsafe_path` below
/// `root`, with every symlink and `..` resolved as if `root` were `/`.
/// Components that do not exist are kept as written.
pub fn secure_join(root: &Path, unsafe_path: &str) -> io::Result<PathBuf> {
    let mut current: Vec<OsString> = Vec::new();
    let mut remaining: VecDeque<OsString> = components(unsafe_path.as_bytes()).collect();
    let mut links_walked = 0;
    while let Some(part) = remaining.pop_front() {
        match part.as_bytes() {
            b"" | b"." => continue,
            b".." => {
                current.pop();
                continue;
            }
            _ => {}
        }
        let mut full = root.to_path_buf();
        full.extend(&current);
        full.push(&part);
        match std::fs::symlink_metadata(&full) {
            Ok(meta) if meta.file_type().is_symlink() => {}
            Ok(_) => {
                current.push(part);
                continue;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                current.push(part);
                continue;
            }
            Err(e) => return Err(e),
        }
        links_walked += 1;
        if links_walked > MAX_SYMLINK_LIMIT {
            return Err(io::Error::from_raw_os_error(libc::ELOOP));
        }
        let dest = std::fs::read_link(&full)?;
        // Absolute symlinks reset any work already done.
        if dest.is_absolute() {
            current.clear();
        }
        for part in components(dest.as_os_str().as_bytes()).rev() {
            remaining.push_front(part);
        }
    }
    let mut joined = root.to_path_buf();
    joined.extend(&current);
    Ok(joined)
}
