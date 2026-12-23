//! Go's `filepath.Match` and `filepath.Glob` (path/filepath/match.go), Unix
//! flavour. `-f` patterns (builder.go) and `kubectl cp` sources (cp.go) use
//! them, and their syntax (backslash escapes, `[^...]`, no `**`) is not that
//! of the common Rust glob crates.

use std::fs;

use crate::commands::cp::go_clean;

/// `filepath.ErrBadPattern`.
#[derive(Debug, PartialEq, Eq)]
pub struct BadPattern;

impl std::fmt::Display for BadPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("syntax error in pattern")
    }
}

impl std::error::Error for BadPattern {}

/// `filepath.Match`: whether the whole of `name` matches `pattern`.
pub fn matches(mut pattern: &str, mut name: &str) -> Result<bool, BadPattern> {
    'pattern: while !pattern.is_empty() {
        let (star, chunk, rest) = scan_chunk(pattern);
        pattern = rest;
        if star && chunk.is_empty() {
            // A trailing * matches the rest of the string unless it has a /.
            return Ok(!name.contains('/'));
        }
        // Look for a match at the current position. The last chunk must
        // exhaust the name.
        if let Some(t) = match_chunk(chunk, name)? {
            if t.is_empty() || !pattern.is_empty() {
                name = t;
                continue;
            }
        }
        if star {
            // Look for a match skipping characters, but not a /.
            for (i, c) in name.char_indices() {
                if c == '/' {
                    break;
                }
                if let Some(t) = match_chunk(chunk, &name[i + c.len_utf8()..])? {
                    if pattern.is_empty() && !t.is_empty() {
                        continue;
                    }
                    name = t;
                    continue 'pattern;
                }
            }
        }
        return Ok(false);
    }
    Ok(name.is_empty())
}

/// `scanChunk`: the next non-star segment, possibly preceded by a star.
fn scan_chunk(pattern: &str) -> (bool, &str, &str) {
    let trimmed = pattern.trim_start_matches('*');
    let star = trimmed.len() < pattern.len();
    let bytes = trimmed.as_bytes();
    let mut in_range = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            // A trailing backslash is reported by `match_chunk`.
            b'\\' if i + 1 < bytes.len() => i += 1,
            b'[' => in_range = true,
            b']' => in_range = false,
            b'*' if !in_range => break,
            _ => {}
        }
        i += 1;
    }
    (star, &trimmed[..i], &trimmed[i..])
}

/// `matchChunk`: the rest of `s` if `chunk` (literals, classes and `?`)
/// matches its start. The chunk is checked for syntax even after a mismatch.
fn match_chunk<'s>(mut chunk: &str, mut s: &'s str) -> Result<Option<&'s str>, BadPattern> {
    let mut failed = false;
    while let Some(first) = chunk.chars().next() {
        failed |= s.is_empty();
        match first {
            '[' => {
                let mut r = None;
                if !failed {
                    let mut chars = s.chars();
                    r = chars.next();
                    s = chars.as_str();
                }
                chunk = &chunk[1..];
                let negated = chunk.starts_with('^');
                if negated {
                    chunk = &chunk[1..];
                }
                let mut matched = false;
                let mut ranges = 0;
                loop {
                    if ranges > 0 {
                        if let Some(rest) = chunk.strip_prefix(']') {
                            chunk = rest;
                            break;
                        }
                    }
                    let lo = get_esc(&mut chunk)?;
                    let mut hi = lo;
                    if let Some(rest) = chunk.strip_prefix('-') {
                        chunk = rest;
                        hi = get_esc(&mut chunk)?;
                    }
                    matched |= r.is_some_and(|r| lo <= r && r <= hi);
                    ranges += 1;
                }
                failed |= matched == negated;
            }
            '?' => {
                if !failed {
                    let mut chars = s.chars();
                    failed = chars.next() == Some('/');
                    s = chars.as_str();
                }
                chunk = &chunk[1..];
            }
            _ => {
                if first == '\\' {
                    chunk = &chunk[1..];
                }
                let literal = chunk.chars().next().ok_or(BadPattern)?;
                if !failed {
                    let mut chars = s.chars();
                    failed = chars.next() != Some(literal);
                    s = chars.as_str();
                }
                chunk = &chunk[literal.len_utf8()..];
            }
        }
    }
    Ok((!failed).then_some(s))
}

/// `getEsc`: a possibly escaped character of a class, which must not end the
/// chunk.
fn get_esc(chunk: &mut &str) -> Result<char, BadPattern> {
    if chunk.is_empty() || chunk.starts_with(['-', ']']) {
        return Err(BadPattern);
    }
    if let Some(rest) = chunk.strip_prefix('\\') {
        *chunk = rest;
    }
    let mut chars = chunk.chars();
    let r = chars.next().ok_or(BadPattern)?;
    *chunk = chars.as_str();
    if chunk.is_empty() {
        return Err(BadPattern);
    }
    Ok(r)
}

fn has_meta(path: &str) -> bool {
    path.contains(['*', '?', '[', '\\'])
}

/// `filepath.Glob`: the files matching `pattern`, in lexical order per
/// directory. File system errors are ignored.
///
/// `globWithLimit` recurses on the directory part and Go's stacks grow; here
/// the parts are collected in a loop, under the same bound.
pub fn glob(pattern: &str) -> Result<Vec<String>, BadPattern> {
    const PATH_SEPARATORS_LIMIT: usize = 10000;
    matches(pattern, "")?;
    if !has_meta(pattern) {
        let exists = fs::symlink_metadata(pattern).is_ok();
        return Ok(exists.then(|| pattern.to_string()).into_iter().collect());
    }

    let mut files = Vec::new();
    let mut current = pattern;
    let root = loop {
        if files.len() == PATH_SEPARATORS_LIMIT {
            return Err(BadPattern);
        }
        matches(current, "")?;
        // `filepath.Split` and `cleanGlobPath`.
        let split = current.rfind('/').map_or(0, |i| i + 1);
        let (dir, file) = current.split_at(split);
        let dir = match dir {
            "" => ".",
            "/" => "/",
            dir => &dir[..dir.len() - 1],
        };
        files.push(file);
        if !has_meta(dir) {
            break dir;
        }
        if dir == current {
            return Err(BadPattern);
        }
        current = dir;
    };

    let mut found = vec![root.to_string()];
    for file in files.into_iter().rev() {
        found = glob_dirs(&found, file)?;
    }
    Ok(found)
}

/// `glob`: the entries of each of `dirs` that match `pattern`.
fn glob_dirs(dirs: &[String], pattern: &str) -> Result<Vec<String>, BadPattern> {
    let mut found = Vec::new();
    for dir in dirs {
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        let mut names: Vec<String> = entries
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        for name in names {
            if matches(pattern, &name)? {
                found.push(go_clean(&format!("{dir}/{name}")));
            }
        }
    }
    Ok(found)
}
