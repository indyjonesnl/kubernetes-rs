//! The Kubernetes CEL `regex` library: `string.find(re)`,
//! `string.findAll(re)` and `string.findAll(re, limit)`.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/regex.go`
//! (`regexLibraryDecls`, `find`, `findAll`), enabled by
//! `environment/base.go` (`library.Regex()`). Upstream compiles the pattern
//! with Go `regexp` (RE2); the Rust `regex` crate is RE2-class (no
//! backreferences or lookaround) once Go's ASCII-only Perl classes are
//! spelled out ([`translate`]), and an invalid pattern fails with
//! `Illegal regex: <Go syntax error>` as upstream
//! (`types.NewErr("Illegal regex: %v")`).
//!
//! Not ported: `FindRegexOptimization` / `FindAllRegexOptimization`
//! (`regex.go`, via `cel.OptimizeRegex`), which compile a constant pattern at
//! program creation so an invalid one fails then. The `cel` crate has no
//! program-creation hook; compiled patterns are cached instead.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

use cel::extractors::{Arguments, This};
use cel::{Context, ExecutionError, Value};
use regex::Regex;

type R = Result<Value, ExecutionError>;

/// Go's `\d`, `\w`, `\s` (`regexp/syntax/perl_groups.go`: `code1`, `code3`,
/// `code4`) as bracket-class members: ASCII only, whatever the Unicode mode.
const GO_DIGIT: &str = "0-9";
const GO_WORD: &str = "0-9A-Za-z_";
const GO_SPACE: &str = "\\t\\n\\x0C\\r ";

/// Rewrite a Go (RE2) pattern into the `regex` crate's syntax with the same
/// meaning. Go's Perl classes are ASCII-only (`\d` = `[0-9]`, `\w` =
/// `[0-9A-Za-z_]`, `\s` = `[\t\n\f\r ]`, `\b` an ASCII word boundary) while
/// the `regex` crate's are Unicode-aware, so they are spelled out; `\p{..}`
/// and `(?i)` keep Unicode semantics, as in Go. Also: `\Q..\E` is expanded
/// (the `regex` crate has none), and in a bracket class `[`, `&` and `~` are
/// literal in Go but set syntax in the `regex` crate. The pattern has been
/// checked by `go_regexp::compile` first, so it is well formed.
fn translate(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len() + 16);
    let cs: Vec<char> = pattern.chars().collect();
    let mut i = 0;
    let mut in_class = false;
    while i < cs.len() {
        let c = cs[i];
        if c == '\\' && i + 1 < cs.len() {
            let e = cs[i + 1];
            i += 2;
            if in_class {
                match e {
                    'd' => out.push_str(GO_DIGIT),
                    'w' => out.push_str(GO_WORD),
                    's' => out.push_str(GO_SPACE),
                    'D' => out.push_str(&format!("[^{GO_DIGIT}]")),
                    'W' => out.push_str(&format!("[^{GO_WORD}]")),
                    'S' => out.push_str(&format!("[^{GO_SPACE}]")),
                    _ => {
                        out.push('\\');
                        out.push(e);
                    }
                }
                continue;
            }
            match e {
                'd' => out.push_str(&format!("[{GO_DIGIT}]")),
                'w' => out.push_str(&format!("[{GO_WORD}]")),
                's' => out.push_str(&format!("[{GO_SPACE}]")),
                'D' => out.push_str(&format!("[^{GO_DIGIT}]")),
                'W' => out.push_str(&format!("[^{GO_WORD}]")),
                'S' => out.push_str(&format!("[^{GO_SPACE}]")),
                'b' => out.push_str("(?-u:\\b)"),
                'B' => out.push_str("(?-u:\\B)"),
                'Q' => {
                    // Literal text up to `\E` (or the end of the pattern).
                    while i < cs.len() {
                        if cs[i] == '\\' && cs.get(i + 1) == Some(&'E') {
                            i += 2;
                            break;
                        }
                        out.push_str(&regex::escape(&cs[i].to_string()));
                        i += 1;
                    }
                }
                _ => {
                    out.push('\\');
                    out.push(e);
                }
            }
            continue;
        }
        if in_class {
            match c {
                '[' if cs.get(i + 1) == Some(&':') => {
                    // `[:alpha:]`: copy through the closing `:]`.
                    let rest: String = cs[i..].iter().collect();
                    if let Some(end) = rest.find(":]") {
                        let n = rest[..end + 2].chars().count();
                        out.extend(&cs[i..i + n]);
                        i += n;
                        continue;
                    }
                    out.push_str("\\[");
                }
                '[' => out.push_str("\\["),
                '&' => out.push_str("\\&"),
                '~' => out.push_str("\\~"),
                ']' => {
                    in_class = false;
                    out.push(']');
                }
                _ => out.push(c),
            }
            i += 1;
            continue;
        }
        if c == '[' {
            in_class = true;
            out.push('[');
            i += 1;
            if cs.get(i) == Some(&'^') {
                out.push('^');
                i += 1;
            }
            // A leading `]` is a literal member.
            if cs.get(i) == Some(&']') {
                out.push_str("\\]");
                i += 1;
            }
            continue;
        }
        out.push(c);
        i += 1;
    }
    out
}

/// Bound on the compiled-pattern cache (upstream compiles a constant pattern
/// once per program; there is no per-program hook here, see [`compile`]).
const CACHE_MAX: usize = 256;

static CACHE: LazyLock<RwLock<HashMap<String, Regex>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// `regexp.Compile`: Go's syntax check first (its error text), then the
/// translated pattern. A pattern the `regex` crate cannot build (size limit)
/// is also `Illegal regex`.
fn compile(func: &str, pattern: &str) -> Result<Regex, ExecutionError> {
    if let Some(re) = CACHE.read().ok().and_then(|c| c.get(pattern).cloned()) {
        return Ok(re);
    }
    let illegal = |e: String| ExecutionError::function_error(func, format!("Illegal regex: {e}"));
    crate::validation::go_regexp::compile(pattern).map_err(|e| illegal(e.to_string()))?;
    let re = Regex::new(&translate(pattern)).map_err(|e| illegal(e.to_string()))?;
    if let Ok(mut c) = CACHE.write() {
        if c.len() >= CACHE_MAX {
            c.clear();
        }
        c.insert(pattern.to_string(), re.clone());
    }
    Ok(re)
}

/// `find`: the first match, `""` when there is none (`re.FindString`).
fn find(s: &str, pattern: &str) -> R {
    let re = compile("find", pattern)?;
    let m = re.find(s).map(|m| m.as_str()).unwrap_or("");
    Ok(Value::String(Arc::new(m.to_string())))
}

/// `re.FindAllString(s, n)` (`regexp.go` `allMatches`): `n < 0` means all,
/// `n == 0` none; an empty match right after the previous match is dropped
/// and the scan then advances one rune.
fn find_all_strings<'h>(re: &Regex, s: &'h str, n: i64) -> Vec<&'h str> {
    let n = if n < 0 { s.len() as u64 + 1 } else { n as u64 };
    let mut out = Vec::new();
    let (mut pos, mut prev_end) = (0usize, None::<usize>);
    while (out.len() as u64) < n && pos <= s.len() {
        let Some(m) = re.find_at(s, pos) else { break };
        let mut accept = true;
        if m.end() == pos {
            if Some(m.start()) == prev_end {
                accept = false;
            }
            pos += s[pos..].chars().next().map_or(1, char::len_utf8);
        } else {
            pos = m.end();
        }
        prev_end = Some(m.end());
        if accept {
            out.push(m.as_str());
        }
    }
    out
}

/// `findAll`: `re.FindAllString(s, n)`.
fn find_all(s: &str, pattern: &str, limit: i64) -> R {
    let re = compile("findAll", pattern)?;
    let out: Vec<Value> = find_all_strings(&re, s, limit)
        .into_iter()
        .map(|m| Value::String(Arc::new(m.to_string())))
        .collect();
    Ok(Value::List(Arc::new(out)))
}

/// Register the three overloads; the checker declares them in
/// `cel-checker/src/table.rs` `regex()`.
pub fn register(ctx: &mut Context<'_, '_>) {
    crate::cel_struct::add_function(
        ctx,
        "find",
        |This(s): This<Arc<String>>, re: Arc<String>| -> R { find(&s, &re) },
    );
    // One registration for both arities: cel 0.15 keeps a single function per
    // name, so `findAll(re)` and `findAll(re, n)` share this handler.
    crate::cel_struct::add_function(
        ctx,
        "findAll",
        |This(s): This<Arc<String>>, Arguments(args): Arguments| -> R {
            let bad = || ExecutionError::no_such_overload("findAll", Vec::new());
            let re = match args.first() {
                Some(Value::String(re)) => re.clone(),
                _ => return Err(bad()),
            };
            let limit = match args.get(1) {
                None => -1,
                Some(Value::Int(n)) => *n,
                Some(_) => return Err(bad()),
            };
            if args.len() > 2 {
                return Err(bad());
            }
            find_all(&s, &re, limit)
        },
    );
}
