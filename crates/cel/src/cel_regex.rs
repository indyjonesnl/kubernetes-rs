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
//! Unicode data: Go's tables are Unicode 15.0.0, the `regex` crate's are 16,
//! so every `\p{..}` / `\P{..}` is intersected with `\p{Age=15.0}`
//! ([`unicode_class`]), and `(?i)` leaves the pairs Unicode 16 added unfolded
//! (`cel_regex_fold.rs`).
//!
//! `FindRegexOptimization` / `FindAllRegexOptimization` (`regex.go`, via
//! `cel.OptimizeRegex`) fail program creation on an invalid constant pattern:
//! the `cel` crate has no program-creation hook, so the compile paths call
//! [`constant_pattern_error`]. Compiled patterns are cached.

use kubernetes_rs_cel_checker::validator::{validate_format_literals, validate_string_format};
use kubernetes_rs_cel_checker::{DType, Errors, SourceLocator};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

use cel::common::ast::{Expr, IdedExpr, LiteralValue};
use cel::extractors::{Arguments, This};
use cel::{Context, ExecutionError, Value};
use kubernetes_rs_cel_checker::validator::collect_calls;
use kubernetes_rs_validation_base::field::{Error as FieldError, Path};
use regex::Regex;

use crate::cel_regex_fold::go_case_folding;

type R = Result<Value, ExecutionError>;

/// Go's `\d`, `\w`, `\s` (`regexp/syntax/perl_groups.go`: `code1`, `code3`,
/// `code4`) as bracket-class members: ASCII only, whatever the Unicode mode.
const GO_DIGIT: &str = "0-9";
const GO_WORD: &str = "0-9A-Za-z_";
const GO_SPACE: &str = "\\t\\n\\x0C\\r ";

/// Read the name after `\p` / `\P` (`parseUnicodeClass`): `{Name}` or one
/// letter, and a leading `^` inside the braces flips the sign.
fn take_unicode_name(cs: &[char], i: &mut usize, mut neg: bool) -> (bool, String) {
    if cs.get(*i) != Some(&'{') {
        let n = cs.get(*i).copied().unwrap_or('L');
        *i += 1;
        return (neg, n.to_string());
    }
    let mut j = *i + 1;
    let mut name = String::new();
    while j < cs.len() && cs[j] != '}' {
        name.push(cs[j]);
        j += 1;
    }
    *i = (j + 1).min(cs.len());
    if let Some(rest) = name.strip_prefix('^') {
        neg = !neg;
        name = rest.to_string();
    }
    (neg, name)
}

/// The 66 Unicode noncharacters (`U+FDD0..U+FDEF`, `U+xFFFE`, `U+xFFFF`):
/// `Cn` in Go's tables, yet carrying an age in the `regex` crate's.
const NONCHARACTERS: &str = "\\x{FDD0}-\\x{FDEF}\\x{FFFE}\\x{FFFF}\\x{1FFFE}\\x{1FFFF}\\x{2FFFE}\\x{2FFFF}\\x{3FFFE}\\x{3FFFF}\\x{4FFFE}\\x{4FFFF}\\x{5FFFE}\\x{5FFFF}\\x{6FFFE}\\x{6FFFF}\\x{7FFFE}\\x{7FFFF}\\x{8FFFE}\\x{8FFFF}\\x{9FFFE}\\x{9FFFF}\\x{AFFFE}\\x{AFFFF}\\x{BFFFE}\\x{BFFFF}\\x{CFFFE}\\x{CFFFF}\\x{DFFFE}\\x{DFFFF}\\x{EFFFE}\\x{EFFFF}\\x{FFFFE}\\x{FFFFF}\\x{10FFFE}\\x{10FFFF}";

/// A Go `\p{Name}` as a `regex` class. Go's tables are Unicode 15.0.0
/// (`unicode.Version`, unchanged in go1.26.8) while `regex-syntax` carries
/// Unicode 16, so a code point assigned in 16 would match `\p{L}` here but not
/// in Go. The class is therefore intersected with `\p{Age=15.0}` (the
/// code points assigned by 15.0): `\P{X}` is the complement of that
/// intersection, as in Go where a post-15 code point is in no category and so
/// is in every `\P`. Exceptions, from a differential run of every name in
/// `go_regexp::UNICODE_NAMES` against go1.26.8 over all code points:
/// * `Cn`/`Unassigned` is everything outside the 15.0 ages plus the
///   noncharacters, and `C`/`Other` is `Cc|Cf|Co|Cn` (Go 1.25+ added `Cn` to
///   `C`, `unicode/tables.go`);
/// * `Cs`/`Surrogate` matches nothing a `&str` can hold (the crate rejects it);
/// * U+1171E is `Mn` in 15.0 and `Mc` in 16;
/// * `Any` needs no filter.
fn unicode_class(neg: bool, name: &str) -> String {
    let canon = String::from_utf8(kubernetes_rs_validation_base::go_regexp::canonical_name(
        name,
    ))
    .unwrap_or_else(|_| name.to_string());
    let unassigned = format!("[^\\p{{Age=15.0}}]{NONCHARACTERS}");
    let assigned = format!("[\\p{{Age=15.0}}--[{NONCHARACTERS}]]");
    // (positive class, complement when it cannot be a plain `[^..]`).
    let (set, complement) = match canon.as_str() {
        "Any" => return format!("\\{}{{Any}}", if neg { 'P' } else { 'p' }),
        "Cn" | "Unassigned" => (format!("[{unassigned}]"), Some(assigned)),
        // `[^..]` around a set holding U+D7FF / U+E000 matches them, so the
        // complement of the two sets that reach them is spelled positively.
        "C" | "Other" => (
            format!("[[\\p{{Cc}}\\p{{Cf}}\\p{{Co}}&&\\p{{Age=15.0}}]{unassigned}]"),
            Some(format!(
                "[\\p{{Age=15.0}}--[\\p{{Cc}}\\p{{Cf}}\\p{{Co}}]--[{NONCHARACTERS}]]"
            )),
        ),
        "Cs" | "Surrogate" => ("[^\\x00-\\x{10FFFF}]".to_string(), None),
        "Mn" | "Nonspacingmark" => ("[[\\p{Mn}&&\\p{Age=15.0}]\\x{1171E}]".to_string(), None),
        "Mc" | "Spacingmark" => ("[[\\p{Mc}&&\\p{Age=15.0}]--\\x{1171E}]".to_string(), None),
        _ => (format!("[[\\p{{{name}}}]&&\\p{{Age=15.0}}]"), None),
    };
    match (neg, complement) {
        (false, _) => set,
        (true, Some(c)) => c,
        (true, None) => format!("[^{set}]"),
    }
}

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
            if e == 'p' || e == 'P' {
                let (neg, name) = take_unicode_name(&cs, &mut i, e == 'P');
                out.push_str(&unicode_class(neg, &name));
                continue;
            }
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

fn build(pattern: &str) -> Result<Regex, String> {
    kubernetes_rs_validation_base::go_regexp::compile(pattern).map_err(|e| e.to_string())?;
    Regex::new(&go_case_folding(translate(pattern))).map_err(|e| e.to_string())
}

/// The `Detail` prefix of an `env.Program` error (`compile.go:216`,
/// `compilation.go:243`).
pub const PROGRAM_FAILED: &str = "program instantiation failed: ";

/// `FindRegexOptimization` / `FindAllRegexOptimization` (`regex.go`, via
/// `cel.OptimizeRegex`): the error of the first `find` / `findAll` call in
/// `expr` whose constant pattern does not compile.
pub fn constant_pattern_error(expr: &IdedExpr) -> Option<String> {
    ["find", "findAll"].iter().find_map(|func| {
        let mut calls = Vec::new();
        collect_calls(expr, func, &mut calls);
        calls.into_iter().find_map(|call| {
            let Expr::Call(c) = &call.expr else {
                return None;
            };
            c.target.as_ref()?;
            let Expr::Literal(LiteralValue::String(pattern)) = &c.args.first()?.expr else {
                return None;
            };
            build(pattern.inner()).err()
        })
    })
}

/// Why building the program of `expression` fails, for the callers that
/// compile from source. An expression that does not parse is not reported.
pub fn program_failure(expression: &str) -> Option<String> {
    // The parser with `OptionalTypes()`, so that `.?field` does not hide the
    // calls; it never panics.
    let compiled = crate::cel_struct::compile(expression).ok()?;
    constant_pattern_error(compiled.expression()).map(|e| format!("{PROGRAM_FAILED}{e}"))
}

/// `ValidateDurationLiterals`, `ValidateTimestampLiterals`,
/// `ValidateRegexLiterals` (cel-go `cel/validator.go`) and the `format`
/// validator (`ext/formatting.go`, literal arguments only here) for the paths that do
/// not run the typed checker: part of the check
/// (`environment/base.go:105-112`, compatibility version 1.29 and later, so
/// always on here), so reported before the output type and the program build.
pub fn literal_failure(expression: &str) -> Option<String> {
    use kubernetes_rs_cel_checker::parser::{parse_for_check, parser};
    // The antlr4rust parser panics on some invalid expressions.
    let (expr, info) =
        std::panic::catch_unwind(|| parse_for_check(parser(true, true), expression).ok())
            .ok()??;
    let mut errors = Errors::default();
    let locator = SourceLocator::new(&info, expression);
    validate_format_literals(&expr, &locator, &mut errors);
    validate_string_format(&expr, &literal_type, &locator, &mut errors);
    (!errors.is_empty()).then(|| {
        format!(
            "compilation failed: {}",
            errors.to_display_string(Some(expression))
        )
    })
}

/// The type of a literal without the checker; `dyn` for anything else.
fn literal_type(e: &IdedExpr) -> DType {
    match &e.expr {
        Expr::Literal(lit) => match lit {
            LiteralValue::Boolean(_) => DType::Bool,
            LiteralValue::Bytes(_) => DType::Bytes,
            LiteralValue::Double(_) => DType::Double,
            LiteralValue::Int(_) => DType::Int,
            LiteralValue::String(_) => DType::Str,
            LiteralValue::UInt(_) => DType::Uint,
            LiteralValue::Null => DType::Null,
        },
        Expr::List(_) => DType::List(Box::new(DType::Dyn)),
        Expr::Map(_) => DType::Map(Box::new(DType::Dyn), Box::new(DType::Dyn)),
        _ => DType::Dyn,
    }
}

/// `convertCELErrorToValidationError` (admissionregistration
/// validation.go:1073-1085): a program that cannot be instantiated is an
/// internal error, every other compile failure an invalid value.
pub fn compile_field_error(path: &Path, expression: &str, detail: String) -> FieldError {
    if detail.starts_with(PROGRAM_FAILED) {
        FieldError::internal(path, detail)
    } else {
        FieldError::invalid(path, expression.to_string(), detail)
    }
}

/// `regexp.Compile`: Go's syntax check first (its error text), then the
/// translated pattern. A pattern the `regex` crate cannot build (size limit)
/// is also `Illegal regex`.
fn compile(func: &str, pattern: &str) -> Result<Regex, ExecutionError> {
    if let Some(re) = CACHE.read().ok().and_then(|c| c.get(pattern).cloned()) {
        return Ok(re);
    }
    let re = build(pattern)
        .map_err(|e| ExecutionError::function_error(func, format!("Illegal regex: {e}")))?;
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
