//! The Kubernetes CEL `kubernetes.Semver` library: `semver(string)`,
//! `semver(string, bool)`, `isSemver(string)`, `isSemver(string, bool)` and the
//! receiver functions `major`, `minor`, `patch`, `isLessThan`,
//! `isGreaterThan` and `compareTo`.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/semverlib.go`
//! (`semverLibType.declarations`, `isSemverNormalize`,
//! `stringToSemverNormalize`, `semverMajor/Minor/Patch`,
//! `semverIsGreaterThan/IsLessThan/CompareTo`, `normalizeAndParse`) and the
//! value type `apiserver/pkg/cel/semver.go` (`Semver`, `Equal`: `Version.EQ`,
//! i.e. `Compare == 0`, which ignores build metadata). `Parse`, `Compare` and
//! `PRVersion` are `github.com/blang/semver/v4` (`semver.go`), ported here
//! (including its error strings) rather than replaced by the `semver` crate,
//! whose parser differs in messages and whose ordering includes build metadata.
//!
//! The value is a `cel::Value::Opaque` of type `kubernetes.Semver`. cel 0.15
//! keeps one function per name, so `semver`/`isSemver` share a handler across
//! arities, and `isLessThan`/`isGreaterThan`/`compareTo` (which
//! `kubernetes.quantity` declares too) dispatch on the runtime receiver type
//! between [`crate::cel_k8s_libs::compare`] and the semver comparison.
//!
//! Library versioning (`semverLibType.version`: the `bool` overloads are v1) is
//! `cel_versions`'s table; evaluation here binds the full library.

use std::cmp::Ordering;
use std::sync::Arc;

use cel::extractors::{Arguments, This};
use cel::objects::Opaque;
use cel::{Context, ExecutionError, Value};

type R = Result<Value, ExecutionError>;

const SEMVER_TYPE: &str = "kubernetes.Semver";

/// `semver.PRVersion`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Pre {
    Num(u64),
    Alpha(String),
}

impl Pre {
    /// `PRVersion.Compare`: numeric identifiers sort below alphanumeric ones.
    fn compare(&self, other: &Pre) -> Ordering {
        match (self, other) {
            (Pre::Num(a), Pre::Num(b)) => a.cmp(b),
            (Pre::Num(_), Pre::Alpha(_)) => Ordering::Less,
            (Pre::Alpha(_), Pre::Num(_)) => Ordering::Greater,
            (Pre::Alpha(a), Pre::Alpha(b)) => a.cmp(b),
        }
    }
}

/// `semver.Version`.
#[derive(Clone, Debug)]
pub(crate) struct Version {
    major: u64,
    minor: u64,
    patch: u64,
    pre: Vec<Pre>,
    /// Validated by `Parse`; ignored by `Compare`.
    #[allow(dead_code)]
    build: Vec<String>,
}

impl Version {
    /// `Version.Compare`; build metadata is ignored.
    fn compare(&self, o: &Version) -> Ordering {
        self.major
            .cmp(&o.major)
            .then(self.minor.cmp(&o.minor))
            .then(self.patch.cmp(&o.patch))
            .then_with(|| match (self.pre.is_empty(), o.pre.is_empty()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => {
                    for (a, b) in self.pre.iter().zip(&o.pre) {
                        match a.compare(b) {
                            Ordering::Equal => {}
                            ord => return ord,
                        }
                    }
                    self.pre.len().cmp(&o.pre.len())
                }
            })
    }
}

/// `apiservercel.Semver`; equal when `Compare == 0` (`Version.EQ`).
#[derive(Clone, Debug)]
struct SemverVal(Version);

impl PartialEq for SemverVal {
    fn eq(&self, other: &Self) -> bool {
        self.0.compare(&other.0) == Ordering::Equal
    }
}
impl Eq for SemverVal {}

impl Opaque for SemverVal {
    fn runtime_type_name(&self) -> &str {
        SEMVER_TYPE
    }
}

fn is_numbers(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit())
}

fn is_alphanum(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn has_leading_zeroes(s: &str) -> bool {
    s.len() > 1 && s.starts_with('0')
}

/// `strconv.ParseUint(s, 10, 64)` for a string of ASCII digits.
fn parse_uint(s: &str) -> Result<u64, String> {
    if s.is_empty() {
        return Err("strconv.ParseUint: parsing \"\": invalid syntax".to_string());
    }
    s.parse::<u64>()
        .map_err(|_| format!("strconv.ParseUint: parsing {s:?}: value out of range"))
}

/// `NewPRVersion`.
fn parse_pre(s: &str) -> Result<Pre, String> {
    if s.is_empty() {
        return Err("Prerelease is empty".to_string());
    }
    if is_numbers(s) {
        if has_leading_zeroes(s) {
            return Err(format!(
                "Numeric PreRelease version must not contain leading zeroes {s:?}"
            ));
        }
        return parse_uint(s).map(Pre::Num);
    }
    if is_alphanum(s) {
        return Ok(Pre::Alpha(s.to_string()));
    }
    Err(format!("Invalid character(s) found in prerelease {s:?}"))
}

/// `semver.Parse`.
fn parse(s: &str) -> Result<Version, String> {
    if s.is_empty() {
        return Err("Version string empty".to_string());
    }
    let parts: Vec<&str> = s.splitn(3, '.').collect();
    if parts.len() != 3 {
        return Err("No Major.Minor.Patch elements found".to_string());
    }
    let number = |what: &str, part: &str| -> Result<u64, String> {
        if !is_numbers(part) {
            return Err(format!(
                "Invalid character(s) found in {what} number {part:?}"
            ));
        }
        if has_leading_zeroes(part) {
            return Err(format!(
                "{} number must not contain leading zeroes {part:?}",
                what[..1].to_uppercase() + &what[1..]
            ));
        }
        parse_uint(part)
    };
    let major = number("major", parts[0])?;
    let minor = number("minor", parts[1])?;

    let mut patch_str = parts[2];
    let mut build: Vec<&str> = Vec::new();
    let mut prerelease: Vec<&str> = Vec::new();
    if let Some(i) = patch_str.find('+') {
        build = patch_str[i + 1..].split('.').collect();
        patch_str = &patch_str[..i];
    }
    if let Some(i) = patch_str.find('-') {
        prerelease = patch_str[i + 1..].split('.').collect();
        patch_str = &patch_str[..i];
    }
    let patch = number("patch", patch_str)?;

    let pre = prerelease
        .into_iter()
        .map(parse_pre)
        .collect::<Result<Vec<_>, _>>()?;
    let mut build_out = Vec::with_capacity(build.len());
    for b in build {
        if b.is_empty() {
            return Err("Build meta data is empty".to_string());
        }
        if !is_alphanum(b) {
            return Err(format!(
                "Invalid character(s) found in build meta data {b:?}"
            ));
        }
        build_out.push(b.to_string());
    }
    Ok(Version {
        major,
        minor,
        patch,
        pre,
        build: build_out,
    })
}

/// `normalizeAndParse`.
fn normalize_and_parse(s: &str) -> Result<Version, String> {
    let s = s.strip_prefix('v').unwrap_or(s);
    let mut parts: Vec<String> = s.splitn(3, '.').map(str::to_string).collect();
    for p in parts.iter_mut() {
        if p.len() > 1 {
            let mut t = p.trim_start_matches('0').to_string();
            if t.is_empty() || !t.as_bytes()[0].is_ascii_digit() {
                t.insert(0, '0');
            }
            *p = t;
        }
    }
    if parts.len() < 3 {
        if parts[parts.len() - 1].contains(['+', '-']) {
            return Err("short version cannot contain PreRelease/Build meta data".to_string());
        }
        while parts.len() < 3 {
            parts.push("0".to_string());
        }
    }
    parse(&parts.join("."))
}

fn parse_with(s: &str, normalize: bool) -> Result<Version, String> {
    if normalize {
        normalize_and_parse(s)
    } else {
        parse(s)
    }
}

fn wrap(v: Version) -> Value {
    Value::Opaque(Arc::new(SemverVal(v)))
}

/// `semver.Parse` into an `apiservercel.Semver` value, for a host that binds
/// one as a variable (DRA `version` attributes, `cel/compile.go:235-240`).
pub fn semver_value(s: &str) -> Result<Value, String> {
    parse(s).map(wrap)
}

fn as_semver(v: &Value) -> Option<&Version> {
    match v {
        Value::Opaque(o) => o.downcast_ref::<SemverVal>().map(|s| &s.0),
        _ => None,
    }
}

fn no_such_overload(name: &str) -> ExecutionError {
    ExecutionError::no_such_overload(name, Vec::new())
}

/// The `(string)` / `(string, bool)` arguments of `semver` and `isSemver`.
fn string_bool(name: &str, args: &[Value]) -> Result<(Arc<String>, bool), ExecutionError> {
    match args {
        [Value::String(s)] => Ok((s.clone(), false)),
        [Value::String(s), Value::Bool(b)] => Ok((s.clone(), *b)),
        _ => Err(no_such_overload(name)),
    }
}

/// `isGreaterThan` / `isLessThan` / `compareTo`: a `kubernetes.Quantity` pair
/// or a `kubernetes.Semver` pair.
fn compare(name: &str, this: &Value, other: &Value) -> Result<i64, ExecutionError> {
    if let Some(c) = crate::cel_k8s_libs::compare(this, other) {
        return Ok(c);
    }
    match (as_semver(this), as_semver(other)) {
        (Some(a), Some(b)) => Ok(a.compare(b) as i64),
        _ => Err(no_such_overload(name)),
    }
}

/// Register the library (and the comparison functions it shares with
/// `kubernetes.quantity`); the checker declares it in
/// `cel-checker/src/table.rs`.
pub fn register(ctx: &mut Context<'_, '_>) {
    use crate::cel_struct::add_function;

    add_function(ctx, "semver", |Arguments(args): Arguments| -> R {
        let (s, normalize) = string_bool("semver", &args)?;
        parse_with(&s, normalize)
            .map(wrap)
            .map_err(|e| ExecutionError::function_error("semver", e))
    });
    add_function(ctx, "isSemver", |Arguments(args): Arguments| -> R {
        let (s, normalize) = string_bool("isSemver", &args)?;
        Ok(Value::Bool(parse_with(&s, normalize).is_ok()))
    });
    for (name, field) in [("major", 0), ("minor", 1), ("patch", 2)] {
        add_function(ctx, name, move |This(this): This<Value>| -> R {
            let v = as_semver(&this).ok_or_else(|| no_such_overload(name))?;
            let n = match field {
                0 => v.major,
                1 => v.minor,
                _ => v.patch,
            };
            Ok(Value::Int(n as i64))
        });
    }
    add_function(
        ctx,
        "isGreaterThan",
        |This(this): This<Value>, other: Value| -> R {
            compare("isGreaterThan", &this, &other).map(|c| Value::Bool(c == 1))
        },
    );
    add_function(
        ctx,
        "isLessThan",
        |This(this): This<Value>, other: Value| -> R {
            compare("isLessThan", &this, &other).map(|c| Value::Bool(c == -1))
        },
    );
    add_function(
        ctx,
        "compareTo",
        |This(this): This<Value>, other: Value| -> R {
            compare("compareTo", &this, &other).map(Value::Int)
        },
    );
}
