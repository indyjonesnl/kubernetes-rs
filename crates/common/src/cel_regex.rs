//! The Kubernetes CEL `regex` library: `string.find(re)`,
//! `string.findAll(re)` and `string.findAll(re, limit)`.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/regex.go`
//! (`regexLibraryDecls`, `find`, `findAll`), enabled by
//! `environment/base.go` (`library.Regex()`). Upstream compiles the pattern
//! with Go `regexp` (RE2); the Rust `regex` crate is RE2-class (no
//! backreferences or lookaround), and an invalid pattern fails with
//! `Illegal regex: ...` as upstream (`types.NewErr("Illegal regex: %v")`).

use std::sync::Arc;

use cel::extractors::{Arguments, This};
use cel::{Context, ExecutionError, Value};
use regex::Regex;

type R = Result<Value, ExecutionError>;

fn compile(func: &str, pattern: &str) -> Result<Regex, ExecutionError> {
    Regex::new(pattern)
        .map_err(|e| ExecutionError::function_error(func, format!("Illegal regex: {e}")))
}

/// `find`: the first match, `""` when there is none (`re.FindString`).
fn find(s: &str, pattern: &str) -> R {
    let re = compile("find", pattern)?;
    let m = re.find(s).map(|m| m.as_str()).unwrap_or("");
    Ok(Value::String(Arc::new(m.to_string())))
}

/// `findAll`: every non-overlapping match; a `limit >= 0` caps the count and
/// a negative one means all (`re.FindAllString(s, n)`, where `n == 0` returns
/// nothing).
fn find_all(s: &str, pattern: &str, limit: i64) -> R {
    let re = compile("findAll", pattern)?;
    let max = if limit < 0 {
        usize::MAX
    } else {
        limit as usize
    };
    let out: Vec<Value> = re
        .find_iter(s)
        .take(max)
        .map(|m| Value::String(Arc::new(m.as_str().to_string())))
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
