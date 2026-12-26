//! `double()`, `duration()` and `timestamp()` of a string, parsed as cel-go
//! parses it (`common/types/string.go:110-130` `ConvertToType`):
//! `strconv.ParseFloat` ([`crate::go_parse_float`]), `time.ParseDuration` and
//! `time.Parse(time.RFC3339, s)`.
//!
//! cel 0.15 does not allow replacing a standard-library overload, so
//! `cel_struct::compile` guards the argument of these conversions: the guard
//! turns a string into the value, on which the conversion is the identity.

use cel::common::ast::{CallExpr, Expr, IdedExpr};
use cel::common::types::{CelDouble, CelDuration, CelString, CelTimestamp, DYN_TYPE};
use cel::common::value::{CowVal, Val};
use cel::{Env, ExecutionError};

const DOUBLE_ARG_FN: &str = "__doubleArg";
const DURATION_ARG_FN: &str = "__durationArg";
const TIMESTAMP_ARG_FN: &str = "__timestampArg";

/// Whether `name` is one of the guards: free, and transparent to constant
/// folding (`maybeOptimizeConstUnary`).
pub(crate) fn is_guard(name: &str) -> bool {
    matches!(name, DOUBLE_ARG_FN | DURATION_ARG_FN | TIMESTAMP_ARG_FN)
}

/// Guard the argument of `call` if it is one of the conversions.
pub(crate) fn guard_argument(call: &mut CallExpr) {
    if call.target.is_some() || call.args.len() != 1 {
        return;
    }
    let guard = match call.func_name.as_str() {
        "double" => DOUBLE_ARG_FN,
        "duration" => DURATION_ARG_FN,
        "timestamp" => TIMESTAMP_ARG_FN,
        _ => return,
    };
    let arg = std::mem::take(&mut call.args[0]);
    call.args[0] = IdedExpr {
        id: arg.id,
        expr: Expr::Call(CallExpr {
            func_name: guard.to_string(),
            target: None,
            args: vec![arg],
        }),
    };
}

pub(crate) fn register(env: &mut Env) {
    let add = |env: &mut Env, name: &str, id: &str, f| {
        env.add_overload(name, id, vec![DYN_TYPE], f)
            .unwrap_or_else(|e| panic!("cannot declare CEL function {name}: {e}"));
    };
    add(env, DOUBLE_ARG_FN, "double_arg", double_arg);
    add(env, DURATION_ARG_FN, "duration_arg", duration_arg);
    add(env, TIMESTAMP_ARG_FN, "timestamp_arg", timestamp_arg);
}

/// `parse` of a string argument; any other value is passed through.
fn convert<'b, 'v>(
    mut args: Vec<CowVal<'b, 'v>>,
    to: &str,
    parse: fn(&str) -> Option<Box<dyn Val>>,
) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let arg = args.remove(0);
    let val: &dyn Val = arg.as_ref();
    let Some(s) = val.downcast_ref::<CelString>() else {
        return Ok(arg);
    };
    match parse(s.inner()) {
        Some(v) => Ok(CowVal::Owned(v)),
        None => Err(ExecutionError::function_error(
            to,
            format!("type conversion error from 'string' to '{to}'"),
        )),
    }
}

fn double_arg<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    convert(args, "double", |s| {
        let f = crate::go_parse_float::parse_float(s)?;
        Some(Box::new(CelDouble::from(f)) as Box<dyn Val>)
    })
}

fn duration_arg<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    convert(args, "google.protobuf.Duration", |s| {
        let nanos = kubernetes_rs_common::go_duration::parse_go_duration(s).ok()?;
        let d = chrono::Duration::nanoseconds(nanos);
        Some(Box::new(CelDuration::from(d)) as Box<dyn Val>)
    })
}

fn timestamp_arg<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    convert(args, "google.protobuf.Timestamp", |s| {
        let t = kubernetes_rs_cel_checker::validator::go_parse_rfc3339(s)?;
        // `minUnixTime`, `maxUnixTime` (`common/types/timestamp.go`)
        if !(-62_135_596_800..=253_402_300_799).contains(&t.unix) {
            return None;
        }
        // Go also takes an offset of a whole day or more, which the crate's
        // timestamp cannot hold: an error, not a silently different zone
        let offset = chrono::FixedOffset::east_opt(t.offset)?;
        let t = chrono::DateTime::from_timestamp(t.unix, t.nanos)?.with_timezone(&offset);
        Some(Box::new(CelTimestamp::from(t)) as Box<dyn Val>)
    })
}
