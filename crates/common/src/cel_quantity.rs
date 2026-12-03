//! The Kubernetes CEL `kubernetes.quantity` library: `quantity(string)`,
//! `isQuantity(string)` and the receiver functions `sign`, `isInteger`,
//! `asInteger`, `asApproximateFloat`, `isLessThan`, `isGreaterThan`,
//! `compareTo`, `add` and `sub`.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/quantity.go`
//! (`quantityLibraryDecls`, `stringToQuantity`, `isQuantity`,
//! `quantityGetSign`, `quantityCanValue`, `quantityGetValue`,
//! `quantityGetApproximateFloat`, `quantityIsLessThan`,
//! `quantityIsGreaterThan`, `quantityCompareTo`, `quantityAdd[Int]`,
//! `quantitySub[Int]`) and the value type `apiserver/pkg/cel/quantity.go`
//! (`Quantity`, `Equal`: numeric equality). The checker declares the library in
//! `cel-checker/src/table.rs`.
//!
//! The value is a `cel::Value::Opaque` of type `kubernetes.Quantity`, wrapping
//! [`crate::quantity::Quantity`]. cel 0.15 keeps one function per name, so
//! `add`/`sub` (Quantity and int arguments) share one handler each.
//!
//! Deviations, all from the Rust `Quantity` representation:
//! - `asInteger`/`isInteger` use the exact numeric value (`"1500m"` is not an
//!   integer, `"2000m"` is). Go's `int64Amount.AsInt64` rejects any value held
//!   with a negative scale, so it also rejects `"2000m"` when the parser leaves
//!   the scale unreduced.
//! - Parse error text is the text of [`crate::quantity::Quantity::parse`].

use std::sync::Arc;

use cel::extractors::{Arguments, This};
use cel::objects::Opaque;
use cel::{Context, ExecutionError, Value};

use crate::quantity::{Format, Quantity};

type R = Result<Value, ExecutionError>;

const QUANTITY_TYPE: &str = "kubernetes.Quantity";

/// `apiservercel.Quantity`; equal when numerically equal (`Quantity.Equal`).
#[derive(Clone, Copy, Debug)]
pub(crate) struct QuantityVal(pub(crate) Quantity);

impl PartialEq for QuantityVal {
    fn eq(&self, other: &Self) -> bool {
        self.0.value_eq(&other.0)
    }
}
impl Eq for QuantityVal {}

impl Opaque for QuantityVal {
    fn runtime_type_name(&self) -> &str {
        QUANTITY_TYPE
    }
}

fn wrap(q: Quantity) -> Value {
    Value::Opaque(Arc::new(QuantityVal(q)))
}

fn as_quantity(v: &Value) -> Option<Quantity> {
    match v {
        Value::Opaque(o) => o.downcast_ref::<QuantityVal>().map(|q| q.0),
        _ => None,
    }
}

fn no_such_overload(name: &str) -> ExecutionError {
    ExecutionError::no_such_overload(name, Vec::new())
}

/// `Quantity.AsInt64` for the exact value.
fn as_int64(q: &Quantity) -> Option<i64> {
    if !q.is_integer() {
        return None;
    }
    i64::try_from(q.value()).ok()
}

/// `Quantity.AsApproximateFloat64`: `value * 10^scale`.
fn approx_float(q: &Quantity) -> f64 {
    let base = q.mantissa as f64;
    if q.scale == 0 {
        base
    } else {
        base * 10f64.powi(q.scale)
    }
}

fn sign(q: &Quantity) -> i64 {
    match q.mantissa.signum() {
        0 => 0,
        s => s as i64,
    }
}

fn cmp(a: &Quantity, b: &Quantity) -> i64 {
    a.cmp_value(b) as i64
}

fn overflow(name: &str) -> ExecutionError {
    ExecutionError::function_error(name, "quantity overflow")
}

/// `quantityAdd` / `quantityAddInt` (and the `Sub` pair): an int operand is
/// `resource.NewQuantity(n, resource.DecimalExponent)`.
fn arith(name: &str, this: &Value, arg: &Value, add: bool) -> R {
    let q = as_quantity(this).ok_or_else(|| no_such_overload(name))?;
    let other = match arg {
        Value::Int(n) => Quantity::from_value(*n, Format::DecimalExponent),
        v => as_quantity(v).ok_or_else(|| no_such_overload(name))?,
    };
    let out = if add { q.add(&other) } else { q.sub(&other) };
    out.map(wrap).ok_or_else(|| overflow(name))
}

/// Register the library; the checker declares it in
/// `cel-checker/src/table.rs`.
pub fn register(ctx: &mut Context<'_, '_>) {
    use crate::cel_struct::add_function;

    add_function(ctx, "quantity", |s: Arc<String>| -> R {
        Quantity::parse(&s)
            .map(wrap)
            .map_err(|e| ExecutionError::function_error("quantity", e.to_string()))
    });
    add_function(ctx, "isQuantity", |s: Arc<String>| -> R {
        Ok(Value::Bool(Quantity::parse(&s).is_ok()))
    });
    add_function(ctx, "sign", |This(this): This<Value>| -> R {
        let q = as_quantity(&this).ok_or_else(|| no_such_overload("sign"))?;
        Ok(Value::Int(sign(&q)))
    });
    add_function(ctx, "asApproximateFloat", |This(this): This<Value>| -> R {
        let q = as_quantity(&this).ok_or_else(|| no_such_overload("asApproximateFloat"))?;
        Ok(Value::Float(approx_float(&q)))
    });
    add_function(ctx, "isInteger", |This(this): This<Value>| -> R {
        let q = as_quantity(&this).ok_or_else(|| no_such_overload("isInteger"))?;
        Ok(Value::Bool(as_int64(&q).is_some()))
    });
    add_function(ctx, "asInteger", |This(this): This<Value>| -> R {
        let q = as_quantity(&this).ok_or_else(|| no_such_overload("asInteger"))?;
        as_int64(&q).map(Value::Int).ok_or_else(|| {
            ExecutionError::function_error("asInteger", "cannot convert value to integer")
        })
    });
    add_function(
        ctx,
        "isGreaterThan",
        |This(this): This<Value>, other: Value| -> R {
            let (a, b) = pair("isGreaterThan", &this, &other)?;
            Ok(Value::Bool(cmp(&a, &b) == 1))
        },
    );
    add_function(
        ctx,
        "isLessThan",
        |This(this): This<Value>, other: Value| -> R {
            let (a, b) = pair("isLessThan", &this, &other)?;
            Ok(Value::Bool(cmp(&a, &b) == -1))
        },
    );
    add_function(
        ctx,
        "compareTo",
        |This(this): This<Value>, other: Value| -> R {
            let (a, b) = pair("compareTo", &this, &other)?;
            Ok(Value::Int(cmp(&a, &b)))
        },
    );
    add_function(
        ctx,
        "add",
        |This(this): This<Value>, Arguments(args): Arguments| -> R {
            match args.as_slice() {
                [arg] => arith("add", &this, arg, true),
                _ => Err(no_such_overload("add")),
            }
        },
    );
    add_function(
        ctx,
        "sub",
        |This(this): This<Value>, Arguments(args): Arguments| -> R {
            match args.as_slice() {
                [arg] => arith("sub", &this, arg, false),
                _ => Err(no_such_overload("sub")),
            }
        },
    );
}

fn pair(name: &str, a: &Value, b: &Value) -> Result<(Quantity, Quantity), ExecutionError> {
    match (as_quantity(a), as_quantity(b)) {
        (Some(a), Some(b)) => Ok((a, b)),
        _ => Err(no_such_overload(name)),
    }
}
