//! The value of a CEL `kubernetes.Quantity`: an arbitrary-precision decimal,
//! as upstream's `resource.Quantity` is once it leaves `int64Amount` for
//! `inf.Dec` (`apimachinery/pkg/api/resource/quantity.go`, `Add`, `Sub` and
//! `Cmp`). The format is not kept: no CEL function observes it.

use std::cmp::Ordering;

use kubernetes_rs_types::quantity::{split_quantity, Format, ParseQuantityError, Quantity};
use num_bigint::{BigInt, Sign};

/// `unscaled * 10^scale`.
#[derive(Clone, Debug)]
pub(crate) struct Dec {
    unscaled: BigInt,
    scale: i32,
}

impl From<&Quantity> for Dec {
    fn from(q: &Quantity) -> Self {
        Dec {
            unscaled: BigInt::from(q.mantissa),
            scale: q.scale,
        }
    }
}

impl From<i64> for Dec {
    fn from(v: i64) -> Self {
        Dec {
            unscaled: BigInt::from(v),
            scale: 0,
        }
    }
}

fn pow10(exp: i64) -> BigInt {
    BigInt::from(10u8).pow(exp as u32)
}

/// The most negative scale `ParseQuantity` keeps (`Nano`).
const NANO: i32 = -9;

impl Dec {
    /// `resource.ParseQuantity`: the value, and whether upstream stores it as
    /// an `int64Amount`.
    pub(crate) fn parse(input: &str) -> Result<(Dec, bool), ParseQuantityError> {
        match Quantity::parse_go(input) {
            Ok((q, true)) => Ok((Dec::from(&q), true)),
            // Everything else is an `inf.Dec` upstream, including numbers
            // wider than the shared `Quantity` holds.
            other => match Dec::parse_inf(input) {
                Some(d) => Ok((d, false)),
                None => other.map(|(q, int64_amount)| (Dec::from(&q), int64_amount)),
            },
        }
    }

    /// The `inf.Dec` branch of `ParseQuantity` (`quantity.go:352-397`):
    /// apply the suffix, round away from zero to `Nano`, and cap `BinarySI`
    /// at the `int64` maximum.
    fn parse_inf(input: &str) -> Option<Dec> {
        let parts = split_quantity(input).ok()?;
        let mut unscaled: BigInt = format!("{}{}", parts.num, parts.denom).parse().ok()?;
        let mut scale = i32::try_from(parts.denom.len()).ok()?.checked_neg()?;
        let binary = parts.format == Format::BinarySI;
        if binary {
            unscaled <<= u32::try_from(parts.exponent).ok()?;
        } else {
            scale = scale.checked_add(parts.exponent)?;
        }
        if scale < NANO && unscaled.sign() != Sign::NoSign {
            let drop = i64::from(NANO) - i64::from(scale);
            // At least as many places dropped as there are digits: the value
            // is below one nano and rounds up to it.
            let digits = unscaled.to_string().len() as i64;
            unscaled = if drop >= digits {
                BigInt::from(1u8)
            } else {
                let divisor = pow10(drop);
                (unscaled + &divisor - 1u8) / divisor
            };
            scale = NANO;
        }
        let mut value = Dec { unscaled, scale };
        let max = Dec::from(i64::MAX);
        if binary && value.cmp_value(&max) == Ordering::Greater {
            value = max;
        }
        if !parts.positive {
            value.unscaled = -value.unscaled;
        }
        Some(value)
    }

    pub(crate) fn signum(&self) -> i64 {
        match self.unscaled.sign() {
            Sign::Plus => 1,
            Sign::Minus => -1,
            Sign::NoSign => 0,
        }
    }

    /// The power of ten just above the magnitude: `10^(o-1) <= |v| < 10^o`.
    fn order(&self) -> i64 {
        self.unscaled.magnitude().to_string().len() as i64 + i64::from(self.scale)
    }

    pub(crate) fn cmp_value(&self, other: &Dec) -> Ordering {
        let sign = self.signum();
        match sign.cmp(&other.signum()) {
            Ordering::Equal if sign != 0 => {}
            unequal_or_both_zero => return unequal_or_both_zero,
        }
        // Operands of different orders of magnitude are decided without
        // expanding either; otherwise the shift is bounded by their digits.
        let by_order = self.order().cmp(&other.order());
        if by_order != Ordering::Equal {
            return if sign > 0 {
                by_order
            } else {
                by_order.reverse()
            };
        }
        let common = self.scale.min(other.scale);
        let at = |d: &Dec| &d.unscaled * pow10(i64::from(d.scale) - i64::from(common));
        at(self).cmp(&at(other))
    }

    /// `inf.Dec` `Add`/`Sub`: both operands at the finer scale, with no bound
    /// on the distance between them.
    fn combine(&self, other: &Dec, f: impl Fn(BigInt, BigInt) -> BigInt) -> Dec {
        // A zero operand needs no alignment, whatever its scale.
        let common = match (self.signum(), other.signum()) {
            (0, _) => other.scale,
            (_, 0) => self.scale,
            _ => self.scale.min(other.scale),
        };
        let at = |d: &Dec| {
            if d.signum() == 0 {
                return BigInt::from(0u8);
            }
            &d.unscaled * pow10(i64::from(d.scale) - i64::from(common))
        };
        Dec {
            unscaled: f(at(self), at(other)),
            scale: common,
        }
    }

    pub(crate) fn add(&self, other: &Dec) -> Dec {
        self.combine(other, |a, b| a + b)
    }

    pub(crate) fn sub(&self, other: &Dec) -> Dec {
        self.combine(other, |a, b| a - b)
    }

    /// The value as an `int64`, if it has no negative scale and fits.
    pub(crate) fn as_int64(&self) -> Option<i64> {
        // More than 18 places cannot fit a non-zero value.
        if self.scale < 0 || (self.scale > 18 && self.signum() != 0) {
            return None;
        }
        let shift = if self.signum() == 0 { 0 } else { self.scale };
        i64::try_from(&self.unscaled * pow10(i64::from(shift))).ok()
    }

    pub(crate) fn as_approximate_f64(&self) -> f64 {
        let unscaled: f64 = self.unscaled.to_string().parse().unwrap_or(f64::INFINITY);
        unscaled * 10f64.powi(self.scale)
    }
}
