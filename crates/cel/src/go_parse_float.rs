//! Go's `strconv.ParseFloat(s, 64)` (`strconv/atof.go`): `special`,
//! `readFloat`, `atofHex` and `underscoreOK` (`strconv/atoi.go`). Rust's
//! `f64::from_str` has no hexadecimal form or digit separators and returns
//! infinity where Go reports a range error.

/// The value of `s`, `None` for Go's syntax and range errors.
pub(crate) fn parse_float(s: &str) -> Option<f64> {
    if let Some(f) = special(s) {
        return Some(f);
    }
    let b = s.as_bytes();
    let signed = matches!(b.first(), Some(b'+' | b'-'));
    let body = &b[usize::from(signed)..];
    let hex = body.len() > 2 && body[0] == b'0' && body[1].eq_ignore_ascii_case(&b'x');
    if s.contains('_') && !underscore_ok(body, hex) {
        return None;
    }
    if hex {
        let f = parse_hex(&body[2..])?;
        return Some(if b[0] == b'-' { -f } else { f });
    }
    // the decimal syntax: what is left of `readFloat` is Rust's, once the
    // separators are gone and the words `special` handles are ruled out
    if !body
        .iter()
        .all(|c| c.is_ascii_digit() || b"._eE+-".contains(c))
    {
        return None;
    }
    // an exponent starts with a digit after its sign
    if let Some(i) = body.iter().position(|c| c.eq_ignore_ascii_case(&b'e')) {
        let exponent = &body[i + 1..];
        let exponent = exponent
            .strip_prefix(b"+")
            .or_else(|| exponent.strip_prefix(b"-"))
            .unwrap_or(exponent);
        if !exponent.first().is_some_and(u8::is_ascii_digit) {
            return None;
        }
    }
    let f: f64 = s.replace('_', "").parse().ok()?;
    f.is_finite().then_some(f)
}

fn special(s: &str) -> Option<f64> {
    if s.eq_ignore_ascii_case("nan") {
        return Some(f64::NAN);
    }
    let (sign, word) = match s.as_bytes().first() {
        Some(b'+') => (1.0, &s[1..]),
        Some(b'-') => (-1.0, &s[1..]),
        _ => (1.0, s),
    };
    (word.eq_ignore_ascii_case("inf") || word.eq_ignore_ascii_case("infinity"))
        .then_some(sign * f64::INFINITY)
}

/// `underscoreOK`, without the sign: a separator stands between digits, the
/// base prefix counting as one.
fn underscore_ok(body: &[u8], hex: bool) -> bool {
    let mut saw = if hex { b'0' } else { b'^' };
    for &c in &body[if hex { 2 } else { 0 }..] {
        if c.is_ascii_digit() || hex && c.is_ascii_hexdigit() {
            saw = b'0';
        } else if c == b'_' {
            if saw != b'0' {
                return false;
            }
            saw = b'_';
        } else {
            if saw == b'_' {
                return false;
            }
            saw = b'!';
        }
    }
    saw != b'_'
}

/// The hexadecimal branch of `readFloat`, then `atofHex`, for what follows
/// `0x`.
fn parse_hex(s: &[u8]) -> Option<f64> {
    const MANT_BITS: u32 = 52;
    const BIAS: i64 = -1023;
    const MAX_EXP: i64 = (1 << 11) + BIAS - 2;
    const MIN_EXP: i64 = BIAS + 1;

    let (mut mantissa, mut truncated) = (0u64, false);
    let (mut saw_dot, mut saw_digits) = (false, false);
    // digits after the leading zeros, those of them in the mantissa, and the
    // place of the point, in hexadecimal digits
    let (mut digits, mut kept, mut point) = (0i64, 0i64, 0i64);
    let mut i = 0;
    while i < s.len() {
        match s[i] {
            b'_' => {}
            b'.' if !saw_dot => {
                saw_dot = true;
                point = digits;
            }
            c => {
                let Some(d) = char::from(c).to_digit(16) else {
                    break;
                };
                saw_digits = true;
                if d == 0 && digits == 0 {
                    point -= 1;
                } else {
                    digits += 1;
                    if kept < 16 {
                        mantissa = mantissa * 16 + u64::from(d);
                        kept += 1;
                    } else {
                        truncated |= d != 0;
                    }
                }
            }
        }
        i += 1;
    }
    if !saw_digits {
        return None;
    }
    if !saw_dot {
        point = digits;
    }

    // the binary exponent, which is not optional
    if !s.get(i)?.eq_ignore_ascii_case(&b'p') {
        return None;
    }
    i += 1;
    let sign = match s.get(i)? {
        b'+' => {
            i += 1;
            1
        }
        b'-' => {
            i += 1;
            -1
        }
        _ => 1,
    };
    if !s.get(i)?.is_ascii_digit() {
        return None;
    }
    let mut e = 0i64;
    for &c in &s[i..] {
        match c {
            b'_' => {}
            b'0'..=b'9' if e < 10_000 => e = e * 10 + i64::from(c - b'0'),
            b'0'..=b'9' => {}
            _ => return None,
        }
    }
    if mantissa == 0 {
        return Some(0.0);
    }

    // the mantissa is now implicitly divided by 2^52
    let mut exp = point * 4 + e * sign - kept * 4 + i64::from(MANT_BITS);
    // a leading 1, 52 bits, and two for rounding, the lowest one sticky
    while mantissa >> (MANT_BITS + 2) == 0 {
        mantissa <<= 1;
        exp -= 1;
    }
    mantissa |= u64::from(truncated);
    while mantissa >> (1 + MANT_BITS + 2) != 0 {
        mantissa = (mantissa >> 1) | (mantissa & 1);
        exp += 1;
    }
    // denormalize what is too small
    while mantissa > 1 && exp < MIN_EXP - 2 {
        mantissa = (mantissa >> 1) | (mantissa & 1);
        exp += 1;
    }
    // round to even
    let mut round = mantissa & 3;
    mantissa >>= 2;
    round |= mantissa & 1;
    exp += 2;
    if round == 3 {
        mantissa += 1;
        if mantissa == 1 << (1 + MANT_BITS) {
            mantissa >>= 1;
            exp += 1;
        }
    }
    if mantissa >> MANT_BITS == 0 {
        exp = BIAS;
    }
    if exp > MAX_EXP {
        return None;
    }
    let biased = u64::try_from(exp - BIAS).ok()? & 0x7ff;
    Some(f64::from_bits(
        (mantissa & ((1 << MANT_BITS) - 1)) | (biased << MANT_BITS),
    ))
}
