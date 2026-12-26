//! cel-go `ext/formatting.go` `parseFormatString`, shared by the validator
//! ([`crate::validator::validate_string_format`]) and the runtime of
//! `string.format`, which differ only in what a clause does.

/// Go's `fmt` rejects a width or precision above this (`print.go` `tooLarge`),
/// which `message.Printer` parses the clause with.
pub const MAX_PRECISION: usize = 1_000_000;

/// Parses `format`, calling `clause(verb, precision, argument index)` for each
/// formatting clause. Returns the formatted string and the number of arguments
/// used. `args` is the argument count; `validating` is set by the validator,
/// whose `Arg` succeeds for any index, so that a trailing `%` is reported
/// before a missing argument.
pub fn parse_format_string(
    format: &str,
    args: usize,
    validating: bool,
    mut clause: impl FnMut(char, Option<usize>, usize) -> Result<String, String>,
) -> Result<(String, usize), String> {
    let mut out = String::with_capacity(format.len());
    let mut rest = format;
    let mut next = 0;
    while let Some(at) = rest.find('%') {
        out.push_str(&rest[..at]);
        rest = &rest[at + 1..];
        if let Some(after) = rest.strip_prefix('%') {
            out.push('%');
            rest = after;
            continue;
        }
        let out_of_range = || format!("index {next} out of range");
        if next >= args && !validating {
            return Err(out_of_range());
        }
        if rest.is_empty() {
            return Err("unexpected end of string".to_string());
        }
        if next >= args {
            return Err(out_of_range());
        }
        let parse = |e| format!("could not parse formatting clause: {e}");
        let (precision, after) = parse_precision(rest)
            .map_err(|e| parse(format!("error while parsing precision: {e}")))?;
        let mut chars = after.chars();
        let verb = chars
            .next()
            .ok_or_else(|| parse("unexpected end of string".to_string()))?;
        if !"sdfebxXo".contains(verb) {
            return Err(parse(format!("unrecognized formatting clause \"{verb}\"")));
        }
        let value =
            clause(verb, precision, next).map_err(|e| format!("error during formatting: {e}"))?;
        out.push_str(&value);
        rest = chars.as_str();
        next += 1;
    }
    out.push_str(rest);
    Ok((out, next))
}

/// `parsePrecision`: `.123` at the start of `clause`, if there.
fn parse_precision(clause: &str) -> Result<(Option<usize>, &str), String> {
    let Some(rest) = clause.strip_prefix('.') else {
        return Ok((None, clause));
    };
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .ok_or("could not find end of precision specifier")?;
    let precision = rest[..end]
        .parse::<usize>()
        .ok()
        .filter(|p| *p <= MAX_PRECISION)
        .ok_or_else(|| {
            // `strconv.Atoi`'s errors; `rest[..end]` holds digits only
            let reason = if end == 0 {
                "invalid syntax"
            } else {
                "value out of range"
            };
            format!(
                "error while converting precision to integer: strconv.Atoi: parsing \"{}\": {reason}",
                &rest[..end]
            )
        })?;
    Ok((Some(precision), &rest[end..]))
}
