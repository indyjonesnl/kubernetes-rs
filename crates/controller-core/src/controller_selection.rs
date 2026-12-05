//! `--controllers` selection.
//!
//! Ported from `staging/src/k8s.io/controller-manager/app/helper.go:59-80`
//! (`IsControllerEnabled`) and the controller-name check in
//! `staging/src/k8s.io/controller-manager/options/generic.go:109-140`
//! (`GenericControllerManagerConfigurationOptions.Validate`).
//!
//! Syntax: `*` (all controllers not disabled by default), `name` (enable) and
//! `-name` (disable); an explicit `name`/`-name` wins over `*`, and with no
//! `*` nothing is on unless named.

use std::collections::{HashMap, HashSet};

/// `IsControllerEnabled(name, disabledByDefaultControllers, controllers)`.
pub fn is_controller_enabled(
    name: &str,
    disabled_by_default: &HashSet<&str>,
    controllers: &[String],
) -> bool {
    let mut has_star = false;
    for ctrl in controllers {
        if ctrl == name {
            return true;
        }
        if ctrl.strip_prefix('-') == Some(name) {
            return false;
        }
        if ctrl == "*" {
            has_star = true;
        }
    }
    // No explicit choice: with no `*` nothing is on by default.
    has_star && !disabled_by_default.contains(name)
}

/// The unknown-controller half of `Validate`: every entry other than `*`
/// (minus a leading `-`, resolved through `aliases`) must be a known controller.
/// Errors use upstream's `%q` text: `"foo" is not in the list of known controllers`.
pub fn validate_controllers(
    controllers: &[String],
    all_controllers: &[&str],
    aliases: &HashMap<&str, &str>,
) -> Vec<String> {
    let known: HashSet<&str> = all_controllers.iter().copied().collect();
    let mut errs = Vec::new();
    for initial in controllers {
        if initial == "*" {
            continue;
        }
        let without_prefix = initial.strip_prefix('-').unwrap_or(initial);
        let name = aliases
            .get(without_prefix)
            .copied()
            .unwrap_or(without_prefix);
        if !known.contains(name) {
            errs.push(format!(
                "{} is not in the list of known controllers",
                go_quote(without_prefix)
            ));
        }
    }
    errs
}

/// Go's `%q` for a string (`strconv.Quote`): `"` and `\` and the C escapes
/// `\a \b \f \n \r \t \v` are backslash-escaped; other non-printable
/// runes become `\xNN` (< 0x80), `\uNNNN` (< 0x10000) or `\UNNNNNNNN`;
/// printable runes pass through.
///
/// Go's `strconv.IsPrint` consults Unicode tables (L, M, N, P, S and ASCII
/// space). The std library has no category tables, so [`is_print`] rejects the
/// control, separator, format and private-use ranges explicitly; only
/// unassigned code points can differ from Go.
pub fn go_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x07' => out.push_str("\\a"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x0b' => out.push_str("\\v"),
            c if is_print(c) => out.push(c),
            c => {
                let r = c as u32;
                if r < 0x80 {
                    out.push_str(&format!("\\x{r:02x}"));
                } else if r < 0x10000 {
                    out.push_str(&format!("\\u{r:04x}"));
                } else {
                    out.push_str(&format!("\\U{r:08x}"));
                }
            }
        }
    }
    out.push('"');
    out
}

fn is_print(c: char) -> bool {
    if c == ' ' {
        return true;
    }
    if c.is_control() || c.is_whitespace() {
        return false;
    }
    !matches!(c as u32,
        0x00AD
        | 0x0600..=0x0605
        | 0x061C
        | 0x06DD
        | 0x070F
        | 0x180E
        | 0x200B..=0x200F
        | 0x202A..=0x202E
        | 0x2060..=0x206F
        | 0xD800..=0xF8FF
        | 0xFEFF
        | 0xFFF0..=0xFFFB
        | 0xFFFE..=0xFFFF
        | 0xE0000..=0xE0FFF
        | 0xF0000..=0x10FFFF)
}

#[cfg(test)]
mod tests {
    use super::go_quote;

    #[test]
    fn go_quote_matches_strconv_quote() {
        assert_eq!(go_quote("foo"), "\"foo\"");
        assert_eq!(go_quote("a\"b\\c"), "\"a\\\"b\\\\c\"");
        assert_eq!(
            go_quote("\x07\x08\x0c\n\r\t\x0b"),
            "\"\\a\\b\\f\\n\\r\\t\\v\""
        );
        assert_eq!(go_quote("\x00\x1b\x7f"), "\"\\x00\\x1b\\x7f\"");
        assert_eq!(
            go_quote("\u{80}\u{a0}\u{200b}\u{feff}"),
            "\"\\u0080\\u00a0\\u200b\\ufeff\""
        );
        assert_eq!(go_quote("\u{e000}\u{10ffff}"), "\"\\ue000\\U0010ffff\"");
        assert_eq!(
            go_quote("h\u{e9}llo \u{4e16}\u{754c} \u{1f600}"),
            "\"h\u{e9}llo \u{4e16}\u{754c} \u{1f600}\""
        );
    }
}
