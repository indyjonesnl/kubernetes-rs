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

pub use kubernetes_rs_validation_base::field::go_quote;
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

#[cfg(test)]
mod tests {
    use super::go_quote;

    #[test]
    fn go_quote_matches_strconv_quote() {
        // Unassigned code points and noncharacters are not printable either.
        assert_eq!(
            go_quote("\u{378}\u{fdd0}\u{1000c}\u{2a6e0}"),
            "\"\\u0378\\ufdd0\\U0001000c\\U0002a6e0\""
        );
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
