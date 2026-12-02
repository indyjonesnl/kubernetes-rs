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
/// Errors use upstream's text: `"foo" is not in the list of known controllers`.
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
                "\"{without_prefix}\" is not in the list of known controllers"
            ));
        }
    }
    errs
}
