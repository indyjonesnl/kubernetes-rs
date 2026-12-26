//! Unit tests moved from `src/cel_authz.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use cel::common::ast::{EntryExpr, Expr, IdedExpr, LiteralValue};
    pub use kubernetes_rs_common::feature_gates::{self, Feature};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_cel::cel_authz::*;
    use kubernetes_rs_common::feature_gates::with_feature;
    use serial_test::serial;

    /// compile_test.go `TestCompileCELExpression`.
    #[test]
    fn unknown_field_and_reference() {
        let e = |x: &str| compile_authorization_expression(x).unwrap_err();
        assert!(e("request.time == 'now'").contains("undefined field 'time'"));
        assert!(e("x.user").contains("undeclared reference"));
        assert!(e("request.user").contains("must evaluate to bool but got string"));
        assert!(compile_authorization_expression("request.user == 'bob'").is_ok());
    }

    /// compile.go:92-95 `env.Compile`: the type check, also inside macros.
    #[test]
    fn type_errors_are_compile_errors() {
        let e = |x: &str| compile_authorization_expression(x).unwrap_err();
        for x in [
            "request.user + 1 == 'bob'",
            "request.user.startsWith(1)",
            "request.groups.exists(g, g == 1)",
        ] {
            assert!(e(x).contains("found no matching overload"), "{}", e(x));
        }
        assert!(e(
            "request.resourceAttributes.labelSelector.requirements.exists(r, r.bogus == 'a')"
        )
        .contains("undefined field 'bogus'"));
        assert!(e("size(request.groups)").contains("must evaluate to bool but got int"));
        assert!(e("request.groups").contains("must evaluate to bool but got list(string)"));
        assert!(e("dyn(true)").contains("must evaluate to bool but got dyn"));
        assert!(e("request++'").contains("Syntax error"));
    }

    /// compile.go:128-152: `.?labelSelector` is an optional select and counts
    /// as a use of the selector.
    #[test]
    fn optional_field_selection() {
        let usage = compile_authorization_expression(
            "request.?resourceAttributes.?labelSelector.hasValue()",
        )
        .unwrap();
        assert!(usage.uses_label_selector);
        assert!(!usage.uses_field_selector);
    }

    /// compile_test.go "fieldSelector not enabled" / "labelSelector not enabled".
    #[test]
    #[serial]
    fn selectors_are_undefined_when_the_gate_is_off() {
        let _g = with_feature(Feature::AuthorizeWithSelectors, false);
        for f in ["fieldSelector", "labelSelector"] {
            let e = compile_authorization_expression(&format!(
                "request.resourceAttributes.{f}.rawSelector == 'foo'"
            ))
            .unwrap_err();
            assert!(e.contains(&format!("undefined field '{f}'")), "{e}");
        }
    }
}
