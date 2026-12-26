//! Optionals that are only known at run time, on the uncosted evaluation path:
//! `applyQualifiers` (cel-go `interpreter/attributes.go`) keeps applying the
//! qualifiers optionally, and `refQualify` rejects a field name as a list index.

use cel::Value;
use kubernetes_rs_cel::cel_struct::{compile, execute, new_context_for};

fn eval(source: &str) -> Result<Value, String> {
    let expr = compile(source).unwrap();
    execute(&expr, &new_context_for(&expr))
}

#[test]
fn a_field_of_a_run_time_optional_is_optional() {
    for source in [
        "[{'a': {'b': 1}}.?a].map(o, o.b)[0].value() == 1",
        "!([{'a': 1}.?a].map(o, o.b)[0].hasValue())",
        "!([{}.?a].map(o, o.b)[0].hasValue())",
        "[{'b': 1}].first().b.value() == 1",
    ] {
        assert_eq!(eval(source), Ok(Value::Bool(true)), "{source}");
    }
}

/// Every function of the environment that returns an optional is detected on
/// its own (cel-go `cel/library.go` `optionalLib`; apiserver
/// `pkg/cel/library/format.go` `format.named`, `validate`): a field a present
/// value does not have is `optional.none()` (`attributes.go` `refQualify`).
#[test]
fn every_optional_producer_qualifies_optionally() {
    for producer in [
        "optional.of({'b': 1})",
        "optional.ofNonZeroValue({'b': 1})",
        "{'x': {'b': 1}}.?x",
        "{'x': {'b': 1}}[?'x']",
        "[{'b': 1}].first()",
        "[{'b': 1}].last()",
        "format.named('dns1123Label')",
    ] {
        let source = format!("!([{producer}].map(o, o.a)[0].hasValue())");
        assert_eq!(eval(&source), Ok(Value::Bool(true)), "{source}");
    }
    let err = eval("[format.dns1123Label().validate('A_')].map(o, o.a)").unwrap_err();
    assert!(
        err.contains("unsupported index type 'string' in list"),
        "{err}"
    );
}

#[test]
fn an_optional_index_of_a_list_by_a_string_is_an_error() {
    let err = eval("['x'][?'a']").unwrap_err();
    assert!(
        err.contains("unsupported index type 'string' in list"),
        "{err}"
    );
}
