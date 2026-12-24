use kubernetes_rs_common::go_json::marshal;
use serde_json::json;

/// The expected string is the output of Go's `json.Marshal` over the same
/// values (`floatEncoder`, `appendString`).
#[test]
fn marshal_matches_go() {
    let value = json!([
        1.0,
        -0.0,
        1.5,
        1e-6,
        1e-7,
        1e20,
        1e21,
        123456789.0,
        9007199254740992.0,
        u64::MAX,
        "\u{8}\u{c}\n\r\t\u{1}\u{7f}\"\\",
        {"b": null, "a<": true, "B": []},
    ]);
    let want = concat!(
        "[1,-0,1.5,0.000001,1e-7,100000000000000000000,1e+21,123456789,",
        "9007199254740992,18446744073709552000,",
        r#""\b\f\n\r\t\u0001\"\\","#,
        r#"{"B":[],"a\u003c":true,"b":null}]"#,
    );
    assert_eq!(marshal(&value), want);
}
