//! Go `[]byte` fields kept as their wire string decode as `encoding/json`
//! does and keep what Go would marshal back.

use kubernetes_rs_types::serde_helpers::bytes_b64_string;
use serde::Deserialize;

#[derive(Deserialize)]
struct Fields {
    #[serde(default, deserialize_with = "bytes_b64_string::deserialize")]
    required: String,
    #[serde(default, deserialize_with = "bytes_b64_string::deserialize_option")]
    optional: Option<String>,
}

#[test]
fn keeps_the_canonical_encoding() {
    // Newlines are skipped and spare trailing bits ignored; Go re-encodes.
    let f: Fields =
        serde_json::from_str(r#"{"required":"Zm9v\r\nYmFy","optional":"Zh=="}"#).unwrap();
    assert_eq!(f.required, "Zm9vYmFy");
    assert_eq!(f.optional.as_deref(), Some("Zg=="));
}

#[test]
fn null_and_empty_are_the_empty_slice() {
    for json in [
        r#"{"required":null,"optional":null}"#,
        r#"{"required":"","optional":""}"#,
    ] {
        let f: Fields = serde_json::from_str(json).unwrap();
        assert_eq!(f.required, "");
        assert_eq!(f.optional, None);
    }
}

#[test]
fn rejects_what_go_rejects() {
    for json in [r#"{"required":"not base64"}"#, r#"{"optional":"Zg="}"#] {
        let err = serde_json::from_str::<Fields>(json).err().expect(json);
        assert!(
            err.to_string()
                .contains("illegal base64 data at input byte"),
            "{err}"
        );
    }
}
