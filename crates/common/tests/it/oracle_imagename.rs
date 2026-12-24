//! Differential test against upstream `parsers.ParseImageName`. Inputs and
//! expected outputs live in `conformance/oracle/imagename/` (see its
//! ORACLE.md); expected.json is produced by real Go via
//! `conformance/oracle/regen.sh imagename`.

use kubernetes_rs_common::image_name::parse_image_name;
use serde_json::{json, Value};
use std::path::PathBuf;

fn read(name: &str) -> Value {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/imagename");
    serde_json::from_str(&std::fs::read_to_string(dir.join(name)).unwrap()).unwrap()
}

#[test]
fn parse_image_name_matches_upstream() {
    let actual: Vec<Value> = read("cases.json")
        .as_array()
        .unwrap()
        .iter()
        .map(|image| {
            let image = image.as_str().unwrap();
            match parse_image_name(image) {
                Ok(p) => json!({"image": image, "ok": true, "error": "",
                    "repo": p.repo, "tag": p.tag, "digest": p.digest}),
                Err(e) => json!({"image": image, "ok": false, "error": e,
                    "repo": "", "tag": "", "digest": ""}),
            }
        })
        .collect();
    let expected = read("expected.json");
    let expected = expected.as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    let mismatches: Vec<_> = actual
        .iter()
        .zip(expected)
        .filter(|(a, e)| a != e)
        .collect();
    assert!(mismatches.is_empty(), "(rust, upstream): {mismatches:#?}");
}
