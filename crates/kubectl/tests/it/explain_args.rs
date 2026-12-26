//! The arguments `kubectl explain` accepts (`ExplainOptions.Validate`,
//! cmd/explain/explain.go), through the binary.

fn stderr_of(args: &[&str]) -> String {
    let out = crate::kubectl()
        .args(["--server", "http://127.0.0.1:1", "explain"])
        .args(args)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    String::from_utf8(out.stderr).unwrap()
}

#[test]
fn no_argument() {
    assert_eq!(
        stderr_of(&[]),
        "error: You must specify the type of resource to explain. Use \"kubectl api-resources\" for a complete list of supported resources.\n"
    );
}

#[test]
fn several_arguments() {
    assert_eq!(
        stderr_of(&["pods", "services"]),
        "error: We accept only this format: explain RESOURCE\n"
    );
}
