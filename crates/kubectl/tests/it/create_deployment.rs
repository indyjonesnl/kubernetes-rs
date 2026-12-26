//! `kubectl create deployment`
//! (staging/src/k8s.io/kubectl/pkg/cmd/create/create_deployment.go).

use serde_json::{json, Value};

/// `kubectl create deployment <args> --dry-run=client -o json`, or what it
/// failed with.
fn create(args: &[&str]) -> Result<Value, String> {
    // `--dry-run=client` sends nothing, so no server answers here.
    let mut argv = vec![
        "--server",
        "http://127.0.0.1:1",
        "create",
        "deployment",
        "dep",
        "--dry-run=client",
        "-o",
        "json",
    ];
    argv.extend_from_slice(args);
    let out = crate::kubectl().args(argv).output().unwrap();
    if out.status.success() {
        Ok(serde_json::from_slice(&out.stdout).unwrap())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

fn containers(args: &[&str]) -> Vec<Value> {
    create(args).unwrap()["spec"]["template"]["spec"]["containers"]
        .as_array()
        .unwrap()
        .clone()
}

/// `buildPodSpec`: one container per image, named after it.
#[test]
fn a_container_is_named_after_its_image() {
    for (image, name) in [
        ("nginx", "nginx"),
        ("registry.example:5000/team/web:v2", "web"),
        ("busybox@sha256:abc", "busybox"),
        ("busybox:1@sha256:abc", "busybox"),
    ] {
        assert_eq!(
            containers(&["--image", image]),
            [json!({"name": name, "image": image})]
        );
    }
}

/// `sanitizeAndUniquify`: `_` and `.` are replaced and a suffix added.
#[test]
fn a_name_with_dots_or_underscores_is_sanitized() {
    let name = containers(&["--image", "hollywood/jonny.depp_x:v2"])[0]["name"]
        .as_str()
        .unwrap()
        .to_string();
    let suffix = name.strip_prefix("jonny-depp-x-").expect(&name);
    assert_eq!(suffix.len(), 5, "{name}");
}

/// `--image` is a `StringSliceVar`.
#[test]
fn every_image_gets_a_container() {
    let got = containers(&["--image", "nginx,redis", "--image", "busybox", "--port=80"]);
    let names: Vec<&str> = got.iter().map(|c| c["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["nginx", "redis", "busybox"]);
    // `Containers[0].Ports` only.
    assert_eq!(got[0]["ports"], json!([{"containerPort": 80}]));
    assert_eq!(got[1].get("ports"), None);
}

#[test]
fn arguments_after_the_dash_are_the_command() {
    assert_eq!(
        containers(&["--image=busybox", "--", "sleep", "-x", "3"])[0]["command"],
        json!(["sleep", "-x", "3"])
    );
    // `CreateDeploymentOptions.Validate`.
    let err = create(&["--image=a,b", "--", "date"]).unwrap_err();
    assert!(
        err.contains("cannot specify multiple --image options and command"),
        "{err}"
    );
}

/// `o.Port >= 0`.
#[test]
fn a_negative_port_adds_none() {
    assert_eq!(
        containers(&["--image=nginx", "--port=-1"])[0].get("ports"),
        None
    );
}
