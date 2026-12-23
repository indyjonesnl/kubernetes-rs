//! Generator flags of `kubectl create` (kubectl/pkg/cmd/create/
//! create_configmap.go, create_secret*.go, create_service.go,
//! create_quota.go), driven through the binary with `--dry-run=client`.

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::process::Command;

fn kubectl(args: &[&str]) -> Result<Value, String> {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .env("KUBECONFIG", "/dev/null")
        .env("FROM_ENVIRONMENT", "inherited")
        .args(["--server=http://127.0.0.1:1", "create"])
        .args(args)
        .args(["--dry-run=client", "-o", "json"])
        .output()
        .unwrap();
    if out.status.success() {
        Ok(serde_json::from_slice(&out.stdout).unwrap())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

fn file(dir: &tempfile::TempDir, name: &str, content: &[u8]) -> String {
    let path = dir.path().join(name);
    std::fs::write(&path, content).unwrap();
    path.to_str().unwrap().to_string()
}

#[test]
fn from_env_file() {
    let dir = tempfile::tempdir().unwrap();
    let env = file(
        &dir,
        "app.env",
        b"\xef\xbb\xbfA=1\r\n# comment\n\n  B=x=y\nFROM_ENVIRONMENT\n",
    );
    let flag = format!("--from-env-file={env}");
    let cm = kubectl(&["configmap", "c", &flag]).unwrap();
    assert_eq!(
        cm["data"],
        json!({"A": "1", "B": "x=y", "FROM_ENVIRONMENT": "inherited"})
    );
    let secret = kubectl(&["secret", "generic", "s", &flag]).unwrap();
    assert_eq!(secret["data"]["B"], json!(STANDARD.encode("x=y")));

    let err = kubectl(&["configmap", "c", &flag, "--from-literal=k=v"]).unwrap_err();
    assert!(
        err.contains("from-env-file cannot be combined with from-file or from-literal"),
        "{err}"
    );
}

#[test]
fn from_file_takes_directories_lists_and_binary_data() {
    let dir = tempfile::tempdir().unwrap();
    file(&dir, "text", b"hello");
    file(&dir, "blob", &[0xff, 0x00]);
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    let cm = kubectl(&[
        "configmap",
        "c",
        "--from-file",
        dir.path().to_str().unwrap(),
    ])
    .unwrap();
    assert_eq!(cm["data"], json!({"text": "hello"}));
    assert_eq!(
        cm["binaryData"],
        json!({"blob": STANDARD.encode([0xff, 0x00])})
    );

    let text = dir.path().join("text");
    let both = format!("--from-file=a={0},b={0}", text.to_str().unwrap());
    let cm = kubectl(&["configmap", "c", &both]).unwrap();
    assert_eq!(cm["data"], json!({"a": "hello", "b": "hello"}));

    let err = kubectl(&["configmap", "c", &both, "--from-literal=a=2"]).unwrap_err();
    assert!(err.contains("cannot add key \"a\""), "{err}");
}

/// Names are `<name>-<hash>` with `util/hash.ConfigMapHash`/`SecretHash`: the
/// first ten hex digits of the sha256 of Go's JSON encoding, re-lettered.
#[test]
fn append_hash() {
    let cm = kubectl(&["configmap", "c", "--from-literal=k=<v>", "--append-hash"]).unwrap();
    assert_eq!(cm["metadata"]["name"], "c-t79tc89c2b");
    // Without `--type` the hashed type is empty.
    let secret = kubectl(&[
        "secret",
        "generic",
        "s",
        "--from-literal=k=v",
        "--append-hash",
    ]);
    assert_eq!(secret.unwrap()["metadata"]["name"], "s-c54ghmfcdb");
    let registry = kubectl(&[
        "secret",
        "docker-registry",
        "r",
        "--docker-username=u",
        "--docker-password=p&",
        "--docker-email=e@x",
        "--append-hash",
    ])
    .unwrap();
    assert_eq!(registry["metadata"]["name"], "r-4d8hfh7442");
}

#[test]
fn docker_registry_from_file() {
    let dir = tempfile::tempdir().unwrap();
    let config = file(&dir, "config.json", b"{}");
    let secret = kubectl(&[
        "secret",
        "docker-registry",
        "r",
        &format!("--from-file={config}"),
    ])
    .unwrap();
    assert_eq!(secret["type"], "kubernetes.io/dockerconfigjson");
    assert_eq!(
        secret["data"],
        json!({".dockerconfigjson": STANDARD.encode("{}")})
    );
    let err = kubectl(&["secret", "docker-registry", "r"]).unwrap_err();
    assert!(
        err.contains("either --from-file or the combination of --docker-username, --docker-password and --docker-server is required"),
        "{err}"
    );
}

#[test]
fn service_ports_are_named_and_take_a_node_port() {
    let svc = kubectl(&[
        "service",
        "nodeport",
        "n",
        "--tcp=80:http,443",
        "--node-port=30080",
    ])
    .unwrap();
    assert_eq!(
        svc["spec"]["ports"],
        json!([
            {"name": "80-http", "port": 80, "targetPort": "http", "protocol": "TCP", "nodePort": 30080},
            {"name": "443", "port": 443, "targetPort": 443, "protocol": "TCP", "nodePort": 30080}
        ])
    );
    let err = kubectl(&["service", "clusterip", "c"]).unwrap_err();
    assert!(err.contains("at least one tcp port specifier"), "{err}");
}

#[test]
fn quota_scopes() {
    let quota = kubectl(&[
        "quota",
        "q",
        "--hard=pods=10",
        "--scopes=BestEffort,NotTerminating",
    ])
    .unwrap();
    assert_eq!(
        quota["spec"]["scopes"],
        json!(["BestEffort", "NotTerminating"])
    );
}

/// `TestConfigMapHash` / `TestSecretHash` (util/hash/hash_test.go).
#[test]
fn upstream_hash_cases() {
    use kubernetes_rs_kubectl::commands::create_sources::object_hash;
    let object =
        |data: Value, binary: Value| json!({"metadata": {}, "data": data, "binaryData": binary});
    let none = json!({});
    for (data, binary, hash) in [
        (json!({}), none.clone(), "42745tchd9"),
        (json!({"one": ""}), none.clone(), "9g67k2htb6"),
        (
            json!({"two": "2", "one": "", "three": "3"}),
            none.clone(),
            "f5h7t85m9b",
        ),
        // `[]byte` values are base64 in JSON.
        (Value::Null, json!({"one": ""}), "mk79584b8c"),
        (
            Value::Null,
            json!({"two": "Mg==", "one": "", "three": "Mw=="}),
            "t458mc6db2",
        ),
        (json!({"one": ""}), json!({"two": ""}), "698h7c7t9m"),
    ] {
        assert_eq!(object_hash(&object(data, binary), None), hash);
    }
    for (data, hash) in [
        (json!({}), "t75bgf6ctb"),
        (json!({"one": ""}), "74bd68bm66"),
        (
            json!({"two": "Mg==", "one": "", "three": "Mw=="}),
            "dgcb6h9tmk",
        ),
    ] {
        assert_eq!(
            object_hash(&object(data, none.clone()), Some("my-type")),
            hash
        );
    }
}
