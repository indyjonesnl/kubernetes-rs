use kubernetes_rs_common::leaderelection::default_identity;

/// `os.Hostname() + "_" + uuid.NewUUID()`
/// (cmd/kube-scheduler/app/options/options.go `makeLeaderElectionConfig`).
#[test]
fn default_identity_is_hostname_underscore_uuid() {
    let identity = default_identity().unwrap();
    let (hostname, id) = identity.rsplit_once('_').unwrap();
    let uname = std::process::Command::new("uname")
        .arg("-n")
        .output()
        .unwrap();
    let want = String::from_utf8(uname.stdout).unwrap();
    assert_eq!(hostname, want.strip_suffix('\n').unwrap());
    assert!(uuid::Uuid::parse_str(id).is_ok(), "{identity}");
    assert_ne!(identity, default_identity().unwrap());
}
