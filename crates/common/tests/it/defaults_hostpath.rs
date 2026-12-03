//! `TestSetDefaultHostPathVolumeSource` (pkg/apis/core/v1/defaults_test.go:3231).

use kubernetes_rs_common::defaults::default_volume_source_modes;
use kubernetes_rs_common::resources::PodSpec;

#[test]
fn host_path_type_defaults_to_unset() {
    let mut spec: PodSpec = serde_json::from_value(serde_json::json!({
        "containers": [{"name": "c", "image": "i"}],
        "volumes": [
            {"name": "a", "hostPath": {"path": "foo"}},
            {"name": "b", "hostPath": {"path": "bar", "type": "Directory"}}
        ]
    }))
    .unwrap();
    default_volume_source_modes(&mut spec);
    let vols = spec.volumes.unwrap();
    // HostPathUnset is the empty string.
    assert_eq!(
        vols[0].host_path.as_ref().unwrap().type_.as_deref(),
        Some("")
    );
    assert_eq!(
        vols[1].host_path.as_ref().unwrap().type_.as_deref(),
        Some("Directory")
    );
    // Serialises as `"type": ""`, as the defaulted Go pointer does.
    let json = serde_json::to_value(&vols[0]).unwrap();
    assert_eq!(json["hostPath"]["type"], "");
}
