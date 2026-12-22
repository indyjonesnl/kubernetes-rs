//! DeviceClass strategy tests.
//!
//! `ValidateDeviceClass` / `ValidateDeviceClassUpdate` validate the name with
//! `validate.LongName` (`pkg/apis/resource/validation/validation.go:545-550`,
//! `:558-560`), i.e. `content.IsDNS1123Subdomain`, whose length message counts
//! bytes. The legacy `NameIsDNSSubdomain` says "characters".

use kubernetes_rs_apiserver_handlers_sched_net::registry::resource::deviceclass::Strategy;
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
use kubernetes_rs_common::resources::DeviceClass;

fn class(name: &str) -> DeviceClass {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "resource.k8s.io/v1",
        "kind": "DeviceClass",
        "metadata": {"name": name, "generation": 1},
        "spec": {}
    }))
    .expect("device class")
}

#[test]
fn create_validates_the_name_with_the_content_wording() {
    let ctx = RequestContext::new(None);
    let errs = Strategy.validate(&ctx, &class(&"a".repeat(254)));
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0]
            .to_string()
            .ends_with("must be no more than 253 bytes"),
        "{}",
        errs[0]
    );
}

#[test]
fn update_validates_the_name_with_the_content_wording() {
    let ctx = RequestContext::new(None);
    let obj = class(&"a".repeat(254));
    let errs = Strategy.validate_update(&ctx, &obj, &obj);
    assert!(
        errs.iter()
            .any(|e| e.to_string().ends_with("must be no more than 253 bytes")),
        "{errs:?}"
    );
    assert!(
        !errs
            .iter()
            .any(|e| e.to_string().contains("253 characters")),
        "{errs:?}"
    );
}

/// `ValidateObjectMetaWithOpts` (apimachinery objectmeta.go:221-231) leaves
/// `generateName` to name generation: only the resulting name is validated.
#[test]
fn generate_name_is_not_validated() {
    let ctx = RequestContext::new(None);
    let mut obj = class("x");
    obj.metadata.generate_name = Some("Bad_".to_string());
    assert!(Strategy.validate(&ctx, &obj).is_empty());
    let errs = Strategy.validate_update(&ctx, &obj, &obj);
    assert!(
        !errs.iter().any(|e| e.field == "metadata.generateName"),
        "{errs:?}"
    );
}
