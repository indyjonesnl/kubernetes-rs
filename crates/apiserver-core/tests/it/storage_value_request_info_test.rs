//! `WithRequestInfo` is what `storage/value` reads its `resource` metric label
//! from (`getResourceFromContext`, transformer.go).

use kubernetes_rs_apiserver_core::audit::Attributes;
use kubernetes_rs_apiserver_core::request_scope::with_request_info;
use kubernetes_rs_common::storage_value::identity::new_encrypt_check_transformer;
use kubernetes_rs_common::storage_value::{
    new_prefix_transformers, DefaultContext, PrefixTransformer,
};

#[tokio::test]
async fn transformations_are_labelled_with_the_request_resource() {
    let t = new_prefix_transformers(
        None,
        vec![PrefixTransformer {
            prefix: b"req:".to_vec(),
            transformer: new_encrypt_check_transformer(),
        }],
    );
    let info = Attributes {
        user: None,
        verb: "update".to_string(),
        is_resource_request: true,
        path: "/apis/apps/v1/namespaces/default/storagevaluewiringtests/web".to_string(),
        namespace: "default".to_string(),
        api_group: "apps".to_string(),
        api_version: "v1".to_string(),
        // No other test uses this resource: the counter is process-global.
        resource: "storagevaluewiringtests".to_string(),
        subresource: String::new(),
        name: "web".to_string(),
        field_selector: String::new(),
        label_selector: String::new(),
    };
    with_request_info(info, async {
        t.transform_to_storage(b"value", &DefaultContext::default())
            .unwrap();
    })
    .await;

    let counts: Vec<f64> = prometheus::default_registry()
        .gather()
        .iter()
        .filter(|f| f.name() == "apiserver_storage_transformation_operations_total")
        .flat_map(|f| f.get_metric())
        .filter(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == "resource" && l.value() == "storagevaluewiringtests.apps")
        })
        .map(|m| m.get_counter().value())
        .collect();
    assert_eq!(counts, [1.0]);
}
