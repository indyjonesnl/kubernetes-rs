//! Namespace / Scale / Status printers (printers.go:1888, :3141, :2749).
use kubernetes_rs_middleware::table::{printer_columns, printer_row_cells};
use serde_json::json;

fn names(kind: &str) -> Vec<String> {
    printer_columns(kind)
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .collect()
}

#[test]
fn namespace_columns_are_upstream() {
    assert_eq!(names("Namespace"), ["Name", "Status", "Age"]);
    assert_eq!(names("NamespaceList"), ["Name", "Status", "Age"]);
}

#[test]
fn scale_has_unformatted_name_and_integer_columns() {
    let cols = printer_columns("Scale").unwrap();
    assert_eq!(
        cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        ["Name", "Desired", "Available", "Age"]
    );
    // Upstream's Scale Name column has no `Format: "name"`.
    assert_eq!(cols[0].format, "");
    assert_eq!(cols[1].column_type, "integer");
    let cells = printer_row_cells(
        "Scale",
        &json!({"metadata": {"name": "web"}, "spec": {"replicas": 3}, "status": {"replicas": 2}}),
    )
    .unwrap();
    assert_eq!((cells[1].clone(), cells[2].clone()), (json!(3), json!(2)));
}

#[test]
fn status_has_no_name_column() {
    assert_eq!(names("Status"), ["Status", "Reason", "Message"]);
    let cells = printer_row_cells(
        "Status",
        &json!({"kind": "Status", "status": "Failure", "reason": "NotFound", "message": "gone"}),
    )
    .unwrap();
    assert_eq!(cells, [json!("Failure"), json!("NotFound"), json!("gone")]);
}
