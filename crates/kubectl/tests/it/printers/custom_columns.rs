//! Ports of `staging/src/k8s.io/kubectl/pkg/cmd/get/customcolumn_test.go`.

use kubernetes_rs_kubectl::printers::custom_columns::{
    relaxed_json_path_expression, Column, CustomColumnsPrinter,
};
use serde_json::{json, Value};

fn col(h: &str, f: &str) -> Column {
    Column {
        header: h.to_string(),
        field_spec: f.to_string(),
    }
}

fn pod(name: &str) -> Value {
    json!({"kind": "Pod", "metadata": {"name": name}})
}

fn printer(columns: Vec<Column>) -> CustomColumnsPrinter {
    let mut p = CustomColumnsPrinter::from_spec("A:a", false).unwrap();
    p.columns = columns;
    p
}

#[test]
fn custom_columns_massage_jsonpath() {
    for (input, want) in [
        ("foo.bar", Some("{.foo.bar}")),
        ("{foo.bar}", Some("{.foo.bar}")),
        (".foo.bar", Some("{.foo.bar}")),
        ("{.foo.bar}", Some("{.foo.bar}")),
        ("", Some("")),
        ("{foo.bar", None),
        ("foo.bar}", None),
        ("{foo.bar}}", None),
        ("{{foo.bar}", None),
    ] {
        let got = relaxed_json_path_expression(input);
        match want {
            Some(w) => assert_eq!(got.as_deref(), Ok(w), "input {input:?}"),
            None => assert!(got.is_err(), "input {input:?}: {got:?}"),
        }
    }
}

#[test]
fn custom_columns_from_spec() {
    for spec in ["", "invalid", "invalid=foobar", "invalid,foobar:blah"] {
        assert!(
            CustomColumnsPrinter::from_spec(spec, false).is_err(),
            "{spec:?}"
        );
    }
    assert_eq!(
        CustomColumnsPrinter::from_spec("", false).unwrap_err(),
        "custom-columns format specified but no custom columns given"
    );
    assert_eq!(
        CustomColumnsPrinter::from_spec("invalid", false).unwrap_err(),
        "unexpected custom-columns spec: invalid, expected <header>:<json-path-expr>"
    );
    let p = CustomColumnsPrinter::from_spec("NAME:metadata.name,API_VERSION:apiVersion", false)
        .unwrap();
    assert_eq!(
        p.columns,
        vec![
            col("NAME", "{.metadata.name}"),
            col("API_VERSION", "{.apiVersion}")
        ]
    );

    let mut p = CustomColumnsPrinter::from_spec("API_VERSION:apiVersion", true).unwrap();
    let out = p.print_obj_aligned(&pod("x")).unwrap();
    assert!(!out.split_whitespace().any(|w| w == "API_VERSION"), "{out}");
}

const TEMPLATE_ONE: &str = "NAME               API_VERSION\n{metadata.name}    {apiVersion}";
const TEMPLATE_TWO: &str =
    "NAME               \t\tAPI_VERSION\n\t\t\t\t\t\t\t{metadata.name}    {apiVersion}";

#[test]
fn custom_columns_from_template() {
    for spec in ["", "invalid", "invalid=foobar", "invalid,foobar:blah"] {
        assert!(
            CustomColumnsPrinter::from_template(spec).is_err(),
            "{spec:?}"
        );
    }
    assert!(CustomColumnsPrinter::from_template("")
        .unwrap_err()
        .starts_with("invalid template, missing header line."));
    assert!(CustomColumnsPrinter::from_template("A B")
        .unwrap_err()
        .starts_with("invalid template, missing spec line."));
    assert_eq!(
        CustomColumnsPrinter::from_template("A B\n{a}").unwrap_err(),
        "number of headers (2) and field specifications (1) don't match"
    );
    for t in [TEMPLATE_ONE, TEMPLATE_TWO] {
        let p = CustomColumnsPrinter::from_template(t).unwrap();
        assert_eq!(
            p.columns,
            vec![
                col("NAME", "{.metadata.name}"),
                col("API_VERSION", "{.apiVersion}")
            ]
        );
    }
}

#[test]
fn custom_columns_print() {
    let name = || vec![col("NAME", "{.metadata.name}")];
    let two = || {
        vec![
            col("NAME", "{.metadata.name}"),
            col("API_VERSION", "{.apiVersion}"),
        ]
    };
    let list = |names: &[&str]| json!({"kind": "PodList", "items": names.iter().map(|n| pod(n)).collect::<Vec<_>>()});
    let mut baz = pod("foo");
    baz["apiVersion"] = json!("baz");
    let mut not_found = two();
    not_found.push(col("NOT_FOUND", "{.notFound}"));

    let cases: Vec<(Vec<Column>, Value, &str)> = vec![
        (name(), pod("foo"), "NAME\nfoo\n"),
        (name(), list(&["foo", "bar"]), "NAME\nfoo\nbar\n"),
        (two(), baz.clone(), "NAME   API_VERSION\nfoo    baz\n"),
        (
            not_found,
            baz,
            "NAME   API_VERSION   NOT_FOUND\nfoo    baz           <none>\n",
        ),
        (name(), list(&["\x1b \r"]), "NAME\n^[ \\r\n"),
    ];
    for (columns, obj, want) in cases {
        let mut p = printer(columns);
        assert_eq!(p.print_obj_aligned(&obj).unwrap(), want);
    }
}

/// Mimics how resource/get.go calls the printer: one `PrintObj` per object on
/// a shared tabwriter, so the header is printed once and widths are shared.
#[test]
fn custom_columns_individual_print_obj_on_existing_tabwriter() {
    let mut p = printer(vec![
        col("NAME", "{.metadata.name}"),
        col("LONG COLUMN NAME", "{.metadata.labels.label1}"),
        col("LABEL 2", "{.metadata.labels.label2}"),
    ]);
    let mk = |n: &str| json!({"kind": "Pod", "metadata": {"name": n, "labels": {"label1": n, "label2": n}}});
    let mut raw = String::new();
    for n in ["foo", "bar"] {
        raw.push_str(&p.print_obj(&mk(n)).unwrap());
    }
    assert_eq!(
        kubernetes_rs_kubectl::printers::table::tab_format(&raw),
        "NAME   LONG COLUMN NAME   LABEL 2\nfoo    foo                foo\nbar    bar                bar\n"
    );
}

#[test]
fn custom_columns_slice_print() {
    let obj = json!({
        "kind": "Pod",
        "metadata": {"name": "fake-name", "namespace": "fake-namespace"},
        "spec": {"containers": [{"name": "fake0"}, {"name": "fake1"}, {"name": "fake2"}, {"name": "fake3"}]},
    });
    let ok = |idx: &str, want: &str| {
        let spec = format!("CONTAINER:.spec.containers{idx}.name");
        let mut p = CustomColumnsPrinter::from_spec(&spec, false).unwrap();
        assert_eq!(
            p.print_obj_aligned(&obj).unwrap(),
            format!("CONTAINER\n{want}\n"),
            "{idx}"
        );
    };
    let err = |idx: &str| {
        let spec = format!("CONTAINER:.spec.containers{idx}.name");
        let mut p = CustomColumnsPrinter::from_spec(&spec, false).unwrap();
        assert!(p.print_obj_aligned(&obj).is_err(), "{idx}");
    };
    ok("[0]", "fake0");
    ok("[3]", "fake3");
    err("[5]");
    ok("[-1]", "fake3");
    ok("[-2]", "fake2");
    ok("[-4]", "fake0");
    err("[-5]");
    ok("[0:0]", "<none>");
    ok("[0:3]", "fake0,fake1,fake2");
    ok("[1:]", "fake1,fake2,fake3");
    err("[3:1]");
    ok("[0:-1]", "fake0,fake1,fake2");
    ok("[-1:]", "fake3");
    ok("[-4:]", "fake0,fake1,fake2,fake3");
    ok("[-3:-1]", "fake1,fake2");
    err("[-2:-3]");
    ok("[4:4]", "<none>");
    ok("[-5:-5]", "<none>");
}
