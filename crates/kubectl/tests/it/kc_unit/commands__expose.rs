//! `parseLabels` of expose.go; the command itself is covered by
//! `expose_builder.rs`.

mod expose_extras {
    use kubernetes_rs_kubectl::commands::expose::*;

    #[test]
    fn parse_label_spec_matches_upstream_errors() {
        let m = parse_label_spec("a=b,c=d").unwrap();
        assert_eq!(m["a"], "b");
        assert_eq!(m["c"], "d");
        assert_eq!(parse_label_spec("").unwrap_err(), "no label spec passed");
        assert_eq!(
            parse_label_spec("a=b=c").unwrap_err(),
            "unexpected label spec: a=b=c"
        );
        assert_eq!(
            parse_label_spec("=x").unwrap_err(),
            "unexpected empty label key"
        );
    }
}
