//! Unit tests moved from `src/commands/autoscale.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use kubernetes_rs_client::http::ApiClient;
    pub use serde_json::{json, Value};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::autoscale::*;

    #[test]
    fn parse_resource_input_as_upstream() {
        use MetricTarget::{AverageValue, Utilization};
        for (input, resource, want) in [
            ("70%", "cpu", Utilization(70)),
            ("500m", "cpu", AverageValue("500m".into())),
            ("500", "cpu", AverageValue("500m".into())),
            (" 200 ", "memory", AverageValue("200Mi".into())),
            ("1Gi", "memory", AverageValue("1Gi".into())),
        ] {
            assert_eq!(
                parse_resource_input(input, resource).unwrap(),
                want,
                "{input}"
            );
        }
        for (input, error) in [
            ("-1%", "invalid percentage value: -1"),
            ("x%", "invalid percentage value: x"),
            ("lots", "invalid resource cpu value: lots"),
            ("", "empty input"),
        ] {
            assert_eq!(
                parse_resource_input(input, "cpu").unwrap_err().to_string(),
                error
            );
        }
        // `%g` without a precision is the shortest form, not six digits, and
        // turns to an exponent from 1e+06, which takes no suffix.
        assert_eq!(
            parse_resource_input("123.456", "cpu").unwrap(),
            AverageValue("123456u".into())
        );
        assert!(parse_resource_input("1000000", "cpu").is_err());
    }

    #[test]
    fn test_create_query() {
        use kubernetes_rs_kubectl::commands::create_common::DryRunStrategy;
        assert_eq!(create_query(DryRunStrategy::None, None), "");
        assert_eq!(
            create_query(DryRunStrategy::Server, Some("kubectl-autoscale")),
            "?fieldManager=kubectl-autoscale&dryRun=All"
        );
        assert_eq!(create_query(DryRunStrategy::Client, None), "");
        assert_eq!(
            create_query(DryRunStrategy::None, Some("my mgr&a=b%")),
            "?fieldManager=my%20mgr%26a%3Db%25"
        );
    }
}
