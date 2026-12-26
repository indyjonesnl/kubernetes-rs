//! Unit tests moved from `src/commands/edit.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use kubernetes_rs_client::http::ApiClient;
    pub use std::env;
    pub use std::fs;
    pub use std::process::Command;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::edit::*;

    #[test]
    fn to_crlf_converts_lf_once() {
        assert_eq!(to_crlf("a\nb\r\nc"), "a\r\nb\r\nc");
        assert_eq!(to_crlf(""), "");
    }
}
