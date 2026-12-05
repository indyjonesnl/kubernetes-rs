//! Unit tests moved from `src/etcd_endpoint.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::{Error, Result};
    pub use std::path::PathBuf;
    pub use tokio::net::{TcpListener, UnixStream};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_storage::etcd_endpoint::*;

    fn unix(p: &str, tls: bool) -> ParsedEndpoint {
        ParsedEndpoint::Unix {
            path: PathBuf::from(p),
            tls,
        }
    }

    #[test]
    fn absolute_path_form() {
        assert_eq!(
            parse_endpoint("unix:///run/kine.sock"),
            unix("/run/kine.sock", false)
        );
        assert_eq!(
            parse_endpoint("unixs:///run/kine.sock"),
            unix("/run/kine.sock", true)
        );
    }

    #[test]
    fn legacy_local_path_form() {
        assert_eq!(parse_endpoint("unix://kine.sock"), unix("kine.sock", false));
        assert_eq!(parse_endpoint("unixs://a/b.sock"), unix("a/b.sock", true));
    }

    #[test]
    fn canonical_grpc_form() {
        assert_eq!(parse_endpoint("unix:kine.sock"), unix("kine.sock", false));
        assert_eq!(
            parse_endpoint("unix:/run/kine.sock"),
            unix("/run/kine.sock", false)
        );
    }

    #[test]
    fn k0s_form_keeps_port_suffix_in_path() {
        assert_eq!(
            parse_endpoint("unix:///run/k0s/kine/kine.sock:2379"),
            unix("/run/k0s/kine/kine.sock:2379", false)
        );
    }

    #[test]
    fn tcp_endpoints_pass_through() {
        for ep in ["http://127.0.0.1:2379", "https://e:2379", "10.0.0.44:437"] {
            assert_eq!(parse_endpoint(ep), ParsedEndpoint::Passthrough(ep.into()));
        }
    }

    #[tokio::test]
    async fn bridge_splices_to_unix_socket() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = std::env::temp_dir().join(format!("etcd-ep-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("echo.sock:2379");
        let l = tokio::net::UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut b = [0u8; 4];
            s.read_exact(&mut b).await.unwrap();
            s.write_all(&b).await.unwrap();
        });
        let ep = format!("unix://{}", sock.display());
        let (eps, _bridges) = resolve_endpoints(vec![ep], false).await.unwrap();
        let mut c = tokio::net::TcpStream::connect(&eps[0]).await.unwrap();
        c.write_all(b"ping").await.unwrap();
        let mut b = [0u8; 4];
        c.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"ping");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn unixs_is_rejected_without_tls_and_bridged_with_it() {
        // `CredsRequire` with no credentials cannot connect.
        assert!(resolve_endpoints(vec!["unixs:///x.sock".into()], false)
            .await
            .is_err());
        // With a TLS configuration the bridge splices bytes; TLS stays end to end.
        let dir = std::env::temp_dir().join(format!("etcd-eps-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("kine.sock");
        let _l = tokio::net::UnixListener::bind(&sock).unwrap();
        let ep = format!("unixs://{}", sock.display());
        let (eps, bridges) = resolve_endpoints(vec![ep], true).await.unwrap();
        assert_eq!((eps.len(), bridges.len()), (1, 1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `schemeToCredsRequirement` (endpoint.go:62-82) against the single TLS
    /// configuration etcd-client applies to all endpoints.
    #[test]
    fn plan_tls_follows_creds_requirement() {
        use kubernetes_rs_storage::etcd_endpoint::{plan_tls, TlsPlan};
        let plan = |eps: &[&str]| plan_tls(&eps.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        // https / bare host:port: use the credentials.
        assert_eq!(
            plan(&["https://a:2379", "b:2379"]).unwrap(),
            TlsPlan::Use { server_name: None }
        );
        // http: credentials dropped, plain connection.
        assert_eq!(plan(&["http://a:2379"]).unwrap(), TlsPlan::Drop);
        assert_eq!(
            plan(&["http://a:2379", "http://b:2379"]).unwrap(),
            TlsPlan::Drop
        );
        // unix / unixs: credentials used, server name is the socket file name.
        assert_eq!(
            plan(&["unix:///run/kine.sock"]).unwrap(),
            TlsPlan::Use {
                server_name: Some("kine.sock".into())
            }
        );
        assert_eq!(
            plan(&["unixs:///run/k0s/kine.sock:2379"]).unwrap(),
            TlsPlan::Use {
                server_name: Some("kine.sock:2379".into())
            }
        );
        // One client, one TLS decision: unexpressible mixes are refused.
        assert!(plan(&["http://a:2379", "https://b:2379"]).is_err());
        assert!(plan(&["unix:///a.sock", "https://b:2379"]).is_err());
        assert!(plan(&["unix:///a.sock", "unix:///b.sock"]).is_err());
    }
}
