//! `probe.ProbeDialer` (pkg/probe/dialer_others.go).

use std::time::Duration;

use kubernetes_rs_kubelet_runtime::cri_runtime::probe_dialer::dial;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn probe_connections_linger_for_one_second_and_still_close_cleanly() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let stream = dial(addr).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    assert_eq!(
        stream.socket().linger().unwrap(),
        Some(Duration::from_secs(1))
    );
    assert!(stream.socket().tcp_nodelay().unwrap());

    drop(stream);
    // A FIN, not a reset.
    assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
}
