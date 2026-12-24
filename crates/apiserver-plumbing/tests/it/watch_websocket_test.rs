//! `endpoints/handlers/watch.go` `HandleWS`: a watch asked for as a
//! WebSocket is one message per event.

use axum::body::Body;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use futures::StreamExt;
use kubernetes_rs_apiserver_plumbing::apiserver_request_metrics::WatchStream;
use kubernetes_rs_apiserver_plumbing::watch_websocket::watch_websocket;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Error, Message};

/// A watch response whose chunks split and join the events.
fn watch(content_type: &'static str, chunks: &'static [&'static [u8]]) -> Response {
    let stream = futures::stream::iter(chunks.iter().map(|c| Ok::<_, std::io::Error>(c.to_vec())));
    Response::builder()
        .header("content-type", content_type)
        .extension(WatchStream)
        .body(Body::from_stream(stream))
        .unwrap()
}

async fn serve() -> std::net::SocketAddr {
    let app = Router::new()
        .route(
            "/json",
            get(|| async { watch("application/json", &[b"{\"a\":", b"1}\n{\"b\":2}\n"]) }),
        )
        .route(
            "/protobuf",
            get(|| async {
                watch(
                    "application/vnd.kubernetes.protobuf;stream=watch",
                    &[b"\0\0\0\x02a", b"b\0\0\0\x01c"],
                )
            }),
        )
        .route(
            "/cbor",
            // Two items, `{"a": 1}` and `[2]`, the chunks splitting both.
            get(|| async {
                watch(
                    "application/cbor-seq",
                    &[b"\xa1\x61a", b"\x01\x81", b"\x02"],
                )
            }),
        )
        .layer(axum::middleware::from_fn(watch_websocket));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address
}

async fn messages(path: &str, origin: Option<&str>) -> Result<Vec<Message>, Box<Error>> {
    let url = format!("ws://{}{path}", serve().await);
    let mut request = url.into_client_request()?;
    if let Some(origin) = origin {
        request
            .headers_mut()
            .insert("origin", origin.parse().unwrap());
    }
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await?;
    let mut out = Vec::new();
    while let Some(message) = socket.next().await {
        match message? {
            Message::Close(_) => break,
            message => out.push(message),
        }
    }
    Ok(out)
}

#[tokio::test]
async fn each_event_is_one_message() {
    let origin = Some("http://localhost");
    let json = messages("/json", origin).await.unwrap();
    let text: Vec<&str> = json.iter().map(|m| m.to_text().unwrap()).collect();
    assert_eq!(text, ["{\"a\":1}\n", "{\"b\":2}\n"]);
    let protobuf = messages("/protobuf", origin).await.unwrap();
    assert!(protobuf.iter().all(Message::is_binary));
    let data: Vec<Vec<u8>> = protobuf.into_iter().map(Message::into_data).collect();
    assert_eq!(data, [b"ab".to_vec(), b"c".to_vec()]);
    let cbor = messages("/cbor", origin).await.unwrap();
    assert!(cbor.iter().all(Message::is_binary));
    let data: Vec<Vec<u8>> = cbor.into_iter().map(Message::into_data).collect();
    assert_eq!(data, [b"\xa1\x61a\x01".to_vec(), b"\x81\x02".to_vec()]);
}

/// `websocket.Handler`'s `checkOrigin`.
#[tokio::test]
async fn a_request_without_an_origin_is_forbidden() {
    let error = messages("/json", None).await.unwrap_err();
    let Error::Http(response) = *error else {
        panic!("expected a refused handshake");
    };
    assert_eq!(response.status(), 403);
}

/// `ReadHandshake`, `checkOrigin` and `AcceptHandshake` of
/// `golang.org/x/net/websocket`.
#[tokio::test]
async fn the_handshake_is_checked_like_x_net_websocket() {
    let address = serve().await;
    for (name, value, status) in [
        ("sec-websocket-key", "", 400),
        ("sec-websocket-version", "8", 400),
        ("sec-websocket-protocol", "a, b", 400),
        ("sec-websocket-protocol", "a", 101),
        ("origin", "null", 403),
        ("origin", "localhost", 403),
        ("origin", "localhost:8080", 101),
        ("origin", "/path", 101),
        // `url.ParseRequestURI`: results of Go 1.26 with `default=go1.25`.
        ("origin", "*", 101),
        ("origin", "", 403),
        ("origin", "http://[", 403),
        ("origin", "http://[::1", 403),
        ("origin", "http://[::1]", 101),
        ("origin", "http://[::1]:80", 101),
        ("origin", "http://[fe80::1%25en0]", 101),
        ("origin", "http://[1.2.3.4]", 403),
        ("origin", "http://a[::1]", 403),
        ("origin", "http://::1", 101),
        ("origin", "http://a:b", 403),
        ("origin", "http://a:80", 101),
        ("origin", "http://a b", 403),
        ("origin", "http://a%zz", 403),
        ("origin", "http://a%41", 403),
        ("origin", "http://u ser@a", 403),
        ("origin", "http://user@a", 101),
        ("origin", "/%zz", 403),
        ("origin", "http://a/%2", 403),
        ("origin", "://a", 403),
        ("origin", "a b", 403),
        ("origin", "http://é", 101),
        ("host", "[", 400),
        ("host", "a:b", 400),
    ] {
        let mut request = format!("ws://{address}/json")
            .into_client_request()
            .unwrap();
        let headers = request.headers_mut();
        headers.insert("origin", "http://localhost".parse().unwrap());
        headers.insert(name, HeaderValue::from_bytes(value.as_bytes()).unwrap());
        // The raw status: the client would reject some accepted handshakes.
        let response = raw_status(address, &request).await;
        assert_eq!(response, status, "{name}: {value:?}");
    }
}

async fn raw_status(address: std::net::SocketAddr, request: &Request) -> u16 {
    let mut head = format!("GET {} HTTP/1.1\r\n", request.uri().path());
    for (name, value) in request.headers() {
        let value = std::str::from_utf8(value.as_bytes()).unwrap();
        head += &format!("{name}: {value}\r\n");
    }
    head += "\r\n";
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).await.unwrap();
    line.split(' ').nth(1).unwrap().parse().unwrap()
}
