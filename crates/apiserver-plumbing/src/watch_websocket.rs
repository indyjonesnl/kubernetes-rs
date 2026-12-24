//! WATCH over WebSocket: one message per `WatchEvent`.
//!
//! Port of `serveWatchHandler`'s `wsstream.IsWebSocketRequest` branch and
//! `WatchServer.HandleWS` (`apiserver/pkg/endpoints/handlers/watch.go`), with
//! the handshake of `golang.org/x/net/websocket`'s `Handler` that serves it
//! (`server.go`, `hybi.go`). The watch handlers and the content negotiation
//! produce the chunked stream; this layer, outside them, cuts it back into its
//! events: newline-terminated JSON as text messages, length-delimited protobuf
//! as binary messages without the length, and each data item of a CBOR
//! sequence as a binary message.

use axum::body::Body;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request};
use axum::http::{header, request::Parts, HeaderMap, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use kubernetes_rs_cel::cel_format::parse_request_uri;

use crate::apiserver_request_metrics::WatchStream;
use kubernetes_rs_middleware::cbor;

/// How the events of a watch stream are delimited (`cbor/framer.go`,
/// `protobuf.LengthDelimitedFramer`, `json.Framer`).
#[derive(Clone, Copy, PartialEq)]
enum Framing {
    Json,
    Protobuf,
    CborSequence,
}

impl Framing {
    fn of(content_type: &str) -> Self {
        if content_type.starts_with("application/vnd.kubernetes.protobuf") {
            Framing::Protobuf
        } else if content_type.starts_with(cbor::CBOR_SEQUENCE_CONTENT_TYPE) {
            Framing::CborSequence
        } else {
            Framing::Json
        }
    }
}

/// `wsstream.IsWebSocketRequest` (apimachinery `wsstream/conn.go`).
fn is_web_socket_request(headers: &HeaderMap) -> bool {
    headers
        .get(header::UPGRADE)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
        && headers.get_all(header::CONNECTION).iter().any(|v| {
            v.to_str().is_ok_and(|v| {
                v.split(',')
                    .any(|t| t.trim().eq_ignore_ascii_case("upgrade"))
            })
        })
}

/// The handshake checks of `ReadHandshake`, `checkOrigin` and
/// `AcceptHandshake`, in that order; `Ok` is the one offered subprotocol.
fn check_handshake(parts: &Parts) -> Result<Option<String>, Box<Response>> {
    let headers = &parts.headers;
    let text = |name: header::HeaderName| headers.get(name).and_then(|v| v.to_str().ok());
    let refuse = |status: StatusCode| Err(Box::new(status.into_response()));
    if parts.method != Method::GET {
        return refuse(StatusCode::METHOD_NOT_ALLOWED);
    }
    if text(header::SEC_WEBSOCKET_KEY)
        .unwrap_or_default()
        .is_empty()
    {
        return refuse(StatusCode::BAD_REQUEST);
    }
    if text(header::SEC_WEBSOCKET_VERSION) != Some("13") {
        let version = [(header::SEC_WEBSOCKET_VERSION, "13")];
        return Err(Box::new((StatusCode::BAD_REQUEST, version).into_response()));
    }
    // `ReadHandshake`'s `Location`: the URL the `Host` makes must parse.
    let host = headers.get(header::HOST).map(|v| v.as_bytes());
    let location = [b"ws://", host.unwrap_or_default(), b"/"].concat();
    if parse_request_uri(&location).is_err() {
        return refuse(StatusCode::BAD_REQUEST);
    }
    // `hybi.go` `Origin` is `url.ParseRequestURI` of the header, whose bytes
    // need not be UTF-8. A missing or empty one is refused too ("null
    // origin"), as `ParseRequestURI` refuses the empty string.
    let origin = headers.get(header::ORIGIN).map(|v| v.as_bytes());
    if parse_request_uri(origin.unwrap_or_default()).is_err() {
        return refuse(StatusCode::FORBIDDEN);
    }
    let protocol = text(header::SEC_WEBSOCKET_PROTOCOL)
        .unwrap_or_default()
        .trim();
    if protocol.contains(',') {
        return refuse(StatusCode::BAD_REQUEST);
    }
    Ok((!protocol.is_empty()).then(|| protocol.to_string()))
}

/// Serve a watch asked for as a WebSocket. Every other response, a proxied
/// upgrade included, passes through.
pub async fn watch_websocket(request: Request, next: Next) -> Response {
    if !is_web_socket_request(request.headers()) {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    // `OnUpgrade` is shared by the clone, so a proxy handler still has it.
    let mut upgrade_parts = parts.clone();
    let response = next.run(Request::from_parts(parts, body)).await;
    if response.status() != StatusCode::OK || response.extensions().get::<WatchStream>().is_none() {
        return response;
    }
    let protocol = match check_handshake(&upgrade_parts) {
        Ok(protocol) => protocol,
        Err(refusal) => return *refusal,
    };
    let upgrade = match WebSocketUpgrade::from_request_parts(&mut upgrade_parts, &()).await {
        Ok(upgrade) => upgrade,
        Err(rejection) => return rejection.into_response(),
    };
    let framing = Framing::of(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default(),
    );
    let body = response.into_body();
    upgrade
        .protocols(protocol)
        .on_upgrade(move |socket| handle_ws(socket, body, framing))
}

/// The next whole event of `buffer`, if it holds one.
fn next_event(buffer: &mut Vec<u8>, framing: Framing) -> Option<Vec<u8>> {
    match framing {
        Framing::Json => {
            let end = buffer.iter().position(|b| *b == b'\n')?;
            Some(buffer.drain(..=end).collect())
        }
        Framing::Protobuf => {
            let length = u32::from_be_bytes(buffer.get(..4)?.try_into().ok()?) as usize;
            let end = length.checked_add(4)?;
            (buffer.len() >= end).then(|| buffer.drain(..end).skip(4).collect())
        }
        Framing::CborSequence => {
            let end = cbor::first_item_len(buffer)?;
            Some(buffer.drain(..end).collect())
        }
    }
}

/// `HandleWS`: send each event until the watch ends or the client closes.
/// What the client sends is ignored (`wsstream.IgnoreReceives`).
async fn handle_ws(mut socket: WebSocket, body: Body, framing: Framing) {
    let mut events = body.into_data_stream();
    let mut buffer = Vec::new();
    loop {
        tokio::select! {
            received = socket.recv() => match received {
                Some(Ok(_)) => continue,
                _ => return,
            },
            chunk = events.next() => {
                let Some(Ok(chunk)) = chunk else { break };
                buffer.extend_from_slice(&chunk);
                while let Some(event) = next_event(&mut buffer, framing) {
                    // `EncodesAsText`: only JSON is.
                    let message = if framing == Framing::Json {
                        Message::Text(String::from_utf8_lossy(&event).into_owned())
                    } else {
                        Message::Binary(event)
                    };
                    if socket.send(message).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
    // `ws.Close()`: a normal closure.
    let close = CloseFrame {
        code: 1000,
        reason: "".into(),
    };
    let _ = socket.send(Message::Close(Some(close))).await;
}
