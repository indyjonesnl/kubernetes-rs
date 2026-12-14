//! Websocket channel framing for the remotecommand subprotocols, including the
//! `v5.channel.k8s.io` stream-close signal.
//!
//! First slice of the exec/attach websocket<->SPDY translator
//! (`staging/src/k8s.io/apiserver/pkg/util/proxy/streamtranslator.go`): the
//! frame codec only. Ported from apimachinery
//! `pkg/util/httpstream/wsstream/conn.go` (`IsWebSocketRequestWithStreamCloseProtocol`
//! :96, `protocolSupportsStreamClose` :318, `handle` :330-372, `write` :375-392)
//! and `pkg/util/remotecommand/constants.go` (`StreamProtocolV1..V5Name`,
//! `StreamClose = 255`, stream ids 0-4).
//!
//! The codec is transport-free (`&[u8]` in, [`Frame`] out) so the websocket
//! server and the SPDY client that complete the translator can share it.

use http::HeaderMap;

/// `remotecommand.StreamProtocolV1Name` / `wsstream.ChannelWebSocketProtocol`.
pub const CHANNEL_PROTOCOL: &str = "channel.k8s.io";
/// `wsstream.Base64ChannelWebSocketProtocol`.
pub const BASE64_CHANNEL_PROTOCOL: &str = "base64.channel.k8s.io";
/// `remotecommand.StreamProtocolV4Name` (adds the error channel with exit codes).
pub const STREAM_PROTOCOL_V4: &str = "v4.channel.k8s.io";
/// `remotecommand.StreamProtocolV5Name` (adds the CLOSE signal).
pub const STREAM_PROTOCOL_V5: &str = "v5.channel.k8s.io";

/// `remotecommand.StreamStdIn` .. `StreamResize`.
pub const STREAM_STDIN: u8 = 0;
pub const STREAM_STDOUT: u8 = 1;
pub const STREAM_STDERR: u8 = 2;
pub const STREAM_ERR: u8 = 3;
pub const STREAM_RESIZE: u8 = 4;
/// `remotecommand.StreamClose`: first byte of a v5 half-close message.
pub const STREAM_CLOSE: u8 = 255;

/// `protocolSupportsStreamClose` (conn.go:318): only v5.
pub fn protocol_supports_stream_close(protocol: &str) -> bool {
    protocol == STREAM_PROTOCOL_V5
}

/// `IsWebSocketRequestWithStreamCloseProtocol` (conn.go:96): a websocket
/// upgrade request offering `v5.channel.k8s.io`.
pub fn is_websocket_request_with_stream_close_protocol(headers: &HeaderMap) -> bool {
    if !crate::tunnel::is_websocket_request(headers) {
        return false;
    }
    crate::tunnel::first_header_protocols(headers)
        .iter()
        .any(|p| protocol_supports_stream_close(p))
}

/// How message payloads carry the channel byte (`codecType`, conn.go).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    /// Binary messages, channel number as the first byte.
    Raw,
    /// Text messages, channel as ASCII `'0'+n`, payload standard-base64.
    Base64,
}

impl Codec {
    /// The codec of a negotiated subprotocol (`base64.channel.k8s.io` is the
    /// only base64 one).
    pub fn for_protocol(protocol: &str) -> Self {
        if protocol == BASE64_CHANNEL_PROTOCOL {
            Codec::Base64
        } else {
            Codec::Raw
        }
    }
}

/// One decoded client->server message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Data for a channel (`DataFromSocket`).
    Data { channel: u8, data: Vec<u8> },
    /// v5 half-close of `channel` (conn.go:346-360).
    Close { channel: u8 },
}

/// Why a message ends the connection (`handle` `break`s) or is dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// Empty message: ignored (`len(data) == 0 { continue }`).
    Empty,
    /// "Single channel byte should follow stream close signal" (conn.go:347-349): fatal.
    BadClose { len: usize },
    /// A base64 payload that does not decode.
    BadBase64,
}

/// Go `base64.StdEncoding` decoder: standard alphabet, canonical padding
/// required, and (unlike `Encoding.Strict()`) unused trailing bits ignored,
/// so `"Zh=="` decodes to `"f"`.
fn go_std_decoder() -> &'static base64::engine::GeneralPurpose {
    use base64::engine::{general_purpose, DecodePaddingMode, GeneralPurpose};
    static ENGINE: std::sync::OnceLock<GeneralPurpose> = std::sync::OnceLock::new();
    ENGINE.get_or_init(|| {
        GeneralPurpose::new(
            &base64::alphabet::STANDARD,
            general_purpose::GeneralPurposeConfig::new()
                .with_decode_allow_trailing_bits(true)
                .with_decode_padding_mode(DecodePaddingMode::RequireCanonical),
        )
    })
}

/// `Conn.handle` message parsing (conn.go:330-372). `num_channels` is
/// `len(conn.channels)`; the close channel is range-checked by the caller
/// (conn.go:351 breaks the connection on an invalid one), data for an unknown
/// channel is dropped by the caller (conn.go:366-369).
pub fn decode_frame(
    codec: Codec,
    supports_stream_close: bool,
    msg: &[u8],
) -> Result<Frame, FrameError> {
    use base64::Engine;
    let Some((&first, rest)) = msg.split_first() else {
        return Err(FrameError::Empty);
    };
    if supports_stream_close && first == STREAM_CLOSE {
        return match rest {
            [channel] => Ok(Frame::Close { channel: *channel }),
            _ => Err(FrameError::BadClose { len: rest.len() }),
        };
    }
    let channel = match codec {
        Codec::Raw => first,
        Codec::Base64 => first.wrapping_sub(b'0'),
    };
    let data = match codec {
        Codec::Raw => rest.to_vec(),
        Codec::Base64 => {
            // Go's base64.StdEncoding.Decode (conn.go:434) skips '\r' and
            // '\n' anywhere in the input; everything else stays strict padded.
            let stripped: Vec<u8> = rest
                .iter()
                .copied()
                .filter(|b| !matches!(b, b'\r' | b'\n'))
                .collect();
            go_std_decoder()
                .decode(stripped)
                .map_err(|_| FrameError::BadBase64)?
        }
    };
    Ok(Frame::Data { channel, data })
}

/// `Conn.write` (conn.go:375-392): the server->client message for `data` on
/// channel `num`. Binary for [`Codec::Raw`], text (as bytes) for [`Codec::Base64`].
pub fn encode_frame(codec: Codec, num: u8, data: &[u8]) -> Vec<u8> {
    use base64::Engine;
    match codec {
        Codec::Raw => {
            let mut f = Vec::with_capacity(data.len() + 1);
            f.push(num);
            f.extend_from_slice(data);
            f
        }
        Codec::Base64 => {
            let mut f = vec![b'0'.wrapping_add(num)];
            f.extend_from_slice(
                base64::engine::general_purpose::STANDARD
                    .encode(data)
                    .as_bytes(),
            );
            f
        }
    }
}

/// The v5 CLOSE message for `channel` (what a client sends: `[255, channel]`).
pub fn close_frame(channel: u8) -> [u8; 2] {
    [STREAM_CLOSE, channel]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ws_headers(protocols: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("connection", "Upgrade".parse().unwrap());
        h.insert("upgrade", "websocket".parse().unwrap());
        h.insert("sec-websocket-protocol", protocols.parse().unwrap());
        h
    }

    // conn_test.go TestIsWebSocketRequestWithStreamCloseProtocol-style cases.
    #[test]
    fn detects_v5_websocket_only() {
        assert!(is_websocket_request_with_stream_close_protocol(
            &ws_headers("v5.channel.k8s.io")
        ));
        assert!(is_websocket_request_with_stream_close_protocol(
            &ws_headers("v4.channel.k8s.io, v5.channel.k8s.io")
        ));
        assert!(!is_websocket_request_with_stream_close_protocol(
            &ws_headers("v4.channel.k8s.io")
        ));
        let mut spdy = HeaderMap::new();
        spdy.insert("connection", "Upgrade".parse().unwrap());
        spdy.insert("upgrade", "SPDY/3.1".parse().unwrap());
        spdy.insert(
            "sec-websocket-protocol",
            "v5.channel.k8s.io".parse().unwrap(),
        );
        assert!(!is_websocket_request_with_stream_close_protocol(&spdy));
    }

    // doc.go example session: "foo\n" on stdin, then CLOSE stdin.
    #[test]
    fn decodes_data_and_close_for_v5() {
        let f = decode_frame(Codec::Raw, true, &[0, 102, 111, 111, 10]).unwrap();
        assert_eq!(
            f,
            Frame::Data {
                channel: STREAM_STDIN,
                data: b"foo\n".to_vec()
            }
        );
        assert_eq!(
            decode_frame(Codec::Raw, true, &close_frame(STREAM_STDIN)).unwrap(),
            Frame::Close { channel: 0 }
        );
    }

    // conn.go:347-349: a close message must be exactly two bytes.
    #[test]
    fn close_must_carry_exactly_one_channel_byte() {
        assert_eq!(
            decode_frame(Codec::Raw, true, &[255]),
            Err(FrameError::BadClose { len: 0 })
        );
        assert_eq!(
            decode_frame(Codec::Raw, true, &[255, 0, 1]),
            Err(FrameError::BadClose { len: 2 })
        );
    }

    // Without v5 negotiated, 255 is an ordinary channel number.
    #[test]
    fn close_signal_only_with_v5() {
        assert_eq!(
            decode_frame(Codec::Raw, false, &[255, 7]).unwrap(),
            Frame::Data {
                channel: 255,
                data: vec![7]
            }
        );
    }

    #[test]
    fn empty_message_is_ignored() {
        assert_eq!(decode_frame(Codec::Raw, true, &[]), Err(FrameError::Empty));
    }

    // doc.go: base64 channel protocol example ("0" + base64("foo\n")).
    #[test]
    fn base64_codec_roundtrip() {
        let enc = encode_frame(Codec::Base64, 1, b"\n");
        assert_eq!(enc, b"1Cg==");
        assert_eq!(
            decode_frame(Codec::Base64, false, &enc).unwrap(),
            Frame::Data {
                channel: 1,
                data: b"\n".to_vec()
            }
        );
        assert_eq!(encode_frame(Codec::Raw, 2, b"x"), vec![2, b'x']);
        assert_eq!(
            decode_frame(Codec::Base64, false, b"1!!"),
            Err(FrameError::BadBase64)
        );
    }

    // conn.go:434 base64.StdEncoding.Decode ignores \r and \n only.
    #[test]
    fn base64_decode_matches_go_newline_skipping() {
        let ok = |m: &[u8]| match decode_frame(Codec::Base64, false, m) {
            Ok(Frame::Data { data, .. }) => Some(data),
            _ => None,
        };
        assert_eq!(ok(b"1Zm9vCg=="), Some(b"foo\n".to_vec()));
        assert_eq!(ok(b"1Zm9v\nCg=="), Some(b"foo\n".to_vec()));
        assert_eq!(ok(b"1Zm9v\r\nCg=="), Some(b"foo\n".to_vec()));
        assert_eq!(ok(b"1Zm9vCg==\n"), Some(b"foo\n".to_vec()));
        assert_eq!(ok(b"1Zm9vCg=\n="), Some(b"foo\n".to_vec()));
        assert_eq!(ok(b"1Zm9 vCg=="), None);
        assert_eq!(ok(b"1Zm9v!g=="), None);
        assert_eq!(ok(b"1Zm9vCg"), None);
        // Go StdEncoding is not Strict(): non-zero trailing bits are ignored.
        assert_eq!(ok(b"1Zh=="), Some(b"f".to_vec()));
        assert_eq!(ok(b"1Zg=="), Some(b"f".to_vec()));
        assert_eq!(ok(b"1Zg"), None);
        assert_eq!(ok(b"1Zm9vCg="), None);
        assert_eq!(ok(b"1Zm9\tvCg=="), None);
    }

    // conn.go:101: Header.Get reads only the first Sec-WebSocket-Protocol field.
    #[test]
    fn only_first_protocol_header_field_counts() {
        let mut h = ws_headers("v4.channel.k8s.io");
        h.append(
            "sec-websocket-protocol",
            "v5.channel.k8s.io".parse().unwrap(),
        );
        assert!(!is_websocket_request_with_stream_close_protocol(&h));
        let mut h = ws_headers("v5.channel.k8s.io");
        h.append(
            "sec-websocket-protocol",
            "v4.channel.k8s.io".parse().unwrap(),
        );
        assert!(is_websocket_request_with_stream_close_protocol(&h));
    }

    #[test]
    fn codec_follows_protocol() {
        assert_eq!(Codec::for_protocol(BASE64_CHANNEL_PROTOCOL), Codec::Base64);
        assert_eq!(Codec::for_protocol(STREAM_PROTOCOL_V5), Codec::Raw);
        assert!(protocol_supports_stream_close(STREAM_PROTOCOL_V5));
        assert!(!protocol_supports_stream_close(STREAM_PROTOCOL_V4));
    }
}
