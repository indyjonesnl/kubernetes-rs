//! konnectivity `ProxyService` wire types, first slice of the GRPC egress
//! tunnel (#3463, gap api-server #18).
//!
//! Generated from `proto/konnectivity.proto`, a verbatim copy of
//! `sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client/client.proto`
//! (v0.31.2, the version vendored by kubernetes release-1.35, go.mod:220): `Packet`,
//! `PacketType`, `DialRequest`, `DialResponse`, `CloseRequest`,
//! `CloseResponse`, `CloseDial`, `Drain`, `Data`. The proto has no `package`, so
//! the service path is `/ProxyService/Proxy`, as in `client_grpc.pb.go`.
//! `egress_selector.rs` `UdsGrpcConnector` (upstream
//! `egress_selector.go:211` `udsGRPCConnector.connect` ->
//! `client.CreateSingleUseGrpcTunnel`) will drive the `Proxy` bidi stream with
//! these packets in the follow-up slice.

#![allow(clippy::all, clippy::pedantic)]

include!(concat!(env!("OUT_DIR"), "/_.rs"));

/// gRPC method path of `ProxyService.Proxy` (client_grpc.pb.go
/// `ProxyService_Proxy_FullMethodName`).
pub const PROXY_METHOD_PATH: &str = "/ProxyService/Proxy";

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn dial_request_packet_matches_go_wire_bytes() {
        // proto3 omits `type = DIAL_REQ (0)`; payload is field 2.
        let p = Packet {
            r#type: PacketType::DialReq as i32,
            payload: Some(packet::Payload::DialRequest(DialRequest {
                protocol: "tcp".into(),
                address: "a:1".into(),
                random: 7,
            })),
        };
        let mut want = vec![0x12, 0x0c, 0x0a, 0x03];
        want.extend_from_slice(b"tcp");
        want.extend_from_slice(&[0x12, 0x03]);
        want.extend_from_slice(b"a:1");
        want.extend_from_slice(&[0x18, 0x07]);
        assert_eq!(p.encode_to_vec(), want);
        assert_eq!(Packet::decode(want.as_slice()).unwrap(), p);
    }

    #[test]
    fn data_packet_matches_go_wire_bytes() {
        let p = Packet {
            r#type: PacketType::Data as i32,
            payload: Some(packet::Payload::Data(Data {
                connect_id: 1,
                error: String::new(),
                data: b"hi".to_vec(),
            })),
        };
        assert_eq!(
            p.encode_to_vec(),
            [0x08, 0x04, 0x22, 0x06, 0x08, 0x01, 0x1a, 0x02, b'h', b'i']
        );
    }

    #[test]
    fn packet_type_numbers_match_proto() {
        assert_eq!(PacketType::DialReq as i32, 0);
        assert_eq!(PacketType::DialRsp as i32, 1);
        assert_eq!(PacketType::CloseReq as i32, 2);
        assert_eq!(PacketType::CloseRsp as i32, 3);
        assert_eq!(PacketType::Data as i32, 4);
        assert_eq!(PacketType::DialCls as i32, 5);
        assert_eq!(PacketType::Drain as i32, 6);
    }

    #[test]
    fn dial_response_roundtrips_error_and_ids() {
        let p = Packet {
            r#type: PacketType::DialRsp as i32,
            payload: Some(packet::Payload::DialResponse(DialResponse {
                error: "no agent".into(),
                connect_id: 9,
                random: 7,
            })),
        };
        assert_eq!(Packet::decode(p.encode_to_vec().as_slice()).unwrap(), p);
    }
}
