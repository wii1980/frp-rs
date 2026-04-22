use std::collections::HashMap;

use serde::{Deserialize, Serialize};

pub const TYPE_LOGIN: u8 = b'o';
pub const TYPE_LOGIN_RESP: u8 = b'1';
pub const TYPE_NEW_PROXY: u8 = b'p';
pub const TYPE_NEW_PROXY_RESP: u8 = b'2';
pub const TYPE_CLOSE_PROXY: u8 = b'c';
pub const TYPE_NEW_WORK_CONN: u8 = b'w';
pub const TYPE_REQ_WORK_CONN: u8 = b'r';
pub const TYPE_START_WORK_CONN: u8 = b's';
pub const TYPE_NEW_VISITOR_CONN: u8 = b'v';
pub const TYPE_NEW_VISITOR_CONN_RESP: u8 = b'3';
pub const TYPE_PING: u8 = b'h';
pub const TYPE_PONG: u8 = b'4';
pub const TYPE_UDP_PACKET: u8 = b'u';
pub const TYPE_NAT_HOLE_VISITOR: u8 = b'i';
pub const TYPE_NAT_HOLE_CLIENT: u8 = b'n';
pub const TYPE_NAT_HOLE_RESP: u8 = b'm';
pub const TYPE_NAT_HOLE_SID: u8 = b'5';
pub const TYPE_NAT_HOLE_REPORT: u8 = b'6';

pub const MAX_MSG_LENGTH: i64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct ClientSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub always_auth_pass: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct Login {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub privilege_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metas: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_spec: Option<ClientSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_count: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct LoginResp {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NewProxy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_encryption: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_compression: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metas: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_port: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_domains: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subdomain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locations: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_pwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_header_rewrite: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_headers: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_by_http_user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sk: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_users: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multiplexer: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NewProxyResp {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct CloseProxy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NewWorkConn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub privilege_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(default)]
pub struct ReqWorkConn {}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct StartWorkConn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub src_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub src_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NewVisitorConn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_encryption: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_compression: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NewVisitorConnResp {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct Ping {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub privilege_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct Pong {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct UdpPacket {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "base64_bytes",
        rename = "c"
    )]
    pub content: Option<Vec<u8>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "udp_addr",
        rename = "l"
    )]
    pub local_addr: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "udp_addr",
        rename = "r"
    )]
    pub remote_addr: Option<String>,
}

mod udp_addr {
    use serde::{Deserialize, Deserializer, Serializer};

    #[derive(serde::Serialize, serde::Deserialize)]
    struct GoUDPAddr {
        #[serde(default, rename = "IP")]
        #[allow(clippy::struct_field_names)]
        ip: String,
        #[serde(default, rename = "Port")]
        port: u16,
        #[serde(default, rename = "Zone")]
        zone: String,
    }

    #[allow(clippy::ref_option)]
    pub fn serialize<S: Serializer>(addr: &Option<String>, s: S) -> Result<S::Ok, S::Error> {
        match addr {
            Some(addr_str) => {
                let parsed: std::net::SocketAddr = addr_str.parse().map_err(|e| {
                    serde::ser::Error::custom(format!("invalid addr {addr_str}: {e}"))
                })?;
                let go = GoUDPAddr {
                    ip: parsed.ip().to_string(),
                    port: parsed.port(),
                    zone: String::new(),
                };
                s.serialize_some(&go)
            }
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
        let go: Option<GoUDPAddr> = Option::deserialize(d)?;
        match go {
            Some(a) if !a.ip.is_empty() => Ok(Some(format!("{}:{}", a.ip, a.port))),
            Some(_) | None => Ok(None),
        }
    }
}

mod base64_bytes {
    use base64::prelude::*;
    use serde::{Deserialize, Deserializer, Serializer};

    #[allow(clippy::ref_option)]
    pub fn serialize<S: Serializer>(data: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match data {
            Some(bytes) => {
                let encoded = BASE64_STANDARD.encode(bytes);
                s.serialize_some(&encoded)
            }
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        let opt: Option<String> = Option::deserialize(d)?;
        match opt {
            Some(s) => BASE64_STANDARD
                .decode(&s)
                .map(Some)
                .map_err(serde::de::Error::custom),
            None => Ok(None),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NatHoleVisitor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_check: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapped_addrs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assisted_addrs: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NatHoleClient {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapped_addrs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assisted_addrs: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct PortsRange {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NatHoleDetectBehavior {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_delay_ms: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_timeout: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_ports: Option<Vec<PortsRange>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_random_ports: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_random_ports: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NatHoleResp {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_addrs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assisted_addrs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detect_behavior: Option<NatHoleDetectBehavior>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NatHoleSid {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nonce: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct NatHoleReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub success: Option<bool>,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum Message {
    Login(Login),
    LoginResp(LoginResp),
    NewProxy(NewProxy),
    NewProxyResp(NewProxyResp),
    CloseProxy(CloseProxy),
    NewWorkConn(NewWorkConn),
    ReqWorkConn(ReqWorkConn),
    StartWorkConn(StartWorkConn),
    NewVisitorConn(NewVisitorConn),
    NewVisitorConnResp(NewVisitorConnResp),
    Ping(Ping),
    Pong(Pong),
    UdpPacket(UdpPacket),
    NatHoleVisitor(NatHoleVisitor),
    NatHoleClient(NatHoleClient),
    NatHoleResp(NatHoleResp),
    NatHoleSid(NatHoleSid),
    NatHoleReport(NatHoleReport),
}

impl Message {
    #[must_use]
    pub fn msg_type(&self) -> u8 {
        match self {
            Self::Login(_) => TYPE_LOGIN,
            Self::LoginResp(_) => TYPE_LOGIN_RESP,
            Self::NewProxy(_) => TYPE_NEW_PROXY,
            Self::NewProxyResp(_) => TYPE_NEW_PROXY_RESP,
            Self::CloseProxy(_) => TYPE_CLOSE_PROXY,
            Self::NewWorkConn(_) => TYPE_NEW_WORK_CONN,
            Self::ReqWorkConn(_) => TYPE_REQ_WORK_CONN,
            Self::StartWorkConn(_) => TYPE_START_WORK_CONN,
            Self::NewVisitorConn(_) => TYPE_NEW_VISITOR_CONN,
            Self::NewVisitorConnResp(_) => TYPE_NEW_VISITOR_CONN_RESP,
            Self::Ping(_) => TYPE_PING,
            Self::Pong(_) => TYPE_PONG,
            Self::UdpPacket(_) => TYPE_UDP_PACKET,
            Self::NatHoleVisitor(_) => TYPE_NAT_HOLE_VISITOR,
            Self::NatHoleClient(_) => TYPE_NAT_HOLE_CLIENT,
            Self::NatHoleResp(_) => TYPE_NAT_HOLE_RESP,
            Self::NatHoleSid(_) => TYPE_NAT_HOLE_SID,
            Self::NatHoleReport(_) => TYPE_NAT_HOLE_REPORT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_type_constants_match_go() {
        assert_eq!(TYPE_LOGIN, b'o');
        assert_eq!(TYPE_LOGIN_RESP, b'1');
        assert_eq!(TYPE_NEW_PROXY, b'p');
        assert_eq!(TYPE_NEW_PROXY_RESP, b'2');
        assert_eq!(TYPE_CLOSE_PROXY, b'c');
        assert_eq!(TYPE_NEW_WORK_CONN, b'w');
        assert_eq!(TYPE_REQ_WORK_CONN, b'r');
        assert_eq!(TYPE_START_WORK_CONN, b's');
        assert_eq!(TYPE_NEW_VISITOR_CONN, b'v');
        assert_eq!(TYPE_NEW_VISITOR_CONN_RESP, b'3');
        assert_eq!(TYPE_PING, b'h');
        assert_eq!(TYPE_PONG, b'4');
        assert_eq!(TYPE_UDP_PACKET, b'u');
        assert_eq!(TYPE_NAT_HOLE_VISITOR, b'i');
        assert_eq!(TYPE_NAT_HOLE_CLIENT, b'n');
        assert_eq!(TYPE_NAT_HOLE_RESP, b'm');
        assert_eq!(TYPE_NAT_HOLE_SID, b'5');
        assert_eq!(TYPE_NAT_HOLE_REPORT, b'6');
    }

    #[test]
    fn test_login_json_field_names() {
        let login = Login {
            privilege_key: Some("test".into()),
            run_id: Some("id".into()),
            pool_count: Some(5),
            ..Default::default()
        };
        let json = serde_json::to_string(&login).unwrap();
        assert!(json.contains("privilege_key"));
        assert!(json.contains("run_id"));
        assert!(json.contains("pool_count"));
    }

    #[test]
    fn test_login_serialization_roundtrip() {
        let login = Login {
            version: Some("0.60.0".into()),
            hostname: Some("test-host".into()),
            os: Some("linux".into()),
            arch: Some("amd64".into()),
            user: Some("admin".into()),
            privilege_key: Some("abc123".into()),
            timestamp: Some(1_700_000_000),
            run_id: Some("run-123".into()),
            pool_count: Some(5),
            ..Default::default()
        };
        let json = serde_json::to_string(&login).unwrap();
        let decoded: Login = serde_json::from_str(&json).unwrap();
        assert_eq!(login, decoded);
    }

    #[test]
    fn test_new_proxy_all_fields_roundtrip() {
        let np = NewProxy {
            proxy_name: Some("ssh".into()),
            proxy_type: Some("tcp".into()),
            use_encryption: Some(true),
            use_compression: Some(false),
            bandwidth_limit: Some("1MB".into()),
            bandwidth_limit_mode: Some("client".into()),
            group: Some("web".into()),
            group_key: Some("key".into()),
            remote_port: Some(6000),
            custom_domains: Some(vec!["a.com".into()]),
            sk: Some("secret".into()),
            multiplexer: Some("httpconnect".into()),
            ..Default::default()
        };
        let json = serde_json::to_string(&np).unwrap();
        let decoded: NewProxy = serde_json::from_str(&json).unwrap();
        assert_eq!(np, decoded);
    }

    #[test]
    fn test_empty_req_work_conn_serializes_to_empty_object() {
        let msg = ReqWorkConn {};
        let json = serde_json::to_string(&msg).unwrap();
        assert_eq!(json, "{}");
    }

    #[test]
    fn test_msg_type_enum_dispatch() {
        assert_eq!(Message::Login(Login::default()).msg_type(), TYPE_LOGIN);
        assert_eq!(Message::Pong(Pong::default()).msg_type(), TYPE_PONG);
        assert_eq!(
            Message::ReqWorkConn(ReqWorkConn {}).msg_type(),
            TYPE_REQ_WORK_CONN
        );
    }
}
