#![allow(dead_code)]

//! Shared infrastructure for Go compatibility tests.
//!
//! Contains port constants, config generators, process starters, and test helpers
//! used across all go_compat sub-modules.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::process::{Child, Command};
use tokio::time::timeout;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

pub const TEST_AUTH_TOKEN: &str = "test_token_12345";
pub const TEST_STCP_SECRET: &str = "test_stcp_secret_key";

// ---------------------------------------------------------------------------
// TestPorts
// ---------------------------------------------------------------------------

/// Per-test port assignments to avoid conflicts when tests run in parallel.
pub struct TestPorts {
    pub frps_port: u16,
    pub proxy_port: u16,
    pub echo_port: u16,
}

// ---- Existing port ranges (basic TCP tests in go_compat.rs) ----

pub const PORTS_RUST_SERVER_GO_CLIENT_TCP: TestPorts = TestPorts {
    frps_port: 17000,
    proxy_port: 17001,
    echo_port: 18080,
};

pub const PORTS_RUST_SERVER_GO_CLIENT_AUTH: TestPorts = TestPorts {
    frps_port: 17100,
    proxy_port: 17101,
    echo_port: 18180,
};

pub const PORTS_GO_SERVER_RUST_CLIENT_TCP: TestPorts = TestPorts {
    frps_port: 17200,
    proxy_port: 17201,
    echo_port: 18280,
};

pub const PORTS_GO_SERVER_RUST_CLIENT_AUTH: TestPorts = TestPorts {
    frps_port: 17300,
    proxy_port: 17301,
    echo_port: 18380,
};

pub const PORTS_PROTOCOL_COMPAT: TestPorts = TestPorts {
    frps_port: 17400,
    proxy_port: 17401,
    echo_port: 18480,
};

pub const PORTS_DATA_INTEGRITY: TestPorts = TestPorts {
    frps_port: 17500,
    proxy_port: 17501,
    echo_port: 18580,
};

// ---- UDP proxy tests ----

pub const PORTS_UDP_RUST_SERVER_GO_CLIENT: TestPorts = TestPorts {
    frps_port: 17600,
    proxy_port: 17601,
    echo_port: 18680,
};

pub const PORTS_UDP_GO_SERVER_RUST_CLIENT: TestPorts = TestPorts {
    frps_port: 17700,
    proxy_port: 17701,
    echo_port: 18780,
};

// ---- TCPMux (yamux) tests ----

pub const PORTS_TCPMUX_RUST_SERVER_GO_CLIENT: TestPorts = TestPorts {
    frps_port: 17800,
    proxy_port: 17801,
    echo_port: 18880,
};

pub const PORTS_TCPMUX_GO_SERVER_RUST_CLIENT: TestPorts = TestPorts {
    frps_port: 17900,
    proxy_port: 17901,
    echo_port: 18980,
};

// ---- Per-proxy encryption tests ----

pub const PORTS_ENCRYPTION_RUST_SERVER_GO_CLIENT: TestPorts = TestPorts {
    frps_port: 18000,
    proxy_port: 18001,
    echo_port: 19080,
};

pub const PORTS_ENCRYPTION_GO_SERVER_RUST_CLIENT: TestPorts = TestPorts {
    frps_port: 18100,
    proxy_port: 18101,
    echo_port: 19180,
};

// ---- Per-proxy compression tests ----

pub const PORTS_COMPRESSION_RUST_SERVER_GO_CLIENT: TestPorts = TestPorts {
    frps_port: 18200,
    proxy_port: 18201,
    echo_port: 19280,
};

pub const PORTS_COMPRESSION_GO_SERVER_RUST_CLIENT: TestPorts = TestPorts {
    frps_port: 18300,
    proxy_port: 18301,
    echo_port: 19380,
};

// ---- HTTP vhost proxy tests (proxy_port = vhost_http_port) ----

pub const PORTS_HTTP_RUST_SERVER_GO_CLIENT: TestPorts = TestPorts {
    frps_port: 18400,
    proxy_port: 18401,
    echo_port: 19480,
};

pub const PORTS_HTTP_GO_SERVER_RUST_CLIENT: TestPorts = TestPorts {
    frps_port: 18500,
    proxy_port: 18501,
    echo_port: 19580,
};

// ---- STCP proxy + visitor tests (proxy_port = visitor bind_port) ----

pub const PORTS_STCP_RUST_SERVER_GO_VISITOR: TestPorts = TestPorts {
    frps_port: 18600,
    proxy_port: 18601,
    echo_port: 19680,
};

pub const PORTS_STCP_GO_SERVER_RUST_VISITOR: TestPorts = TestPorts {
    frps_port: 18700,
    proxy_port: 18701,
    echo_port: 19780,
};

// ---- TLS transport tests ----

pub const PORTS_TLS_RUST_SERVER_GO_CLIENT: TestPorts = TestPorts {
    frps_port: 18800,
    proxy_port: 18801,
    echo_port: 19880,
};

pub const PORTS_TLS_GO_SERVER_RUST_CLIENT: TestPorts = TestPorts {
    frps_port: 18900,
    proxy_port: 18901,
    echo_port: 19980,
};

// ---- Encryption + Compression combined ----

pub const PORTS_ENCRYPT_COMPRESS_COMBINED: TestPorts = TestPorts {
    frps_port: 19000,
    proxy_port: 19001,
    echo_port: 20080,
};

// ---- Auth + Encryption combined ----

pub const PORTS_AUTH_ENCRYPTION: TestPorts = TestPorts {
    frps_port: 19050,
    proxy_port: 19051,
    echo_port: 20130,
};

// ---- Auth + TCPMux combined ----

pub const PORTS_AUTH_TCPMUX: TestPorts = TestPorts {
    frps_port: 19100,
    proxy_port: 19101,
    echo_port: 20180,
};

// ---- Multi-proxy single client ----

pub const PORTS_MULTI_PROXY: TestPorts = TestPorts {
    frps_port: 19200,
    proxy_port: 19201,
    echo_port: 20280,
};

// ---- Concurrent connections ----

pub const PORTS_CONCURRENT: TestPorts = TestPorts {
    frps_port: 19300,
    proxy_port: 19301,
    echo_port: 20380,
};

// ---- Large data transfer ----

pub const PORTS_LARGE_DATA: TestPorts = TestPorts {
    frps_port: 19400,
    proxy_port: 19401,
    echo_port: 20480,
};

// ---- Binary data transfer ----

pub const PORTS_BINARY_DATA: TestPorts = TestPorts {
    frps_port: 19500,
    proxy_port: 19501,
    echo_port: 20580,
};

// ---------------------------------------------------------------------------
// Utility functions
// ---------------------------------------------------------------------------

pub fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

/// Strip HTTP/SOCKS proxy env vars so Go frpc/frps directly talk to 127.0.0.1.
pub fn clear_proxy_env(cmd: &mut Command) {
    for key in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "SOCKS_PROXY",
        "SOCKS5_PROXY",
        "socks_proxy",
        "socks5_proxy",
    ] {
        cmd.env_remove(key);
    }
}

pub fn rust_bin_path(name: &str) -> PathBuf {
    ensure_rust_binaries_built();
    if let Ok(target_dir) = std::env::var("CARGO_TARGET_DIR") {
        let candidate = PathBuf::from(target_dir).join("debug").join(name);
        if candidate.exists() {
            return candidate;
        }
    }
    project_root()
        .join("target")
        .join("debug")
        .join(name)
}

fn ensure_rust_binaries_built() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        tracing::info!("building rust frps/frpc binaries before go_compat tests");
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
        let status = std::process::Command::new(cargo)
            .args(["build", "--bin", "frps", "--bin", "frpc"])
            .current_dir(project_root())
            .status();
        match status {
            Ok(s) if s.success() => {}
            Ok(s) => panic!("cargo build frps/frpc failed with status {s}"),
            Err(e) => panic!("failed to invoke cargo build: {e}"),
        }
    });
}

pub fn go_bin_path(name: &str) -> PathBuf {
    let locations = [
        project_root().join("bin").join(name),
        project_root()
            .join("..")
            .join("frp-go")
            .join("bin")
            .join(name),
        PathBuf::from("/usr/local/bin").join(name),
        PathBuf::from("/usr/bin").join(name),
    ];

    for path in &locations {
        if path.exists() {
            return path.clone();
        }
    }

    PathBuf::from(name)
}

pub async fn check_go_binary(name: &str) -> bool {
    let path = go_bin_path(name);
    if path.exists() {
        return true;
    }

    Command::new("which")
        .arg(name)
        .output()
        .await
        .map(|o| o.status.success())
        .unwrap_or(false)
}

pub fn config_file_tag(ports: &TestPorts) -> String {
    format!("p{}", ports.frps_port)
}

// ---------------------------------------------------------------------------
// Config generators — Rust (snake_case keys)
// ---------------------------------------------------------------------------

pub fn generate_rust_server_config(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_rust_server_config_tcpmux(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = true
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_rust_server_config_with_vhost(
    ports: &TestPorts,
    vhost_http_port: u16,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
vhost_http_port = {vhost_http_port}
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_rust_server_config_tls(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
transport.tls.force = true
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_rust_client_config(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_rust_client_config_udp(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "udp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_rust_client_config_tcpmux(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = true
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_rust_client_config_http(
    ports: &TestPorts,
    proxy_name: &str,
    custom_domain: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "http"
local_ip = "127.0.0.1"
local_port = {echo_port}
custom_domains = ["{custom_domain}"]
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
    )
}

pub fn generate_rust_client_config_encryption(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
transport.use_encryption = true
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_rust_client_config_compression(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
transport.use_compression = true
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_rust_client_config_encrypt_compress(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
transport.use_encryption = true
transport.use_compression = true
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_rust_client_config_tls(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = true
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_rust_stcp_proxy_config(
    ports: &TestPorts,
    proxy_name: &str,
    secret_key: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "stcp"
secret_key = "{secret_key}"
local_ip = "127.0.0.1"
local_port = {echo_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
    )
}

pub fn generate_rust_stcp_visitor_config(
    ports: &TestPorts,
    visitor_name: &str,
    server_name: &str,
    secret_key: &str,
    visitor_port: u16,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[visitors]]
name = "{visitor_name}"
type = "stcp"
server_name = "{server_name}"
secret_key = "{secret_key}"
bind_addr = "127.0.0.1"
bind_port = {visitor_port}
"#,
        server_port = ports.frps_port,
    )
}

pub fn generate_rust_client_config_multi_proxy(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "multi-proxy-1"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port_1}

[[proxies]]
name = "multi-proxy-2"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port_2}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port_1 = ports.proxy_port,
        proxy_port_2 = ports.proxy_port + 1,
    )
}

// ---------------------------------------------------------------------------
// Config generators — Go (camelCase keys)
// ---------------------------------------------------------------------------

pub fn generate_go_server_config(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bindAddr = "127.0.0.1"
bindPort = {frps_port}
proxyBindAddr = "127.0.0.1"
transport.tcpMux = false
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_go_server_config_tcpmux(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bindAddr = "127.0.0.1"
bindPort = {frps_port}
proxyBindAddr = "127.0.0.1"
transport.tcpMux = true
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_go_server_config_with_vhost(
    ports: &TestPorts,
    vhost_http_port: u16,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bindAddr = "127.0.0.1"
bindPort = {frps_port}
proxyBindAddr = "127.0.0.1"
transport.tcpMux = false
vhostHTTPPort = {vhost_http_port}
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_go_server_config_tls(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bindAddr = "127.0.0.1"
bindPort = {frps_port}
proxyBindAddr = "127.0.0.1"
transport.tcpMux = false
transport.tls.force = true
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_go_client_config(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_go_client_config_udp(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "udp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_go_client_config_tcpmux(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = true
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_go_client_config_http(
    ports: &TestPorts,
    proxy_name: &str,
    custom_domain: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "http"
localIP = "127.0.0.1"
localPort = {echo_port}
customDomains = ["{custom_domain}"]
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
    )
}

pub fn generate_go_client_config_encryption(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
transport.useEncryption = true
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_go_client_config_compression(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
transport.useCompression = true
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_go_client_config_encrypt_compress(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
transport.useEncryption = true
transport.useCompression = true
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_go_client_config_tls(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = true
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

pub fn generate_go_stcp_proxy_config(
    ports: &TestPorts,
    proxy_name: &str,
    secret_key: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "stcp"
secretKey = "{secret_key}"
localIP = "127.0.0.1"
localPort = {echo_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
    )
}

pub fn generate_go_stcp_visitor_config(
    ports: &TestPorts,
    visitor_name: &str,
    server_name: &str,
    secret_key: &str,
    visitor_port: u16,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[visitors]]
name = "{visitor_name}"
type = "stcp"
serverName = "{server_name}"
secretKey = "{secret_key}"
bindAddr = "127.0.0.1"
bindPort = {visitor_port}
"#,
        server_port = ports.frps_port,
    )
}

pub fn generate_go_client_config_multi_proxy(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "multi-proxy-1"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port_1}

[[proxies]]
name = "multi-proxy-2"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port_2}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port_1 = ports.proxy_port,
        proxy_port_2 = ports.proxy_port + 1,
    )
}

// ---------------------------------------------------------------------------
// Process starters
// ---------------------------------------------------------------------------

/// Helper: write config and spawn a binary process.
async fn spawn_frp(
    bin_path: PathBuf,
    config: &str,
    config_filename: &str,
    is_rust: bool,
) -> anyhow::Result<Child> {
    let config_path = project_root().join(config_filename);
    tokio::fs::write(&config_path, config).await?;

    let mut cmd = Command::new(bin_path);
    cmd.args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true);
    if is_rust {
        cmd.env("RUST_LOG", "info");
    }
    clear_proxy_env(&mut cmd);
    let child = cmd.spawn()?;
    Ok(child)
}

// ---- Rust server starters ----

pub async fn start_rust_server(ports: &TestPorts, auth_token: Option<&str>) -> anyhow::Result<Child> {
    let config = generate_rust_server_config(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frps"),
        &config,
        &format!("go_compat_frps_rust_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_rust_server_tcpmux(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_server_config_tcpmux(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frps"),
        &config,
        &format!("go_compat_frps_rust_tcpmux_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_rust_server_with_vhost(
    ports: &TestPorts,
    vhost_http_port: u16,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_server_config_with_vhost(ports, vhost_http_port, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frps"),
        &config,
        &format!("go_compat_frps_rust_vhost_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_rust_server_tls(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_server_config_tls(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frps"),
        &config,
        &format!("go_compat_frps_rust_tls_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

// ---- Go server starters ----

pub async fn start_go_server(ports: &TestPorts, auth_token: Option<&str>) -> anyhow::Result<Child> {
    let config = generate_go_server_config(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frps"),
        &config,
        &format!("go_compat_frps_go_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_go_server_tcpmux(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_server_config_tcpmux(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frps"),
        &config,
        &format!("go_compat_frps_go_tcpmux_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_go_server_with_vhost(
    ports: &TestPorts,
    vhost_http_port: u16,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_server_config_with_vhost(ports, vhost_http_port, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frps"),
        &config,
        &format!("go_compat_frps_go_vhost_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_go_server_tls(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_server_config_tls(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frps"),
        &config,
        &format!("go_compat_frps_go_tls_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

// ---- Rust client starters ----

pub async fn start_rust_client(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_udp(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_udp(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_udp_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_tcpmux(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_tcpmux(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_tcpmux_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_http(
    ports: &TestPorts,
    proxy_name: &str,
    custom_domain: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_http(ports, proxy_name, custom_domain, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_http_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_encryption(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_encryption(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_enc_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_compression(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_compression(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_comp_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_encrypt_compress(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_encrypt_compress(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_enc_comp_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_tls(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_tls(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_tls_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_stcp_proxy_client(
    ports: &TestPorts,
    proxy_name: &str,
    secret_key: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_stcp_proxy_config(ports, proxy_name, secret_key, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_stcp_proxy_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_stcp_visitor_client(
    ports: &TestPorts,
    visitor_name: &str,
    server_name: &str,
    secret_key: &str,
    visitor_port: u16,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_stcp_visitor_config(
        ports,
        visitor_name,
        server_name,
        secret_key,
        visitor_port,
        auth_token,
    );
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_stcp_visitor_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_multi_proxy(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_multi_proxy(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_rust_multi_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

// ---- Go client starters ----

pub async fn start_go_client(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_udp(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_udp(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_udp_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_tcpmux(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_tcpmux(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_tcpmux_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_http(
    ports: &TestPorts,
    proxy_name: &str,
    custom_domain: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_http(ports, proxy_name, custom_domain, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_http_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_encryption(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_encryption(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_enc_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_compression(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_compression(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_comp_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_encrypt_compress(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_encrypt_compress(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_enc_comp_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_tls(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_tls(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_tls_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_stcp_proxy_client(
    ports: &TestPorts,
    proxy_name: &str,
    secret_key: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_stcp_proxy_config(ports, proxy_name, secret_key, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_stcp_proxy_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_stcp_visitor_client(
    ports: &TestPorts,
    visitor_name: &str,
    server_name: &str,
    secret_key: &str,
    visitor_port: u16,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_stcp_visitor_config(
        ports,
        visitor_name,
        server_name,
        secret_key,
        visitor_port,
        auth_token,
    );
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_stcp_visitor_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_multi_proxy(
    ports: &TestPorts,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config_multi_proxy(ports, auth_token);
    let tag = config_file_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("go_compat_frpc_go_multi_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

// ---------------------------------------------------------------------------
// Echo servers
// ---------------------------------------------------------------------------

pub async fn start_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: std::net::SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(%addr, "echo server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let (reader, mut writer) = stream.split();
                    let mut reader = BufReader::new(reader);

                    loop {
                        let mut buf = vec![0u8; 4096];
                        match reader.read(&mut buf).await {
                            Ok(0) => break,
                            Ok(n) => {
                                if writer.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                                if writer.flush().await.is_err() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(handle)
}

/// Start a UDP echo server that echoes datagrams back to sender.
pub async fn start_udp_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let socket = UdpSocket::bind(format!("127.0.0.1:{echo_port}")).await?;
    tracing::info!(%echo_port, "UDP echo server started");

    let handle = tokio::spawn(async move {
        let mut buf = vec![0u8; 65535];
        loop {
            match socket.recv_from(&mut buf).await {
                Ok((n, src)) => {
                    if socket.send_to(&buf[..n], src).await.is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(handle)
}

/// Start an HTTP echo server that returns the request body in an HTTP response.
pub async fn start_http_echo_server(
    echo_port: u16,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: std::net::SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(%addr, "HTTP echo server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };

                    let request = String::from_utf8_lossy(&buf[..n]);
                    let body = if let Some(pos) = request.find("\r\n\r\n") {
                        &request[pos + 4..]
                    } else {
                        ""
                    };

                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.flush().await;
                });
            }
        }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(handle)
}

pub async fn cleanup_config_files(ports: &TestPorts) {
    let tag = config_file_tag(ports);
    let root = project_root();
    // Clean up all possible config files for this port set
    let prefixes = [
        "go_compat_frps_rust_",
        "go_compat_frps_rust_tcpmux_",
        "go_compat_frps_rust_vhost_",
        "go_compat_frps_rust_tls_",
        "go_compat_frps_go_",
        "go_compat_frps_go_tcpmux_",
        "go_compat_frps_go_vhost_",
        "go_compat_frps_go_tls_",
        "go_compat_frpc_rust_",
        "go_compat_frpc_rust_udp_",
        "go_compat_frpc_rust_tcpmux_",
        "go_compat_frpc_rust_http_",
        "go_compat_frpc_rust_enc_",
        "go_compat_frpc_rust_comp_",
        "go_compat_frpc_rust_enc_comp_",
        "go_compat_frpc_rust_tls_",
        "go_compat_frpc_rust_stcp_proxy_",
        "go_compat_frpc_rust_stcp_visitor_",
        "go_compat_frpc_rust_multi_",
        "go_compat_frpc_go_",
        "go_compat_frpc_go_udp_",
        "go_compat_frpc_go_tcpmux_",
        "go_compat_frpc_go_http_",
        "go_compat_frpc_go_enc_",
        "go_compat_frpc_go_comp_",
        "go_compat_frpc_go_enc_comp_",
        "go_compat_frpc_go_tls_",
        "go_compat_frpc_go_stcp_proxy_",
        "go_compat_frpc_go_stcp_visitor_",
        "go_compat_frpc_go_multi_",
    ];
    for prefix in &prefixes {
        let filename = format!("{prefix}{tag}.toml");
        let _ = tokio::fs::remove_file(root.join(&filename)).await;
    }
}

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

/// Test TCP proxy data forwarding.
pub async fn test_proxy_data(proxy_port: u16) -> anyhow::Result<()> {
    let proxy_addr = format!("127.0.0.1:{proxy_port}");
    let mut stream = TcpStream::connect(&proxy_addr).await?;

    let test_data = "Go compat test data\r\n";
    stream.write_all(test_data.as_bytes()).await?;

    let mut response = vec![0u8; 1024];
    let result = timeout(Duration::from_secs(5), stream.read(&mut response)).await?;

    let n = result?;
    let response_str = String::from_utf8_lossy(&response[..n]);
    assert_eq!(
        response_str.trim(),
        test_data.trim(),
        "response mismatch: expected '{}', got '{}'",
        test_data.trim(),
        response_str.trim()
    );

    Ok(())
}

/// Test UDP proxy data forwarding.
pub async fn test_udp_proxy_data(proxy_port: u16) -> anyhow::Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let proxy_addr = format!("127.0.0.1:{proxy_port}");

    let test_data = b"Go compat UDP test data";
    socket.send_to(test_data, &proxy_addr).await?;

    let mut buf = vec![0u8; 1024];
    let result = timeout(Duration::from_secs(5), socket.recv_from(&mut buf)).await?;
    let (n, _) = result?;

    assert_eq!(
        &buf[..n], test_data,
        "UDP response mismatch: expected {:?}, got {:?}",
        test_data, &buf[..n]
    );

    Ok(())
}

/// Test HTTP proxy data forwarding through vhost.
pub async fn test_http_proxy_data(vhost_port: u16, host: &str) -> anyhow::Result<()> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{vhost_port}")).await?;

    let request = format!(
        "GET /test HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        host
    );
    stream.write_all(request.as_bytes()).await?;

    // Read all response data
    let mut response = Vec::new();
    let result = timeout(Duration::from_secs(5), stream.read_to_end(&mut response)).await?;
    result?;

    let response_str = String::from_utf8_lossy(&response);
    assert!(
        !response_str.is_empty(),
        "HTTP proxy returned empty response"
    );

    Ok(())
}

/// Test TCP proxy data forwarding with retry (handles race between proxy registration and work-conn pool).
pub async fn test_proxy_data_with_retry(proxy_port: u16, max_attempts: usize) -> anyhow::Result<()> {
    for attempt in 1..=max_attempts {
        match test_proxy_data(proxy_port).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                if attempt == max_attempts {
                    anyhow::bail!(
                        "test_proxy_data failed after {max_attempts} attempts, last error: {e:#}"
                    );
                }
                tracing::warn!(
                    attempt,
                    proxy_port,
                    error = %e,
                    "test_proxy_data retrying"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    unreachable!()
}

/// Send arbitrary data and verify echo with retry.
pub async fn send_and_recv_with_retry(
    proxy_port: u16,
    data: &str,
    max_attempts: usize,
) -> anyhow::Result<String> {
    for attempt in 1..=max_attempts {
        match send_and_recv(proxy_port, data).await {
            Ok(resp) => return Ok(resp),
            Err(e) => {
                if attempt == max_attempts {
                    anyhow::bail!(
                        "send_and_recv failed after {max_attempts} attempts, last error: {e:#}"
                    );
                }
                tracing::warn!(
                    attempt,
                    proxy_port,
                    error = %e,
                    "send_and_recv retrying"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    unreachable!()
}

/// Connect to proxy, send data with newline, read echo.
async fn send_and_recv(proxy_port: u16, data: &str) -> anyhow::Result<String> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{proxy_port}"))
        .await
        .with_context(|| format!("connect to proxy port {proxy_port}"))?;

    stream
        .write_all(data.as_bytes())
        .await
        .with_context(|| format!("write to proxy port {proxy_port}"))?;

    let mut response = vec![0u8; 4096];
    let n = timeout(Duration::from_secs(5), stream.read(&mut response))
        .await
        .with_context(|| format!("read from proxy port {proxy_port} timed out"))?
        .with_context(|| format!("read from proxy port {proxy_port} failed"))?;

    if n == 0 {
        anyhow::bail!("proxy port {proxy_port} returned 0 bytes (connection reset or empty read)");
    }

    Ok(String::from_utf8_lossy(&response[..n]).to_string())
}

/// Test UDP proxy data forwarding with retry.
pub async fn test_udp_proxy_data_with_retry(proxy_port: u16, max_attempts: usize) -> anyhow::Result<()> {
    for attempt in 1..=max_attempts {
        match test_udp_proxy_data(proxy_port).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                if attempt == max_attempts {
                    anyhow::bail!(
                        "test_udp_proxy_data failed after {max_attempts} attempts, last error: {e:#}"
                    );
                }
                tracing::warn!(
                    attempt,
                    proxy_port,
                    error = %e,
                    "test_udp_proxy_data retrying"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    unreachable!()
}

/// Test large data transfer through proxy.
pub async fn test_large_data_transfer(proxy_port: u16, size: usize) -> anyhow::Result<()> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await?;

    let pattern = b"ABCDEFGH";
    let test_data: Vec<u8> = (0..size).map(|i| pattern[i % pattern.len()]).collect();

    stream.write_all(&test_data).await?;

    let mut received = Vec::with_capacity(size);
    let mut buf = vec![0u8; 8192];
    loop {
        let result = timeout(Duration::from_secs(30), stream.read(&mut buf)).await?;
        let n = result?;
        if n == 0 {
            break;
        }
        received.extend_from_slice(&buf[..n]);
        if received.len() >= size {
            break;
        }
    }

    assert_eq!(
        received.len(),
        size,
        "large data transfer size mismatch: expected {}, got {}",
        size,
        received.len()
    );
    assert_eq!(received, test_data, "large data content mismatch");

    Ok(())
}

/// Test concurrent connections through proxy.
pub async fn test_concurrent_connections(proxy_port: u16, count: usize) -> anyhow::Result<()> {
    let mut handles = Vec::new();

    for i in 0..count {
        let handle = tokio::spawn(async move {
            let mut stream = match TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await {
                Ok(s) => s,
                Err(e) => return Err(anyhow::anyhow!("conn {i} failed: {e}")),
            };

            let test_data = format!("concurrent-test-{i}\n");
            stream
                .write_all(test_data.as_bytes())
                .await
                .map_err(|e| anyhow::anyhow!("write {i} failed: {e}"))?;

            let mut response = vec![0u8; 1024];
            let result = timeout(Duration::from_secs(10), stream.read(&mut response)).await;
            match result {
                Ok(Ok(n)) => {
                    let response_str = String::from_utf8_lossy(&response[..n]);
                    if response_str.trim() != test_data.trim() {
                        return Err(anyhow::anyhow!(
                            "conn {i} mismatch: expected '{}', got '{}'",
                            test_data.trim(),
                            response_str.trim()
                        ));
                    }
                    Ok(())
                }
                Ok(Err(e)) => Err(anyhow::anyhow!("read {i} failed: {e}")),
                Err(_) => Err(anyhow::anyhow!("conn {i} timed out")),
            }
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.await??;
    }

    Ok(())
}

/// Test concurrent connections through proxy, with per-connection retry.
pub async fn test_concurrent_connections_with_retry(
    proxy_port: u16,
    count: usize,
    max_attempts: usize,
) -> anyhow::Result<()> {
    let mut handles = Vec::new();

    for i in 0..count {
        let handle = tokio::spawn(async move {
            let test_data = format!("concurrent-test-{i}\n");
            for attempt in 1..=max_attempts {
                let result = send_and_recv(proxy_port, &test_data).await;
                match result {
                    Ok(ref resp) if resp.trim() == test_data.trim() => return Ok(()),
                    Ok(resp) => {
                        if attempt == max_attempts {
                            return Err(anyhow::anyhow!(
                                "conn {i} mismatch after {max_attempts} attempts: expected '{}', got '{}'",
                                test_data.trim(),
                                resp.trim()
                            ));
                        }
                        tracing::warn!(
                            attempt, i,
                            "concurrent conn {i} mismatch, retrying"
                        );
                    }
                    Err(e) => {
                        if attempt == max_attempts {
                            return Err(anyhow::anyhow!(
                                "conn {i} failed after {max_attempts} attempts: {e:#}"
                            ));
                        }
                        tracing::warn!(
                            attempt, i, error = %e,
                            "concurrent conn {i} error, retrying"
                        );
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            unreachable!()
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.await??;
    }

    Ok(())
}

/// Test binary data transfer (all byte values 0x00-0xFF).
pub async fn test_binary_data_transfer(proxy_port: u16) -> anyhow::Result<()> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await?;

    let test_data: Vec<u8> = (0..=255u8).cycle().take(1024).collect();
    stream.write_all(&test_data).await?;

    let mut received = Vec::with_capacity(test_data.len());
    let mut buf = vec![0u8; 2048];
    loop {
        let result = timeout(Duration::from_secs(5), stream.read(&mut buf)).await?;
        let n = result?;
        if n == 0 {
            break;
        }
        received.extend_from_slice(&buf[..n]);
        if received.len() >= test_data.len() {
            break;
        }
    }

    assert_eq!(
        received,
        test_data,
        "binary data mismatch: expected {} bytes, got {} bytes",
        test_data.len(),
        received.len()
    );

    Ok(())
}

/// Initialize tracing subscriber (call once per test).
pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();
    cleanup_stale_processes();
}

/// Kill any `frps`/`frpc` processes left behind by a previous interrupted run of
/// these Go-compatibility tests.  Because this test binary uses static port
/// assignments (`PORTS_*`), a leftover process holding a port causes bind()
/// failures such as `Address already in use`.  We scope the cleanup narrowly to
/// commands whose argv references our `go_compat_*.toml` config files so we
/// don't disturb any unrelated processes on the host.
fn cleanup_stale_processes() {
    use std::sync::Once;
    static CLEANUP: Once = Once::new();
    CLEANUP.call_once(|| {
        // `pkill -f` matches against the full argv which includes
        // "-c /path/to/go_compat_*.toml".  This is intentionally narrow so we
        // only ever kill processes spawned by this test harness.
        let _ = std::process::Command::new("pkill")
            .args(["-9", "-f", r"go_compat_(frps|frpc).*\.toml"])
            .status();
        // Give the kernel a brief moment to release the bound ports.
        std::thread::sleep(Duration::from_millis(200));
    });
}
