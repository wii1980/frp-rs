use super::*;

#[test]
fn test_parse_minimal_server_config() {
    let toml = r#"
bind_port = 7000
auth.token = "abc123"
"#;
    let cfg: server::ServerConfig = load::load_toml(toml).expect("parse minimal server config");
    assert_eq!(cfg.bind_port, 7000);
    assert_eq!(cfg.auth.token, "abc123");
}

#[test]
fn test_parse_full_server_config() {
    let toml = r#"
bind_addr = "0.0.0.0"
bind_port = 7000
kcp_bind_port = 7000
vhost_http_port = 80
vhost_https_port = 443
sub_domain_host = "frps.com"
auth.method = "token"
auth.token = "12345678"
transport.max_pool_count = 5
transport.tls.force = false
web_server.addr = "127.0.0.1"
web_server.port = 7500
web_server.user = "admin"
web_server.password = "admin"
enable_prometheus = true
udp_packet_size = 1500
max_ports_per_client = 0
"#;
    let cfg: server::ServerConfig = load::load_toml(toml).expect("parse full server config");
    assert_eq!(cfg.bind_port, 7000);
    assert_eq!(cfg.bind_addr, "0.0.0.0");
    assert_eq!(cfg.kcp_bind_port, 7000);
    assert_eq!(cfg.vhost_http_port, 80);
    assert_eq!(cfg.vhost_https_port, 443);
    assert_eq!(cfg.sub_domain_host, "frps.com");
    assert_eq!(cfg.auth.token, "12345678");
    assert_eq!(cfg.transport.max_pool_count, 5);
    assert_eq!(cfg.web_server.port, 7500);
    assert_eq!(cfg.web_server.user, "admin");
    assert!(cfg.enable_prometheus);
}

#[test]
fn test_parse_minimal_client_config() {
    let toml = r#"
server_addr = "1.2.3.4"
server_port = 7000
auth.token = "abc123"
"#;
    let cfg: client::ClientConfig = load::load_toml(toml).expect("parse minimal client config");
    assert_eq!(cfg.common.server_addr, "1.2.3.4");
    assert_eq!(cfg.common.server_port, 7000);
    assert_eq!(cfg.common.auth.token, "abc123");
}

#[test]
fn test_parse_client_with_proxies() {
    let toml = r#"
server_addr = "1.2.3.4"
server_port = 7000
auth.token = "abc123"

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6000

[[proxies]]
name = "web"
type = "http"
local_port = 80
custom_domains = ["www.example.com"]
subdomain = "web01"
"#;
    let cfg: client::ClientConfig = load::load_toml(toml).expect("parse client with proxies");
    assert_eq!(cfg.proxies.len(), 2);
    assert_eq!(cfg.proxies[0].name, "ssh");
    assert_eq!(cfg.proxies[0].r#type, "tcp");
    assert_eq!(cfg.proxies[0].remote_port, 6000);
    assert_eq!(cfg.proxies[1].name, "web");
    assert_eq!(cfg.proxies[1].r#type, "http");
    assert_eq!(
        cfg.proxies[1].domain.custom_domains,
        vec!["www.example.com"]
    );
    assert_eq!(cfg.proxies[1].domain.subdomain, "web01");
}

#[test]
fn test_parse_client_with_visitors() {
    let toml = r#"
server_addr = "1.2.3.4"
server_port = 7000

[[visitors]]
name = "secret_tcp_visitor"
type = "stcp"
server_name = "secret_tcp"
secret_key = "abcdefg"
bind_addr = "127.0.0.1"
bind_port = 9000
"#;
    let cfg: client::ClientConfig = load::load_toml(toml).expect("parse client with visitors");
    assert_eq!(cfg.visitors.len(), 1);
    assert_eq!(cfg.visitors[0].name, "secret_tcp_visitor");
    assert_eq!(cfg.visitors[0].r#type, "stcp");
    assert_eq!(cfg.visitors[0].secret_key, "abcdefg");
    assert_eq!(cfg.visitors[0].bind_port, 9000);
}

#[test]
fn test_server_config_roundtrip() {
    let toml = r#"
bind_addr = "0.0.0.0"
bind_port = 7000
auth.token = "test123"
vhost_http_port = 8080
transport.max_pool_count = 10
webServer.port = 7500
"#;
    let cfg: server::ServerConfig = load::load_toml(toml).expect("parse");
    let serialized = toml::to_string(&cfg).expect("serialize");
    let cfg2: server::ServerConfig = load::load_toml(&serialized).expect("re-parse");
    assert_eq!(cfg.bind_port, cfg2.bind_port);
    assert_eq!(cfg.auth.token, cfg2.auth.token);
    assert_eq!(cfg.vhost_http_port, cfg2.vhost_http_port);
}

#[test]
fn test_server_config_defaults() {
    let toml = "";
    let cfg: server::ServerConfig = load::load_toml(toml).expect("parse empty");
    assert_eq!(cfg.bind_addr, "0.0.0.0");
    assert_eq!(cfg.bind_port, 7000);
    assert_eq!(cfg.transport.max_pool_count, 5);
    assert_eq!(cfg.transport.heartbeat_timeout, 90);
    assert_eq!(cfg.udp_packet_size, 1500);
}

#[test]
fn test_client_config_defaults() {
    let toml = "";
    let cfg: client::ClientConfig = load::load_toml(toml).expect("parse empty");
    assert_eq!(cfg.common.server_addr, "0.0.0.0");
    assert_eq!(cfg.common.server_port, 7000);
    assert!(cfg.common.login_fail_exit);
    assert_eq!(cfg.common.transport.protocol, "tcp");
    assert_eq!(cfg.common.transport.pool_count, 1);
    assert!(cfg.common.transport.tcp_mux);
}

#[test]
fn test_config_format_detection() {
    use load::ConfigFormat;
    assert_eq!(
        ConfigFormat::detect_from_path("frps.toml"),
        Some(ConfigFormat::Toml)
    );
    assert_eq!(
        ConfigFormat::detect_from_path("frpc.yaml"),
        Some(ConfigFormat::Yaml)
    );
    assert_eq!(
        ConfigFormat::detect_from_path("frpc.yml"),
        Some(ConfigFormat::Yaml)
    );
    assert_eq!(
        ConfigFormat::detect_from_path("cfg.json"),
        Some(ConfigFormat::Json)
    );
    assert_eq!(ConfigFormat::detect_from_path("unknown.txt"), None);
}

#[test]
fn test_ports_range() {
    let toml = r#"
bind_port = 7000
allow_ports = [
  { start = 2000, end = 3000 },
  { single = 3001 },
  { start = 4000, end = 50000 }
]
"#;
    let cfg: server::ServerConfig = load::load_toml(toml).expect("parse allow_ports");
    assert_eq!(cfg.allow_ports.len(), 3);
    match &cfg.allow_ports[0] {
        common::PortsRange::Range { start, end } => {
            assert_eq!(*start, 2000);
            assert_eq!(*end, 3000);
        }
        _ => panic!("expected Range"),
    }
    match &cfg.allow_ports[1] {
        common::PortsRange::Single { single } => assert_eq!(*single, 3001),
        _ => panic!("expected Single"),
    }
}

#[test]
fn test_env_var_substitution() {
    // SAFETY: Test-only env var manipulation with unique names
    unsafe {
        std::env::set_var("FRP_TEST_SERVER_ADDR", "10.0.0.1");
        std::env::set_var("FRP_TEST_PORT", "9000");
    }

    let toml = r#"
server_addr = "{{ .Envs.FRP_TEST_SERVER_ADDR }}"
server_port = {{ .Envs.FRP_TEST_PORT }}
auth.token = "static_token"
"#;
    let rendered = load::render_env_vars(toml);
    let cfg: client::ClientConfig = load::load_toml(&rendered).expect("parse env config");
    assert_eq!(cfg.common.server_addr, "10.0.0.1");
    assert_eq!(cfg.common.server_port, 9000);
    assert_eq!(cfg.common.auth.token, "static_token");

    // SAFETY: Cleaning up test-only env vars
    unsafe {
        std::env::remove_var("FRP_TEST_SERVER_ADDR");
        std::env::remove_var("FRP_TEST_PORT");
    }
}

#[test]
fn test_env_var_missing_var_replaced_with_empty() {
    // SAFETY: Test-only env var cleanup
    unsafe {
        std::env::remove_var("FRP_NONEXISTENT_VAR");
    }

    let toml = r#"
server_addr = "{{ .Envs.FRP_NONEXISTENT_VAR }}"
server_port = 7000
"#;
    let rendered = load::render_env_vars(toml);
    assert!(rendered.contains("server_addr = \"\""));
}

#[test]
fn test_env_var_multiple_vars() {
    // SAFETY: Test-only env var manipulation
    unsafe {
        std::env::set_var("FRP_HOST", "example.com");
        std::env::set_var("FRP_PORT", "8080");
    }

    let content = "host={{ .Envs.FRP_HOST }}:{{ .Envs.FRP_PORT }}";
    let rendered = load::render_env_vars(content);
    assert_eq!(rendered, "host=example.com:8080");

    // SAFETY: Cleaning up test-only env vars
    unsafe {
        std::env::remove_var("FRP_HOST");
        std::env::remove_var("FRP_PORT");
    }
}

#[test]
fn test_env_var_no_templates() {
    let content = "server_addr = \"127.0.0.1\"";
    let rendered = load::render_env_vars(content);
    assert_eq!(rendered, content);
}

#[test]
fn test_env_var_partial_template() {
    let content = "key = \"{{ .Envs.FOO\"; other = \"value\"";
    let rendered = load::render_env_vars(content);
    assert_eq!(rendered, content);
}

#[test]
fn test_config_includes() {
    use std::io::Write;

    let dir = std::env::temp_dir().join("frp_test_includes");
    let _ = std::fs::create_dir_all(&dir);
    let confd_dir = dir.join("confd");
    let _ = std::fs::create_dir_all(&confd_dir);

    let main_toml = dir.join("main.toml");
    let include_toml = confd_dir.join("proxy.toml");

    let mut f = std::fs::File::create(&main_toml).unwrap();
    write!(
        f,
        r#"
server_addr = "10.0.0.1"
server_port = 7000
includes = ["./confd/*.toml"]
"#
    )
    .unwrap();

    let mut f = std::fs::File::create(&include_toml).unwrap();
    write!(
        f,
        r#"
[[proxies]]
name = "web"
type = "http"
local_port = 80
custom_domains = ["www.example.com"]
"#
    )
    .unwrap();

    let cfg = load::load_client_config(main_toml.to_str().unwrap()).unwrap();

    assert_eq!(cfg.common.server_addr, "10.0.0.1");
    assert_eq!(cfg.proxies.len(), 1);
    assert_eq!(cfg.proxies[0].name, "web");
    assert_eq!(cfg.proxies[0].r#type, "http");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_config_includes_multiple_files() {
    use std::io::Write;

    let dir = std::env::temp_dir().join("frp_test_multi_includes");
    let _ = std::fs::create_dir_all(&dir);
    let confd_dir = dir.join("confd");
    let _ = std::fs::create_dir_all(&confd_dir);

    let main_toml = dir.join("main.toml");
    let mut f = std::fs::File::create(&main_toml).unwrap();
    write!(
        f,
        r#"
server_addr = "10.0.0.1"
server_port = 7000
includes = ["./confd/*.toml"]

[[proxies]]
name = "main_ssh"
type = "tcp"
local_port = 22
remote_port = 6000
"#
    )
    .unwrap();

    let mut f = std::fs::File::create(confd_dir.join("web.toml")).unwrap();
    write!(
        f,
        r#"
[[proxies]]
name = "web"
type = "http"
local_port = 80
custom_domains = ["www.example.com"]
"#
    )
    .unwrap();

    let mut f = std::fs::File::create(confd_dir.join("api.toml")).unwrap();
    write!(
        f,
        r#"
[[proxies]]
name = "api"
type = "http"
local_port = 8080
custom_domains = ["api.example.com"]
"#
    )
    .unwrap();

    let cfg = load::load_client_config(main_toml.to_str().unwrap()).unwrap();

    assert_eq!(cfg.proxies.len(), 3);
    assert!(cfg.proxies.iter().any(|p| p.name == "main_ssh"));
    assert!(cfg.proxies.iter().any(|p| p.name == "web"));
    assert!(cfg.proxies.iter().any(|p| p.name == "api"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_server_config_validate_ok_without_kcp() {
    let cfg = server::ServerConfig::default();
    assert_eq!(cfg.kcp_bind_port, 0);
    cfg.validate().expect("validate should pass without kcp");
}

#[test]
fn test_server_config_validate_rejects_kcp() {
    let cfg = {
        let mut cfg = server::ServerConfig::default();
        cfg.kcp_bind_port = 7000;
        cfg
    };
    let result = cfg.validate();
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("KCP"));
    assert!(err.contains("not yet supported"));
}

#[test]
fn test_plugin_config_validate_supported_types() {
    let supported = [
        "static_file",
        "http_proxy",
        "socks5",
        "unix_domain_socket",
        "http2https",
        "https2http",
        "https2https",
        "http2http",
        "tls2raw",
        "virtual_net",
    ];

    for plugin_type in supported {
        let cfg = proxy::PluginConfig {
            r#type: plugin_type.to_string(),
            ..Default::default()
        };
        cfg.validate()
            .expect(format!("should accept {}", plugin_type).as_str());
    }
}

#[test]
fn test_plugin_config_validate_unsupported_type() {
    let cfg = proxy::PluginConfig {
        r#type: "unknown_plugin".to_string(),
        ..Default::default()
    };
    let result = cfg.validate();
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("unsupported plugin type"));
}

#[test]
fn test_proxy_config_validate_with_plugin() {
    let cfg = proxy::ProxyConfig {
        name: "test_proxy".to_string(),
        r#type: "tcp".to_string(),
        plugin: Some(proxy::PluginConfig {
            r#type: "static_file".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    cfg.validate()
        .expect("validate should pass with valid plugin");
}

#[test]
fn test_proxy_config_validate_with_unsupported_plugin() {
    let cfg = proxy::ProxyConfig {
        name: "test_proxy".to_string(),
        r#type: "tcp".to_string(),
        plugin: Some(proxy::PluginConfig {
            r#type: "fake_plugin".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = cfg.validate();
    assert!(result.is_err());
}
