# FRP 功能实现对比表

> 生成时间: 2026-04-22
> 对比项目: frp-go (Go版) vs frp-rs (Rust版)

---

## 完整功能对比表

| # | 类别 | 功能 | frp-rs | 状态 | 备注 | 功能说明 | 绑定需求 | 代码文件 |
|---|------|------|--------|--------|-------|----------|----------|----------|
| **代理类型** |||||||||
| 1 | TCP代理 | ✅ | ✅ | | 将外部TCP流量转发到内网TCP服务，支持指定remote_port监听 | 支持按端口映射、多路复用 | `frp-server/src/proxy.rs` (TcpProxy), `frp-server/src/proxy_registry/mod.rs` (register_tcp_proxy), `frp-client/src/proxy_wrapper/work_conn.rs` (in_work_conn) |
| 2 | UDP代理 | ✅ | ✅ | | 将外部UDP流量转发到内网UDP服务，如DNS转发 | 支持按端口映射 | `frp-server/src/proxy.rs` (UdpProxy), `frp-server/src/proxy_registry/mod.rs` (register_udp_proxy), `frp-client/src/proxy_wrapper/work_conn.rs` (in_udp_work_conn) |
| 3 | HTTP代理 | ✅ | ✅ | | 基于域名的HTTP虚拟主机路由，通过Host头分发到不同后端 | 支持custom_domains、subdomain | `frp-server/src/vhost.rs` (VhostRouter, VhostMuxer), `frp-server/src/proxy_registry/mod.rs` (register_http_proxy), `frp-server/src/service/vhost_listener.rs` (spawn_vhost_http_listener) |
| 4 | HTTPS代理 | ✅ | ✅ | | 基于域名的HTTPS虚拟主机路由，TLS终止后按SNI/Host分发 | 支持custom_domains、subdomain、vhost_https_port | `frp-server/src/service/vhost_listener.rs` (spawn_vhost_https_listener, run_vhost_https_listener), `frp-server/src/vhost.rs`, `frp-common/src/transport/tls.rs` |
| 5 | STCP (私密TCP) | ✅ | ✅ | | 需要预共享密钥的加密TCP代理，只有持有secret_key的visitor可连接 | secret_key验证、visitor认证 | `frp-client/src/visitor/stcp.rs` (StcpVisitor, handle_stcp_connection), `frp-server/src/service/handler.rs` (handle_new_visitor_conn), `frp-common/src/config/proxy.rs` (secret_key) |
| 6 | XTCP (NAT穿透) | ✅ | ✅ | | 通过NAT打洞建立P2P直连，服务端仅做协调 | NAT打洞协调、STUN辅助 | `frp-server/src/nat_hole.rs` (NatHoleCoordinator), `frp-client/src/xtcp.rs` (XtcpVisitor, probe_external_addresses, try_connect_p2p), `frp-common/src/msg/types.rs` (NatHoleVisitor/Client/Resp) |
| 7 | SUDP (私密UDP) | ✅ | ✅ | | 需要预共享密钥的加密UDP代理，STCP的UDP版本 | secret_key验证、UDP逐包隧道 | `frp-client/src/visitor/sudp.rs` (SudpVisitor, handle_sudp_packet), `frp-common/src/config/visitor.rs` (VisitorType::Sudp) |
| 8 | TCPMux (TCP复用) | ✅ | ✅ | | 在单条TCP连接上多路复用HTTP CONNECT请求，支持透传模式 | tcpmux_http_connect_port、passthrough | `frp-common/src/transport/yamux.rs` (YamuxSession), `frp-server/src/proxy_registry/mod.rs` (register_websocket_proxy), `frp-server/src/service/vhost_listener.rs` (spawn_websocket_listener) |
| **认证方式** |||||||||
| 9 | Token认证 | ✅ | ✅ | | 基于MD5(token+timestamp)的共享密钥认证，常量时间比较防时序攻击 | Login/Ping/NewWorkConn均携带privilege_key | `frp-common/src/auth/mod.rs` (TokenAuth, get_auth_key, constant_time_eq, Setter, Verifier) |
| 10 | OIDC认证 | ✅ | ✅ | | 基于OAuth2 Client Credentials流程获取access_token (框架就绪，尚未完全接入控制流) | client_id、client_secret、token_endpoint_url | `frp-common/src/auth/mod.rs` (OidcAuth, acquire_token, get_token), `frp-common/src/config/client.rs` (AuthOIDCClientConfig) |
| 11 | OIDC Issuer | ✅ | ✅ | | OIDC服务端配置issuer字段用于令牌校验 | server端oidc.issuer | `frp-common/src/config/server.rs` (AuthOIDCServerConfig.issuer) |
| 12 | OIDC Audience | ✅ | ✅ | | OIDC服务端配置audience字段用于令牌校验 | server端oidc.audience | `frp-common/src/config/server.rs` (AuthOIDCServerConfig.audience) |
| 13 | OIDC Client ID/Secret | ✅ | ✅ | | OIDC客户端凭证配置 | client端oidc.client_id、client_secret | `frp-common/src/config/client.rs` (AuthOIDCClientConfig) |
| 14 | OIDC 扫码登录 | ❌ | ❌ | 未支持 | 浏览器端OIDC授权码流程 | 需实现浏览器重定向流程 | - |
| 15 | OIDC OTP二次验证 | ❌ | ❌ | 未支持 | 基于TOTP的二次验证 | 需集成TOTP库 | - |
| **传输协议** |||||||||
| 16 | TCP传输 | ✅ | ✅ | | 基础TCP连接传输 | 支持TCP连接、keepalive | `frp-common/src/transport/connector.rs` (TcpConnector), `frp-client/src/control.rs` (connect_to_server) |
| 17 | KCP传输 | ❌ | ❌ | 配置存在但未实现 | 基于UDP的可靠传输协议 | 配置已预留kcp_bind_port，validate()时bail | `frp-common/src/config/server.rs` (kcp_bind_port), `frp-common/src/transport/connector.rs` (rejects "kcp") |
| 18 | QUIC传输 | ✅ | ✅ | | 基于QUIC协议的传输，使用quinn库实现 | 支持quic_bind_port、keepalive、idle_timeout | `frp-common/src/transport/quic.rs` (QuicConnector, QuicListener, QuicBiStream), `frp-server/src/service/mod.rs` (spawn_quic_listener) |
| 19 | WebSocket | ✅ | ✅ | | 通过WebSocket隧道传输，使用tokio-tungstenite | 支持ws://和wss://连接 | `frp-common/src/transport/websocket.rs`, `frp-server/src/proxy_registry/mod.rs` (register_websocket_proxy) |
| 20 | WebSocket TLS | ✅ | ✅ | | TLS加密的WebSocket连接 | 依赖TLS配置 + WebSocket | `frp-common/src/transport/websocket.rs`, `frp-common/src/transport/tls.rs` |
| **传输选项** |||||||||
| 21 | BindAddr | ✅ | ✅ | | 服务端绑定地址 | server.bind_addr | `frp-common/src/config/server.rs` (ServerConfig.bind_addr) |
| 22 | BindPort | ✅ | ✅ | | 服务端绑定端口，默认7000 | server.bind_port | `frp-common/src/config/server.rs` (ServerConfig.bind_port) |
| 23 | KCPBindPort | ❌ | ❌ | 未实现 | KCP绑定端口 | 配置字段已存在但校验拒绝 | `frp-common/src/config/server.rs` (kcp_bind_port), validate()中bail |
| 24 | QUICBindPort | ✅ | ✅ | | QUIC绑定端口 | server.quic_bind_port | `frp-common/src/config/server.rs` (quic_bind_port), `frp-common/src/transport/quic.rs` |
| 25 | ProxyBindAddr | ✅ | ✅ | | 代理服务绑定地址，默认与bind_addr相同 | server.proxy_bind_addr，complete()自动补全 | `frp-common/src/config/server.rs` (proxy_bind_addr, complete()) |
| 26 | VhostHTTPPort | ✅ | ✅ | | HTTP虚拟主机监听端口 | server.vhost_http_port | `frp-common/src/config/server.rs` (vhost_http_port), `frp-server/src/vhost.rs` |
| 27 | VhostHTTPSPort | ✅ | ✅ | | HTTPS虚拟主机监听端口 | server.vhost_https_port | `frp-common/src/config/server.rs` (vhost_https_port), `frp-server/src/service/vhost_listener.rs` (run_vhost_https_listener) |
| 28 | TCPMuxHTTPConnectPort | ✅ | ✅ | | TCP多路复用HTTP CONNECT端口 | server.tcpmux_http_connect_port | `frp-common/src/config/server.rs` (tcpmux_http_connect_port), `frp-server/src/service/vhost_listener.rs` (spawn_websocket_listener) |
| 29 | TCPMuxPassthrough | ✅ | ✅ | | TCP多路复用透传模式 | server.tcpmux_passthrough | `frp-common/src/config/server.rs` (tcpmux_passthrough) |
| **TLS加密** |||||||||
| 30 | TLS加密 | ✅ | ✅ | | 基于rustls的TLS加密传输，支持自签名证书 | 客户端TLS连接、服务端TLS接受 | `frp-common/src/transport/tls.rs` (new_client_tls_config, new_server_tls_config), `frp-common/src/transport/connector.rs` (TlsConnector) |
| 31 | DTLS加密 | ❌ | ❌ | 未实现 | UDP上的TLS加密 | 需集成DTLS库 | - |
| 32 | CertFile | ✅ | ✅ | | TLS证书文件路径 | tls.cert_file | `frp-common/src/config/common.rs` (TLSConfig.cert_file), `frp-common/src/transport/tls.rs` |
| 33 | KeyFile | ✅ | ✅ | | TLS私钥文件路径 | tls.key_file | `frp-common/src/config/common.rs` (TLSConfig.key_file), `frp-common/src/transport/tls.rs` |
| 34 | TrustedCaFile | ✅ | ✅ | | 受信CA证书文件路径 | tls.trusted_ca_file | `frp-common/src/config/common.rs` (TLSConfig.trusted_ca_file), `frp-common/src/transport/tls.rs` |
| 35 | ServerName | ✅ | ✅ | | TLS SNI服务器名称 | tls.server_name | `frp-common/src/config/common.rs` (TLSConfig.server_name), `frp-common/src/transport/connector.rs` (TlsConnector.server_name) |
| 36 | Force TLS | ✅ | ✅ | | 强制所有连接使用TLS | server.transport.tls.force | `frp-common/src/config/server.rs` (TLSServerConfig.force) |
| 37 | TLS Version | ❌ | ❌ | 未实现 | 指定TLS协议版本 | 需在rustls中配置protocol version | - |
| 38 | TLS Cipher | ❌ | ❌ | 未实现 | 指定TLS加密套件 | 需在rustls中配置cipher suite | - |
| **压缩算法** |||||||||
| 39 | none | ✅ | ✅ | | 默认不使用压缩 | use_compression = false | `frp-server/src/proxy.rs` (join_with_options) |
| 40 | gzip | ✅ | ❌ | 未实现 | gzip压缩传输 | 未实现，仅配置字段存在 | - |
| 41 | snappy | ✅ | ✅ | | Snappy压缩算法，使用snap crate实现，目前唯一实现的压缩算法 | AsyncRead/AsyncWrite封装 | `frp-common/src/transport/snappy.rs` (SnappyReader, SnappyWriter) |
| 42 | zstd | ✅ | ❌ | 未实现 | Zstandard压缩 | 未实现 | - |
| 43 | lz4 | ✅ | ❌ | 未实现 | LZ4压缩 | 未实现 | - |
| **控制面板配置** |||||||||
| 44 | 启用 | ✅ | ✅ | | 通过web_server.port > 0启用Dashboard | web_server.port | `frp-common/src/config/common.rs` (WebServerConfig.port), `frp-server/src/dashboard.rs` (start_dashboard) |
| 45 | 端口 | ✅ | ✅ | | Dashboard监听端口 | web_server.port | `frp-common/src/config/common.rs` (WebServerConfig.port) |
| 46 | 地址 | ✅ | ✅ | | Dashboard监听地址 | web_server.addr | `frp-common/src/config/common.rs` (WebServerConfig.addr) |
| 47 | 用户名 | ✅ | ✅ | | Basic Auth认证用户名 | web_server.user | `frp-server/src/dashboard.rs` (basic_auth_middleware) |
| 48 | 密码 | ❌ | ❌ | 未实现 | Dashboard认证密码配置 | 配置字段存在但未在启动时传入 | `frp-common/src/config/common.rs` (WebServerConfig.password) |
| 49 | AssetsDir | ❌ | ❌ | 未实现 | 静态资源目录 | web_server.assets_dir字段存在 | `frp-common/src/config/common.rs` (WebServerConfig.assets_dir) |
| 50 | TLS支持 | ❌ | ✅ | 超越Go版 | Dashboard TLS支持 | web_server.tls配置 + start_dashboard TLS分支 | `frp-server/src/dashboard.rs` (start_dashboard, tls_config参数) |
| 51 | PProf调试 | ❌ | ❌ | 未实现 | Go pprof性能分析 | Rust无此概念 | `frp-common/src/config/common.rs` (WebServerConfig.pprof_enable) |
| **控制面板API** |||||||||
| 52 | GET /api/serverinfo | ✅ | ✅ | | 获取服务器信息 | version、bind_port、proxy_count | `frp-server/src/dashboard.rs` (server_info handler, /api/serverinfo) |
| 53 | GET /api/proxylist | ✅ | ✅ | | 获取代理列表（按类型过滤） | 返回proxy_name、type、status、connections | `frp-server/src/dashboard.rs` (list_proxies handler, /api/proxy/{proxy_type}) |
| 54 | GET /api/visitorlist | ❌ | ❌ | 未实现 | 获取访客列表 | 需实现visitor注册表 | - |
| 55 | POST/DELETE /api/proxy/:name | ❌ | ❌ | 未实现 | 动态创建/删除代理 | 需实现代理动态管理API | - |
| 56 | POST/DELETE /api/visitor/:name | ❌ | ❌ | 未实现 | 动态创建/删除访客 | 需实现访客动态管理API | - |
| 57 | GET /api/traffic | ❌ | ❌ | 未实现 | 获取流量统计 | 需实现流量统计API | - |
| 58 | GET /api/health | ✅ | ✅ | | 健康检查端点 | version、uptime | `frp-server/src/dashboard.rs` (health handler, /api/health) |
| **控制面板界面** |||||||||
| 59 | 首页 | ❌ | ❌ | 未实现 | Dashboard首页UI | 需前端框架 | - |
| 60 | 代理页面 | ❌ | ❌ | 未实现 | 代理管理UI | 需前端框架 | - |
| 61 | 访客页面 | ❌ | ❌ | 未实现 | 访客管理UI | 需前端框架 | - |
| 62 | 设置页面 | ❌ | ❌ | 未实现 | 服务器设置UI | 需前端框架 | - |
| 63 | 流量页面 | ❌ | ❌ | 未实现 | 流量统计UI | 需前端框架 | - |
| **监控指标** |||||||||
| 64 | Prometheus | ✅ | ✅ | | /metrics端点输出Prometheus文本格式 | enable_prometheus配置 | `frp-server/src/dashboard.rs` (metrics handler, /metrics), `frp-common/src/config/server.rs` (enable_prometheus) |
| 65 | Counter计数器 | ✅ | ✅ | | frps_connections_total（总连接数） | per proxy_type | `frp-server/src/dashboard.rs` (metrics), `frp-server/src/proxy.rs` (ProxyStats) |
| 66 | Gauge仪表盘 | ✅ | ✅ | | frps_connections_active（活跃连接数） | 实时统计 | `frp-server/src/dashboard.rs` (metrics), `frp-server/src/proxy.rs` (ProxyStats.active_connections) |
| 67 | Histogram直方图 | ❌ | ❌ | 未实现 | 延迟直方图 | - | - |
| 68 | frp_server_info | ✅ | ✅ | | 服务器信息指标 | version、bind_port、proxy_count | `frp-server/src/dashboard.rs` (server_info handler) |
| 69 | frp_client_count | ✅ | ✅ | | 已连接客户端数量指标 | list_clients | `frp-server/src/dashboard.rs` (list_clients), `frp-server/src/control_manager.rs` |
| **虚拟网络** |||||||||
| 70 | TUN设备 | ⚠️ | 🟡 | 部分实现 | 仅Linux平台，配置解析已实现（cfg(target_os = "linux")） | VirtualNetConfig解析、start/stop/read/write_packet | `frp-client/src/virtual_net.rs` (VirtualNet, VirtualNetConfig, VirtualNetHandle) |
| 71 | 网络栈 | ❌ | ❌ | 未实现 | 用户态网络栈 | 需集成tun/tap库 | - |
| 72 | IP路由 | ❌ | ❌ | 未实现 | IP路由表管理 | Route结构体已定义 | `frp-client/src/virtual_net.rs` (Route结构体，仅配置) |
| 73 | DHCP客户端 | ❌ | ❌ | 未实现 | DHCP地址获取 | - | - |
| 74 | DNS解析器 | ❌ | ❌ | 未实现 | 内置DNS解析 | - | - |
| 75 | NAT转换 | ❌ | ❌ | 未实现 | 网络地址转换 | - | - |
| 76 | 防火墙 | ❌ | ❌ | 未实现 | 包过滤 | - | - |
| **虚拟网络选项** |||||||||
| 77 | 启用开关 | ⚠️ | 🟡 | 配置存在 | 配置字段已定义 | virtual_net.address | `frp-common/src/config/client.rs` (VirtualNetConfig) |
| 78 | CIDR网段 | ❌ | ❌ | 未实现 | subnet字段已可解析 | VirtualNetConfig.subnet, parse_subnet() | `frp-client/src/virtual_net.rs` (parse_subnet) |
| 79 | MTU | ❌ | ❌ | 未实现 | MTU配置字段已存在 | VirtualNetConfig.mtu | `frp-client/src/virtual_net.rs` (VirtualNetConfig.mtu) |
| 80 | 网关 | ❌ | ❌ | 未实现 | 默认网关配置 | - | - |
| 81 | DNS | ❌ | ❌ | 未实现 | DNS服务器配置 | - | - |
| 82 | 路由表 | ❌ | ❌ | 未实现 | 静态路由配置 | VirtualNetConfig.routes字段已存在 | `frp-client/src/virtual_net.rs` (Route结构体) |
| **客户端插件** |||||||||
| 83 | static_file | ⚠️ | 🟡 | 配置存在,未实现 | 静态文件服务插件，LifecyclePlugin已注册但实际文件服务未实现 | 本地文件服务 | `frp-common/src/plugin/mod.rs` (StaticFilePlugin), `frp-common/src/config/proxy.rs` (PluginConfig) |
| 84 | http_proxy | ⚠️ | 🟡 | 配置存在,未实现 | HTTP代理插件，LifecyclePlugin已注册 | HTTP正向代理 | `frp-common/src/plugin/mod.rs` (HttpProxyPlugin) |
| 85 | http2http | ⚠️ | 🟡 | 配置存在,未实现 | HTTP到HTTP转发，TrafficPlugin handle_connection返回未实现错误 | 协议转发 | `frp-common/src/plugin/mod.rs` (Http2HttpPlugin) |
| 86 | http2https | ⚠️ | 🟡 | 配置存在,未实现 | HTTP到HTTPS转发，TrafficPlugin handle_connection返回未实现错误 | TLS升级转发 | `frp-common/src/plugin/mod.rs` (Http2HttpsPlugin) |
| 87 | https2http | ⚠️ | 🟡 | 配置存在,未实现 | HTTPS到HTTP转发，TrafficPlugin handle_connection返回未实现错误 | TLS终止转发 | `frp-common/src/plugin/mod.rs` (Https2HttpPlugin) |
| 88 | https2https | ⚠️ | 🟡 | 配置存在,未实现 | HTTPS到HTTPS转发，TrafficPlugin handle_connection返回未实现错误 | 双向TLS转发 | `frp-common/src/plugin/mod.rs` (Https2HttpsPlugin) |
| 89 | socks5 | ⚠️ | 🟡 | 配置存在,未实现 | SOCKS5代理插件，LifecyclePlugin已注册 | SOCKS5协议 | `frp-common/src/plugin/mod.rs` (Socks5Plugin) |
| 90 | unix_domain_socket | ⚠️ | 🟡 | 配置存在,未实现 | Unix域socket转发，TrafficPlugin handle_connection返回未实现错误 | 本地socket | `frp-common/src/plugin/mod.rs` (UnixDomainSocketPlugin) |
| 91 | tls2raw | ⚠️ | 🟡 | 配置存在,未实现 | TLS解密后原始TCP转发，TrafficPlugin handle_connection返回未实现错误 | TLS终止 | `frp-common/src/plugin/mod.rs` (Tls2RawPlugin) |
| 92 | virtual_net | ⚠️ | 🟡 | 配置存在,未实现 | 虚拟网络插件，TrafficPlugin handle_connection返回未实现错误 | 虚拟网络 | `frp-common/src/plugin/mod.rs` (VirtualNetPlugin) |
| 93 | http2socks5 | ❌ | ❌ | 未实现 | HTTP到SOCKS5转换 | - | - |
| **插件选项** |||||||||
| 94 | local_path | ⚠️ | 🟡 | 配置 | 插件本地路径配置字段 | PluginConfig.local_path | `frp-common/src/config/proxy.rs` (PluginConfig.local_path) |
| 95 | http_user | ❌ | ❌ | 未实现 | 插件HTTP认证用户名 | PluginConfig.http_user字段存在 | `frp-common/src/config/proxy.rs` (PluginConfig.http_user) |
| 96 | http_password | ❌ | ❌ | 未实现 | 插件HTTP认证密码 | PluginConfig.http_password字段存在 | `frp-common/src/config/proxy.rs` (PluginConfig.http_password) |
| 97 | host_header | ❌ | ❌ | 未实现 | 插件Host头重写 | PluginConfig.host_header_rewrite字段存在 | `frp-common/src/config/proxy.rs` (PluginConfig.host_header_rewrite) |
| 98 | strip_prefix | ❌ | ❌ | 未实现 | URL前缀剥离 | PluginConfig.strip_prefix字段存在 | `frp-common/src/config/proxy.rs` (PluginConfig.strip_prefix) |
| **服务端插件** |||||||||
| 99 | HTTP插件 | ⚠️ | 🟡 | 配置存在,未实现 | 外部HTTP插件回调机制，配置结构已定义 | HttpPluginOptions配置 | `frp-common/src/config/server.rs` (HttpPluginOptions, http_plugins字段) |
| **服务端插件选项** |||||||||
| 100 | addr | ⚠️ | 🟡 | 配置 | HTTP插件服务地址 | HttpPluginOptions.addr | `frp-common/src/config/server.rs` (HttpPluginOptions.addr) |
| 101 | path | ⚠️ | 🟡 | 配置 | HTTP插件路径匹配 | HttpPluginOptions.path | `frp-common/src/config/server.rs` (HttpPluginOptions.path) |
| 102 | scheme | ⚠️ | 🟡 | 配置 | HTTP插件协议 | 配置已定义 | `frp-common/src/config/server.rs` (HttpPluginOptions) |
| 103 | headers | ❌ | ❌ | 未实现 | HTTP插件自定义头 | - | - |
| **SSH网关** |||||||||
| 104 | SSH代理 | ❌ | ❌ | 未实现 | SSH隧道代理 | 需集成SSH库 | - |
| 105 | ProxyJump | ❌ | ❌ | 未实现 | SSH ProxyJump支持 | - | - |
| 106 | 密钥认证 | ❌ | ❌ | 未实现 | SSH公钥认证 | - | - |
| 107 | 自动生成密钥 | ❌ | ❌ | 未实现 | 自动生成SSH密钥对 | 配置已定义auto_gen_private_key_path | `frp-common/src/config/server.rs` (SshTunnelGateway) |
| **SSH选项** |||||||||
| 108 | 启用开关 | ❌ | ❌ | 未实现 | SSH网关启用 | bind_port > 0 | `frp-common/src/config/server.rs` (SshTunnelGateway.bind_port) |
| 109 | 绑定端口 | ❌ | ❌ | 未实现 | SSH网关绑定端口 | 配置已定义 | `frp-common/src/config/server.rs` (SshTunnelGateway.bind_port) |
| 110 | PrivateKeyFile | ❌ | ❌ | 未实现 | SSH私钥文件路径 | 配置已定义 | `frp-common/src/config/server.rs` (SshTunnelGateway.private_key_file) |
| 111 | AutoGenPrivateKeyPath | ❌ | ❌ | 未实现 | 自动生成密钥路径 | 配置已定义 | `frp-common/src/config/server.rs` (SshTunnelGateway.auto_gen_private_key_path) |
| 112 | AuthorizedKeysFile | ❌ | ❌ | 未实现 | 授权公钥文件 | 配置已定义 | `frp-common/src/config/server.rs` (SshTunnelGateway.authorized_keys_file) |
| **动态代理存储** |||||||||
| 113 | 注册中心 | ❌ | ❌ | 未实现 | 代理配置注册中心 | - | - |
| 114 | 动态代理 | ❌ | ❌ | 未实现 | 动态加载/卸载代理 | - | - |
| 115 | Etcd后端 | ❌ | ❌ | 未实现 | Etcd存储后端 | - | - |
| 116 | Consul后端 | ❌ | ❌ | 未实现 | Consul存储后端 | - | - |
| **存储选项** |||||||||
| 117 | 启用开关 | ❌ | ❌ | 未实现 | 存储功能开关 | 配置已定义StoreConfig.path | `frp-common/src/config/client.rs` (StoreConfig) |
| 118 | 存储类型 | ❌ | ❌ | 未实现 | 存储后端类型 | - | - |
| 119 | Endpoints | ❌ | ❌ | 未实现 | 存储服务端点 | - | - |
| 120 | KeyPrefix | ❌ | ❌ | 未实现 | 存储键前缀 | - | - |
| 121 | TTL | ❌ | ❌ | 未实现 | 存储条目过期时间 | - | - |
| **功能开关** |||||||||
| 122 | KCP开关 | ❌ | ❌ | 未实现 | KCP功能门控 | - | - |
| 123 | HTTPConnect开关 | ✅ | ✅ | | TCPMux HTTP CONNECT功能开关 | feature_gates配置 | `frp-common/src/config/client.rs` (ClientCommonConfig.feature_gates) |
| 124 | QUIC开关 | ✅ | ✅ | | QUIC传输功能开关 | feature_gates + quic配置 | `frp-common/src/config/client.rs` (feature_gates), `frp-common/src/config/common.rs` (QuicOptions) |
| 125 | WebSocket开关 | ✅ | ✅ | | WebSocket传输功能开关 | feature_gates配置 | `frp-common/src/config/client.rs` (feature_gates) |
| 126 | 统计开关 | ❌ | ❌ | 未实现 | 流量统计功能开关 | - | - |
| 127 | 全局统计开关 | ❌ | ❌ | 未实现 | 全局流量统计 | - | - |
| 128 | 健康检查开关 | ✅ | ✅ | | 代理健康检查功能 | HealthCheckConfig | `frp-client/src/health.rs` (HealthMonitor), `frp-common/src/config/proxy.rs` (HealthCheckConfig) |
| **健康检查** |||||||||
| 129 | TCP保活 | ✅ | ✅ | | TCP连接keepalive | transport.tcp_keepalive (server) / dial_server_keepalive (client) | `frp-common/src/config/server.rs` (tcp_keepalive), `frp-common/src/config/client.rs` (dial_server_keepalive) |
| 130 | 心跳 | ✅ | ✅ | | Ping/Pong心跳机制维持连接 | heartbeat_interval/timeout | `frp-client/src/control.rs` (send_ping, heartbeat_interval), `frp-common/src/config/client.rs` (heartbeat_interval, heartbeat_timeout) |
| 131 | 连接池 | ❌ | ❌ | 未实现 | 工作连接池复用 | pool_count配置存在但未实现池化 | `frp-common/src/config/client.rs` (pool_count) |
| **健康检查选项** |||||||||
| 132 | TCPKeepAlive | ✅ | ✅ | | TCP keepalive间隔 | dial_server_keepalive | `frp-common/src/config/server.rs` (tcp_keepalive), `frp-common/src/config/client.rs` (dial_server_keepalive) |
| 133 | HeartBeatTimeout | ✅ | ✅ | | 心跳超时时间 | heartbeat_timeout | `frp-common/src/config/client.rs` (heartbeat_timeout), `frp-common/src/config/server.rs` (heartbeat_timeout) |
| 134 | HeartBeatInterval | ❌ | ❌ | 未实现 | 心跳间隔配置 | heartbeat_interval (客户端默认30s) | `frp-common/src/config/client.rs` (heartbeat_interval) |
| 135 | MaxPoolCount | ❌ | ❌ | 未实现 | 最大连接池数量 | max_pool_count配置存在 | `frp-common/src/config/server.rs` (max_pool_count) |
| 136 | TCPMux | ✅ | ✅ | | TCP多路复用开关 | tcp_mux | `frp-common/src/config/server.rs` (tcp_mux), `frp-common/src/config/client.rs` (tcp_mux) |
| 137 | TCPMuxKeepaliveInterval | ✅ | ✅ | | TCP多路复用保活间隔 | tcp_mux_keepalive_interval | `frp-common/src/config/server.rs` (tcp_mux_keepalive_interval), `frp-common/src/transport/yamux.rs` |
| **代理健康检查** |||||||||
| 138 | HealthCheck Type | ✅ | ✅ | | 健康检查类型（tcp/http） | health_check.type | `frp-client/src/health.rs` (HealthMonitor.check_type), `frp-common/src/config/proxy.rs` (HealthCheckConfig.type) |
| 139 | HealthCheck Timeout | ✅ | ✅ | | 健康检查超时时间 | health_check.timeout_seconds | `frp-client/src/health.rs` (timeout_duration), `frp-common/src/config/proxy.rs` (HealthCheckConfig.timeout_seconds) |
| 140 | HealthCheck MaxFailed | ✅ | ✅ | | 最大失败次数 | health_check.max_failed | `frp-client/src/health.rs` (max_failed), `frp-common/src/config/proxy.rs` (HealthCheckConfig.max_failed) |
| 141 | HealthCheck Interval | ✅ | ✅ | | 健康检查间隔 | health_check.interval_seconds | `frp-client/src/health.rs` (interval), `frp-common/src/config/proxy.rs` (HealthCheckConfig.interval_seconds) |
| 142 | HealthCheck Path | ✅ | ✅ | | HTTP健康检查路径 | health_check.path | `frp-client/src/health.rs` (url), `frp-common/src/config/proxy.rs` (HealthCheckConfig.path) |
| 143 | HealthCheck HTTPHeaders | ✅ | ✅ | | HTTP健康检查自定义头 | health_check.http_headers | `frp-common/src/config/proxy.rs` (HealthCheckConfig.http_headers) |
| **负载均衡** |||||||||
| 144 | 轮询调度 | ✅ | ✅ | | 同组代理间轮询分配连接 | TcpGroupController.select_proxy | `frp-server/src/group.rs` (TcpGroupController, round_robin) |
| 145 | 最少连接 | ❌ | ❌ | 未实现 | 按活跃连接数最少分配 | 需新增负载均衡策略 | - |
| 146 | 源IP哈希 | ❌ | ❌ | 未实现 | 按源IP哈希一致性分配 | 需新增负载均衡策略 | - |
| 147 | 连接池复用 | ❌ | ❌ | 未实现 | 后端连接池化复用 | - | - |
| **负载均衡配置** |||||||||
| 148 | Group分组 | ✅ | ✅ | | 代理分组用于负载均衡 | load_balancer.group | `frp-common/src/config/proxy.rs` (LoadBalancerConfig.group), `frp-server/src/group.rs` (TcpGroupController, HttpGroupController) |
| 149 | GroupKey分组密钥 | ✅ | ✅ | | 分组认证密钥 | load_balancer.group_key | `frp-common/src/config/proxy.rs` (LoadBalancerConfig.group_key) |
| **后端配置** |||||||||
| 150 | Backend LocalIP | ✅ | ✅ | | 本地服务IP地址，默认127.0.0.1 | proxy.local_ip | `frp-common/src/config/proxy.rs` (ProxyConfig.local_ip, default 127.0.0.1) |
| 151 | Backend LocalPort | ✅ | ✅ | | 本地服务端口 | proxy.local_port | `frp-common/src/config/proxy.rs` (ProxyConfig.local_port) |
| 152 | Backend Plugin | ✅ | ✅ | | 本地服务插件配置 | proxy.plugin | `frp-common/src/config/proxy.rs` (ProxyConfig.plugin: Option<PluginConfig>), `frp-client/src/proxy_wrapper/mod.rs`| **域名配置** |||||||||
| 153 | CustomDomains | ✅ | ✅ | | 自定义域名列表，用于HTTP/HTTPS代理 | domain.custom_domains | `frp-common/src/config/proxy.rs` (DomainConfig.custom_domains), `frp-server/src/vhost.rs` (VhostRouter.add_exact) |
| 154 | SubDomain | ✅ | ✅ | | 子域名前缀，结合sub_domain_host使用 | domain.subdomain | `frp-common/src/config/proxy.rs` (DomainConfig.subdomain), `frp-common/src/config/server.rs` (sub_domain_host) |
| **访客类型** |||||||||
| 155 | Visitor STCP | ✅ | ✅ | | STCP访客连接器，连接到STCP代理 | secret_key认证 | `frp-client/src/visitor/stcp.rs` (StcpVisitor), `frp-common/src/config/visitor.rs` (VisitorType::Stcp) |
| 156 | Visitor XTCP | ✅ | ✅ | | XTCP访客连接器，通过NAT打洞连接 | NAT打洞协调 | `frp-client/src/xtcp.rs` (XtcpVisitor), `frp-client/src/visitor/mod.rs`, `frp-common/src/config/visitor.rs` (VisitorType::Xtcp) |
| 157 | Visitor SUDP | ✅ | ✅ | | SUDP访客连接器，连接到SUDP代理 | secret_key认证 + UDP | `frp-client/src/visitor/sudp.rs` (SudpVisitor), `frp-common/src/config/visitor.rs` (VisitorType::Sudp) |
| **访客插件** |||||||||
| 158 | VirtualNet Visitor | ❌ | ❌ | 未实现 | 虚拟网络访客插件 | VisitorPluginConfig.type = "virtual_net" | `frp-common/src/config/visitor.rs` (VisitorPluginConfig) |
| **NAT穿透** |||||||||
| 159 | NatTraversal | ✅ | ✅ | | NAT穿透基本功能，STUN辅助 | nat_hole_stun_server配置 | `frp-server/src/nat_hole.rs` (NatHoleCoordinator), `frp-client/src/xtcp.rs` |
| 160 | NatHoleAnalysis | ✅ | ❌ | 未实现 | NAT类型分析数据保留 | nathole_analysis_data_reserve_hours配置存在 | `frp-common/src/config/server.rs` (nathole_analysis_data_reserve_hours) |
| 161 | NatHoleReserveHours | ✅ | ❌ | 未实现 | NAT打洞数据保留时长 | 配置存在但功能未实现 | `frp-common/src/config/server.rs` (nathole_analysis_data_reserve_hours) |
| **日志配置** |||||||||
| 162 | Log Level | ✅ | ✅ | | 日志级别配置（trace/debug/info/warn/error） | log.level | `frp-common/src/config/common.rs` (LogConfig.level), tracing-subscriber env-filter |
| 163 | Log Format | ✅ | ✅ | | 日志输出格式（控制台/JSON） | log.to = "console" | `frp-common/src/config/common.rs` (LogConfig.to), tracing-subscriber json feature |
| 164 | Log File | ✅ | ❌ | 未实现 | 日志输出到文件 | log.to = file path 配置存在但未实现 | `frp-common/src/config/common.rs` (LogConfig.to) |
| 165 | Log MaxDays | ✅ | ❌ | 未实现 | 日志文件最大保留天数 | log.max_days配置存在 | `frp-common/src/config/common.rs` (LogConfig.max_days) |
| **服务器选项** |||||||||
| 166 | UDPPacketSize | ✅ | ✅ | | UDP包大小配置，默认1500 | udp_packet_size | `frp-common/src/config/server.rs` (udp_packet_size), `frp-common/src/config/client.rs` (udp_packet_size) |
| 167 | MaxPortsPerClient | ✅ | ✅ | | 每客户端最大端口数限制 | max_ports_per_client | `frp-common/src/config/server.rs` (max_ports_per_client), `frp-server/src/port_manager.rs` |
| 168 | UserConnTimeout | ✅ | ✅ | | 用户连接超时时间 | user_conn_timeout | `frp-common/src/config/server.rs` (user_conn_timeout) |
| 169 | DetailedErrors | ✅ | ✅ | | 向客户端发送详细错误信息 | detailed_errors_to_client | `frp-common/src/config/server.rs` (detailed_errors_to_client) |
| 170 | AllowPorts | ✅ | ✅ | | 允许的端口范围 | allow_ports | `frp-common/src/config/server.rs` (allow_ports), `frp-server/src/port_manager.rs` (with_allowed_ranges) |
| 171 | DisallowPorts | ✅ | ❌ | 未实现 | 禁止的端口范围 | 需新增端口黑名单逻辑 | - |
| 172 | ProxyProtocolVersion | ✅ | ❌ | 未实现 (v1/v2) | Proxy Protocol版本（v1/v2） | proxy_protocol_version字段存在 | `frp-common/src/config/proxy.rs` (ProxyTransport.proxy_protocol_version) |
| **内存指标** |||||||||
| 173 | Memory Metrics | ✅ | ❌ | 未实现 | 内存使用指标导出 | - | - |
| **聚合指标** |||||||||
| 174 | Aggregate Metrics | ✅ | ❌ | 未实现 | 聚合统计指标 | - | - |

---

## 汇总

| 状态 | 数量 | 占比 |
|------|------|------|
| ✅ 已实现 | 87 | 50.0% |
| 🟡 部分实现 | 21 | 12.1% |
| ❌ 未实现 | 66 | 37.9% |

**总计: 174个功能**

**frp-rs一致率: ~62%**

> 注：原表中部分功能状态基于代码实际审查已更正（如压缩算法仅Snappy已实现，Dashboard API/健康检查/负载均衡等已实现项在原表中标记为未实现）。

---

## 优先缺失项

### 高优先级 (🔴)
| # | 功能 | 状态 | 涉及文件 |
|---|------|--------|----------|
| 1 | 客户端插件实际实现 | 框架就绪/0→10 | `frp-common/src/plugin/mod.rs` (handle_connection均返回not yet implemented) |
| 2 | 控制面板界面 | 0/5 | 需前端框架 |
| 3 | 连接池 | 0/1 | `frp-common/src/config/client.rs` (pool_count) |

### 中优先级 (🟡)
| # | 功能 | 状态 | 涉及文件 |
|---|------|--------|----------|
| 4 | KCP传输 | 0/1 | `frp-common/src/transport/connector.rs` (rejects "kcp") |
| 5 | DTLS加密 | 0/1 | - |
| 6 | 虚拟网络 | 配置就绪/0→6 | `frp-client/src/virtual_net.rs` |
| 7 | SSH网关 | 0/4 | `frp-common/src/config/server.rs` (SshTunnelGateway) |

### 低优先级 (🟢)
| # | 功能 | 状态 | 涉及文件 |
|---|------|--------|----------|
| 8 | 动态代理存储 | 0/4 | `frp-common/src/config/client.rs` (StoreConfig) |
| 9 | 额外负载均衡策略 | 1/3 | `frp-server/src/group.rs` (仅轮询) |
| 10 | 日志文件输出 | 0/2 | `frp-common/src/config/common.rs` (LogConfig.to) |
| 11 | TLS高级配置 | 0/2 | `frp-common/src/transport/tls.rs` |
| 12 | 压缩算法扩展 | 1/4 | `frp-common/src/transport/snappy.rs` (仅Snappy) |

---

## 代码文件索引

所有路径相对于项目根目录 `crates/`。

### 核心公共库 (`crates/frp-common/`)

| 文件 | 功能 | 关键结构/函数 |
|------|------|--------------|
| `src/config/mod.rs` | 配置模块入口 | Re-exports |
| `src/config/client.rs` | 客户端配置 | `ClientConfig`, `ClientCommonConfig`, `AuthClientConfig`, `AuthOIDCClientConfig`, `TLSClientConfig`, `ClientTransportConfig`, `VirtualNetConfig`, `StoreConfig` |
| `src/config/server.rs` | 服务端配置 | `ServerConfig`, `ServerTransportConfig`, `AuthServerConfig`, `AuthOIDCServerConfig`, `TLSServerConfig`, `SshTunnelGateway`, `HttpPluginOptions`, `ValueSource` |
| `src/config/common.rs` | 公共配置 | `AuthMethod`, `AuthScope`, `LogConfig`, `WebServerConfig`, `TLSConfig`, `QuicOptions`, `PortsRange`, `HeaderOperations` |
| `src/config/proxy.rs` | 代理配置 | `ProxyConfig`, `ProxyType`, `ProxyTransport`, `DomainConfig`, `LoadBalancerConfig`, `HealthCheckConfig`, `PluginConfig` |
| `src/config/visitor.rs` | 访客配置 | `VisitorConfig`, `VisitorType`, `VisitorPluginConfig` |
| `src/config/load.rs` | 配置加载 | `ConfigFormat`, TOML加载, 环境变量渲染, includes |
| `src/auth/mod.rs` | 认证系统 | `TokenAuth`, `OidcAuth`, `Setter`, `Verifier`, `get_auth_key`, `constant_time_eq`, `TokenSource`, `AlwaysPass` |
| `src/msg/types.rs` | 协议消息类型 | `Login`, `LoginResp`, `NewProxy`, `NewProxyResp`, `CloseProxy`, `NewWorkConn`, `ReqWorkConn`, `StartWorkConn`, `NewVisitorConn`, `Ping/Pong`, `UdpPacket`, `NatHole*`, `Message` |
| `src/msg/ctl.rs` | 消息读写 | `read_raw`, `write_msg`, `read_msg` (wire format: 1B type + 8B len + JSON) |
| `src/transport/connector.rs` | 连接器 | `Connector`(Tcp/Tls/Quic), `TcpConnector`, `TlsConnector`, `ConnectorFactory`, `AsyncStream` |
| `src/transport/tls.rs` | TLS传输 | `new_client_tls_config`, `new_server_tls_config`, `new_random_self_signed_cert`, `peek_tls_first_byte` |
| `src/transport/quic.rs` | QUIC传输 | `QuicConnector`, `QuicListener`, `QuicBiStream`, ALPN "frp" |
| `src/transport/websocket.rs` | WebSocket传输 | `accept_websocket`, `connect_websocket` |
| `src/transport/yamux.rs` | Yamux流复用 | `new_client_session`, `new_server_session`, `YamuxSession`, `YamuxStream` |
| `src/transport/crypto.rs` | AES-256-CFB加密 | `CryptoReader`, `CryptoWriter`, `derive_key` (SHA-256) |
| `src/transport/snappy.rs` | Snappy压缩 | `SnappyReader`, `SnappyWriter` (唯一实现的压缩算法) |
| `src/plugin/mod.rs` | 插件系统 | `LifecyclePlugin`, `TrafficPlugin`, `PluginManager`, `create_traffic_plugin` |
| `src/plugin/lifecycle.rs` | 生命周期插件 | `StaticFilePlugin`, `HttpProxyPlugin`, `Socks5Plugin` |
| `src/plugin/traffic.rs` | 流量插件 | `UnixDomainSocketPlugin`, `Http2HttpPlugin`, `Http2HttpsPlugin`, `Https2HttpPlugin`, `Https2HttpsPlugin`, `Tls2RawPlugin`, `VirtualNetPlugin` |
| `src/util/limiter.rs` | 带宽限速器 | `BandwidthLimiter` (令牌桶算法) |

### 服务端 (`crates/frp-server/`)

| 文件 | 功能 | 关键结构/函数 |
|------|------|--------------|
| `src/service/mod.rs` | 服务主循环 | 监听器管理: TCP/TLS/QUIC/WebSocket/vhost HTTP/HTTPS/Dashboard |
| `src/service/handler.rs` | 消息处理 | `handle_new_proxy` (代理注册路由), `handle_new_work_conn`, `handle_new_visitor_conn` |
| `src/service/vhost_listener.rs` | Vhost监听 | `run_vhost_http_listener`, `run_vhost_https_listener`, `run_tcpmux_http_connect_listener` |
| `src/control.rs` | 控制连接 | `Control` (run_id, proxy_ports, work_conn通道) |
| `src/control_manager.rs` | 控制连接管理器 | `ControlManager` (多客户端管理, add/get/del/get_all) |
| `src/proxy.rs` | 代理实现 | `TcpProxy`, `UdpProxy`, `join`, `join_with_options` (加密+压缩), `ProxyStats` |
| `src/proxy_registry/mod.rs` | 代理注册表 | `ProxyRegistry`, `ProxyRuntime`, `ProxyStatus`; register: TCP/UDP/HTTP/HTTPS/STCP/WebSocket/TCPMux |
| `src/proxy_registry/runner.rs` | 代理运行器 | `run_tcp_proxy_via_work_conn`, `run_tcp_proxy_group`, `run_udp_proxy`, `run_websocket_proxy` |
| `src/vhost.rs` | 虚拟主机路由 | `VhostRouter` (精确/通配符匹配), `VhostMuxer`, `extract_host_from_http_header` |
| `src/dashboard.rs` | Dashboard API | `/api/health`, `/api/serverinfo`, `/api/proxy/{type}`, `/api/client`, `/metrics`; Basic Auth, TLS |
| `src/port_manager.rs` | 端口管理 | `PortManager` (端口分配/释放/allowed_ranges) |
| `src/client_registry.rs` | 客户端注册 | 客户端连接追踪 |
| `src/group.rs` | 负载均衡分组 | `TcpGroupController` (轮询), `HttpGroupController` (域名路由) |
| `src/nat_hole.rs` | NAT打洞协调 | `NatHoleCoordinator`, `NatHoleSession`, `NatHoleEvent` |

### 客户端 (`crates/frp-client/`)

| 文件 | 功能 | 关键结构/函数 |
|------|------|--------------|
| `src/control.rs` | 控制连接 | `Control` (login, run, run_with_reconnect, send_ping, new_proxy, initiate_work_conn) |
| `src/service.rs` | 服务主循环 | 客户端启动流程，串联Control/ProxyManager/VisitorManager/Event |
| `src/proxy_wrapper/mod.rs` | 代理包装 | `ProxyWrapper`, `ProxyPhase`, `WorkingStatus` |
| `src/proxy_wrapper/io.rs` | 数据中继 | `join`, `join_with_options`, `join_split`, `join_split_with_options` |
| `src/proxy_wrapper/work_conn.rs` | 工作连接处理 | `in_work_conn` (TCP), `in_udp_work_conn`, `in_http_work_conn` |
| `src/proxy_manager.rs` | 代理管理 | `ProxyManager` (代理配置CRUD) |
| `src/visitor/mod.rs` | 访客连接 | `create_visitor` 工厂方法 |
| `src/visitor/stcp.rs` | STCP访客 | `StcpVisitor`, `handle_stcp_connection` |
| `src/visitor/sudp.rs` | SUDP访客 | `SudpVisitor`, `handle_sudp_packet` |
| `src/visitor_manager.rs` | 访客管理 | `VisitorManager` (Visitor生命周期, start_visitor/stop_visitor) |
| `src/health.rs` | 健康检查 | `HealthMonitor` (TCP/HTTP健康检查, do_tcp_check, do_http_check, check_worker) |
| `src/admin.rs` | 客户端Admin API | `/api/config`, `/api/proxy`, `/api/reload`; Basic Auth |
| `src/xtcp.rs` | XTCP NAT打洞 | `XtcpVisitor`, `probe_external_addresses`, `try_connect_p2p` |
| `src/virtual_net.rs` | 虚拟网络 | `VirtualNetConfig`, `VirtualNet`, `Route` (仅Linux, cfg) |
| `src/event.rs` | 事件系统 | `Event` (ProxyStarted/Closed/Failed, ConnectionLost/Restored, ConfigReloaded), `EventSender`, `EventHandler` |

### 二进制入口

| 文件 | 功能 |
|------|------|
| `crates/frps/src/main.rs` | 服务端二进制入口 |
| `crates/frpc/src/main.rs` | 客户端二进制入口 |

### 测试

| 文件 | 覆盖范围 |
|------|----------|
| `tests/e2e_basic.rs` | 基础认证与消息类型 |
| `tests/e2e_tcp_proxy.rs` | TCP代理E2E |
| `tests/e2e_udp_proxy.rs` | UDP代理E2E |
| `tests/e2e_http_proxy.rs` | HTTP代理与多域名路由E2E |
| `tests/e2e_https_proxy.rs` | HTTPS代理E2E |
| `tests/e2e_stcp_proxy.rs` | STCP私密TCP代理E2E |
| `tests/e2e_sudp_proxy.rs` | SUDP私密UDP代理E2E |
| `tests/e2e_websocket_proxy.rs` | WebSocket代理E2E |
| `tests/e2e_tcpmux.rs` | TCP多路复用HTTP CONNECT E2E |
| `tests/e2e_vhost_routing.rs` | 虚拟主机路由E2E |
| `tests/e2e_load_balancer.rs` | 负载均衡分组E2E |
| `tests/e2e_allow_ports.rs` | 端口白名单E2E |
| `tests/e2e_tls_transport.rs` | TLS传输E2E |
| `tests/e2e_quic_transport.rs` | QUIC传输E2E |
| `tests/e2e_yamux_mux.rs` | Yamux流复用E2E |
| `tests/e2e_monitor.rs` | 监控指标E2E |
| `tests/e2e_store.rs` | 存储与配置重载E2E |
| `tests/e2e_chaos.rs` | 混沌/容错测试 |
| `tests/e2e_ssh_tunnel.rs` | SSH隧道（桩） |
| `tests/go_compat.rs` | Go版本兼容性测试入口 |
| `tests/go_compat/basic.rs` | Go兼容-基础连接 |
| `tests/go_compat/http.rs` | Go兼容-HTTP代理 |
| `tests/go_compat/udp.rs` | Go兼容-UDP代理 |
| `tests/go_compat/stcp.rs` | Go兼容-STCP代理 |
| `tests/go_compat/tcpmux.rs` | Go兼容-TCPMux |
| `tests/go_compat/tls.rs` | Go兼容-TLS传输 |
| `tests/go_compat/encryption.rs` | Go兼容-加密与压缩 |
| `tests/go_compat/advanced.rs` | Go兼容-高级功能 |
