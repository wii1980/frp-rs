# FRP Rust 重写开发计划

> 基于 `doc/project-architecture.md` 架构文档，使用 Rust 语言从零实现 frp (fast reverse proxy) 系统。
> 项目根目录：与 frp-go 同级的 `frp-rs/` 目录（在 `/home/wii/data/works2/frp-rs/`）。

---

## 开发阶段总览

| 阶段 | 名称 | 描述 | 依赖 |
|------|------|------|------|
| P0 | 项目脚手架 | Cargo workspace、CI、基础配置 | 无 |
| P1 | 消息协议层 | pkg/msg 的 Rust 实现 | P0 |
| P2 | 配置系统 | TOML/YAML 配置解析 | P0 |
| P3 | 传输层 | TCP/yamux/TLS/加密 | P1 |
| P4 | 认证系统 | Token/OIDC 认证 | P1, P2 |
| P5 | 服务端核心 | 连接管理、Control、资源控制 | P1-P4 |
| P6 | 客户端核心 | Control、Connector、代理管理 | P1-P4 |
| P7 | 代理实现 | TCP/UDP/HTTP/HTTPS/STCP 等代理 | P5, P6 |
| P8 | 高级特性 | Dashboard API、指标、插件 | P5-P7 |
| P9 | 集成测试 | E2E 测试、兼容性验证 | 全部 |

---

## P0: 项目脚手架

### 0.1 创建 Cargo Workspace
- [ ] 创建 `/home/wii/data/works2/frp-rs/` 项目根目录
- [ ] 配置 `Cargo.toml` workspace，成员包括：
  - `frps` — 服务端二进制
  - `frpc` — 客户端二进制
  - `frp-common` — 共享库（消息、配置、传输、认证等）
  - `frp-server` — 服务端库
  - `frp-client` — 客户端库
- [ ] 统一 lint 配置（clippy pedantic、unsafe_code = warn）
- [ ] Rust edition 2024, MSRV 1.85

### 0.2 基础依赖清单
- [ ] `tokio` (full) — 异步运行时
- [ ] `serde` + `serde_json` — 序列化
- [ ] `toml` — TOML 配置
- [ ] `serde_yaml` — YAML 配置
- [ ] `clap` (derive) — CLI 参数解析
- [ ] `tracing` + `tracing-subscriber` — 日志
- [ ] `anyhow` + `thiserror` — 错误处理
- [ ] `uuid` — RunID 生成
- [ ] `bytes` — 字节处理
- [ ] `tokio-yamux` — TCP 多路复用（或自实现）
- [ ] `quinn` — QUIC 协议
- [ ] `tokio-rustls` — TLS
- [ ] `rcgen` — 自签名证书生成

---

## QA 验证规范（每个阶段必须遵循）

每个阶段完成后，必须执行以下验证步骤：
1. `cargo check --workspace` — 编译通过
2. `cargo test --workspace` — 所有测试通过
3. `cargo clippy --workspace -- -D warnings` — 无 lint 警告
4. 阶段专属测试（见各阶段 QA 小节）

---

## P0: 项目脚手架

### QA 验证
```bash
# 1. workspace 编译通过
cargo check --workspace
# 2. 所有 crate 可以独立构建
cargo build --workspace
# 3. clippy 无警告
cargo clippy --workspace -- -D warnings
# 预期：三个命令均 exit 0
```

---

## P1: 消息协议层 (frp-common/src/msg/)

### 1.1 消息类型定义
- [ ] 定义所有消息类型常量（与 Go 版本一致的 byte 标识）
  - `Login` (0x6F), `LoginResp` (0x31)
  - `NewProxy` (0x70), `NewProxyResp` (0x32)
  - `CloseProxy` (0x63)
  - `NewWorkConn` (0x77), `ReqWorkConn` (0x72), `StartWorkConn` (0x73)
  - `NewVisitorConn` (0x76), `NewVisitorConnResp` (0x33)
  - `Ping` (0x68), `Pong` (0x34)
  - `UDPPacket` (0x75)
  - NAT 打洞系列：`NatHoleVisitor`, `NatHoleClient`, `NatHoleResp`, `NatHoleSid`, `NatHoleReport`

### 1.2 消息序列化/反序列化
- [ ] 每个消息类型实现 `Serialize`/`Deserialize`（JSON 格式）
- [ ] 实现 `Message` trait：`msg_type()` → byte, `from_json()`, `to_json()`
- [ ] 实现消息分发器 `Dispatcher`：按 byte 类型反序列化为具体消息类型
- [ ] 编写消息编解码的单元测试，确保与 Go 版本二进制兼容

### 1.3 消息读写器
- [ ] 实现 `MessageReader`：从异步流读取 `type_byte + json_len + json_payload`
- [ ] 实现 `MessageWriter`：向异步流写入 `type_byte + json_len + json_payload`
- [ ] 编码格式：`[1字节类型][4字节长度][JSON数据]`

### P1 QA 验证
```bash
# 1. 单元测试：消息序列化/反序列化
cargo test --package frp-common --lib msg
# 测试用例：
#   test_login_msg_type_equals_0x6f        — Login 类型常量 = 0x6F
#   test_login_serialization_roundtrip     — Login JSON 序列化→反序列化一致
#   test_new_proxy_with_all_fields         — NewProxy 含所有字段的 roundtrip
#   test_all_msg_types_registered          — Dispatcher 注册了全部 17 种消息
#   test_message_reader_writer_roundtrip   — 通过内存流写入→读出消息一致
# 预期：全部通过

# 2. Go 兼容性验证（手动/CI）
# Go 端序列化 Login 消息为 JSON → Rust 端反序列化 → 字段值一致
# Rust 端序列化 NewProxyResp → Go 端反序列化 → 字段值一致
```

---

## P2: 配置系统 (frp-common/src/config/)

### 2.1 通用配置结构
- [ ] `ClientCommonConfig` — 客户端通用配置
  - `server_addr`, `server_port`, `auth`, `transport`, `web_server` 等
- [ ] `ServerCommonConfig` — 服务端通用配置
  - `bind_port`, `kcp_bind_port`, `quic_bind_port`, `vhost_http_port`, `auth`, `web_server` 等
- [ ] `AuthConfig` — 认证配置（method, token, oidc）
- [ ] `TransportConfig` — 传输配置（protocol, tls, tcpmux, proxy_url, bandwidth）
- [ ] `WebServerConfig` — Web 管理界面配置

### 2.2 代理配置
- [ ] `ProxyConfig` trait/enum — 统一代理配置
  - TCP、UDP、HTTP、HTTPS、STCP、SUDP、XTCP、TCPMux 各类型
- [ ] `VisitorConfig` — 访问者配置
  - STCP、SUDP、XTCP 访问者

### 2.3 配置加载
- [ ] 支持 TOML 格式（主格式）
- [ ] 支持 YAML 格式
- [ ] 支持环境变量模板渲染
- [ ] 支持配置文件 include
- [ ] 配置校验逻辑

### 2.4 CLI 参数
- [ ] `frps` CLI：`-c`(config), `--verify`, `--show`
- [ ] `frpc` CLI：`-c`(config), `verify`, `reload`, `status`
- [ ] 快速代理参数：`frpc tcp/proxy_name/local_ip/local_port/remote_port`

### P2 QA 验证
```bash
# 1. 单元测试：配置解析
cargo test --package frp-common --lib config
# 测试用例：
#   test_parse_minimal_server_config       — 最小 frps.toml 解析成功
#   test_parse_full_server_config          — 完整 frps.toml（参考 conf/frps_full_example.toml）
#   test_parse_minimal_client_config       — 最小 frpc.toml 解析成功
#   test_parse_full_client_config          — 完整 frpc.toml（参考 conf/frpc_full_example.toml）
#   test_env_var_substitution              — 环境变量 {{ .Envs.XXX }} 替换
#   test_config_validation_invalid_port    — 无效端口号 → 报错
#   test_yaml_config_loading               — YAML 格式加载
#   test_proxy_config_all_types            — 8 种代理类型各自解析
# 预期：全部通过

# 2. CLI 验证
cargo run --bin frps -- --help    # 输出帮助信息，exit 0
cargo run --bin frpc -- --help    # 输出帮助信息，exit 0
```

---

## P3: 传输层 (frp-common/src/transport/)

### 3.1 连接器 (Connector)
- [ ] `Connector` trait 定义：
  - `async fn open() -> Result<()>`
  - `async fn connect() -> Result<TcpStream>`
  - `async fn close() -> Result<()>`
- [ ] TCP 直连模式实现
- [ ] TCP + yamux 多路复用模式实现
- [ ] QUIC 模式实现（使用 quinn）

### 3.2 TLS 支持
- [ ] TLS 连接封装（tokio-rustls）
- [ ] 首字节检测（区分 TLS/非TLS）
- [ ] 自定义首字节 0x17 标记
- [ ] 证书加载和验证

### 3.3 应用层加密
- [ ] AES-CFB 加密/解密实现
- [ ] `CryptoReadWriter` — 透明加密读写器

### 3.4 Snappy 压缩
- [ ] Snappy 压缩/解压集成
- [ ] 压缩连接包装器

### 3.5 WebSocket 支持
- [ ] WebSocket 客户端连接（tokio-tungstenite）
- [ ] WebSocket 服务端监听

### P3 QA 验证
```bash
# 1. 单元测试
cargo test --package frp-common --lib transport
# 测试用例：
#   test_tcp_connector_connect_disconnect   — TCP 连接→关闭
#   test_yamux_multiplex_streams            — yamux 多流并发读写
#   test_tls_handshake_with_self_signed     — TLS 自签名证书握手
#   test_first_byte_detection_tls_vs_plain  — 首字节 0x17 检测 TLS
#   test_aes_cfb_encrypt_decrypt_roundtrip  — AES-CFB 加密→解密还原
#   test_crypto_read_write_roundtrip        — CryptoReadWriter 透明加密
#   test_snappy_compress_decompress         — Snappy 压缩→解压
# 预期：全部通过

# 2. 集成测试
cargo test --package frp-common --test transport_integration
# 测试用例：
#   test_tcp_connector_real_connect         — 真实 TCP 连接本地 echo server
#   test_yamux_real_multiplex               — yamux 真实多路复用传输
# 预期：全部通过
```

---

## P4: 认证系统 (frp-common/src/auth/)

### 4.1 Token 认证
- [ ] `Verifier` trait — 服务端验证接口
- [ ] `Setter` trait — 客户端设置接口
- [ ] Token 认证实现（基于 HMAC-SHA256 的时间戳签名）
- [ ] 支持从文件读取 Token（token_source）

### 4.2 OIDC 认证
- [ ] OIDC Client Credentials Grant 流程
- [ ] Token 获取和刷新
- [ ] 服务端 JWT 验证

### 4.3 认证作用域
- [ ] Heartbeat 认证（Ping/Pong 消息中携带认证）
- [ ] NewWorkConn 认证
- [ ] VisitorConn 认证

### P4 QA 验证
```bash
# 1. 单元测试
cargo test --package frp-common --lib auth
# 测试用例：
#   test_token_auth_set_and_verify_match          — 同一 token+timestamp set→verify 通过
#   test_token_auth_verify_wrong_token            — 错误 token → 验证失败
#   test_token_auth_verify_expired_timestamp      — 过期时间戳 → 验证失败
#   test_token_auth_set_login_adds_fields         — Setter 正确填充 Login 消息字段
#   test_token_auth_verify_ping_pong              — Ping/Pong 消息认证
#   test_token_auth_verify_new_work_conn          — NewWorkConn 消息认证
#   test_token_from_file                          — 从文件读取 token
# 预期：全部通过

# 2. Go 兼容性验证
# Go 客户端 set token → Rust 服务端 verify → 通过
# Rust 客户端 set token → Go 服务端 verify → 通过
```

---

## P5: 服务端核心 (frp-server/)

### 5.1 Service 主服务
- [ ] `Service` 结构体：持有所有管理器和配置
- [ ] `Service::new(cfg)` 构造函数
- [ ] `Service::run(ctx)` 主循环
- [ ] 优雅关闭（shutdown signal）

### 5.2 连接监听层
- [ ] TCP Listener（bind_port）
- [ ] 端口复用：同一端口上 WebSocket / TLS / 普通TCP
- [ ] KCP Listener（可选）
- [ ] QUIC Listener（可选）
- [ ] SSH Tunnel Gateway Listener（可选）

### 5.3 ControlManager
- [ ] 按 `run_id` 索引客户端连接
- [ ] `Add` / `Del` / `GetByID` 操作
- [ ] 并发安全（tokio::sync::RwLock 或 DashMap）

### 5.4 服务端 Control
- [ ] 接受客户端 Login
- [ ] 发送 LoginResp
- [ ] 管理工作连接池（`work_conn_ch`）
- [ ] 消息分发：处理 NewProxy、CloseProxy、Ping 等
- [ ] 心跳超时检测

### 5.5 ResourceController
- [ ] `PortManager` — TCP/UDP 端口分配与管理
- [ ] `TCPGroupController` — TCP 负载均衡
- [ ] `HTTPGroupController` — HTTP 分组
- [ ] `TCPMuxGroupController` — TCPMux 分组
- [ ] `VisitorManager` — 访问者管理

### 5.6 SessionContext（服务端）
- [ ] 持有 ResourceController、ProxyManager、AuthVerifier 等引用
- [ ] 客户端连接信息（Conn、LoginMsg、EncryptionKey 等）

### 5.7 ClientRegistry
- [ ] 客户端注册与注销
- [ ] 客户端元数据管理
- [ ] offline/online 状态追踪

### P5 QA 验证
```bash
# 1. 单元测试
cargo test --package frp-server
# 测试用例：
#   test_service_new_with_valid_config           — Service 构造成功
#   test_control_manager_add_del_get             — ControlManager CRUD
#   test_control_manager_concurrent_access       — 多线程并发访问 ControlManager
#   test_port_manager_acquire_release            — 端口分配→释放→再分配
#   test_port_manager_duplicate_port_fails       — 重复分配同一端口 → 失败
#   test_port_manager_allow_ports_range          — allowPorts 范围限制
#   test_client_registry_register_unregister     — 客户端注册/注销
#   test_resource_controller_init                — ResourceController 初始化
# 预期：全部通过

# 2. 集成测试（需要 frpc 配合或 mock）
# 启动 frps → 客户端连接 → Login 成功 → 心跳 → 断开 → 清理
```

---

## P6: 客户端核心 (frp-client/)

### 6.1 Service 主服务
- [ ] `Service` 结构体：持有 Control、Connector、Config 等
- [ ] `Service::new(opts)` 构造函数
- [ ] `Service::run(ctx)` 主循环
- [ ] `login()` — 单次登录尝试
- [ ] `loop_login_until_success()` — 指数退避重试

### 6.2 客户端 Control
- [ ] 创建和管理消息 Dispatcher
- [ ] 注册代理（发送 NewProxy 到服务端）
- [ ] 启动 Visitor
- [ ] 处理 ReqWorkConn（创建新工作连接）
- [ ] 心跳发送（定时 Ping）
- [ ] `keep_controller_working()` — 断线自动重连

### 6.3 SessionContext（客户端）
- [ ] 持有 CommonConfig、RunID、Conn、Auth、Connector 等

### 6.4 ProxyManager（客户端）
- [ ] `proxies: HashMap<String, ProxyWrapper>`
- [ ] `Add` / `Del` / `Get` 操作
- [ ] 代理状态追踪

### 6.5 VisitorManager（客户端）
- [ ] `visitors: HashMap<String, Visitor>`
- [ ] STCP / SUDP / XTCP Visitor 管理
- [ ] 本地端口监听

### 6.6 事件系统
- [ ] `Event` trait 和事件总线
- [ ] 代理状态变化事件
- [ ] 连接状态事件

### P6 QA 验证
```bash
# 1. 单元测试
cargo test --package frp-client
# 测试用例：
#   test_client_service_new_with_config          — Service 构造成功
#   test_proxy_manager_add_del_get               — ProxyManager CRUD
#   test_visitor_manager_add_del                 — VisitorManager CRUD
#   test_login_retry_backoff                     — 模拟登录失败→退避重试
#   test_control_handles_req_work_conn           — 收到 ReqWorkConn → 创建新连接
#   test_heartbeat_ping_interval                 — 心跳定时发送
#   test_event_bus_subscribe_publish             — 事件订阅/发布
# 预期：全部通过
```

---

## P7: 代理实现

### 7.1 服务端代理
- [ ] `Proxy` trait 定义：
  - `async fn run(&self) -> Result<()>`
  - `async fn close(&self) -> Result<()>`
  - `fn get_listen_addr(&self) -> SocketAddr`
- [ ] TCP Proxy — 监听 remote_port，接受用户连接，通过 WorkConn 转发
- [ ] UDP Proxy — UDP 数据包转发
- [ ] HTTP Proxy — VhostRouter 域名路由，HTTP 请求转发
- [ ] HTTPS Proxy — SNI 域名路由
- [ ] STCP Proxy — 密钥访问控制
- [ ] SUDP Proxy — 密钥 UDP
- [ ] XTCP Proxy — P2P 直连（NAT 打洞）
- [ ] TCPMux Proxy — HTTP CONNECT 多路复用

### 7.2 客户端代理
- [ ] `ProxyWrapper` — 管理单个代理的生命周期
- [ ] TCP Proxy 客户端 — 处理 StartWorkConn，拨号本地服务，Join 双向转发
- [ ] UDP Proxy 客户端 — UDP 数据转发
- [ ] HTTP/HTTPS Proxy 客户端 — 本地 HTTP 服务代理
- [ ] STCP/XTCP Proxy 客户端 — 加密/P2P 代理

### 7.3 数据转发
- [ ] `join(conn1, conn2)` — 双向数据拷贝（tokio::io::copy_bidirectional）
- [ ] 带宽限制（token bucket）
- [ ] 加密连接包装
- [ ] 压缩连接包装

### P7 QA 验证
```bash
# 1. 单元测试
cargo test --package frp-server --package frp-client
# 测试用例：
#   test_tcp_proxy_listen_and_accept             — TCP Proxy 监听+接受连接
#   test_tcp_proxy_data_forward_bidirectional    — 双向数据转发正确
#   test_udp_proxy_packet_forward                — UDP 包转发
#   test_join_copy_bidirectional                 — join() 双向拷贝数据一致
#   test_bandwidth_limit_token_bucket            — 带宽限制生效
# 预期：全部通过

# 2. 集成测试
cargo test --test e2e_tcp_proxy
# 步骤：启动 frps → 启动 frpc(TCP代理) → 本地 echo server → 远端连接 → 收发数据
# 预期：数据收发一致，延迟 < 100ms
```

---

## P8: 高级特性

### 8.1 Dashboard API（服务端）
- [ ] Web Server 框架（axum）
- [ ] `/api/serverinfo` — 服务器信息
- [ ] `/api/proxy/*` — 代理管理 API
- [ ] `/api/client/*` — 客户端管理 API
- [ ] Basic Auth 认证
- [ ] TLS 支持

### 8.2 Admin API（客户端）
- [ ] `/api/config` — 配置查看
- [ ] `/api/proxy/*` — 代理状态
- [ ] `/api/configmgmt/*` — 动态配置管理（Store）

### 8.3 Prometheus 指标
- [ ] `/metrics` endpoint
- [ ] 连接数、流量、延迟等指标
- [ ] 按代理类型分类

### 8.4 插件系统
- [ ] HTTP 插件框架
- [ ] `NewProxy`、`NewWorkConn`、`CloseProxy` 等 Hook
- [ ] 内置客户端插件：`static_file`, `http_proxy`, `socks5`, `unix_domain_socket`, `https2http`

### 8.5 NAT 打洞
- [ ] STUN 探测
- [ ] NAT 打洞协调器（服务端）
- [ ] XTCP P2P 连接建立

### 8.6 虚拟网络 (VirtualNet)
- [ ] TUN 接口管理
- [ ] IP 级路由
- [ ] 与代理系统的集成

### P8 QA 验证
```bash
# 1. API 测试
cargo test --package frp-server --test api_tests
# 测试用例：
#   test_dashboard_serverinfo                    — GET /api/serverinfo 返回 200
#   test_dashboard_proxy_list                    — GET /api/proxy/tcp 返回代理列表
#   test_dashboard_basic_auth                    — 无认证 → 401，正确认证 → 200
#   test_admin_api_proxy_status                  — GET /api/proxy/status 返回状态
#   test_prometheus_metrics                      — GET /metrics 返回 Prometheus 格式
# 预期：全部通过

# 2. 插件测试
#   test_http_plugin_new_proxy_hook              — 插件拦截 NewProxy
#   test_static_file_plugin                      — 静态文件插件提供文件下载
```

---

## P9: 集成测试

### 9.1 单元测试
- [ ] 消息编解码测试
- [ ] 配置加载测试
- [ ] 认证流程测试
- [ ] 传输层测试

### 9.2 集成测试
- [ ] 客户端-服务端连接建立
- [ ] TCP 代理转发
- [ ] UDP 代理转发
- [ ] HTTP/HTTPS 代理
- [ ] STCP 安全代理
- [ ] 断线重连

### 9.3 兼容性测试
- [ ] Rust 服务端 + Go 客户端
- [ ] Go 服务端 + Rust 客户端
- [ ] 消息协议二进制兼容

### P9 QA 验证
```bash
# 1. E2E 测试脚本
# 步骤：
#   cargo build --release
#   启动 Rust frps -c conf/frps.toml
#   启动 Rust frpc -c conf/frpc.toml (TCP代理到本地 echo server)
#   nc localhost:<remote_port> → 发送 "hello" → 收到 "hello"
#   kill frpc, kill frps
# 预期：数据正确转发

# 2. Go 互操作测试
#   启动 Go frps + Rust frpc → TCP 代理测试通过
#   启动 Rust frps + Go frpc → TCP 代理测试通过
# 预期：双向兼容

# 3. 全量回归
cargo test --workspace
cargo clippy --workspace -- -D warnings
# 预期：全部通过，0 warnings
```

---

## 关键设计决策

1. **异步运行时**：tokio（生态最成熟）
2. **序列化**：serde + serde_json（消息协议保持 JSON 格式，与 Go 版兼容）
3. **配置格式**：TOML 为主（与 Go v1 版一致）
4. **错误处理**：anyhow（应用层） + thiserror（库层）
5. **日志**：tracing（结构化日志）
6. **并发安全**：tokio::sync 原语 + DashMap（高性能并发 Map）
7. **连接多路复用**：yamux crate（或自实现 yamux 协议）
8. **QUIC**：quinn crate
9. **HTTP 框架**：axum（Dashboard/Admin API）
10. **CLI**：clap derive 模式

## 模块依赖图（Rust）

```
frps (bin)  →  frp-server (lib)
frpc (bin)  →  frp-client (lib)
frp-server  →  frp-common
frp-client  →  frp-common
```

## 开发优先级

**MVP（最小可用产品）优先级排序：**

1. P0 脚手架 → P1 消息协议 → P2 配置 → P3 传输(TCP+yamux) → P4 认证(Token)
2. P5 服务端核心 → P6 客户端核心 → P7 代理(TCP only)
3. 然后逐步扩展 UDP、HTTP、STCP 等代理类型
4. 最后实现 Dashboard、指标、插件等高级特性
