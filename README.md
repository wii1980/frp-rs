# FRP-RS

> A fast reverse proxy written in Rust, compatible with frp (Go)

## 简介

frp-rs 是 [frp (fast reverse proxy)](https://github.com/fatedier/frp) 的 Rust 实现版本，支持与 Go 版 frp 的客户端和服务端互操作。

核心特性：

- **代理类型**：TCP、UDP、HTTP、HTTPS、STCP、SUDP、XTCP、TCPMux
- **传输层**：TCP、TLS (rustls)、QUIC (quinn)、WebSocket、Yamux 流复用
- **认证方式**：Token 认证、OIDC 认证
- **压缩**：Snappy
- **监控**：Dashboard API、Prometheus 指标
- **其他**：负载均衡（轮询）、NAT 穿透、健康检查、虚拟主机路由

## 项目架构

基于 Cargo workspace 的多 crate 结构：

| Crate | 说明 |
|-------|------|
| `frp-common` | 公共库：配置解析、协议消息、传输层、插件系统、认证 |
| `frp-server` | 服务端核心逻辑：代理注册、虚拟主机、NAT 协调、Dashboard |
| `frp-client` | 客户端核心逻辑：控制连接、代理管理、访客、健康检查 |
| `frps` | 服务端二进制入口 |
| `frpc` | 客户端二进制入口 |

## 快速开始

### 前置条件

- Rust 1.85+ (edition 2024)

### 构建

```bash
cargo build --workspace
```

### 运行服务端

```bash
cargo run --bin frps -- -c frps.toml
```

最小配置 `frps.toml`：

```toml
bindPort = 7000
```

### 运行客户端

```bash
cargo run --bin frpc -- -c frpc.toml
```

最小配置 `frpc.toml`：

```toml
serverAddr = "127.0.0.1"
serverPort = 7000

[[proxies]]
name = "ssh"
type = "tcp"
localIP = "127.0.0.1"
localPort = 22
remotePort = 6000
```

## 功能覆盖

174 个功能项，当前实现进度：

| 状态 | 数量 | 占比 |
|------|------|------|
| 已实现 | 87 | 50% |
| 部分实现 | 21 | 12% |
| 未实现 | 66 | 38% |

已实现的核心功能：

- 全部 8 种代理类型（TCP/UDP/HTTP/HTTPS/STCP/SUDP/XTCP/TCPMux）
- 传输协议：TCP、TLS、QUIC、WebSocket
- Token/OIDC 认证
- Dashboard API（健康检查、服务器信息、代理列表、Prometheus 指标）
- 健康检查（TCP/HTTP）
- 负载均衡（轮询）
- NAT 穿透（XTCP + STUN）
- Snappy 压缩
- TLS 自签名证书

完整功能对比表见 [FEATURE_CN.md](FEATURE_CN.md)。

## 测试

### 单元测试

```bash
cargo test --workspace
```

### E2E 测试

```bash
# 运行 E2E 测试（标记为 ignored 的测试）
cargo test --workspace -- --ignored

# 通过脚本运行指定测试套件
python3 scripts/e2e_runner.py --suite basic
python3 scripts/e2e_runner.py --test test_name --debug
```

### 测试报告

```bash
# 单元测试报告
python3 scripts/e2e_report.py

# E2E 测试报告
python3 scripts/e2e_report.py --e2e

# 完整报告（单元 + E2E），并在浏览器中打开
python3 scripts/e2e_report.py --full --open
```

### 代码质量

```bash
cargo clippy --workspace
```

## 项目结构

```
frp-rs/
  crates/
    frp-common/     # 公共库（配置、协议、传输、插件、认证）
    frp-server/     # 服务端实现
    frp-client/     # 客户端实现
    frps/           # 服务端二进制
    frpc/           # 客户端二进制
  tests/
    e2e_*.rs        # E2E 测试（TCP/UDP/HTTP/HTTPS/STCP/SUDP/TCPMux 等）
    go_compat.rs    # Go 版本兼容性测试
    common/         # 测试公共模块
    certs/          # 测试用证书
  scripts/
    e2e_runner.py   # E2E 测试自动化脚本
    e2e_report.py   # 测试报告生成脚本
```

## License

[Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0)
