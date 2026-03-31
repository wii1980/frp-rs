//! Configuration module — Rust translation of Go `pkg/config/v1/`.
//!
//! All structs derive `serde::Serialize` / `serde::Deserialize` so they can
//! round-trip through TOML/YAML/JSON exactly like the Go version.

pub mod client;
pub mod common;
pub mod load;
pub mod proxy;
pub mod server;
pub mod visitor;

// Re-exports
pub use client::{
    AuthClientConfig, ClientCommonConfig, ClientConfig, ClientTransportConfig, TLSClientConfig,
};
pub use common::{
    AuthMethod, AuthScope, HTTPHeader, HeaderOperations, LogConfig, NatTraversalConfig, PortsRange,
    QuicOptions, TLSConfig, WebServerConfig,
};
pub use load::ConfigFormat;
pub use proxy::{
    DomainConfig, HealthCheckConfig, LoadBalancerConfig, PluginConfig, ProxyConfig, ProxyTransport,
    ProxyType,
};
pub use server::{AuthServerConfig, ServerConfig, ServerTransportConfig, TLSServerConfig};
pub use visitor::{VisitorConfig, VisitorPluginConfig, VisitorType};

#[cfg(test)]
mod tests;
