//! Go Compatibility Test Framework
//!
//! Verifies compatibility between Rust and Go frp implementations.
//! Run with: `cargo test --test go_compat -- --ignored`

#[path = "go_compat/advanced.rs"]
mod advanced;
#[path = "go_compat/basic.rs"]
mod basic;
#[path = "go_compat/common.rs"]
mod common;
#[path = "go_compat/encryption.rs"]
mod encryption;
#[path = "go_compat/http.rs"]
mod http;
#[path = "go_compat/stcp.rs"]
mod stcp;
#[path = "go_compat/tcpmux.rs"]
mod tcpmux;
#[path = "go_compat/tls.rs"]
mod tls;
#[path = "go_compat/udp.rs"]
mod udp;
