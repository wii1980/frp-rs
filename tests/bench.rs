//! FRP-RS Stress Tests and Performance Benchmarks (Release Mode)
//!
//! All benchmarks use release-optimized binaries. Build first:
//!   cargo build --release --bin frps --bin frpc
//!
//! Run stress tests (Rust only):
//!   cargo test --test bench bench_stress_ -- --ignored
//!
//! Run performance benchmarks with Go comparison:
//!   cargo test --test bench bench_perf_ -- --ignored
//!
//! Run all benchmarks with chart generation:
//!   python3 scripts/bench_runner.py --output target/bench-results.json
//!
//! Generate charts from saved results:
//!   python3 scripts/bench_report.py target/bench-results.json
//!
//! Run specific suite:
//!   python3 scripts/bench_runner.py --suite stress-tcp
//!   python3 scripts/bench_runner.py --suite perf-tcp

#[path = "bench/common.rs"]
mod common;
#[path = "bench/stress_tcp.rs"]
mod stress_tcp;
#[path = "bench/stress_udp.rs"]
mod stress_udp;
#[path = "bench/stress_concurrent.rs"]
mod stress_concurrent;
#[path = "bench/stress_sustained.rs"]
mod stress_sustained;
#[path = "bench/perf_tcp.rs"]
mod perf_tcp;
#[path = "bench/perf_udp.rs"]
mod perf_udp;
#[path = "bench/perf_concurrent.rs"]
mod perf_concurrent;
#[path = "bench/perf_latency.rs"]
mod perf_latency;
#[path = "bench/perf_yamux.rs"]
mod perf_yamux;
#[path = "bench/perf_tls.rs"]
mod perf_tls;
#[path = "bench/perf_encryption.rs"]
mod perf_encryption;
#[path = "bench/perf_concurrent_mixed.rs"]
mod perf_concurrent_mixed;
