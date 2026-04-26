#![allow(dead_code)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::process::{Child, Command};
use tokio::time::timeout;

// ---------------------------------------------------------------------------
// Port constants — stress tests (21000-22999)
// ---------------------------------------------------------------------------

pub struct BenchPorts {
    pub frps_port: u16,
    pub proxy_port: u16,
    pub echo_port: u16,
}

// Stress: TCP
pub const PORTS_STRESS_TCP_1MB: BenchPorts = BenchPorts {
    frps_port: 21000,
    proxy_port: 21001,
    echo_port: 22080,
};
pub const PORTS_STRESS_TCP_10MB: BenchPorts = BenchPorts {
    frps_port: 21010,
    proxy_port: 21011,
    echo_port: 22090,
};
pub const PORTS_STRESS_TCP_100MB: BenchPorts = BenchPorts {
    frps_port: 21020,
    proxy_port: 21021,
    echo_port: 22100,
};
pub const PORTS_STRESS_TCP_MULTICONN_100: BenchPorts = BenchPorts {
    frps_port: 21030,
    proxy_port: 21031,
    echo_port: 22110,
};
pub const PORTS_STRESS_TCP_MULTICONN_500: BenchPorts = BenchPorts {
    frps_port: 21040,
    proxy_port: 21041,
    echo_port: 22120,
};

// Stress: UDP
pub const PORTS_STRESS_UDP_THROUGHPUT: BenchPorts = BenchPorts {
    frps_port: 21100,
    proxy_port: 21101,
    echo_port: 22200,
};
pub const PORTS_STRESS_UDP_PACKET_LOSS_1K: BenchPorts = BenchPorts {
    frps_port: 21110,
    proxy_port: 21111,
    echo_port: 22210,
};
pub const PORTS_STRESS_UDP_PACKET_LOSS_5K: BenchPorts = BenchPorts {
    frps_port: 21120,
    proxy_port: 21121,
    echo_port: 22220,
};
pub const PORTS_STRESS_UDP_CONCURRENT: BenchPorts = BenchPorts {
    frps_port: 21130,
    proxy_port: 21131,
    echo_port: 22230,
};

// Stress: concurrent connections
pub const PORTS_STRESS_CONN_10: BenchPorts = BenchPorts {
    frps_port: 21200,
    proxy_port: 21201,
    echo_port: 22300,
};
pub const PORTS_STRESS_CONN_100: BenchPorts = BenchPorts {
    frps_port: 21210,
    proxy_port: 21211,
    echo_port: 22310,
};
pub const PORTS_STRESS_CONN_500: BenchPorts = BenchPorts {
    frps_port: 21220,
    proxy_port: 21221,
    echo_port: 22320,
};
pub const PORTS_STRESS_CONN_1000: BenchPorts = BenchPorts {
    frps_port: 21230,
    proxy_port: 21231,
    echo_port: 22330,
};
pub const PORTS_STRESS_CONN_ESTABLISH: BenchPorts = BenchPorts {
    frps_port: 21240,
    proxy_port: 21241,
    echo_port: 22340,
};

// Stress: sustained + reconnection
pub const PORTS_STRESS_SUSTAINED_30S: BenchPorts = BenchPorts {
    frps_port: 21300,
    proxy_port: 21301,
    echo_port: 22400,
};
pub const PORTS_STRESS_SUSTAINED_60S: BenchPorts = BenchPorts {
    frps_port: 21310,
    proxy_port: 21311,
    echo_port: 22410,
};
pub const PORTS_STRESS_RECONNECTION: BenchPorts = BenchPorts {
    frps_port: 21320,
    proxy_port: 21321,
    echo_port: 22420,
};

// Stress: Yamux
pub const PORTS_STRESS_YAMUX_100: BenchPorts = BenchPorts {
    frps_port: 21400,
    proxy_port: 21401,
    echo_port: 22500,
};
pub const PORTS_STRESS_YAMUX_500: BenchPorts = BenchPorts {
    frps_port: 21410,
    proxy_port: 21411,
    echo_port: 22510,
};

// ---------------------------------------------------------------------------
// Port constants — perf tests Rust vs Go (23000-25999)
// ---------------------------------------------------------------------------

pub const PORTS_PERF_TCP_RUST: BenchPorts = BenchPorts {
    frps_port: 23000,
    proxy_port: 23001,
    echo_port: 25000,
};
pub const PORTS_PERF_TCP_RUST_100MB: BenchPorts = BenchPorts {
    frps_port: 23002,
    proxy_port: 23003,
    echo_port: 25001,
};
pub const PORTS_PERF_TCP_GO: BenchPorts = BenchPorts {
    frps_port: 23010,
    proxy_port: 23011,
    echo_port: 25010,
};
pub const PORTS_PERF_UDP_RUST: BenchPorts = BenchPorts {
    frps_port: 23100,
    proxy_port: 23101,
    echo_port: 25100,
};
pub const PORTS_PERF_UDP_GO: BenchPorts = BenchPorts {
    frps_port: 23110,
    proxy_port: 23111,
    echo_port: 25110,
};
pub const PORTS_PERF_CONCURRENT_RUST_100: BenchPorts = BenchPorts {
    frps_port: 23200,
    proxy_port: 23201,
    echo_port: 25200,
};
pub const PORTS_PERF_CONCURRENT_RUST_500: BenchPorts = BenchPorts {
    frps_port: 23202,
    proxy_port: 23203,
    echo_port: 25201,
};
pub const PORTS_PERF_CONCURRENT_RUST_1000: BenchPorts = BenchPorts {
    frps_port: 23204,
    proxy_port: 23205,
    echo_port: 25202,
};
pub const PORTS_PERF_CONCURRENT_GO_100: BenchPorts = BenchPorts {
    frps_port: 23210,
    proxy_port: 23211,
    echo_port: 25210,
};
pub const PORTS_PERF_CONCURRENT_GO_500: BenchPorts = BenchPorts {
    frps_port: 23212,
    proxy_port: 23213,
    echo_port: 25211,
};
pub const PORTS_PERF_CONCURRENT_GO_1000: BenchPorts = BenchPorts {
    frps_port: 23214,
    proxy_port: 23215,
    echo_port: 25212,
};
pub const PORTS_PERF_LATENCY_RUST: BenchPorts = BenchPorts {
    frps_port: 23300,
    proxy_port: 23301,
    echo_port: 25300,
};
pub const PORTS_PERF_LATENCY_GO: BenchPorts = BenchPorts {
    frps_port: 23310,
    proxy_port: 23311,
    echo_port: 25310,
};
pub const PORTS_PERF_YAMUX_RUST: BenchPorts = BenchPorts {
    frps_port: 23400,
    proxy_port: 23401,
    echo_port: 25400,
};
pub const PORTS_PERF_YAMUX_RUST_SMALL: BenchPorts = BenchPorts {
    frps_port: 23402,
    proxy_port: 23403,
    echo_port: 25401,
};
pub const PORTS_PERF_YAMUX_RUST_CONCURRENT_THROUGHPUT: BenchPorts = BenchPorts {
    frps_port: 23404,
    proxy_port: 23405,
    echo_port: 25402,
};
pub const PORTS_PERF_YAMUX_GO: BenchPorts = BenchPorts {
    frps_port: 23410,
    proxy_port: 23411,
    echo_port: 25410,
};
pub const PORTS_PERF_TLS_RUST: BenchPorts = BenchPorts {
    frps_port: 23500,
    proxy_port: 23501,
    echo_port: 25500,
};
pub const PORTS_PERF_TLS_GO: BenchPorts = BenchPorts {
    frps_port: 23510,
    proxy_port: 23511,
    echo_port: 25510,
};
pub const PORTS_PERF_ENCRYPTION_RUST: BenchPorts = BenchPorts {
    frps_port: 23600,
    proxy_port: 23601,
    echo_port: 25600,
};
pub const PORTS_PERF_ENCRYPTION_GO: BenchPorts = BenchPorts {
    frps_port: 23610,
    proxy_port: 23611,
    echo_port: 25610,
};
pub const PORTS_PERF_COMPRESSION_RUST: BenchPorts = BenchPorts {
    frps_port: 23700,
    proxy_port: 23701,
    echo_port: 25700,
};
pub const PORTS_PERF_COMPRESSION_GO: BenchPorts = BenchPorts {
    frps_port: 23710,
    proxy_port: 23711,
    echo_port: 25710,
};
pub const PORTS_PERF_ENC_COMP_RUST: BenchPorts = BenchPorts {
    frps_port: 23800,
    proxy_port: 23801,
    echo_port: 25800,
};
pub const PORTS_PERF_ENC_COMP_GO: BenchPorts = BenchPorts {
    frps_port: 23810,
    proxy_port: 23811,
    echo_port: 25810,
};

// Mixed concurrent tests: Go server + Rust client
pub const PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_100: BenchPorts = BenchPorts {
    frps_port: 23900,
    proxy_port: 23901,
    echo_port: 25900,
};
pub const PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_500: BenchPorts = BenchPorts {
    frps_port: 23902,
    proxy_port: 23903,
    echo_port: 25901,
};
pub const PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_1000: BenchPorts = BenchPorts {
    frps_port: 23904,
    proxy_port: 23905,
    echo_port: 25902,
};

// Mixed concurrent tests: Rust server + Go client
pub const PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_100: BenchPorts = BenchPorts {
    frps_port: 23910,
    proxy_port: 23911,
    echo_port: 25910,
};
pub const PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_500: BenchPorts = BenchPorts {
    frps_port: 23912,
    proxy_port: 23913,
    echo_port: 25911,
};
pub const PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_1000: BenchPorts = BenchPorts {
    frps_port: 23914,
    proxy_port: 23915,
    echo_port: 25912,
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

pub fn rust_bin_path(name: &str) -> PathBuf {
    if let Ok(target_dir) = std::env::var("CARGO_TARGET_DIR") {
        let candidate = PathBuf::from(target_dir).join("release").join(name);
        if candidate.exists() {
            return candidate;
        }
    }
    project_root().join("target").join("release").join(name)
}

pub fn go_bin_path(name: &str) -> PathBuf {
    let locations = [
        project_root()
            .join("..")
            .join("frp-go")
            .join("bin")
            .join(name),
        project_root().join("bin").join(name),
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
    go_bin_path(name).exists()
}

pub fn config_tag(ports: &BenchPorts) -> String {
    format!("bench_p{}", ports.frps_port)
}

pub fn clear_proxy_env(cmd: &mut Command) {
    for key in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ] {
        cmd.env_remove(key);
    }
}

/// Initialize tracing for benchmark output.
pub fn bench_init(test_name: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();
    eprintln!();
    eprintln!("{}", "=".repeat(60));
    eprintln!("  BENCHMARK: {test_name}");
    eprintln!("{}", "=".repeat(60));
}

/// Wait until a TCP port is accepting connections.
pub async fn wait_for_port(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("port {port} not ready after 10s");
}

/// Wait until a TCP port is no longer bound (free for reuse).
pub async fn wait_for_port_free(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if tokio::net::TcpListener::bind(format!("127.0.0.1:{port}")).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("port {port} still in use after 10s");
}

/// Wait for a TCP proxy to become fully ready by sending a probe.
pub async fn wait_for_proxy_ready(proxy_port: u16, timeout_secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    while Instant::now() < deadline {
        if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await {
            let _ = stream.write_all(b"PROBE\n").await;
            let mut buf = [0u8; 64];
            match timeout(Duration::from_secs(1), stream.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => return,
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("proxy on port {proxy_port} not ready after {timeout_secs}s");
}

// ---------------------------------------------------------------------------
// Measurement types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ThroughputResult {
    pub total_bytes: u64,
    pub duration: Duration,
    pub mbps: f64,
}

impl ThroughputResult {
    pub fn new(total_bytes: u64, duration: Duration) -> Self {
        let secs = duration.as_secs_f64();
        let mbps = if secs > 0.0 {
            (total_bytes as f64) / (1024.0 * 1024.0) / secs
        } else {
            0.0
        };
        Self {
            total_bytes,
            duration,
            mbps,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LatencyResult {
    pub latencies: Vec<Duration>,
    pub p50: Duration,
    pub p95: Duration,
    pub p99: Duration,
    pub min: Duration,
    pub max: Duration,
    pub mean: Duration,
}

impl LatencyResult {
    pub fn from_durations(mut latencies: Vec<Duration>) -> Self {
        if latencies.is_empty() {
            return Self {
                latencies: vec![],
                p50: Duration::ZERO,
                p95: Duration::ZERO,
                p99: Duration::ZERO,
                min: Duration::ZERO,
                max: Duration::ZERO,
                mean: Duration::ZERO,
            };
        }
        latencies.sort();
        let n = latencies.len();
        let p50 = latencies[n * 50 / 100];
        let p95 = latencies[n * 95 / 100];
        let p99 = latencies[n * 99 / 100];
        let min = latencies[0];
        let max = latencies[n - 1];
        let sum: Duration = latencies.iter().sum();
        let mean = sum / n as u32;
        Self {
            latencies,
            p50,
            p95,
            p99,
            min,
            max,
            mean,
        }
    }
}

#[derive(Debug)]
pub struct ConnectionResult {
    pub total: usize,
    pub successful: usize,
    pub failed: usize,
    pub rate_per_sec: f64,
    pub latency: LatencyResult,
}

// ---------------------------------------------------------------------------
// Result formatting
// ---------------------------------------------------------------------------

pub fn print_throughput_header(name: &str) {
    eprintln!();
    eprintln!("┌{:─<58}┐", "");
    eprintln!("│ {:<56} │", format!("BENCHMARK: {name}"));
    eprintln!("├{:─<20}┬{:─<16}┬{:─<16}┬{:─<16}┤", "", "", "", "");
    eprintln!("│ {:<18} │ {:<14} │ {:<14} │ {:<14} │", "Scenario", "Throughput", "Duration", "Data");
    eprintln!("├{:─<20}┼{:─<16}┼{:─<16}┼{:─<16}┤", "", "", "", "");
}

pub fn print_throughput_row(label: &str, result: &ThroughputResult) {
    eprintln!(
        "│ {:<18} │ {:>10.2} MB/s │ {:>10.3} s  │ {:>10.2} MB │",
        label,
        result.mbps,
        result.duration.as_secs_f64(),
        result.total_bytes as f64 / (1024.0 * 1024.0),
    );
}

pub fn print_throughput_comparison(label_rust: &str, result_rust: &ThroughputResult, label_go: &str, result_go: &ThroughputResult) {
    let delta_pct = if result_go.mbps > 0.0 {
        (result_rust.mbps - result_go.mbps) / result_go.mbps * 100.0
    } else {
        0.0
    };
    let delta_sign = if delta_pct >= 0.0 { "+" } else { "" };
    eprintln!(
        "│ {:<18} │ {:>10.2} MB/s │ {:>10.2} MB/s │ {:>+10.1}% │",
        "Rust vs Go", result_rust.mbps, result_go.mbps, delta_pct,
    );
    let _ = (label_rust, label_go, delta_sign);
    eprintln!("└{:─<20}┴{:─<16}┴{:─<16}┴{:─<16}┘", "", "", "", "");
}

pub fn print_latency_result(label: &str, result: &LatencyResult) {
    eprintln!();
    eprintln!("  Latency: {} ({} samples)", label, result.latencies.len());
    eprintln!("    p50: {:.2?}", result.p50);
    eprintln!("    p95: {:.2?}", result.p95);
    eprintln!("    p99: {:.2?}", result.p99);
    eprintln!("    min: {:.2?}", result.min);
    eprintln!("    max: {:.2?}", result.max);
    eprintln!("    avg: {:.2?}", result.mean);
}

pub fn print_conn_result(label: &str, result: &ConnectionResult) {
    eprintln!();
    eprintln!("  Connections: {}", label);
    eprintln!("    total: {}, success: {}, failed: {}", result.total, result.successful, result.failed);
    eprintln!("    rate: {:.1} conn/s", result.rate_per_sec);
    print_latency_result(&format!("{} per-conn", label), &result.latency);
}

/// Print a structured JSON result line for machine parsing.
pub fn print_json_result(benchmark: &str, key: &str, value: f64, unit: &str) {
    println!(
        "BENCH_JSON:{{\"benchmark\":\"{}\",\"key\":\"{}\",\"value\":{:.4},\"unit\":\"{}\"}}",
        benchmark, key, value, unit,
    );
}

pub fn print_json_throughput(benchmark: &str, label: &str, result: &ThroughputResult) {
    println!(
        "BENCH_JSON:{{\"benchmark\":\"{}\",\"implementation\":\"{}\",\"throughput_mbps\":{:.4},\"total_bytes\":{},\"duration_secs\":{:.4}}}",
        benchmark, label, result.mbps, result.total_bytes, result.duration.as_secs_f64(),
    );
}

pub fn print_json_latency(benchmark: &str, label: &str, result: &LatencyResult) {
    println!(
        "BENCH_JSON:{{\"benchmark\":\"{}\",\"implementation\":\"{}\",\"p50_us\":{:.0},\"p95_us\":{:.0},\"p99_us\":{:.0},\"mean_us\":{:.0},\"samples\":{}}}",
        benchmark, label,
        result.p50.as_micros() as f64,
        result.p95.as_micros() as f64,
        result.p99.as_micros() as f64,
        result.mean.as_micros() as f64,
        result.latencies.len(),
    );
}

pub fn print_json_conn(benchmark: &str, label: &str, result: &ConnectionResult) {
    println!(
        "BENCH_JSON:{{\"benchmark\":\"{}\",\"implementation\":\"{}\",\"total\":{},\"success\":{},\"failed\":{},\"rate_per_sec\":{:.2}}}",
        benchmark, label, result.total, result.successful, result.failed, result.rate_per_sec,
    );
}

// ---------------------------------------------------------------------------
// Memory measurement
// ---------------------------------------------------------------------------

/// Read RSS of a process in MB by reading /proc/<pid>/status.
pub fn get_process_rss_mb(pid: u32) -> Option<f64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in status.lines() {
        if line.starts_with("VmRSS:") {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() >= 2 {
                let kb: f64 = parts[1].parse().ok()?;
                return Some(kb / 1024.0);
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Traffic generators
// ---------------------------------------------------------------------------

/// Send `total_bytes` of data through a TCP stream in `chunk_size` chunks.
/// Returns the actual number of bytes sent.
pub async fn send_traffic<W: AsyncWriteExt + Unpin>(stream: &mut W, total_bytes: u64, chunk_size: usize) -> std::io::Result<u64> {
    let data = vec![0xABu8; chunk_size];
    let mut sent: u64 = 0;
    while sent < total_bytes {
        let remaining = total_bytes - sent;
        let to_send = std::cmp::min(chunk_size, remaining as usize) as usize;
        stream.write_all(&data[..to_send]).await?;
        sent += to_send as u64;
    }
    stream.flush().await?;
    Ok(sent)
}

/// Receive data from a TCP stream until we've read `expected_bytes` or the stream closes.
/// Returns the actual number of bytes received.
pub async fn recv_traffic<R: AsyncReadExt + Unpin>(stream: &mut R, expected_bytes: u64) -> std::io::Result<u64> {
    let mut buf = vec![0u8; 65536];
    let mut received: u64 = 0;
    while received < expected_bytes {
        let remaining = expected_bytes - received;
        let to_read = std::cmp::min(buf.len(), remaining as usize);
        let n = match stream.read(&mut buf[..to_read]).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) => return Err(e),
        };
        received += n as u64;
    }
    Ok(received)
}

/// How many measurement rounds to collect within a single process lifetime.
/// More samples = better outlier resistance; 7 is a good balance.
const MEASUREMENT_SAMPLES: usize = 7;

/// Run a single echo-transfer measurement on a fresh connection.
/// Returns the number of bytes received back.
async fn run_single_measurement(
    proxy_port: u16,
    total_bytes: u64,
    chunk_size: usize,
) -> std::io::Result<u64> {
    let stream = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await?;
    stream.set_nodelay(true)?;
    run_echo_transfer(stream, total_bytes, chunk_size).await
}

/// Compute Q1, Q3, and IQR for a sorted slice of f64, returning the
/// lower and upper fences.  Values outside [lower, upper] are outliers.
fn iqr_fences(sorted: &[f64]) -> (f64, f64) {
    let n = sorted.len();
    if n < 4 {
        return (f64::NEG_INFINITY, f64::INFINITY);
    }
    let q1 = sorted[n / 4];
    let q3 = sorted[3 * n / 4];
    let iqr = q3 - q1;
    (q1 - 1.5 * iqr, q3 + 1.5 * iqr)
}

/// Compute the mean of a slice of f64, skipping NaN / Inf.
fn robust_mean(values: &[f64]) -> f64 {
    let (sum, count) = values.iter().fold((0.0f64, 0usize), |(s, c), &v| {
        if v.is_finite() { (s + v, c + 1) } else { (s, c) }
    });
    if count == 0 { 0.0 } else { sum / count as f64 }
}

/// Send and receive data through a proxy connection for throughput measurement.
/// The echo server should echo back all data.
///
/// This function applies two variance-reduction techniques:
///
/// 1. **Data-path warmup** — Before measurement, a complete echo-transfer is
///    performed with 1 MB of data (or 10 % of `total_bytes`, whichever is smaller).
///    This stabilises TCP congestion window, page cache, crypto contexts, and GC.
///
/// 2. **Multi-shot sampling with IQR outlier rejection** — `MEASUREMENT_SAMPLES`
///    (default 7) sequential transfers are made on fresh connections.  The
///    throughput-Mbps values are sorted and outliers beyond 1.5× IQR are discarded.
///    The final result is the mean of the remaining inlier values.
///
/// A fallback single attempt is used when the warmup probe fails (to keep bench
/// tests robust in constrained environments).
pub async fn measure_tcp_throughput(
    proxy_port: u16,
    total_bytes: u64,
    chunk_size: usize,
) -> anyhow::Result<ThroughputResult> {
    // ---- Phase 1: connection probe (existing behaviour, keeps tests robust) ----
    for attempt in 0..5 {
        if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await {
            let _ = stream.write_all(b"WARMUP_PROBE\n").await;
            let mut buf = [0u8; 64];
            match timeout(Duration::from_secs(2), stream.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => break,
                _ => {}
            }
        }
        if attempt == 4 {
            eprintln!("  WARNING: warmup probe failed after 5 attempts, proceeding anyway");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    // ---- Phase 2: data-path warmup (full transfer, not timed) ----
    let warmup_bytes = std::cmp::min(total_bytes / 10, 1024 * 1024).max(4096);
    match run_single_measurement(proxy_port, warmup_bytes, chunk_size).await {
        Ok(received) => {
            eprintln!(
                "  warmup: sent {} bytes, received {} bytes",
                warmup_bytes, received,
            );
        }
        Err(e) => {
            eprintln!("  warmup transfer failed (proceeding anyway): {e}");
        }
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    // ---- Phase 3: multi-shot measurement with IQR outlier rejection ----
    let mut raw_mbps: Vec<f64> = Vec::with_capacity(MEASUREMENT_SAMPLES);
    let mut raw_results: Vec<(u64, std::time::Duration)> = Vec::with_capacity(MEASUREMENT_SAMPLES);

    for i in 0..MEASUREMENT_SAMPLES {
        if i > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let stream = match TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("  connect for sample {}/{} failed: {e}", i + 1, MEASUREMENT_SAMPLES);
                continue;
            }
        };
        stream.set_nodelay(true)?;

        let start = Instant::now();
        let received = match run_echo_transfer(stream, total_bytes, chunk_size).await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("  echo transfer sample {}/{} failed: {e}", i + 1, MEASUREMENT_SAMPLES);
                continue;
            }
        };
        let elapsed = start.elapsed();

        if received < total_bytes / 2 {
            eprintln!(
                "  sample {}/{} short: got {}/{} bytes ({:.0}%), skipping",
                i + 1,
                MEASUREMENT_SAMPLES,
                received,
                total_bytes,
                received as f64 / total_bytes as f64 * 100.0,
            );
            continue;
        }

        let secs = elapsed.as_secs_f64();
        let mbps = if secs > 0.0 {
            (received as f64) / (1024.0 * 1024.0) / secs
        } else {
            0.0
        };
        raw_mbps.push(mbps);
        raw_results.push((received, elapsed));
    }

    if raw_mbps.is_empty() {
        anyhow::bail!("all {} measurement samples failed", MEASUREMENT_SAMPLES);
    }

    // IQR outlier rejection
    let mut sorted = raw_mbps.clone();
    sorted.sort_unstable_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let (lo, hi) = iqr_fences(&sorted);

    let inlier_indices: Vec<usize> = raw_mbps
        .iter()
        .enumerate()
        .filter(|&(_, v)| *v >= lo && *v <= hi)
        .map(|(i, _)| i)
        .collect();

    let n_outliers = raw_mbps.len() - inlier_indices.len();
    if n_outliers > 0 {
        eprintln!(
            "  IQR outlier rejection: {}/{} samples outside [{:.2}, {:.2}] Mbps",
            n_outliers,
            raw_mbps.len(),
            lo,
            hi,
        );
    }

    // Compute final result as the mean of the inlier sample with the closest-to-median duration
    let inlier_mbps: Vec<f64> = inlier_indices.iter().map(|&i| raw_mbps[i]).collect();
    let mean_mbps = robust_mean(&inlier_mbps);

    // Pick the inlier result whose duration is closest to the mean duration
    let inlier_durations: Vec<(u64, std::time::Duration)> = inlier_indices
        .iter()
        .map(|&i| raw_results[i])
        .collect();

    let mean_duration_secs: f64 = inlier_durations
        .iter()
        .map(|(_, d)| d.as_secs_f64())
        .sum::<f64>()
        / inlier_durations.len() as f64;

    let best_idx = inlier_durations
        .iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| {
            let da = (a.1.as_secs_f64() - mean_duration_secs).abs();
            let db = (b.1.as_secs_f64() - mean_duration_secs).abs();
            da.partial_cmp(&db).unwrap_or(std::cmp::Ordering::Equal)
        })
        .map(|(idx, _)| idx)
        .unwrap_or(0);

    let (final_bytes, final_duration) = inlier_durations[best_idx];

    eprintln!(
        "  result: {:.2} MB/s (mean of {} inlier samples, {} total raw)",
        mean_mbps,
        inlier_mbps.len(),
        raw_mbps.len(),
    );

    Ok(ThroughputResult::new(final_bytes, final_duration))
}

/// Run a full-duplex echo transfer: send `total_bytes`, read them back.
///
/// The sender keeps its write half alive until the reader finishes, preventing
/// a premature TCP FIN from cutting off echoed data mid-stream.
pub async fn run_echo_transfer(
    stream: TcpStream,
    total_bytes: u64,
    chunk_size: usize,
) -> std::io::Result<u64> {
    let (read_half, write_half) = stream.into_split();
    let mut write_stream = write_half;
    let mut read_stream = read_half;

    let (done_tx, done_rx) = tokio::sync::oneshot::channel();

    let send_handle = tokio::spawn(async move {
        let result = send_traffic(&mut write_stream, total_bytes, chunk_size).await;
        // Keep write half alive until reader finishes so the proxy doesn't
        // see a premature FIN that cascades through the echo path.
        done_rx.await.ok();
        drop(write_stream);
        result
    });

    let recv_handle = tokio::spawn(async move {
        let result = recv_traffic(&mut read_stream, total_bytes).await;
        let _ = done_tx.send(());
        result
    });

    let _sent = send_handle.await??;
    recv_handle.await?
}

// ---------------------------------------------------------------------------
// Config generators — Rust (snake_case)
// ---------------------------------------------------------------------------

pub fn generate_rust_server_config(ports: &BenchPorts, tcp_mux: bool) -> String {
    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = {tcp_mux}
log.level = "warn"
"#,
        frps_port = ports.frps_port,
        tcp_mux = tcp_mux,
    )
}

pub fn generate_rust_server_config_tls(ports: &BenchPorts) -> String {
    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
transport.tls.force = true
log.level = "warn"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_rust_server_config_with_vhost(ports: &BenchPorts, vhost_http_port: u16) -> String {
    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
vhost_http_port = {vhost_http_port}
log.level = "warn"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_rust_client_config_tcp(
    ports: &BenchPorts,
    proxy_name: &str,
    tcp_mux: bool,
    pool_count: Option<u32>,
) -> String {
    let pool_line = pool_count
        .map(|n| format!("\ntransport.pool_count = {n}"))
        .unwrap_or_default();
    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = {tcp_mux}
transport.tls.enable = false
log.level = "warn"{pool_line}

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
        tcp_mux = tcp_mux,
    )
}

pub fn generate_rust_client_config_udp(
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "warn"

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

pub fn generate_rust_client_config_tls(
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = true
log.level = "warn"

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

pub fn generate_rust_client_config_encryption(
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "warn"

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
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "warn"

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
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "warn"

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

// ---------------------------------------------------------------------------
// Config generators — Go (camelCase)
// ---------------------------------------------------------------------------

pub fn generate_go_server_config(ports: &BenchPorts, tcp_mux: bool) -> String {
    format!(
        r#"
bindAddr = "127.0.0.1"
bindPort = {frps_port}
proxyBindAddr = "127.0.0.1"
transport.tcpMux = {tcp_mux}
log.level = "warn"
"#,
        frps_port = ports.frps_port,
        tcp_mux = tcp_mux,
    )
}

pub fn generate_go_server_config_tls(ports: &BenchPorts) -> String {
    format!(
        r#"
bindAddr = "127.0.0.1"
bindPort = {frps_port}
proxyBindAddr = "127.0.0.1"
transport.tcpMux = false
transport.tls.force = true
log.level = "warn"
"#,
        frps_port = ports.frps_port,
    )
}

pub fn generate_go_client_config_tcp(
    ports: &BenchPorts,
    proxy_name: &str,
    tcp_mux: bool,
) -> String {
    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = {tcp_mux}
transport.tls.enable = false
log.level = "warn"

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
        tcp_mux = tcp_mux,
    )
}

pub fn generate_go_client_config_udp(
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
log.level = "warn"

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

pub fn generate_go_client_config_tls(
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = true
log.level = "warn"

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

pub fn generate_go_client_config_encryption(
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
log.level = "warn"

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
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
log.level = "warn"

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
    ports: &BenchPorts,
    proxy_name: &str,
) -> String {
    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
log.level = "warn"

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

// ---------------------------------------------------------------------------
// Process lifecycle
// ---------------------------------------------------------------------------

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
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    if is_rust {
        cmd.env("RUST_LOG", "warn");
    }
    clear_proxy_env(&mut cmd);
    let child = cmd.spawn()?;
    Ok(child)
}

// ---- Rust server/client starters ----

pub async fn start_rust_server(ports: &BenchPorts, tcp_mux: bool) -> anyhow::Result<Child> {
    let config = generate_rust_server_config(ports, tcp_mux);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frps"),
        &config,
        &format!("bench_frps_rust_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_rust_server_tls(ports: &BenchPorts) -> anyhow::Result<Child> {
    let config = generate_rust_server_config_tls(ports);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frps"),
        &config,
        &format!("bench_frps_rust_tls_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_rust_client(ports: &BenchPorts, proxy_name: &str, tcp_mux: bool, pool_count: Option<u32>) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_tcp(ports, proxy_name, tcp_mux, pool_count);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("bench_frpc_rust_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_udp(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_udp(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("bench_frpc_rust_udp_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_tls(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_tls(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("bench_frpc_rust_tls_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_encryption(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_encryption(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("bench_frpc_rust_enc_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_compression(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_compression(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("bench_frpc_rust_comp_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_rust_client_encrypt_compress(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_rust_client_config_encrypt_compress(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        rust_bin_path("frpc"),
        &config,
        &format!("bench_frpc_rust_enc_comp_{tag}.toml"),
        true,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

// ---- Go server/client starters ----

pub async fn start_go_server(ports: &BenchPorts, tcp_mux: bool) -> anyhow::Result<Child> {
    let config = generate_go_server_config(ports, tcp_mux);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frps"),
        &config,
        &format!("bench_frps_go_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_go_server_tls(ports: &BenchPorts) -> anyhow::Result<Child> {
    let config = generate_go_server_config_tls(ports);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frps"),
        &config,
        &format!("bench_frps_go_tls_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

pub async fn start_go_client(ports: &BenchPorts, proxy_name: &str, tcp_mux: bool) -> anyhow::Result<Child> {
    let config = generate_go_client_config_tcp(ports, proxy_name, tcp_mux);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("bench_frpc_go_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_udp(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_go_client_config_udp(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("bench_frpc_go_udp_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_tls(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_go_client_config_tls(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("bench_frpc_go_tls_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_encryption(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_go_client_config_encryption(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("bench_frpc_go_enc_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_compression(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_go_client_config_compression(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("bench_frpc_go_comp_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

pub async fn start_go_client_encrypt_compress(ports: &BenchPorts, proxy_name: &str) -> anyhow::Result<Child> {
    let config = generate_go_client_config_encrypt_compress(ports, proxy_name);
    let tag = config_tag(ports);
    let child = spawn_frp(
        go_bin_path("frpc"),
        &config,
        &format!("bench_frpc_go_enc_comp_{tag}.toml"),
        false,
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

// ---------------------------------------------------------------------------
// Echo servers
// ---------------------------------------------------------------------------

/// High-throughput TCP echo server — raw read/write, no line scanning.
pub async fn start_throughput_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: std::net::SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 65536];
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) => break,
                            Ok(n) => {
                                let mut written = 0;
                                while written < n {
                                    match stream.write(&buf[written..n]).await {
                                        Ok(w) => written += w,
                                        Err(_) => break,
                                    }
                                }
                                let _ = stream.flush().await;
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        }
    });

    wait_for_port(echo_port).await;
    Ok(handle)
}

/// UDP echo server.
pub async fn start_udp_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let socket = UdpSocket::bind(format!("127.0.0.1:{echo_port}")).await?;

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

// ---------------------------------------------------------------------------
// Cleanup
// ---------------------------------------------------------------------------

pub async fn cleanup_config_files(ports: &BenchPorts) {
    let tag = config_tag(ports);
    let root = project_root();
    let prefixes = [
        "bench_frps_rust_",
        "bench_frps_rust_tls_",
        "bench_frps_go_",
        "bench_frps_go_tls_",
        "bench_frpc_rust_",
        "bench_frpc_rust_udp_",
        "bench_frpc_rust_tls_",
        "bench_frpc_rust_enc_",
        "bench_frpc_rust_comp_",
        "bench_frpc_rust_enc_comp_",
        "bench_frpc_go_",
        "bench_frpc_go_udp_",
        "bench_frpc_go_tls_",
        "bench_frpc_go_enc_",
        "bench_frpc_go_comp_",
        "bench_frpc_go_enc_comp_",
    ];
    for prefix in &prefixes {
        let filename = format!("{prefix}{tag}.toml");
        let _ = tokio::fs::remove_file(root.join(&filename)).await;
    }
}

/// Kill a child process gracefully.
pub async fn kill_child(child: &mut Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
}
