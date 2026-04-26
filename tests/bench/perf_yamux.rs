use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Child;
use tokio::sync::Mutex;

use super::common::*;

/// Chunk size for throughput measurement — increased to 256KB for yamux
/// to reduce flow-control window interactions and improve bulk throughput.
const THROUGHPUT_CHUNK_SIZE: usize = 256 * 1024;

/// Small message throughput size (100KB).
const THROUGHPUT_SIZE_RUST_SMALL: u64 = 100 * 1024;

/// Standard throughput size for Rust tests — 10MB for quick measurements. Use 100MB for more stable results.
const THROUGHPUT_SIZE_RUST: u64 = 10 * 1024 * 1024;

/// Throughput size for Go tests (10MB kept for parity).
const THROUGHPUT_SIZE_GO: u64 = 10 * 1024 * 1024;

/// Number of concurrent connections for the connection-stress test.
const CONCURRENT_STREAMS: usize = 100;

/// Number of concurrent streams for the multi-stream throughput test.
const CONCURRENT_THROUGHPUT_STREAMS: usize = 4;

/// Size per stream in the concurrent throughput test (25MB each = 100MB total).
const CONCURRENT_THROUGHPUT_SIZE_PER_STREAM: u64 = 25 * 1024 * 1024;

#[tokio::test]
#[ignore]
async fn bench_perf_yamux_throughput_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_YAMUX_RUST;
    bench_init("perf_yamux_throughput_rust");

    let mut server = start_rust_server(&ports, true).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(&ports, "perf-yamux", true, Some(1)).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, THROUGHPUT_SIZE_RUST, THROUGHPUT_CHUNK_SIZE).await?;

    print_throughput_header("Yamux Throughput: Rust 10MB");
    print_throughput_row("Rust 10MB", &result);
    print_json_throughput("perf_yamux_throughput_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_yamux_small_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_YAMUX_RUST_SMALL;
    bench_init("perf_yamux_small_rust");

    let mut server = start_rust_server(&ports, true).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(&ports, "perf-yamux", true, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, THROUGHPUT_SIZE_RUST_SMALL, THROUGHPUT_CHUNK_SIZE).await?;

    print_throughput_header("Yamux Small Message: Rust 100KB");
    print_throughput_row("Rust 100KB", &result);
    print_json_throughput("perf_yamux_small_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_yamux_throughput_go() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_YAMUX_GO;
    bench_init("perf_yamux_throughput_go");

    let mut server = start_go_server(&ports, true).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client(&ports, "perf-yamux", true).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, THROUGHPUT_SIZE_GO, THROUGHPUT_CHUNK_SIZE).await?;

    print_throughput_header("Yamux Throughput: Go 10MB");
    print_throughput_row("Go 10MB", &result);
    print_json_throughput("perf_yamux_throughput_go", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

async fn run_yamux_concurrent_probe(proxy_port: u16, n: usize) -> ConnectionResult {
    let successful = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(n)));

    let overall_start = Instant::now();

    let mut handles = Vec::with_capacity(n);
    for _ in 0..n {
        let successful = successful.clone();
        let failed = failed.clone();
        let latencies = latencies.clone();

        handles.push(tokio::spawn(async move {
            let conn_start = Instant::now();
            match tokio::time::timeout(
                Duration::from_secs(10),
                TcpStream::connect(format!("127.0.0.1:{proxy_port}")),
            )
            .await
            {
                Ok(Ok(mut stream)) => {
                    let _ = stream.write_all(b"PROBE\n").await;
                    let mut buf = [0u8; 64];
                    let _ =
                        tokio::time::timeout(Duration::from_secs(3), stream.read(&mut buf)).await;
                    let elapsed = conn_start.elapsed();
                    latencies.lock().await.push(elapsed);
                    successful.fetch_add(1, Ordering::Relaxed);
                }
                Ok(Err(_)) | Err(_) => {
                    failed.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    let overall_elapsed = overall_start.elapsed();
    let successful = successful.load(Ordering::Relaxed);
    let failed = failed.load(Ordering::Relaxed);
    let rate = if overall_elapsed.as_secs_f64() > 0.0 {
        successful as f64 / overall_elapsed.as_secs_f64()
    } else {
        0.0
    };

    let latencies = Arc::try_unwrap(latencies)
        .unwrap_or_else(|arc| Arc::try_unwrap(arc).unwrap())
        .into_inner();

    ConnectionResult {
        total: n,
        successful,
        failed,
        rate_per_sec: rate,
        latency: LatencyResult::from_durations(latencies),
    }
}

async fn run_yamux_concurrent_rust(
    ports: &'static BenchPorts,
    n: usize,
) -> anyhow::Result<(ConnectionResult, Child, Child)> {
    let server = start_rust_server(ports, true).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let client = start_rust_client(ports, "perf-yamux", true, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = run_yamux_concurrent_probe(ports.proxy_port, n).await;
    Ok((result, server, client))
}

async fn run_yamux_concurrent_go(
    ports: &'static BenchPorts,
    n: usize,
) -> anyhow::Result<(ConnectionResult, Child, Child)> {
    let server = start_go_server(ports, true).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let client = start_go_client(ports, "perf-yamux", true).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = run_yamux_concurrent_probe(ports.proxy_port, n).await;
    Ok((result, server, client))
}

#[tokio::test]
#[ignore]
async fn bench_perf_yamux_concurrent_rust() -> anyhow::Result<()> {
    bench_init("perf_yamux_concurrent_rust");

    let (result, mut server, mut client) =
        run_yamux_concurrent_rust(&PORTS_PERF_YAMUX_RUST, CONCURRENT_STREAMS).await?;

    print_conn_result("Rust Yamux 100 concurrent", &result);
    print_json_conn("perf_yamux_concurrent_rust", "rust", &result);
    print_json_latency("perf_yamux_concurrent_rust", "rust", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_YAMUX_RUST).await;
    Ok(())
}

/// Multi-stream parallel throughput measurement.
///
/// Opens `n` concurrent TCP connections to the proxy (each flowing through its
/// own yamux stream), then sends `per_stream_bytes` through each connection
/// simultaneously. This exercises yamux's multiplexing capability under
/// concurrent bulk data transfer.
async fn measure_yamux_parallel_throughput(
    proxy_port: u16,
    n: usize,
    per_stream_bytes: u64,
    chunk_size: usize,
) -> anyhow::Result<ThroughputResult> {
    let total_bytes = n as u64 * per_stream_bytes;
    let start = Instant::now();

    let mut handles = Vec::with_capacity(n);
    for _ in 0..n {
        handles.push(tokio::spawn(async move {
            if let Ok(stream) = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await {
                let _ = stream.set_nodelay(true);
                let _ = run_echo_transfer(stream, per_stream_bytes, chunk_size).await;
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    let elapsed = start.elapsed();

    Ok(ThroughputResult::new(total_bytes, elapsed))
}

#[tokio::test]
#[ignore]
async fn bench_perf_yamux_concurrent_throughput_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_YAMUX_RUST_CONCURRENT_THROUGHPUT;
    bench_init("perf_yamux_concurrent_throughput_rust");

    let mut server = start_rust_server(&ports, true).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(&ports, "perf-yamux", true, Some(1)).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_yamux_parallel_throughput(
        ports.proxy_port,
        CONCURRENT_THROUGHPUT_STREAMS,
        CONCURRENT_THROUGHPUT_SIZE_PER_STREAM,
        THROUGHPUT_CHUNK_SIZE,
    )
    .await?;

    print_throughput_header("Yamux Multi-Stream Throughput: Rust 4×25MB");
    print_throughput_row("Rust 4×25MB", &result);
    print_json_throughput("perf_yamux_concurrent_throughput_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_yamux_concurrent_go() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    bench_init("perf_yamux_concurrent_go");

    let (result, mut server, mut client) =
        run_yamux_concurrent_go(&PORTS_PERF_YAMUX_GO, CONCURRENT_STREAMS).await?;

    print_conn_result("Go Yamux 100 concurrent", &result);
    print_json_conn("perf_yamux_concurrent_go", "go", &result);
    print_json_latency("perf_yamux_concurrent_go", "go", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_YAMUX_GO).await;
    Ok(())
}
