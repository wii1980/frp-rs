use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Child;
use tokio::sync::Mutex;

use super::common::*;

async fn run_concurrent_probe(proxy_port: u16, n: usize) -> ConnectionResult {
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

async fn run_concurrent_test_go_server_rust_client(
    ports: &'static BenchPorts,
    n: usize,
    pool_count: Option<u32>,
) -> anyhow::Result<(ConnectionResult, Child, Child)> {
    wait_for_port_free(ports.frps_port).await;
    wait_for_port_free(ports.proxy_port).await;
    wait_for_port_free(ports.echo_port).await;
    let server = start_go_server(ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let client = start_rust_client(ports, "perf-concurrent-mixed", false, pool_count).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = run_concurrent_probe(ports.proxy_port, n).await;
    Ok((result, server, client))
}

async fn run_concurrent_test_rust_server_go_client(
    ports: &'static BenchPorts,
    n: usize,
) -> anyhow::Result<(ConnectionResult, Child, Child)> {
    wait_for_port_free(ports.frps_port).await;
    wait_for_port_free(ports.proxy_port).await;
    wait_for_port_free(ports.echo_port).await;
    let server = start_rust_server(ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let client = start_go_client(ports, "perf-concurrent-mixed", false).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = run_concurrent_probe(ports.proxy_port, n).await;
    Ok((result, server, client))
}

// ---------------------------------------------------------------------------
// Go server + Rust client
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn bench_perf_concurrent_go_server_rust_client_100() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go frps binary not available");
        return Ok(());
    }

    bench_init("perf_concurrent_go_server_rust_client_100");

    let (result, mut server, mut client) =
        run_concurrent_test_go_server_rust_client(&PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_100, 100, None).await?;

    print_conn_result("Go server + Rust client 100 concurrent", &result);
    print_json_conn("perf_concurrent_go_server_rust_client_100", "go_server_rust_client", &result);
    print_json_latency("perf_concurrent_go_server_rust_client_100", "go_server_rust_client", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_100).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_concurrent_go_server_rust_client_500() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go frps binary not available");
        return Ok(());
    }

    bench_init("perf_concurrent_go_server_rust_client_500");

    let (result, mut server, mut client) =
        run_concurrent_test_go_server_rust_client(&PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_500, 500, Some(200)).await?;

    print_conn_result("Go server + Rust client 500 concurrent", &result);
    print_json_conn("perf_concurrent_go_server_rust_client_500", "go_server_rust_client", &result);
    print_json_latency("perf_concurrent_go_server_rust_client_500", "go_server_rust_client", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_500).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_concurrent_go_server_rust_client_1000() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go frps binary not available");
        return Ok(());
    }

    bench_init("perf_concurrent_go_server_rust_client_1000");

    let (result, mut server, mut client) =
        run_concurrent_test_go_server_rust_client(&PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_1000, 1000, None).await?;

    print_conn_result("Go server + Rust client 1000 concurrent", &result);
    print_json_conn("perf_concurrent_go_server_rust_client_1000", "go_server_rust_client", &result);
    print_json_latency("perf_concurrent_go_server_rust_client_1000", "go_server_rust_client", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_CONCURRENT_GO_SRV_RUST_CLI_1000).await;
    Ok(())
}

// ---------------------------------------------------------------------------
// Rust server + Go client
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn bench_perf_concurrent_rust_server_go_client_100() -> anyhow::Result<()> {
    if !check_go_binary("frpc").await {
        eprintln!("SKIP: Go frpc binary not available");
        return Ok(());
    }

    bench_init("perf_concurrent_rust_server_go_client_100");

    let (result, mut server, mut client) =
        run_concurrent_test_rust_server_go_client(&PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_100, 100).await?;

    print_conn_result("Rust server + Go client 100 concurrent", &result);
    print_json_conn("perf_concurrent_rust_server_go_client_100", "rust_server_go_client", &result);
    print_json_latency("perf_concurrent_rust_server_go_client_100", "rust_server_go_client", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_100).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_concurrent_rust_server_go_client_500() -> anyhow::Result<()> {
    if !check_go_binary("frpc").await {
        eprintln!("SKIP: Go frpc binary not available");
        return Ok(());
    }

    bench_init("perf_concurrent_rust_server_go_client_500");

    let (result, mut server, mut client) =
        run_concurrent_test_rust_server_go_client(&PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_500, 500).await?;

    print_conn_result("Rust server + Go client 500 concurrent", &result);
    print_json_conn("perf_concurrent_rust_server_go_client_500", "rust_server_go_client", &result);
    print_json_latency("perf_concurrent_rust_server_go_client_500", "rust_server_go_client", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_500).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_concurrent_rust_server_go_client_1000() -> anyhow::Result<()> {
    if !check_go_binary("frpc").await {
        eprintln!("SKIP: Go frpc binary not available");
        return Ok(());
    }

    bench_init("perf_concurrent_rust_server_go_client_1000");

    let (result, mut server, mut client) =
        run_concurrent_test_rust_server_go_client(&PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_1000, 1000).await?;

    print_conn_result("Rust server + Go client 1000 concurrent", &result);
    print_json_conn("perf_concurrent_rust_server_go_client_1000", "rust_server_go_client", &result);
    print_json_latency("perf_concurrent_rust_server_go_client_1000", "rust_server_go_client", &result.latency);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&PORTS_PERF_CONCURRENT_RUST_SRV_GO_CLI_1000).await;
    Ok(())
}
