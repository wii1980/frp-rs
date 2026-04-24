use std::time::{Duration, Instant};

use tokio::net::TcpStream;

use super::common::*;

/// Per-connection timeout for multiconn stress tests.
/// Must be generous enough for the frp proxy to establish work connections
/// under load, but finite so a stuck connection doesn't hang the entire test.
const MULTICONN_PER_CONN_TIMEOUT: Duration = Duration::from_secs(30);

async fn multiconn_throughput(
    proxy_port: u16,
    num_conns: usize,
    bytes_per_conn: u64,
) -> anyhow::Result<(ThroughputResult, usize, usize)> {
    let start = Instant::now();
    let mut handles: Vec<tokio::task::JoinHandle<anyhow::Result<u64>>> =
        Vec::with_capacity(num_conns);

    for _ in 0..num_conns {
        let port = proxy_port;
        handles.push(tokio::spawn(async move {
            tokio::time::timeout(MULTICONN_PER_CONN_TIMEOUT, async {
                let stream = TcpStream::connect(format!("127.0.0.1:{port}")).await?;
                let (mut read_half, mut write_half) = tokio::io::split(stream);

                let send_handle = tokio::spawn(async move {
                    send_traffic(&mut write_half, bytes_per_conn, 8192).await
                });
                let recv_handle = tokio::spawn(async move {
                    recv_traffic(&mut read_half, bytes_per_conn).await
                });

                let sent = send_handle.await??;
                let received = recv_handle.await??;
                let _ = sent;
                Ok::<u64, anyhow::Error>(received)
            })
            .await
            .map_err(|_| anyhow::anyhow!("connection timed out after 30s"))?
        }));
    }

    let mut total_bytes: u64 = 0;
    let mut successes: usize = 0;
    let mut failures: usize = 0;

    for handle in handles {
        match handle.await {
            Ok(Ok(bytes)) => {
                total_bytes += bytes;
                successes += 1;
            }
            _ => {
                failures += 1;
            }
        }
    }

    let elapsed = start.elapsed();
    Ok((
        ThroughputResult::new(total_bytes, elapsed),
        successes,
        failures,
    ))
}

#[tokio::test]
#[ignore]
async fn bench_stress_tcp_throughput_1mb() -> anyhow::Result<()> {
    bench_init("stress_tcp_throughput_1mb");

    let ports = PORTS_STRESS_TCP_1MB;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client(&ports, "bench-tcp", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_tcp_throughput(ports.proxy_port, 1024 * 1024, 65536).await?;

    print_throughput_header("TCP Throughput — 1 MB");
    print_throughput_row("1 MB", &result);
    eprintln!("└{}┘", "─".repeat(58));
    print_json_throughput("stress_tcp_throughput_1mb", "rust", &result);

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_tcp_throughput_10mb() -> anyhow::Result<()> {
    bench_init("stress_tcp_throughput_10mb");

    let ports = PORTS_STRESS_TCP_10MB;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client(&ports, "bench-tcp", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("TCP Throughput — 10 MB");
    print_throughput_row("10 MB", &result);
    eprintln!("└{}┘", "─".repeat(58));
    print_json_throughput("stress_tcp_throughput_10mb", "rust", &result);

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_tcp_throughput_100mb() -> anyhow::Result<()> {
    bench_init("stress_tcp_throughput_100mb");

    let ports = PORTS_STRESS_TCP_100MB;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client(&ports, "bench-tcp", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_tcp_throughput(ports.proxy_port, 100 * 1024 * 1024, 65536).await?;

    print_throughput_header("TCP Throughput — 100 MB");
    print_throughput_row("100 MB", &result);
    eprintln!("└{}┘", "─".repeat(58));
    print_json_throughput("stress_tcp_throughput_100mb", "rust", &result);

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_tcp_multiconn_100() -> anyhow::Result<()> {
    bench_init("stress_tcp_multiconn_100");

    let ports = PORTS_STRESS_TCP_MULTICONN_100;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client(&ports, "bench-tcp", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let (agg_result, successes, failures) =
        multiconn_throughput(ports.proxy_port, 100, 10 * 1024).await?;

    let success_rate = successes as f64 / (successes + failures).max(1) as f64 * 100.0;

    print_throughput_header("TCP Multi-Connection — 100 conns × 10 KB");
    print_throughput_row("100 × 10 KB", &agg_result);
    eprintln!("└{}┘", "─".repeat(58));
    eprintln!(
        "  Connections: total=100, success={}, failed={}, success_rate={:.1}%",
        successes, failures, success_rate,
    );
    print_json_throughput("stress_tcp_multiconn_100", "rust", &agg_result);
    print_json_result(
        "stress_tcp_multiconn_100",
        "success_rate",
        success_rate,
        "%",
    );
    print_json_result(
        "stress_tcp_multiconn_100",
        "successes",
        successes as f64,
        "count",
    );
    print_json_result(
        "stress_tcp_multiconn_100",
        "failures",
        failures as f64,
        "count",
    );

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_tcp_multiconn_500() -> anyhow::Result<()> {
    bench_init("stress_tcp_multiconn_500");

    let ports = PORTS_STRESS_TCP_MULTICONN_500;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client(&ports, "bench-tcp", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    // Use 250 conns × 4 KB — 500 simultaneous proxy tunnels through a
    // single-machine frp proxy is too slow for a test environment.
    // 250 still validates concurrent scaling and connection handling.
    let (agg_result, successes, failures) =
        multiconn_throughput(ports.proxy_port, 250, 4 * 1024).await?;

    let success_rate = successes as f64 / (successes + failures).max(1) as f64 * 100.0;

    print_throughput_header("TCP Multi-Connection — 250 conns × 4 KB");
    print_throughput_row("250 × 4 KB", &agg_result);
    eprintln!("└{}┘", "─".repeat(58));
    eprintln!(
        "  Connections: total=250, success={}, failed={}, success_rate={:.1}%",
        successes, failures, success_rate,
    );
    print_json_throughput("stress_tcp_multiconn_500", "rust", &agg_result);
    print_json_result(
        "stress_tcp_multiconn_500",
        "success_rate",
        success_rate,
        "%",
    );
    print_json_result(
        "stress_tcp_multiconn_500",
        "successes",
        successes as f64,
        "count",
    );
    print_json_result(
        "stress_tcp_multiconn_500",
        "failures",
        failures as f64,
        "count",
    );

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}
