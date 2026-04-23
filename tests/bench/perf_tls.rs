use super::common::*;

#[tokio::test]
#[ignore]
async fn bench_perf_tls_throughput_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_TLS_RUST;
    bench_init("perf_tls_throughput_rust");

    let mut server = start_rust_server_tls(&ports).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client_tls(&ports, "perf-tls").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("TLS Throughput: Rust 10MB");
    print_throughput_row("Rust TLS 10MB", &result);
    print_json_throughput("perf_tls_throughput_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_tls_throughput_go() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_TLS_GO;
    bench_init("perf_tls_throughput_go");

    let mut server = start_go_server_tls(&ports).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client_tls(&ports, "perf-tls").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("TLS Throughput: Go 10MB");
    print_throughput_row("Go TLS 10MB", &result);
    print_json_throughput("perf_tls_throughput_go", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_tls_handshake_latency_rust() -> anyhow::Result<()> {
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let ports = PORTS_PERF_TLS_RUST;
    bench_init("perf_tls_handshake_latency_rust");

    let mut server = start_rust_server_tls(&ports).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client_tls(&ports, "perf-tls-lat").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let total = 50usize;
    let mut latencies = Vec::with_capacity(total);
    for _ in 0..total {
        let start = Instant::now();
        match TcpStream::connect(format!("127.0.0.1:{}", ports.proxy_port)).await {
            Ok(mut stream) => {
                let _ = stream.write_all(b"PROBE\n").await;
                let mut buf = [0u8; 64];
                let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
                latencies.push(start.elapsed());
            }
            Err(_) => {}
        }
    }

    let result = LatencyResult::from_durations(latencies);
    print_latency_result("Rust TLS handshake latency (50 samples)", &result);
    print_json_latency("perf_tls_handshake_latency_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_tls_handshake_latency_go() -> anyhow::Result<()> {
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_TLS_GO;
    bench_init("perf_tls_handshake_latency_go");

    let mut server = start_go_server_tls(&ports).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client_tls(&ports, "perf-tls-lat").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let total = 50usize;
    let mut latencies = Vec::with_capacity(total);
    for _ in 0..total {
        let start = Instant::now();
        match TcpStream::connect(format!("127.0.0.1:{}", ports.proxy_port)).await {
            Ok(mut stream) => {
                let _ = stream.write_all(b"PROBE\n").await;
                let mut buf = [0u8; 64];
                let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
                latencies.push(start.elapsed());
            }
            Err(_) => {}
        }
    }

    let result = LatencyResult::from_durations(latencies);
    print_latency_result("Go TLS handshake latency (50 samples)", &result);
    print_json_latency("perf_tls_handshake_latency_go", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}
