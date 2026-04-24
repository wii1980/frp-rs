use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::common::*;

const LATENCY_SAMPLES: usize = 100;

async fn measure_connection_latency(proxy_port: u16, count: usize) -> anyhow::Result<LatencyResult> {
    let mut latencies = Vec::with_capacity(count);
    let probe = b"LATENCY_PROBE\n";

    for _ in 0..count {
        let start = Instant::now();
        let mut stream = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await?;
        let connect_time = start.elapsed();

        stream.write_all(probe).await?;
        let mut buf = [0u8; 64];
        let read_result = tokio::time::timeout(
            Duration::from_secs(2),
            stream.read(&mut buf),
        ).await;

        let elapsed = match read_result {
            Ok(Ok(n)) if n > 0 => start.elapsed(),
            _ => connect_time,
        };

        let _ = stream.shutdown().await;
        latencies.push(elapsed);
    }

    Ok(LatencyResult::from_durations(latencies))
}

#[tokio::test]
#[ignore]
async fn bench_perf_latency_rust_100() -> anyhow::Result<()> {
    let ports = PORTS_PERF_LATENCY_RUST;
    bench_init("perf_latency_rust_100");

    let mut server = start_rust_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(&ports, "perf-latency", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_connection_latency(ports.proxy_port, LATENCY_SAMPLES).await?;

    print_latency_result("Rust connection latency (100 samples)", &result);
    print_json_latency("perf_latency_rust_100", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_latency_go_100() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_LATENCY_GO;
    bench_init("perf_latency_go_100");

    let mut server = start_go_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client(&ports, "perf-latency", false).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_connection_latency(ports.proxy_port, LATENCY_SAMPLES).await?;

    print_latency_result("Go connection latency (100 samples)", &result);
    print_json_latency("perf_latency_go_100", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}
