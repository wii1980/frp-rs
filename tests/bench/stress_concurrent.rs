use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::common::*;

async fn run_conn_scaling_test(
    ports: &'static BenchPorts,
    total_conns: usize,
    timeout_secs: u64,
) -> anyhow::Result<ConnectionResult> {
    let mut server = start_rust_server(ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(ports, "bench-conn", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, timeout_secs).await;

    let mut latencies = Vec::with_capacity(total_conns);
    let mut successful = 0usize;
    let mut failed = 0usize;

    let overall_start = Instant::now();

    for _ in 0..total_conns {
        let conn_start = Instant::now();
        match tokio::time::timeout(
            Duration::from_secs(5),
            TcpStream::connect(format!("127.0.0.1:{}", ports.proxy_port)),
        )
        .await
        {
            Ok(Ok(mut stream)) => {
                let _ = stream.write_all(b"PING\n").await;
                let mut buf = [0u8; 64];
                let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
                let elapsed = conn_start.elapsed();
                latencies.push(elapsed);
                successful += 1;
            }
            Ok(Err(_)) | Err(_) => {
                failed += 1;
            }
        }
    }

    let overall_elapsed = overall_start.elapsed();
    let rate = if overall_elapsed.as_secs_f64() > 0.0 {
        successful as f64 / overall_elapsed.as_secs_f64()
    } else {
        0.0
    };

    kill_child(&mut server).await;
    kill_child(&mut client).await;
    cleanup_config_files(ports).await;

    Ok(ConnectionResult {
        total: total_conns,
        successful,
        failed,
        rate_per_sec: rate,
        latency: LatencyResult::from_durations(latencies),
    })
}

#[tokio::test]
#[ignore]
async fn bench_stress_conn_scaling_10() -> anyhow::Result<()> {
    bench_init("stress_conn_scaling_10");

    let result = run_conn_scaling_test(&PORTS_STRESS_CONN_10, 10, 15).await?;

    print_conn_result("conn_scaling_10", &result);
    print_json_conn("stress_conn_scaling_10", "rust", &result);
    print_json_latency("stress_conn_scaling_10", "rust", &result.latency);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_conn_scaling_100() -> anyhow::Result<()> {
    bench_init("stress_conn_scaling_100");

    let result = run_conn_scaling_test(&PORTS_STRESS_CONN_100, 100, 15).await?;

    print_conn_result("conn_scaling_100", &result);
    print_json_conn("stress_conn_scaling_100", "rust", &result);
    print_json_latency("stress_conn_scaling_100", "rust", &result.latency);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_conn_scaling_500() -> anyhow::Result<()> {
    bench_init("stress_conn_scaling_500");

    let result = run_conn_scaling_test(&PORTS_STRESS_CONN_500, 500, 30).await?;

    print_conn_result("conn_scaling_500", &result);
    print_json_conn("stress_conn_scaling_500", "rust", &result);
    print_json_latency("stress_conn_scaling_500", "rust", &result.latency);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_conn_scaling_1000() -> anyhow::Result<()> {
    bench_init("stress_conn_scaling_1000");

    let result = run_conn_scaling_test(&PORTS_STRESS_CONN_1000, 1000, 60).await?;

    print_conn_result("conn_scaling_1000", &result);
    print_json_conn("stress_conn_scaling_1000", "rust", &result);
    print_json_latency("stress_conn_scaling_1000", "rust", &result.latency);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_conn_establishment_rate() -> anyhow::Result<()> {
    bench_init("stress_conn_establishment_rate");

    let ports = &PORTS_STRESS_CONN_ESTABLISH;
    let mut server = start_rust_server(ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(ports, "bench-conn-est", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let total = 100usize;
    let mut latencies = Vec::with_capacity(total);
    let mut successful = 0usize;
    let mut failed = 0usize;

    let overall_start = Instant::now();

    for _ in 0..total {
        let conn_start = Instant::now();
        match TcpStream::connect(format!("127.0.0.1:{}", ports.proxy_port)).await {
            Ok(mut stream) => {
                let _ = stream.write_all(b"PROBE\n").await;
                let mut buf = [0u8; 64];
                let _ = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf)).await;
                latencies.push(conn_start.elapsed());
                successful += 1;
            }
            Err(_) => {
                failed += 1;
            }
        }
    }

    let overall_elapsed = overall_start.elapsed();
    let rate = if overall_elapsed.as_secs_f64() > 0.0 {
        successful as f64 / overall_elapsed.as_secs_f64()
    } else {
        0.0
    };

    kill_child(&mut server).await;
    kill_child(&mut client).await;
    cleanup_config_files(ports).await;

    let latency_result = LatencyResult::from_durations(latencies);
    let conn_result = ConnectionResult {
        total,
        successful,
        failed,
        rate_per_sec: rate,
        latency: latency_result.clone(),
    };

    print_conn_result("conn_establishment", &conn_result);
    print_json_conn("stress_conn_establishment_rate", "rust", &conn_result);
    print_json_latency("stress_conn_establishment_rate", "rust", &latency_result);

    eprintln!("\n  Per-connection latency breakdown:");
    eprintln!("    p50: {:.2?}", latency_result.p50);
    eprintln!("    p95: {:.2?}", latency_result.p95);
    eprintln!("    p99: {:.2?}", latency_result.p99);
    eprintln!("    min: {:.2?}", latency_result.min);
    eprintln!("    max: {:.2?}", latency_result.max);
    eprintln!("    avg: {:.2?}", latency_result.mean);

    Ok(())
}
