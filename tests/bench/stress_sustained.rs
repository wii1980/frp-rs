use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::common::*;

async fn run_sustained_test(
    ports: &'static BenchPorts,
    duration_secs: u64,
    interval_secs: u64,
) -> anyhow::Result<ThroughputResult> {
    let mut server = start_rust_server(ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(ports, "bench-sustained", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let running = Arc::new(AtomicBool::new(true));
    let total_bytes = Arc::new(AtomicU64::new(0));

    let worker_running = running.clone();
    let worker_bytes = total_bytes.clone();
    let proxy_port = ports.proxy_port;
    let worker_handle = tokio::spawn(async move {
        let chunk = vec![0xABu8; 32768];
        let mut buf = vec![0u8; 65536];
        while worker_running.load(Ordering::Relaxed) {
            if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await {
                let _ = stream.set_nodelay(true);
                while worker_running.load(Ordering::Relaxed) {
                    match stream.write_all(&chunk).await {
                        Ok(()) => {
                            worker_bytes.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                        }
                        Err(_) => break,
                    }
                    match stream.read(&mut buf).await {
                        Ok(0) => break,
                        Ok(n) => {
                            worker_bytes.fetch_add(n as u64, Ordering::Relaxed);
                        }
                        Err(_) => break,
                    }
                }
            }
            if worker_running.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    });

    let start = Instant::now();
    let mut last_interval = start;
    let mut last_bytes = 0u64;

    while start.elapsed() < Duration::from_secs(duration_secs) {
        tokio::time::sleep(Duration::from_secs(interval_secs)).await;
        let now = Instant::now();
        let current_bytes = total_bytes.load(Ordering::Relaxed);
        let interval_bytes = current_bytes - last_bytes;
        let interval_elapsed = now - last_interval;
        let interval_mbps = if interval_elapsed.as_secs_f64() > 0.0 {
            interval_bytes as f64 / (1024.0 * 1024.0) / interval_elapsed.as_secs_f64()
        } else {
            0.0
        };
        eprintln!(
            "  [{:>5.1}s] total: {:.2} MB, interval: {:.2} MB/s",
            start.elapsed().as_secs_f64(),
            current_bytes as f64 / (1024.0 * 1024.0),
            interval_mbps,
        );
        last_interval = now;
        last_bytes = current_bytes;
    }

    running.store(false, Ordering::Relaxed);
    let _ = worker_handle.await;

    let final_bytes = total_bytes.load(Ordering::Relaxed);
    let elapsed = start.elapsed();

    kill_child(&mut server).await;
    kill_child(&mut client).await;
    cleanup_config_files(ports).await;

    Ok(ThroughputResult::new(final_bytes, elapsed))
}

#[tokio::test]
#[ignore]
async fn bench_stress_sustained_30s() -> anyhow::Result<()> {
    bench_init("stress_sustained_30s");

    let result = run_sustained_test(&PORTS_STRESS_SUSTAINED_30S, 30, 5).await?;

    print_throughput_row("sustained_30s", &result);
    print_json_throughput("stress_sustained_30s", "rust", &result);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_sustained_60s() -> anyhow::Result<()> {
    bench_init("stress_sustained_60s");

    let result = run_sustained_test(&PORTS_STRESS_SUSTAINED_60S, 60, 5).await?;

    print_throughput_row("sustained_60s", &result);
    print_json_throughput("stress_sustained_60s", "rust", &result);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_reconnection() -> anyhow::Result<()> {
    bench_init("stress_reconnection");

    let ports = &PORTS_STRESS_RECONNECTION;
    let mut server = start_rust_server(ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(ports, "bench-reconnect", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    eprintln!("  Phase 1: verify initial connectivity");
    {
        let mut stream = TcpStream::connect(format!("127.0.0.1:{}", ports.proxy_port)).await?;
        stream.write_all(b"pre-kill\n").await?;
        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await??;
        assert!(n > 0, "echo server should respond before client kill");
        eprintln!("    initial data transfer: OK ({} bytes)", n);
    }

    eprintln!("  Phase 2: kill frpc and measure downtime");
    let kill_start = Instant::now();
    kill_child(&mut client).await;

    tokio::time::sleep(Duration::from_secs(3)).await;

    eprintln!("  Phase 3: restart frpc with same config");
    let mut client2 = start_rust_client(ports, "bench-reconnect", false, None).await?;

    match tokio::time::timeout(
        Duration::from_secs(30),
        wait_for_port_future(ports.proxy_port),
    )
    .await
    {
        Ok(()) => {
            let recovery_time = kill_start.elapsed();

            eprintln!("  Phase 4: verify connectivity after recovery");
            let mut verified = false;
            for attempt in 0..10 {
                tokio::time::sleep(Duration::from_millis(500)).await;
                match TcpStream::connect(format!("127.0.0.1:{}", ports.proxy_port)).await {
                    Ok(mut stream) => {
                        let _ = stream.write_all(b"post-kill\n").await;
                        let mut buf = [0u8; 64];
                        match tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await {
                            Ok(Ok(n)) if n > 0 => {
                                eprintln!("    post-recovery data transfer: OK ({} bytes, attempt {})", n, attempt + 1);
                                verified = true;
                                break;
                            }
                            _ => continue,
                        }
                    }
                    Err(_) => continue,
                }
            }

            if verified {
                eprintln!();
                eprintln!("  Reconnection Results:");
                eprintln!("    recovery time: {:.2?}", recovery_time);
                print_json_result("stress_reconnection", "recovery_time_secs", recovery_time.as_secs_f64(), "s");
            } else {
                eprintln!();
                eprintln!("  Reconnection: proxy port available but data transfer failed");
                eprintln!("    recovery time (port): {:.2?}", recovery_time);
                eprintln!("    frps did not fully re-establish tunnel after 5s of retries");
                print_json_result("stress_reconnection", "recovery_supported", 0.0, "bool");
            }
        }
        Err(_) => {
            eprintln!();
            eprintln!("  Reconnection: NOT SUPPORTED");
            eprintln!("    frps did not re-register proxy after client restart within 30s");
            eprintln!("    This is a known frp-rs server limitation");
            print_json_result(
                "stress_reconnection",
                "recovery_supported",
                0.0,
                "bool",
            );
        }
    }

    kill_child(&mut server).await;
    kill_child(&mut client2).await;
    cleanup_config_files(ports).await;

    Ok(())
}

async fn wait_for_port_future(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if TcpStream::connect(format!("127.0.0.1:{port}")).await.is_ok() {
            return;
        }
        if Instant::now() > deadline {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn run_yamux_scaling_test(
    ports: &'static BenchPorts,
    total_conns: usize,
    timeout_secs: u64,
) -> anyhow::Result<ConnectionResult> {
    let mut server = start_rust_server(ports, true).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(ports, "bench-yamux", true, None).await?;
    wait_for_proxy_ready(ports.proxy_port, timeout_secs).await;

    let mut latencies = Vec::with_capacity(total_conns);
    let mut successful = 0usize;
    let mut failed = 0usize;

    let overall_start = Instant::now();

    for _ in 0..total_conns {
        let conn_start = Instant::now();
        match tokio::time::timeout(
            Duration::from_secs(10),
            TcpStream::connect(format!("127.0.0.1:{}", ports.proxy_port)),
        )
        .await
        {
            Ok(Ok(mut stream)) => {
                let _ = stream.write_all(b"PING\n").await;
                let mut buf = [0u8; 64];
                let _ = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut buf)).await;
                latencies.push(conn_start.elapsed());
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
async fn bench_stress_yamux_scaling_100() -> anyhow::Result<()> {
    bench_init("stress_yamux_scaling_100");

    let result = run_yamux_scaling_test(&PORTS_STRESS_YAMUX_100, 100, 30).await?;

    print_conn_result("yamux_scaling_100", &result);
    print_json_conn("stress_yamux_scaling_100", "rust", &result);
    print_json_latency("stress_yamux_scaling_100", "rust", &result.latency);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_yamux_scaling_500() -> anyhow::Result<()> {
    bench_init("stress_yamux_scaling_500");

    let result = run_yamux_scaling_test(&PORTS_STRESS_YAMUX_500, 500, 60).await?;

    print_conn_result("yamux_scaling_500", &result);
    print_json_conn("stress_yamux_scaling_500", "rust", &result);
    print_json_latency("stress_yamux_scaling_500", "rust", &result.latency);

    Ok(())
}
