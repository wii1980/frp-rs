use std::time::Instant;

use super::common::*;

const UDP_PACKET_SIZE: usize = 1024;
const UDP_PACKET_COUNT: usize = 1000;

async fn measure_udp_throughput(proxy_port: u16) -> anyhow::Result<(ThroughputResult, usize, usize)> {
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
    let server_addr = format!("127.0.0.1:{proxy_port}");
    let data = vec![0xCDu8; UDP_PACKET_SIZE];

    let mut received_count: usize = 0;

    let start = Instant::now();

    for _ in 0..UDP_PACKET_COUNT {
        socket.send_to(&data, &server_addr).await?;
    }

    let recv_timeout = std::time::Duration::from_secs(5);
    let deadline = start + recv_timeout;

    let mut buf = vec![0u8; 65535];
    while received_count < UDP_PACKET_COUNT {
        let remaining = deadline.duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, socket.recv_from(&mut buf)).await {
            Ok(Ok((n, _))) => {
                if n > 0 {
                    received_count += 1;
                }
            }
            _ => break,
        }
    }

    let elapsed = start.elapsed();
    let received_bytes = (received_count * UDP_PACKET_SIZE) as u64;
    let result = ThroughputResult::new(received_bytes, elapsed);

    Ok((result, UDP_PACKET_COUNT, received_count))
}

#[tokio::test]
#[ignore]
async fn bench_perf_udp_throughput_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_UDP_RUST;
    bench_init("perf_udp_throughput_rust");

    let mut server = start_rust_server(&ports, false).await?;
    let _echo = start_udp_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client_udp(&ports, "perf-udp").await?;
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    let (result, sent, received) = measure_udp_throughput(ports.proxy_port).await?;
    let loss_rate = ((sent - received) as f64 / sent as f64) * 100.0;

    eprintln!();
    eprintln!("  UDP Throughput: Rust ({} x {}B packets)", UDP_PACKET_COUNT, UDP_PACKET_SIZE);
    eprintln!("    throughput: {:.2} MB/s", result.mbps);
    eprintln!("    sent: {}, received: {}, loss: {:.1}%", sent, received, loss_rate);
    print_json_throughput("perf_udp_throughput_rust", "rust", &result);
    println!(
        "BENCH_JSON:{{\"benchmark\":\"perf_udp_throughput_rust\",\"implementation\":\"rust\",\"sent\":{},\"received\":{},\"loss_pct\":{:.2}}}",
        sent, received, loss_rate,
    );

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_udp_throughput_go() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_UDP_GO;
    bench_init("perf_udp_throughput_go");

    let mut server = start_go_server(&ports, false).await?;
    let _echo = start_udp_echo_server(ports.echo_port).await?;
    let mut client = start_go_client_udp(&ports, "perf-udp").await?;
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let (result, sent, received) = measure_udp_throughput(ports.proxy_port).await?;
    let loss_rate = ((sent - received) as f64 / sent as f64) * 100.0;

    eprintln!();
    eprintln!("  UDP Throughput: Go ({} x {}B packets)", UDP_PACKET_COUNT, UDP_PACKET_SIZE);
    eprintln!("    throughput: {:.2} MB/s", result.mbps);
    eprintln!("    sent: {}, received: {}, loss: {:.1}%", sent, received, loss_rate);
    print_json_throughput("perf_udp_throughput_go", "go", &result);
    println!(
        "BENCH_JSON:{{\"benchmark\":\"perf_udp_throughput_go\",\"implementation\":\"go\",\"sent\":{},\"received\":{},\"loss_pct\":{:.2}}}",
        sent, received, loss_rate,
    );

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}
