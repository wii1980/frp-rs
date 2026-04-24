use std::time::{Duration, Instant};

use tokio::net::UdpSocket;
use tokio::time::timeout;

use super::common::*;

async fn measure_udp_throughput(
    proxy_port: u16,
    num_packets: usize,
    packet_size: usize,
) -> anyhow::Result<ThroughputResult> {
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let proxy_addr = format!("127.0.0.1:{proxy_port}");
    let data = vec![0xABu8; packet_size];
    let mut buf = vec![0u8; packet_size + 256];

    let start = Instant::now();
    let mut received_bytes: u64 = 0;

    for _ in 0..num_packets {
        socket.send_to(&data, &proxy_addr).await?;

        match timeout(Duration::from_secs(2), socket.recv(&mut buf)).await {
            Ok(Ok(n)) => {
                received_bytes += n as u64;
            }
            _ => {}
        }
    }

    let elapsed = start.elapsed();
    Ok(ThroughputResult::new(received_bytes, elapsed))
}

async fn measure_udp_packet_loss(
    proxy_port: u16,
    num_packets: usize,
    packet_size: usize,
) -> anyhow::Result<(usize, usize, Duration)> {
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let proxy_addr = format!("127.0.0.1:{proxy_port}");
    let data = vec![0xABu8; packet_size];
    let mut buf = vec![0u8; packet_size + 256];

    let start = Instant::now();

    for i in 0..num_packets {
        let packet = format!("{i}");
        let payload = [&data[..packet_size.saturating_sub(packet.len())], packet.as_bytes()].concat();
        socket.send_to(&payload, &proxy_addr).await?;
    }

    let mut received: usize = 0;
    let recv_deadline = Instant::now() + Duration::from_secs(10);

    while Instant::now() < recv_deadline {
        let remaining = recv_deadline - Instant::now();
        match timeout(remaining.min(Duration::from_millis(100)), socket.recv(&mut buf)).await {
            Ok(Ok(_)) => {
                received += 1;
                if received >= num_packets {
                    break;
                }
            }
            _ => {
                if received > 0 && Instant::now() - start > Duration::from_secs(5) {
                    break;
                }
            }
        }
    }

    let elapsed = start.elapsed();
    Ok((num_packets, received, elapsed))
}

async fn udp_concurrent_streams(
    proxy_port: u16,
    num_streams: usize,
    packets_per_stream: usize,
    packet_size: usize,
) -> anyhow::Result<(ThroughputResult, usize, usize)> {
    let start = Instant::now();
    let mut handles: Vec<tokio::task::JoinHandle<anyhow::Result<(u64, usize, usize)>>> =
        Vec::with_capacity(num_streams);

    for _ in 0..num_streams {
        handles.push(tokio::spawn(async move {
            let socket = UdpSocket::bind("127.0.0.1:0").await?;
            let proxy_addr = format!("127.0.0.1:{proxy_port}");
            let data = vec![0xCDu8; packet_size];
            let mut buf = vec![0u8; packet_size + 256];
            let mut stream_bytes: u64 = 0;
            let mut stream_received: usize = 0;

            for _ in 0..packets_per_stream {
                socket.send_to(&data, &proxy_addr).await?;
                match timeout(Duration::from_secs(2), socket.recv(&mut buf)).await {
                    Ok(Ok(n)) => {
                        stream_bytes += n as u64;
                        stream_received += 1;
                    }
                    _ => {}
                }
            }

            Ok((stream_bytes, stream_received, packets_per_stream))
        }));
    }

    let mut total_bytes: u64 = 0;
    let mut total_received: usize = 0;
    let mut total_sent: usize = 0;

    for handle in handles {
        match handle.await {
            Ok(Ok((bytes, received, sent))) => {
                total_bytes += bytes;
                total_received += received;
                total_sent += sent;
            }
            _ => {
                total_sent += packets_per_stream;
            }
        }
    }

    let elapsed = start.elapsed();
    Ok((
        ThroughputResult::new(total_bytes, elapsed),
        total_received,
        total_sent,
    ))
}

#[tokio::test]
#[ignore]
async fn bench_stress_udp_throughput() -> anyhow::Result<()> {
    bench_init("stress_udp_throughput");

    let ports = PORTS_STRESS_UDP_THROUGHPUT;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_udp_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client_udp(&ports, "bench-udp").await?;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let result = measure_udp_throughput(ports.proxy_port, 1000, 1024).await?;

    print_throughput_header("UDP Throughput — 1000 × 1 KB");
    print_throughput_row("1000 × 1 KB", &result);
    eprintln!("└{}┘", "─".repeat(58));
    print_json_throughput("stress_udp_throughput", "rust", &result);

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_udp_packet_loss_1000() -> anyhow::Result<()> {
    bench_init("stress_udp_packet_loss_1000");

    let ports = PORTS_STRESS_UDP_PACKET_LOSS_1K;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_udp_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client_udp(&ports, "bench-udp").await?;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let (sent, received, elapsed) = measure_udp_packet_loss(ports.proxy_port, 1000, 512).await?;
    let loss_rate = (sent - received) as f64 / sent.max(1) as f64 * 100.0;

    let throughput = ThroughputResult::new((received * 512) as u64, elapsed);

    eprintln!();
    eprintln!("  UDP Packet Loss — 1000 packets × 512 B");
    eprintln!("    sent: {}, received: {}, lost: {}", sent, received, sent - received);
    eprintln!("    loss_rate: {:.2}%", loss_rate);
    eprintln!("    throughput: {:.2} MB/s", throughput.mbps);

    print_json_result("stress_udp_packet_loss_1000", "sent", sent as f64, "packets");
    print_json_result("stress_udp_packet_loss_1000", "received", received as f64, "packets");
    print_json_result("stress_udp_packet_loss_1000", "loss_rate", loss_rate, "%");
    print_json_throughput("stress_udp_packet_loss_1000", "rust", &throughput);

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_udp_packet_loss_5000() -> anyhow::Result<()> {
    bench_init("stress_udp_packet_loss_5000");

    let ports = PORTS_STRESS_UDP_PACKET_LOSS_5K;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_udp_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client_udp(&ports, "bench-udp").await?;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let (sent, received, elapsed) = measure_udp_packet_loss(ports.proxy_port, 5000, 512).await?;
    let loss_rate = (sent - received) as f64 / sent.max(1) as f64 * 100.0;

    let throughput = ThroughputResult::new((received * 512) as u64, elapsed);

    eprintln!();
    eprintln!("  UDP Packet Loss — 5000 packets × 512 B");
    eprintln!("    sent: {}, received: {}, lost: {}", sent, received, sent - received);
    eprintln!("    loss_rate: {:.2}%", loss_rate);
    eprintln!("    throughput: {:.2} MB/s", throughput.mbps);

    print_json_result("stress_udp_packet_loss_5000", "sent", sent as f64, "packets");
    print_json_result("stress_udp_packet_loss_5000", "received", received as f64, "packets");
    print_json_result("stress_udp_packet_loss_5000", "loss_rate", loss_rate, "%");
    print_json_throughput("stress_udp_packet_loss_5000", "rust", &throughput);

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_stress_udp_concurrent_streams() -> anyhow::Result<()> {
    bench_init("stress_udp_concurrent_streams");

    let ports = PORTS_STRESS_UDP_CONCURRENT;
    let mut frps = start_rust_server(&ports, false).await?;
    let echo = start_udp_echo_server(ports.echo_port).await?;
    let mut frpc = start_rust_client_udp(&ports, "bench-udp").await?;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let (agg_result, received, sent) =
        udp_concurrent_streams(ports.proxy_port, 10, 100, 512).await?;

    let delivery_rate = received as f64 / sent.max(1) as f64 * 100.0;

    print_throughput_header("UDP Concurrent — 10 streams × 100 pkts × 512 B");
    print_throughput_row("10 × 100 × 512 B", &agg_result);
    eprintln!("└{}┘", "─".repeat(58));
    eprintln!(
        "  Packets: sent={}, received={}, delivery_rate={:.1}%",
        sent, received, delivery_rate,
    );

    print_json_throughput("stress_udp_concurrent_streams", "rust", &agg_result);
    print_json_result(
        "stress_udp_concurrent_streams",
        "delivery_rate",
        delivery_rate,
        "%",
    );
    print_json_result(
        "stress_udp_concurrent_streams",
        "packets_sent",
        sent as f64,
        "packets",
    );
    print_json_result(
        "stress_udp_concurrent_streams",
        "packets_received",
        received as f64,
        "packets",
    );

    kill_child(&mut frpc).await;
    kill_child(&mut frps).await;
    echo.abort();
    cleanup_config_files(&ports).await;
    Ok(())
}
