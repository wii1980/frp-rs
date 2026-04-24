use super::common::*;

#[tokio::test]
#[ignore]
async fn bench_perf_tcp_throughput_rust_10mb() -> anyhow::Result<()> {
    let ports = PORTS_PERF_TCP_RUST;
    bench_init("perf_tcp_throughput_rust_10mb");

    let mut server = start_rust_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(&ports, "perf-tcp", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("TCP Throughput: Rust 10MB");
    print_throughput_row("Rust 10MB", &result);
    print_json_throughput("perf_tcp_throughput_rust_10mb", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_tcp_throughput_go_10mb() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_TCP_GO;
    bench_init("perf_tcp_throughput_go_10mb");

    let mut server = start_go_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client(&ports, "perf-tcp", false).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("TCP Throughput: Go 10MB");
    print_throughput_row("Go 10MB", &result);
    print_json_throughput("perf_tcp_throughput_go_10mb", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_tcp_throughput_rust_100mb() -> anyhow::Result<()> {
    let ports = PORTS_PERF_TCP_RUST_100MB;
    bench_init("perf_tcp_throughput_rust_100mb");

    let mut server = start_rust_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client(&ports, "perf-tcp", false, None).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_tcp_throughput(ports.proxy_port, 100 * 1024 * 1024, 65536).await?;

    print_throughput_header("TCP Throughput: Rust 100MB");
    print_throughput_row("Rust 100MB", &result);
    print_json_throughput("perf_tcp_throughput_rust_100mb", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_tcp_throughput_go_100mb() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_TCP_GO;
    bench_init("perf_tcp_throughput_go_100mb");

    let mut server = start_go_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client(&ports, "perf-tcp", false).await?;
    wait_for_proxy_ready(ports.proxy_port, 10).await;

    let result = measure_tcp_throughput(ports.proxy_port, 100 * 1024 * 1024, 65536).await?;

    print_throughput_header("TCP Throughput: Go 100MB");
    print_throughput_row("Go 100MB", &result);
    print_json_throughput("perf_tcp_throughput_go_100mb", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}
