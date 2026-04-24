use super::common::*;

#[tokio::test]
#[ignore]
async fn bench_perf_encryption_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_ENCRYPTION_RUST;
    bench_init("perf_encryption_rust");

    let mut server = start_rust_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client_encryption(&ports, "perf-enc").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("Encryption Throughput: Rust 10MB");
    print_throughput_row("Rust AES-128-CFB 10MB", &result);
    print_json_throughput("perf_encryption_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_encryption_go() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_ENCRYPTION_GO;
    bench_init("perf_encryption_go");

    let mut server = start_go_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client_encryption(&ports, "perf-enc").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("Encryption Throughput: Go 10MB");
    print_throughput_row("Go AES-128-CFB 10MB", &result);
    print_json_throughput("perf_encryption_go", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_compression_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_COMPRESSION_RUST;
    bench_init("perf_compression_rust");

    let mut server = start_rust_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client_compression(&ports, "perf-comp").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("Compression Throughput: Rust 10MB");
    print_throughput_row("Rust Snappy 10MB", &result);
    print_json_throughput("perf_compression_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_compression_go() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_COMPRESSION_GO;
    bench_init("perf_compression_go");

    let mut server = start_go_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client_compression(&ports, "perf-comp").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("Compression Throughput: Go 10MB");
    print_throughput_row("Go Snappy 10MB", &result);
    print_json_throughput("perf_compression_go", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_encrypt_compress_rust() -> anyhow::Result<()> {
    let ports = PORTS_PERF_ENC_COMP_RUST;
    bench_init("perf_encrypt_compress_rust");

    let mut server = start_rust_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_rust_client_encrypt_compress(&ports, "perf-ec").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("Encrypt+Compress Throughput: Rust 10MB");
    print_throughput_row("Rust AES+Snappy 10MB", &result);
    print_json_throughput("perf_encrypt_compress_rust", "rust", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn bench_perf_encrypt_compress_go() -> anyhow::Result<()> {
    if !check_go_binary("frps").await {
        eprintln!("SKIP: Go binaries not available");
        return Ok(());
    }

    let ports = PORTS_PERF_ENC_COMP_GO;
    bench_init("perf_encrypt_compress_go");

    let mut server = start_go_server(&ports, false).await?;
    let _echo = start_throughput_echo_server(ports.echo_port).await?;
    let mut client = start_go_client_encrypt_compress(&ports, "perf-ec").await?;
    wait_for_proxy_ready(ports.proxy_port, 15).await;

    let result = measure_tcp_throughput(ports.proxy_port, 10 * 1024 * 1024, 65536).await?;

    print_throughput_header("Encrypt+Compress Throughput: Go 10MB");
    print_throughput_row("Go AES+Snappy 10MB", &result);
    print_json_throughput("perf_encrypt_compress_go", "go", &result);

    kill_child(&mut client).await;
    kill_child(&mut server).await;
    cleanup_config_files(&ports).await;
    Ok(())
}
