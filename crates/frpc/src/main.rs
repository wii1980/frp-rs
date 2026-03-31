use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "frpc", about = "frp client")]
struct Cli {
    #[arg(short = 'c', long = "config")]
    config_file: Option<String>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    Verify,
    Reload,
    Status,
}

fn main() {
    let cli = Cli::parse();
    tracing_subscriber::fmt::init();

    let config_path = cli.config_file.unwrap_or_else(|| "frpc.toml".into());

    match frp_common::config::load::load_client_config(&config_path) {
        Ok(cfg) => {
            if matches!(cli.command, Some(Commands::Verify)) {
                tracing::info!("config {config_path} is valid");
                return;
            }
            tracing::info!(server = %cfg.common.server_addr, port = cfg.common.server_port, proxies = cfg.proxies.len(), "frpc starting...");
        }
        Err(e) => {
            tracing::error!("failed to load config: {e}");
            std::process::exit(1);
        }
    }
}
