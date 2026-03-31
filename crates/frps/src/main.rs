use clap::Parser;

#[derive(Parser)]
#[command(name = "frps", about = "frp server")]
struct Cli {
    #[arg(short = 'c', long = "config")]
    config_file: Option<String>,

    #[arg(long = "verify")]
    verify: bool,

    #[arg(long = "show")]
    show: bool,
}

fn main() {
    let cli = Cli::parse();
    tracing_subscriber::fmt::init();

    let config_path = cli.config_file.unwrap_or_else(|| "frps.toml".into());

    match frp_common::config::load::load_server_config(&config_path) {
        Ok(cfg) => {
            if cli.verify {
                tracing::info!("config {config_path} is valid");
                return;
            }
            if cli.show {
                println!("{cfg:#?}");
                return;
            }
            tracing::info!(bind = %cfg.bind_addr, port = cfg.bind_port, "frps starting...");
        }
        Err(e) => {
            tracing::error!("failed to load config: {e}");
            std::process::exit(1);
        }
    }
}
