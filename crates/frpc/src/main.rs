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

fn main() -> anyhow::Result<()> {
    let _cli = Cli::parse();
    tracing_subscriber::fmt::init();
    tracing::info!("frpc starting...");
    Ok(())
}
