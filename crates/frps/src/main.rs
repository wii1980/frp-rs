use clap::Parser;

#[derive(Parser)]
#[command(name = "frps", about = "frp server")]
struct Cli {
    #[arg(short = 'c', long = "config")]
    config_file: Option<String>,

    #[arg(long = "verify")]
    verify: bool,
}

fn main() -> anyhow::Result<()> {
    let _cli = Cli::parse();
    tracing_subscriber::fmt::init();
    tracing::info!("frps starting...");
    Ok(())
}
