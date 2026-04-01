use clap::{Parser, Subcommand};

use frp_common::config::client::{AuthClientConfig, ClientCommonConfig, ClientConfig};
use frp_common::config::proxy::ProxyConfig;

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
    Tcp(QuickProxyArgs),
    Udp(QuickProxyArgs),
    Http(QuickProxyArgs),
    Https(QuickProxyArgs),
    Stcp(QuickProxyArgs),
    Xtcp(QuickProxyArgs),
    Sudp(QuickProxyArgs),
}

#[derive(Parser)]
struct QuickProxyArgs {
    #[arg(short = 's', long = "server-addr", default_value = "127.0.0.1")]
    server_addr: String,
    #[arg(short = 'p', long = "server-port", default_value = "7000")]
    server_port: u16,
    #[arg(short = 'n', long = "proxy-name")]
    proxy_name: String,
    #[arg(short = 'l', long = "local-ip", default_value = "127.0.0.1")]
    local_ip: String,
    #[arg(short = 'L', long = "local-port")]
    local_port: u16,
    #[arg(short = 'r', long = "remote-port")]
    remote_port: u16,
    #[arg(short = 't', long = "token", default_value = "")]
    token: String,
}

impl QuickProxyArgs {
    fn build_proxy_config(&self, proxy_type: &str) -> ProxyConfig {
        ProxyConfig {
            name: self.proxy_name.clone(),
            r#type: proxy_type.to_string(),
            local_ip: self.local_ip.clone(),
            local_port: i32::from(self.local_port),
            remote_port: i32::from(self.remote_port),
            ..Default::default()
        }
    }

    fn build_client_config(&self, proxy_type: &str) -> ClientConfig {
        let common = ClientCommonConfig {
            server_addr: self.server_addr.clone(),
            server_port: self.server_port,
            auth: AuthClientConfig {
                token: self.token.clone(),
                ..Default::default()
            },
            ..Default::default()
        };

        ClientConfig {
            common,
            proxies: vec![self.build_proxy_config(proxy_type)],
            visitors: Vec::new(),
        }
    }
}

fn is_quick_proxy_command(cmd: &Commands) -> bool {
    matches!(
        cmd,
        Commands::Tcp(_)
            | Commands::Udp(_)
            | Commands::Http(_)
            | Commands::Https(_)
            | Commands::Stcp(_)
            | Commands::Xtcp(_)
            | Commands::Sudp(_)
    )
}

fn get_proxy_type(cmd: &Commands) -> Option<&'static str> {
    match cmd {
        Commands::Tcp(_) => Some("tcp"),
        Commands::Udp(_) => Some("udp"),
        Commands::Http(_) => Some("http"),
        Commands::Https(_) => Some("https"),
        Commands::Stcp(_) => Some("stcp"),
        Commands::Xtcp(_) => Some("xtcp"),
        Commands::Sudp(_) => Some("sudp"),
        _ => None,
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    tracing_subscriber::fmt::init();

    if let Some(command) = &cli.command {
        if is_quick_proxy_command(command) {
            let proxy_type = get_proxy_type(command).unwrap();
            let (Commands::Tcp(args)
            | Commands::Udp(args)
            | Commands::Http(args)
            | Commands::Https(args)
            | Commands::Stcp(args)
            | Commands::Xtcp(args)
            | Commands::Sudp(args)) = command else {
                unreachable!()
            };

            let cfg = args.build_client_config(proxy_type);
            let mut service = frp_client::service::Service::new(cfg);
            if let Err(e) = service.run().await {
                tracing::error!("client error: {e}");
                std::process::exit(1);
            }
            return;
        }
    }

    let config_path = cli.config_file.unwrap_or_else(|| "frpc.toml".into());

    match frp_common::config::load::load_client_config(&config_path) {
        Ok(cfg) => {
            if matches!(cli.command, Some(Commands::Verify)) {
                tracing::info!("config {config_path} is valid");
                return;
            }
            let mut service = frp_client::service::Service::new(cfg);
            if let Err(e) = service.run().await {
                tracing::error!("client error: {e}");
                std::process::exit(1);
            }
        }
        Err(e) => {
            tracing::error!("failed to load config: {e}");
            std::process::exit(1);
        }
    }
}
