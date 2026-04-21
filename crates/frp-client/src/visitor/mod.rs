#![allow(clippy::missing_errors_doc)]
#![allow(clippy::items_after_statements)]

mod stcp;
mod sudp;

pub use stcp::StcpVisitor;
pub use sudp::SudpVisitor;

use frp_common::config::visitor::VisitorConfig;
use crate::xtcp::XtcpVisitor;

pub enum Visitor {
    Stcp(StcpVisitor),
    Sudp(SudpVisitor),
    Xtcp(XtcpVisitor),
}

impl Visitor {
    pub async fn run(&mut self) -> anyhow::Result<()> {
        match self {
            Self::Stcp(v) => v.run_inner().await,
            Self::Sudp(v) => v.run_inner().await,
            Self::Xtcp(v) => v.run_inner().await,
        }
    }

    pub fn close(&mut self) {
        match self {
            Self::Stcp(v) => v.close(),
            Self::Sudp(v) => v.close(),
            Self::Xtcp(v) => v.close(),
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Stcp(v) => v.name(),
            Self::Sudp(v) => v.name(),
            Self::Xtcp(v) => v.name(),
        }
    }

    pub fn set_run_id(&mut self, run_id: String) {
        match self {
            Self::Stcp(v) => v.set_run_id(run_id),
            Self::Sudp(v) => v.set_run_id(run_id),
            Self::Xtcp(v) => v.set_run_id(run_id),
        }
    }
}

pub fn create_visitor(
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
) -> anyhow::Result<Visitor> {
    match config.r#type.to_lowercase().as_str() {
        "stcp" => {
            let visitor = StcpVisitor::new(config, server_addr, server_port, secret_key);
            Ok(Visitor::Stcp(visitor))
        }
        "sudp" => {
            let visitor = SudpVisitor::new(config, server_addr, server_port, secret_key);
            Ok(Visitor::Sudp(visitor))
        }
        "xtcp" => {
            let visitor = XtcpVisitor::new(config, server_addr, server_port, secret_key);
            Ok(Visitor::Xtcp(visitor))
        }
        _ => {
            anyhow::bail!("unknown visitor type: {}", config.r#type)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_stcp_visitor() {
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "stcp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".into(),
            bind_port: 6000,
            secret_key: "secret".into(),
            ..Default::default()
        };

        let visitor = create_visitor(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        assert!(visitor.is_ok());
    }

    #[test]
    fn test_create_sudp_visitor() {
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "sudp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".into(),
            bind_port: 6001,
            secret_key: "secret".into(),
            ..Default::default()
        };

        let visitor = create_visitor(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        assert!(visitor.is_ok());
    }

    #[test]
    fn test_create_unknown_visitor_type() {
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "unknown".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".into(),
            bind_port: 6000,
            secret_key: "secret".into(),
            ..Default::default()
        };

        let result = create_visitor(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        assert!(result.is_err());
    }
}
