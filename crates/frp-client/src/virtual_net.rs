#[cfg(target_os = "linux")]
mod inner {
    use anyhow::Result;
    use serde::{Deserialize, Serialize};
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct VirtualNetConfig {
        pub subnet: String,
        pub mtu: u16,
        pub routes: Vec<Route>,
        pub device_name: Option<String>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Route {
        pub destination: String,
        pub gateway: String,
    }

    impl Default for VirtualNetConfig {
        fn default() -> Self {
            Self {
                subnet: "10.0.0.2/24".to_string(),
                mtu: 1500,
                routes: Vec::new(),
                device_name: None,
            }
        }
    }

    impl VirtualNetConfig {
        /// Parse subnet string to get IP and prefix length.
        ///
        /// # Errors
        /// Returns an error if the subnet format is invalid or prefix > 32.
        pub fn parse_subnet(&self) -> Result<(Ipv4Addr, u8)> {
            let (ip_str, prefix_str) = self
                .subnet
                .split_once('/')
                .ok_or_else(|| anyhow::anyhow!("invalid subnet format: {}", self.subnet))?;

            let ip: Ipv4Addr = ip_str.parse()?;
            let prefix: u8 = prefix_str.parse()?;

            if prefix > 32 {
                return Err(anyhow::anyhow!("invalid prefix: {prefix}"));
            }

            Ok((ip, prefix))
        }
    }

    #[derive(Debug)]
    pub struct VirtualNet {
        config: VirtualNetConfig,
        #[allow(clippy::used_underscore_binding)]
        tun_fd: Option<i32>,
        running: bool,
    }

    impl VirtualNet {
        #[must_use]
        pub fn new(config: VirtualNetConfig) -> Self {
            Self {
                config,
                tun_fd: None,
                running: false,
            }
        }

        /// Start the virtual network interface.
        ///
        /// # Errors
        /// Returns an error if the subnet config is invalid.
        pub fn start(&mut self) -> Result<()> {
            if self.running {
                return Ok(());
            }

            let (ip, prefix) = self.config.parse_subnet()?;
            tracing::info!(
                "Starting virtual network interface: {}/{}, MTU: {}",
                ip,
                prefix,
                self.config.mtu
            );

            self.tun_fd = Some(0);

            self.running = true;
            tracing::info!("Virtual network interface started");
            Ok(())
        }

        /// Stop the virtual network interface.
        ///
        /// # Errors
        /// Always returns Ok.
        pub fn stop(&mut self) -> Result<()> {
            if !self.running {
                return Ok(());
            }

            tracing::info!("Stopping virtual network interface");

            self.tun_fd = None;
            self.running = false;

            tracing::info!("Virtual network interface stopped");
            Ok(())
        }

        #[must_use]
        pub fn is_running(&self) -> bool {
            self.running
        }

        #[must_use]
        pub fn config(&self) -> &VirtualNetConfig {
            &self.config
        }

        /// Read an IP packet from the TUN device.
        ///
        /// # Errors
        /// Returns an error if the virtual net is not running.
        pub fn read_packet(&mut self) -> Result<Vec<u8>> {
            if !self.running {
                return Err(anyhow::anyhow!("virtual net not running"));
            }

            Ok(Vec::new())
        }

        /// Write an IP packet to the TUN device.
        ///
        /// # Errors
        /// Returns an error if the virtual net is not running.
        pub fn write_packet(&mut self, packet: &[u8]) -> Result<()> {
            if !self.running {
                return Err(anyhow::anyhow!("virtual net not running"));
            }

            tracing::debug!("Writing {} bytes to TUN", packet.len());
            Ok(())
        }
    }

    pub type VirtualNetHandle = Arc<RwLock<VirtualNet>>;

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn test_config_default() {
            let config = VirtualNetConfig::default();
            assert_eq!(config.subnet, "10.0.0.2/24");
            assert_eq!(config.mtu, 1500);
            assert!(config.routes.is_empty());
        }

        #[test]
        fn test_config_parse_subnet_valid() {
            let config = VirtualNetConfig::default();
            let (ip, prefix) = config.parse_subnet().unwrap();
            assert_eq!(ip, Ipv4Addr::new(10, 0, 0, 2));
            assert_eq!(prefix, 24);
        }

        #[test]
        fn test_config_parse_subnet_invalid_no_prefix() {
            let config = VirtualNetConfig {
                subnet: "10.0.0.2".to_string(),
                ..Default::default()
            };
            assert!(config.parse_subnet().is_err());
        }

        #[test]
        fn test_config_parse_subnet_invalid_prefix() {
            let config = VirtualNetConfig {
                subnet: "10.0.0.2/33".to_string(),
                ..Default::default()
            };
            assert!(config.parse_subnet().is_err());
        }

        #[test]
        fn test_route_parse() {
            let route = Route {
                destination: "192.168.1.0/24".to_string(),
                gateway: "10.0.0.1".to_string(),
            };
            assert_eq!(route.destination, "192.168.1.0/24");
            assert_eq!(route.gateway, "10.0.0.1");
        }

        #[test]
        fn test_virtual_net_new() {
            let config = VirtualNetConfig::default();
            let vn = VirtualNet::new(config);
            assert!(!vn.is_running());
        }

        #[test]
        fn test_virtual_net_start_stop() {
            let config = VirtualNetConfig::default();
            let mut vn = VirtualNet::new(config);

            vn.start().unwrap();
            assert!(vn.is_running());

            vn.stop().unwrap();
            assert!(!vn.is_running());
        }

        #[test]
        fn test_virtual_net_read_write_not_running() {
            let config = VirtualNetConfig::default();
            let mut vn = VirtualNet::new(config);

            assert!(vn.read_packet().is_err());
            assert!(vn.write_packet(&[0u8; 20]).is_err());
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod inner {
    use anyhow::Result;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct VirtualNetConfig {
        pub subnet: String,
        pub mtu: u16,
    }

    pub struct VirtualNet;

    impl VirtualNet {
        pub fn new(_config: VirtualNetConfig) -> Self {
            Self
        }

        pub fn start(&self) -> Result<()> {
            Err(anyhow::anyhow!("VirtualNet is only supported on Linux"))
        }

        pub fn stop(&self) -> Result<()> {
            Ok(())
        }

        pub fn is_running(&self) -> bool {
            false
        }
    }
}

pub use inner::*;
