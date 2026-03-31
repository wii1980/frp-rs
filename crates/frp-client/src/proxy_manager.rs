use frp_common::config::proxy::ProxyConfig;
use std::collections::HashMap;

pub struct ProxyManager {
    proxies: HashMap<String, ProxyConfig>,
}

impl ProxyManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            proxies: HashMap::new(),
        }
    }

    pub fn add(&mut self, proxy: ProxyConfig) {
        self.proxies.insert(proxy.name.clone(), proxy);
    }

    pub fn del(&mut self, name: &str) {
        self.proxies.remove(name);
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<&ProxyConfig> {
        self.proxies.get(name)
    }

    #[must_use]
    pub fn list(&self) -> Vec<&ProxyConfig> {
        self.proxies.values().collect()
    }

    #[must_use]
    pub fn count(&self) -> usize {
        self.proxies.len()
    }
}

impl Default for ProxyManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_proxy_manager_add_del() {
        let mut pm = ProxyManager::new();
        pm.add(ProxyConfig {
            name: "ssh".into(),
            r#type: "tcp".into(),
            remote_port: 6000,
            ..Default::default()
        });
        pm.add(ProxyConfig {
            name: "web".into(),
            r#type: "http".into(),
            ..Default::default()
        });
        assert_eq!(pm.count(), 2);
        assert!(pm.get("ssh").is_some());
        pm.del("ssh");
        assert_eq!(pm.count(), 1);
        assert!(pm.get("ssh").is_none());
    }
}
