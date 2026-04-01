#![allow(clippy::missing_errors_doc)]
#![allow(clippy::must_use_candidate)]

use dashmap::DashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientStatus {
    Connected,
    Idle,
    Disconnecting,
}

#[derive(Debug, Clone)]
pub struct ClientInfo {
    pub run_id: String,
    pub user: String,
    pub version: String,
    pub proxy_count: usize,
    pub status: ClientStatus,
}

pub struct ClientRegistry {
    clients: DashMap<String, ClientInfo>,
}

impl ClientRegistry {
    pub fn new() -> Self {
        Self {
            clients: DashMap::new(),
        }
    }

    pub fn register(&self, info: ClientInfo) {
        self.clients.insert(info.run_id.clone(), info);
    }

    pub fn unregister(&self, run_id: &str) {
        self.clients.remove(run_id);
    }

    pub fn get(&self, run_id: &str) -> Option<ClientInfo> {
        self.clients.get(run_id).map(|r| r.clone())
    }

    pub fn list(&self) -> Vec<ClientInfo> {
        self.clients.iter().map(|r| r.value().clone()).collect()
    }

    pub fn get_proxy_count(&self, run_id: &str) -> Option<usize> {
        self.clients.get(run_id).map(|r| r.proxy_count)
    }

    pub fn count(&self) -> usize {
        self.clients.len()
    }
}

impl Default for ClientRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_client_registry_register() {
        let registry = ClientRegistry::new();
        registry.register(ClientInfo {
            run_id: "run1".into(),
            user: "user1".into(),
            version: "0.1.0".into(),
            proxy_count: 2,
            status: ClientStatus::Connected,
        });
        assert_eq!(registry.count(), 1);
        let info = registry.get("run1").unwrap();
        assert_eq!(info.proxy_count, 2);
    }

    #[test]
    fn test_client_registry_unregister() {
        let registry = ClientRegistry::new();
        registry.register(ClientInfo {
            run_id: "run1".into(),
            user: "user1".into(),
            version: "0.1.0".into(),
            proxy_count: 0,
            status: ClientStatus::Connected,
        });
        registry.unregister("run1");
        assert_eq!(registry.count(), 0);
    }
}
