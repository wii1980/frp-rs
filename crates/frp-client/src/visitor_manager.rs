use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use frp_common::config::visitor::VisitorConfig;

/// Visitor state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VisitorState {
    /// Visitor is idle.
    Idle,
    /// Visitor is connecting to server.
    Connecting,
    /// Visitor is active and listening.
    Active,
    /// Visitor encountered an error.
    Error(String),
}

/// Visitor instance with state tracking.
pub struct Visitor {
    config: VisitorConfig,
    state: VisitorState,
}

impl Visitor {
    #[must_use]
    pub fn new(config: VisitorConfig) -> Self {
        Self {
            config,
            state: VisitorState::Idle,
        }
    }

    /// Get visitor name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.config.name
    }

    /// Get visitor type.
    #[must_use]
    pub fn visitor_type(&self) -> &str {
        &self.config.r#type
    }

    /// Get visitor config.
    #[must_use]
    pub fn config(&self) -> &VisitorConfig {
        &self.config
    }

    /// Get visitor state.
    #[must_use]
    pub fn state(&self) -> &VisitorState {
        &self.state
    }

    /// Set visitor state.
    pub fn set_state(&mut self, state: VisitorState) {
        self.state = state;
    }
}

/// Manager for client visitors.
pub struct VisitorManager {
    visitors: Arc<RwLock<HashMap<String, Visitor>>>,
}

impl VisitorManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            visitors: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Add a visitor.
    pub async fn add(&self, config: VisitorConfig) {
        let name = config.name.clone();
        let visitor = Visitor::new(config);
        let mut visitors = self.visitors.write().await;
        visitors.insert(name, visitor);
    }

    /// Remove a visitor by name.
    pub async fn remove(&self, name: &str) -> Option<Visitor> {
        let mut visitors = self.visitors.write().await;
        visitors.remove(name)
    }

    /// Get a visitor by name.
    pub async fn get(&self, name: &str) -> Option<Visitor> {
        let visitors = self.visitors.read().await;
        visitors.get(name).cloned()
    }

    /// List all visitors.
    pub async fn list(&self) -> Vec<Visitor> {
        let visitors = self.visitors.read().await;
        visitors.values().cloned().collect()
    }

    /// Get visitor count.
    pub async fn count(&self) -> usize {
        let visitors = self.visitors.read().await;
        visitors.len()
    }

    /// Update visitor state.
    pub async fn update_state(&self, name: &str, state: VisitorState) -> bool {
        let mut visitors = self.visitors.write().await;
        if let Some(visitor) = visitors.get_mut(name) {
            visitor.set_state(state);
            true
        } else {
            false
        }
    }

    /// Get visitors by type.
    pub async fn get_by_type(&self, visitor_type: &str) -> Vec<Visitor> {
        let visitors = self.visitors.read().await;
        visitors
            .values()
            .filter(|v| v.visitor_type() == visitor_type)
            .cloned()
            .collect()
    }
}

impl Default for VisitorManager {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for Visitor {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            state: self.state.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_visitor_manager_add_remove() {
        let manager = VisitorManager::new();
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "stcp".into(),
            server_name: "test_server".into(),
            bind_port: 6000,
            ..Default::default()
        };

        manager.add(config).await;
        assert_eq!(manager.count().await, 1);

        let visitor = manager.get("test_visitor").await.unwrap();
        assert_eq!(visitor.name(), "test_visitor");
        assert_eq!(visitor.visitor_type(), "stcp");

        manager.remove("test_visitor").await;
        assert_eq!(manager.count().await, 0);
    }

    #[tokio::test]
    async fn test_visitor_manager_update_state() {
        let manager = VisitorManager::new();
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "stcp".into(),
            ..Default::default()
        };

        manager.add(config).await;

        assert!(manager
            .update_state("test_visitor", VisitorState::Connecting)
            .await);

        let visitor = manager.get("test_visitor").await.unwrap();
        assert_eq!(*visitor.state(), VisitorState::Connecting);

        assert!(!manager
            .update_state("nonexistent", VisitorState::Active)
            .await);
    }

    #[tokio::test]
    async fn test_visitor_manager_get_by_type() {
        let manager = VisitorManager::new();

        let config1 = VisitorConfig {
            name: "stcp1".into(),
            r#type: "stcp".into(),
            ..Default::default()
        };
        let config2 = VisitorConfig {
            name: "xtcp1".into(),
            r#type: "xtcp".into(),
            ..Default::default()
        };
        let config3 = VisitorConfig {
            name: "stcp2".into(),
            r#type: "stcp".into(),
            ..Default::default()
        };

        manager.add(config1).await;
        manager.add(config2).await;
        manager.add(config3).await;

        let stcp_visitors = manager.get_by_type("stcp").await;
        assert_eq!(stcp_visitors.len(), 2);

        let xtcp_visitors = manager.get_by_type("xtcp").await;
        assert_eq!(xtcp_visitors.len(), 1);
    }
}
