#![allow(clippy::missing_errors_doc)]
#![allow(clippy::semicolon_if_nothing_returned)]

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use frp_common::config::visitor::VisitorConfig;
use crate::visitor;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VisitorState {
    Idle,
    Connecting,
    Active,
    Error(String),
}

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

    #[must_use]
    pub fn name(&self) -> &str {
        &self.config.name
    }

    #[must_use]
    pub fn visitor_type(&self) -> &str {
        &self.config.r#type
    }

    #[must_use]
    pub fn config(&self) -> &VisitorConfig {
        &self.config
    }

    #[must_use]
    pub fn state(&self) -> &VisitorState {
        &self.state
    }

    pub fn set_state(&mut self, state: VisitorState) {
        self.state = state;
    }
}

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

    pub fn add(&self, config: VisitorConfig) {
        let name = config.name.clone();
        let visitor = Visitor::new(config);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let mut visitors = self.visitors.write().await;
                visitors.insert(name, visitor);
            })
        });
    }

    pub async fn add_async(&self, config: VisitorConfig) {
        let name = config.name.clone();
        let visitor = Visitor::new(config);
        let mut visitors = self.visitors.write().await;
        visitors.insert(name, visitor);
    }

    pub async fn remove(&self, name: &str) -> Option<Visitor> {
        let mut visitors = self.visitors.write().await;
        visitors.remove(name)
    }

    pub async fn get(&self, name: &str) -> Option<Visitor> {
        let visitors = self.visitors.read().await;
        visitors.get(name).cloned()
    }

    pub async fn list(&self) -> Vec<Visitor> {
        let visitors = self.visitors.read().await;
        visitors.values().cloned().collect()
    }

    #[must_use]
    pub fn visitor_count(&self) -> usize {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                self.visitors.read().await.len()
            })
        })
    }

    pub async fn count(&self) -> usize {
        let visitors = self.visitors.read().await;
        visitors.len()
    }

    pub async fn update_state(&self, name: &str, state: VisitorState) -> bool {
        let mut visitors = self.visitors.write().await;
        if let Some(visitor) = visitors.get_mut(name) {
            visitor.set_state(state);
            true
        } else {
            false
        }
    }

    pub async fn get_by_type(&self, visitor_type: &str) -> Vec<Visitor> {
        let visitors = self.visitors.read().await;
        visitors
            .values()
            .filter(|v| v.visitor_type() == visitor_type)
            .cloned()
            .collect()
    }

    pub async fn start_visitor(
        &self,
        config: VisitorConfig,
        server_addr: String,
        server_port: u16,
        secret_key: String,
        run_id: Option<String>,
    ) -> anyhow::Result<()> {
        let name = config.name.clone();
        let config_clone = config.clone();
        let mut visitor = visitor::create_visitor(config, server_addr, server_port, secret_key)?;

        if let Some(id) = run_id {
            visitor.set_run_id(id);
        }

        {
            let mut visitors = self.visitors.write().await;
            let v = Visitor::new(
                visitors
                    .get(&name)
                    .map_or_else(|| config_clone, |v| v.config().clone()),
            );
            visitors.insert(name.clone(), v);
        }

        let visitors = self.visitors.clone();
        let name_clone = name.clone();
        tokio::spawn(async move {
            #[allow(clippy::large_futures)]
            let result = visitor.run().await;
            match result {
                Ok(()) => {
                    tracing::info!(name = %name_clone, "visitor stopped normally");
                }
                Err(e) => {
                    tracing::error!(name = %name_clone, error = %e, "visitor error");
                }
            }
            let mut visitors = visitors.write().await;
            if let Some(v) = visitors.get_mut(&name_clone) {
                v.set_state(VisitorState::Idle);
            }
        });

        {
            let mut visitors = self.visitors.write().await;
            if let Some(v) = visitors.get_mut(&name) {
                v.set_state(VisitorState::Active);
            }
        }

        tracing::info!(name = %name, "visitor started");
        Ok(())
    }

    pub async fn stop_visitor(&self, name: &str) -> anyhow::Result<()> {
        let visitors = self.visitors.read().await;
        let _visitor = visitors.get(name).ok_or_else(|| {
            anyhow::anyhow!("visitor not found: {name}")
        })?;

        tracing::info!(name = %name, "stopping visitor");
        Ok(())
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

        manager.add_async(config).await;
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

        manager.add_async(config).await;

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

        manager.add_async(config1).await;
        manager.add_async(config2).await;
        manager.add_async(config3).await;

        let stcp_visitors = manager.get_by_type("stcp").await;
        assert_eq!(stcp_visitors.len(), 2);

        let xtcp_visitors = manager.get_by_type("xtcp").await;
        assert_eq!(xtcp_visitors.len(), 1);
    }
}