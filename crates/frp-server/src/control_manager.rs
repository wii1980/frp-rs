use crate::control::Control;
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct ControlManager {
    controls: DashMap<String, Arc<RwLock<Control>>>,
}

impl ControlManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            controls: DashMap::new(),
        }
    }

    pub fn add(&self, control: Control) {
        let run_id = control.run_id.clone();
        self.controls.insert(run_id, Arc::new(RwLock::new(control)));
    }

    #[must_use]
    pub fn get(&self, run_id: &str) -> Option<Arc<RwLock<Control>>> {
        self.controls.get(run_id).map(|r| r.value().clone())
    }

    pub fn del(&self, run_id: &str) {
        self.controls.remove(run_id);
    }

    #[must_use]
    pub fn count(&self) -> usize {
        self.controls.len()
    }

    #[must_use]
    pub fn get_all(&self) -> Vec<Arc<RwLock<Control>>> {
        self.controls.iter().map(|r| r.value().clone()).collect()
    }
}

impl Default for ControlManager {
    fn default() -> Self {
        Self::new()
    }
}
