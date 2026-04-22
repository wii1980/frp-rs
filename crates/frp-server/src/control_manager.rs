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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::Control;
    use frp_common::msg;

    fn make_login(run_id: &str) -> msg::Login {
        msg::Login {
            run_id: Some(run_id.into()),
            user: Some("test_user".into()),
            client_id: Some("test_client".into()),
            ..Default::default()
        }
    }

    #[test]
    fn test_control_manager_new() {
        let mgr = ControlManager::new();
        assert_eq!(mgr.count(), 0);
    }

    #[test]
    fn test_control_manager_add_and_get() {
        let mgr = ControlManager::new();
        let login = make_login("run-001");
        let control = Control::new_for_tests(login);

        mgr.add(control);
        assert_eq!(mgr.count(), 1);
        assert!(mgr.get("run-001").is_some());
    }

    #[test]
    fn test_control_manager_get_missing() {
        let mgr = ControlManager::new();
        assert!(mgr.get("nonexistent").is_none());
    }

    #[test]
    fn test_control_manager_del() {
        let mgr = ControlManager::new();
        mgr.add(Control::new_for_tests(make_login("run-001")));
        mgr.add(Control::new_for_tests(make_login("run-002")));
        assert_eq!(mgr.count(), 2);

        mgr.del("run-001");
        assert_eq!(mgr.count(), 1);
        assert!(mgr.get("run-001").is_none());
        assert!(mgr.get("run-002").is_some());
    }

    #[test]
    fn test_control_manager_del_missing() {
        let mgr = ControlManager::new();
        mgr.del("nonexistent");
        assert_eq!(mgr.count(), 0);
    }

    #[test]
    fn test_control_manager_get_all() {
        let mgr = ControlManager::new();
        mgr.add(Control::new_for_tests(make_login("run-001")));
        mgr.add(Control::new_for_tests(make_login("run-002")));
        mgr.add(Control::new_for_tests(make_login("run-003")));

        let all = mgr.get_all();
        assert_eq!(all.len(), 3);
    }

    #[test]
    fn test_control_manager_overwrite() {
        let mgr = ControlManager::new();
        mgr.add(Control::new_for_tests(make_login("run-001")));
        mgr.add(Control::new_for_tests(make_login("run-001")));
        assert_eq!(mgr.count(), 1);
    }
}
