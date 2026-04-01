#![allow(clippy::missing_errors_doc)]
#![allow(clippy::must_use_candidate)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct TcpProxyMember {
    pub name: String,
    pub local_ip: String,
    pub local_port: i32,
    pub remote_port: i32,
    pub connection_count: AtomicUsize,
}

pub struct TcpGroupController {
    groups: HashMap<String, Vec<TcpProxyMember>>,
    round_robin: HashMap<String, AtomicUsize>,
}

impl TcpGroupController {
    pub fn new() -> Self {
        Self {
            groups: HashMap::new(),
            round_robin: HashMap::new(),
        }
    }

    pub fn add_group(&mut self, name: String, members: Vec<TcpProxyMember>) {
        self.groups.insert(name.clone(), members);
        self.round_robin.insert(name, AtomicUsize::new(0));
    }

    pub fn remove_group(&mut self, name: &str) {
        self.groups.remove(name);
        self.round_robin.remove(name);
    }

    pub fn select_proxy(&self, group_name: &str) -> Option<&TcpProxyMember> {
        let members = self.groups.get(group_name)?;
        if members.is_empty() {
            return None;
        }
        let counter = self.round_robin.get(group_name)?;
        let idx = counter.fetch_add(1, Ordering::Relaxed) % members.len();
        members.get(idx)
    }

    pub fn group_count(&self) -> usize {
        self.groups.len()
    }
}

impl Default for TcpGroupController {
    fn default() -> Self {
        Self::new()
    }
}

pub struct HttpProxyMember {
    pub name: String,
    pub local_ip: String,
    pub local_port: i32,
    pub domains: Vec<String>,
}

pub struct HttpGroupController {
    groups: HashMap<String, Vec<HttpProxyMember>>,
    domain_routes: HashMap<String, String>,
}

impl HttpGroupController {
    pub fn new() -> Self {
        Self {
            groups: HashMap::new(),
            domain_routes: HashMap::new(),
        }
    }

    pub fn add_group(&mut self, name: String, members: Vec<HttpProxyMember>) {
        for member in &members {
            for domain in &member.domains {
                self.domain_routes.insert(domain.clone(), name.clone());
            }
        }
        self.groups.insert(name, members);
    }

    pub fn remove_group(&mut self, name: &str) {
        self.groups.remove(name);
        self.domain_routes.retain(|_, v| v != name);
    }

    pub fn select_proxy(&self, group_name: &str) -> Option<&HttpProxyMember> {
        let members = self.groups.get(group_name)?;
        members.first()
    }

    pub fn route_by_domain(&self, domain: &str) -> Option<&str> {
        self.domain_routes.get(domain).map(String::as_str)
    }

    pub fn group_count(&self) -> usize {
        self.groups.len()
    }
}

impl Default for HttpGroupController {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tcp_group_controller() {
        let mut controller = TcpGroupController::new();
        controller.add_group(
            "group1".into(),
            vec![TcpProxyMember {
                name: "p1".into(),
                local_ip: "127.0.0.1".into(),
                local_port: 8001,
                remote_port: 9001,
                connection_count: AtomicUsize::new(0),
            }],
        );
        assert_eq!(controller.group_count(), 1);
        let member = controller.select_proxy("group1").unwrap();
        assert_eq!(member.name, "p1");
    }

    #[test]
    fn test_http_group_controller() {
        let mut controller = HttpGroupController::new();
        controller.add_group(
            "web".into(),
            vec![HttpProxyMember {
                name: "web1".into(),
                local_ip: "127.0.0.1".into(),
                local_port: 8080,
                domains: vec!["example.com".into()],
            }],
        );
        assert_eq!(controller.route_by_domain("example.com"), Some("web"));
    }
}
