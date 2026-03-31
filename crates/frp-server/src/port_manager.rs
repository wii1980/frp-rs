use std::collections::HashSet;
use std::sync::Mutex;

pub struct PortManager {
    used_ports: Mutex<HashSet<u16>>,
    allowed_ranges: Vec<(u16, u16)>,
}

impl PortManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            used_ports: Mutex::new(HashSet::new()),
            allowed_ranges: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_allowed_ranges(ranges: Vec<(u16, u16)>) -> Self {
        Self {
            used_ports: Mutex::new(HashSet::new()),
            allowed_ranges: ranges,
        }
    }

    /// # Errors
    /// Returns error if port is not in allowed ranges or already in use.
    pub fn acquire(&self, port: u16) -> Result<(), String> {
        if !self.allowed_ranges.is_empty() {
            let allowed = self
                .allowed_ranges
                .iter()
                .any(|&(s, e)| port >= s && port <= e);
            if !allowed {
                return Err(format!("port {port} is not in allowed ranges"));
            }
        }

        let mut used = self.used_ports.lock().map_err(|e| e.to_string())?;
        if used.contains(&port) {
            return Err(format!("port {port} is already in use"));
        }
        used.insert(port);
        Ok(())
    }

    pub fn release(&self, port: u16) {
        if let Ok(mut used) = self.used_ports.lock() {
            used.remove(&port);
        }
    }

    #[must_use]
    pub fn is_available(&self, port: u16) -> bool {
        self.used_ports
            .lock()
            .map(|used| !used.contains(&port))
            .unwrap_or(false)
    }
}

impl Default for PortManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_acquire_and_release() {
        let pm = PortManager::new();
        assert!(pm.acquire(8080).is_ok());
        assert!(pm.acquire(8080).is_err());
        pm.release(8080);
        assert!(pm.acquire(8080).is_ok());
    }

    #[test]
    fn test_allowed_ranges() {
        let pm = PortManager::with_allowed_ranges(vec![(1000, 2000), (3000, 4000)]);
        assert!(pm.acquire(1500).is_ok());
        assert!(pm.acquire(2500).is_err());
        assert!(pm.acquire(3500).is_ok());
    }

    #[test]
    fn test_is_available() {
        let pm = PortManager::new();
        assert!(pm.is_available(9000));
        pm.acquire(9000).unwrap();
        assert!(!pm.is_available(9000));
    }
}
