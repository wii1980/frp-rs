use std::collections::HashMap;
use std::sync::Mutex;

pub struct PortManager {
    /// Maps port → reference count. A port is "in use" while its count > 0.
    used_ports: Mutex<HashMap<u16, usize>>,
    allowed_ranges: Vec<(u16, u16)>,
}

impl PortManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            used_ports: Mutex::new(HashMap::new()),
            allowed_ranges: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_allowed_ranges(ranges: Vec<(u16, u16)>) -> Self {
        Self {
            used_ports: Mutex::new(HashMap::new()),
            allowed_ranges: ranges,
        }
    }

    /// # Errors
    /// Returns error if port is not in allowed ranges.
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
        *used.entry(port).or_insert(0) += 1;
        Ok(())
    }

    pub fn release(&self, port: u16) {
        if let Ok(mut used) = self.used_ports.lock() {
            if let Some(count) = used.get_mut(&port) {
                *count -= 1;
                if *count == 0 {
                    used.remove(&port);
                }
            }
        }
    }

    #[must_use]
    pub fn is_available(&self, port: u16) -> bool {
        self.used_ports
            .lock()
            .map(|used| !used.contains_key(&port))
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
        assert!(pm.acquire(8080).is_ok());
        pm.release(8080);
        assert!(!pm.is_available(8080));
        pm.release(8080);
        assert!(pm.is_available(8080));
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

    #[test]
    fn test_ref_counting() {
        let pm = PortManager::new();
        pm.acquire(7000).unwrap();
        pm.acquire(7000).unwrap();
        assert!(!pm.is_available(7000));
        pm.release(7000);
        assert!(!pm.is_available(7000)); // still held once
        pm.release(7000);
        assert!(pm.is_available(7000)); // fully released
    }
}
