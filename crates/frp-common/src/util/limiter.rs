use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct BandwidthLimiter {
    bytes_per_second: u64,
    available_tokens: Arc<AtomicU64>,
    last_refill_time: Arc<RwLock<i64>>,
    max_tokens: u64,
}

impl BandwidthLimiter {
    #[must_use]
    pub fn new(bytes_per_second: u64) -> Self {
        Self {
            bytes_per_second,
            available_tokens: Arc::new(AtomicU64::new(bytes_per_second)),
            last_refill_time: Arc::new(RwLock::new(chrono::Utc::now().timestamp())),
            max_tokens: bytes_per_second,
        }
    }

    fn refill_tokens(&self) {
        let now = chrono::Utc::now().timestamp();
        let last_time = {
            let last = self.last_refill_time.blocking_read();
            *last
        };

        let elapsed = now.saturating_sub(last_time);
        if elapsed > 0 {
            let new_tokens = u64::try_from(elapsed).unwrap_or(u64::MAX) * self.bytes_per_second;
            let current = self.available_tokens.load(Ordering::Relaxed);
            let new_available = std::cmp::min(current.saturating_add(new_tokens), self.max_tokens);
            self.available_tokens
                .store(new_available, Ordering::Relaxed);
        }
    }

    #[must_use]
    pub fn check_and_consume(&self, bytes: u64) -> bool {
        self.refill_tokens();

        let current = self.available_tokens.load(Ordering::Relaxed);
        if current >= bytes {
            self.available_tokens
                .store(current.saturating_sub(bytes), Ordering::Relaxed);
            return true;
        }
        false
    }

    #[must_use]
    pub fn bytes_per_second(&self) -> u64 {
        self.bytes_per_second
    }

    pub fn reset(&self) {
        self.available_tokens
            .store(self.max_tokens, Ordering::Relaxed);
    }
}

impl Clone for BandwidthLimiter {
    fn clone(&self) -> Self {
        Self {
            bytes_per_second: self.bytes_per_second,
            available_tokens: Arc::clone(&self.available_tokens),
            last_refill_time: Arc::clone(&self.last_refill_time),
            max_tokens: self.max_tokens,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bandwidth_limiter_allows_request() {
        let limiter = BandwidthLimiter::new(1000);
        assert!(limiter.check_and_consume(500));
    }

    #[test]
    fn test_bandwidth_limiter_blocks_excess() {
        let limiter = BandwidthLimiter::new(1000);
        assert!(limiter.check_and_consume(1000));
        assert!(!limiter.check_and_consume(1));
    }

    #[test]
    fn test_bandwidth_limiter_clone() {
        let limiter = BandwidthLimiter::new(1000);
        let cloned = limiter.clone();
        assert!(cloned.check_and_consume(500));
    }

    #[test]
    fn test_bandwidth_limiter_reset() {
        let limiter = BandwidthLimiter::new(1000);
        assert!(limiter.check_and_consume(1000));
        assert!(!limiter.check_and_consume(1));
        limiter.reset();
        assert!(limiter.check_and_consume(1000));
    }
}
