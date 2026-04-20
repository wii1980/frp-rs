#[cfg(test)]
mod tests {
    use frp_common::util::limiter::BandwidthLimiter;

    #[test]
    fn test_bandwidth_limiter_integration() {
        let limiter = BandwidthLimiter::new(100_000);
        
        assert!(limiter.check_and_consume(1000));
        
        assert!(limiter.check_and_consume(99_000));
        
        assert!(!limiter.check_and_consume(1));
    }

    #[test]
    fn test_limiter_reset_after_limit() {
        let limiter = BandwidthLimiter::new(1000);
        
        assert!(limiter.check_and_consume(1000));
        assert!(!limiter.check_and_consume(1));
        
        limiter.reset();
        assert!(limiter.check_and_consume(500));
    }

    #[tokio::test]
    async fn test_concurrent_limiter_access() {
        use std::sync::Arc;
        use std::thread;
        
        let limiter = Arc::new(BandwidthLimiter::new(10_000));
        let mut handles = vec![];
        
        for _ in 0..5 {
            let lim = Arc::clone(&limiter);
            let handle = thread::spawn(move || {
                for _ in 0..100 {
                    let _ = lim.check_and_consume(100);
                }
            });
            handles.push(handle);
        }
        
        for handle in handles {
            handle.join().unwrap();
        }
    }
}
