//! Thread-local buffer pool for reducing allocation overhead.
//!
//! This module provides a simple thread-local pool of reusable byte buffers
//! to reduce allocation frequency in high-throughput scenarios.

use std::cell::RefCell;

/// Thread-local buffer pool for byte vectors.
#[derive(Debug)]
pub struct BufferPool {
    /// Pool of buffers keyed by capacity (rounded to nearest power of two).
    buffers: RefCell<Vec<Vec<u8>>>,
    /// Maximum number of buffers to keep in the pool.
    max_pool_size: usize,
}

impl BufferPool {
    #[must_use]
    pub fn new(max_pool_size: usize) -> Self {
        Self {
            buffers: RefCell::new(Vec::with_capacity(max_pool_size)),
            max_pool_size,
        }
    }

    /// Get a buffer with at least the requested capacity.
    /// Returns a buffer from the pool if available, or allocates a new one.
    pub fn get(&self, min_capacity: usize) -> Vec<u8> {
        let mut buffers = self.buffers.borrow_mut();

        // Try to find a suitable buffer in the pool
        for i in 0..buffers.len() {
            if buffers[i].capacity() >= min_capacity {
                let mut buffer = buffers.swap_remove(i);
                buffer.clear();
                return buffer;
            }
        }

        // No suitable buffer found, allocate new one
        Vec::with_capacity(min_capacity)
    }

    /// Return a buffer to the pool for reuse.
    /// The buffer is only kept if the pool hasn't reached its maximum size.
    pub fn put(&self, mut buffer: Vec<u8>) {
        let mut buffers = self.buffers.borrow_mut();

        if buffers.len() < self.max_pool_size {
            buffer.clear();
            buffers.push(buffer);
        }
        // Otherwise buffer is dropped (freed)
    }

    /// Get a buffer with exact capacity (rounded to next power of two).
    /// This is useful for standard buffer sizes like 64KB, 256KB, etc.
    pub fn get_sized(&self, size: usize) -> Vec<u8> {
        // Round up to next power of two for better pool reuse
        let capacity = size.next_power_of_two();
        self.get(capacity)
    }
}

// Keep up to 8 buffers per thread
thread_local! {
    static GLOBAL_BUFFER_POOL: BufferPool = BufferPool::new(8);
}

#[must_use]
pub fn get_buffer(min_capacity: usize) -> Vec<u8> {
    GLOBAL_BUFFER_POOL.with(|pool| pool.get(min_capacity))
}

#[must_use]
pub fn get_sized_buffer(size: usize) -> Vec<u8> {
    GLOBAL_BUFFER_POOL.with(|pool| pool.get_sized(size))
}

/// Return a buffer to the global thread-local pool.
pub fn return_buffer(buffer: Vec<u8>) {
    GLOBAL_BUFFER_POOL.with(|pool| pool.put(buffer));
}

/// Scoped buffer usage: automatically returns buffer to pool when dropped.
pub struct ScopedBuffer {
    buffer: Vec<u8>,
}

impl ScopedBuffer {
    #[must_use]
    pub fn new(min_capacity: usize) -> Self {
        Self {
            buffer: get_buffer(min_capacity),
        }
    }

    #[must_use]
    pub fn into_inner(mut self) -> Vec<u8> {
        std::mem::take(&mut self.buffer)
    }
}

impl AsRef<Vec<u8>> for ScopedBuffer {
    fn as_ref(&self) -> &Vec<u8> {
        &self.buffer
    }
}

impl AsMut<Vec<u8>> for ScopedBuffer {
    fn as_mut(&mut self) -> &mut Vec<u8> {
        &mut self.buffer
    }
}

impl Drop for ScopedBuffer {
    fn drop(&mut self) {
        if !self.buffer.is_empty() {
            return_buffer(std::mem::take(&mut self.buffer));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_buffer_pool_basic() {
        let pool = BufferPool::new(2);

        // Get a buffer
        let buf1 = pool.get(1024);
        assert!(buf1.capacity() >= 1024);
        assert!(buf1.is_empty());

        // Return it
        pool.put(buf1);

        // Get it back
        let buf2 = pool.get(1024);
        assert!(buf2.capacity() >= 1024);
    }

    #[test]
    fn test_buffer_pool_size_limit() {
        let pool = BufferPool::new(1);

        let buf1 = pool.get(1024);
        let buf2 = pool.get(2048);

        // Pool can only hold 1 buffer
        pool.put(buf1);
        pool.put(buf2); // This one should be dropped

        // Should get a new buffer, not the 2048 one
        let buf3 = pool.get(1024);
        assert!(buf3.capacity() >= 1024);
    }

    #[test]
    fn test_scoped_buffer() {
        let buffer = {
            let mut scoped = ScopedBuffer::new(1024);
            scoped.as_mut().extend_from_slice(b"test");
            scoped.into_inner()
        };

        // Buffer was extracted, not returned to pool
        assert_eq!(buffer, b"test");
    }
}
