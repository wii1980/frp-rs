//! Thread-local buffer pool for reducing allocation overhead.
//!
//! Uses power-of-two bucket partitioning for O(1) lookups instead of linear
//! scans.  Each bucket holds buffers whose capacity (when inserted) fell into
//! that power-of-two range.  Bucket index = floor(log2(capacity)).

use std::cell::RefCell;

/// Number of power-of-two buckets (covers up to 2^31 = 2 GB).
const NUM_BUCKETS: usize = 32;

/// Thread-local buffer pool for byte vectors.
#[derive(Debug)]
pub struct BufferPool {
    /// Bucketed pool: `buckets[b]` holds buffers with capacity ≈ 2^b.
    buckets: RefCell<[Vec<Vec<u8>>; NUM_BUCKETS]>,
    /// Bitset of non-empty buckets. Bucket `b` is non-empty iff bit `b` is set.
    /// Eltminates O(bucket-count) scanning in `get()` when many buckets are empty.
    non_empty_mask: RefCell<u32>,
    /// Maximum number of buffers to keep across all buckets.
    max_pool_size: usize,
    /// Current total across all buckets (cached to avoid O(N) sum).
    total_count: RefCell<usize>,
}

fn bucket_index(capacity: usize) -> usize {
    let bits = usize::BITS - capacity.leading_zeros();
    // Round down to bucket: if capacity is a power of two, shift by 1 to get
    // the same bin for same-sized buffers.  E.g. 1024 -> bucket 10 (not 9).
    // `leading_zeros` on 0 is usize::BITS → saturate at NUM_BUCKETS - 1.
    #[allow(clippy::cast_possible_truncation)]
    {
        bits.saturating_sub(1).min(NUM_BUCKETS.saturating_sub(1) as u32) as usize
    }
}

impl BufferPool {
    #[must_use]
    pub fn new(max_pool_size: usize) -> Self {
        Self {
            buckets: RefCell::new(std::array::from_fn(|_| Vec::new())),
            non_empty_mask: RefCell::new(0),
            max_pool_size,
            total_count: RefCell::new(0),
        }
    }

    /// Get a buffer with at least the requested capacity.
    /// Returns a buffer from the pool if available, or allocates a new one.
    pub fn get(&self, min_capacity: usize) -> Vec<u8> {
        let mut buckets = self.buckets.borrow_mut();
        let mut mask = self.non_empty_mask.borrow_mut();
        let idx = bucket_index(min_capacity);

        let candidate_mask = *mask >> idx;
        if candidate_mask != 0 {
            let bucket = idx + (candidate_mask.trailing_zeros() as usize);
            if let Some(buffer) = buckets[bucket].pop() {
                *self.total_count.borrow_mut() -= 1;
                if buckets[bucket].is_empty() {
                    *mask &= !(1 << bucket);
                }
                return buffer;
            }
        }

        drop(buckets);
        drop(mask);
        Vec::with_capacity(min_capacity)
    }

    /// Return a buffer to the pool for reuse.
    /// The buffer is only kept if the pool hasn't reached its maximum size.
    pub fn put(&self, buffer: Vec<u8>) {
        let mut total = self.total_count.borrow_mut();
        if *total >= self.max_pool_size {
            return;
        }

        let idx = bucket_index(buffer.capacity());
        let mut buckets = self.buckets.borrow_mut();
        let was_empty = buckets[idx].is_empty();
        buckets[idx].push(buffer);
        *total += 1;
        if was_empty {
            *self.non_empty_mask.borrow_mut() |= 1 << idx;
        }
    }

    /// Get a buffer with exact capacity (rounded to next power of two).
    /// This is useful for standard buffer sizes like 64KB, 256KB, etc.
    pub fn get_sized(&self, size: usize) -> Vec<u8> {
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
