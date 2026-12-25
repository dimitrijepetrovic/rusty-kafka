//! Reuse of large read buffers.
//!
//! Consumers that are catching up need megabytes per fetch. Memory fresh from the
//! kernel costs a page fault per 4 KiB, more than reading cached data into it,
//! and whether malloc keeps freed blocks of this size depends on what the process
//! allocated before. Keeping some here makes fetch speed predictable.

use std::sync::{Mutex, PoisonError};

use bytes::Bytes;

/// Below this, malloc does well.
const MIN_POOLED: usize = 64 * 1024;

pub struct Pool {
    free: Mutex<Free>,
    max_idle: usize,
}

struct Free {
    buffers: Vec<Vec<u8>>,
    bytes: usize,
}

/// Goes back to its pool when the last `Bytes` that refers to it is dropped.
struct Buffer {
    data: Vec<u8>,
    len: usize,
    pool: &'static Pool,
}

impl Pool {
    /// Keeps at most `max_idle` bytes in unused buffers.
    pub const fn new(max_idle: usize) -> Self {
        Self { free: Mutex::new(Free { buffers: Vec::new(), bytes: 0 }), max_idle }
    }

    /// `len` bytes written by `fill`, which must overwrite all of them: they may
    /// hold data from an earlier use.
    pub fn filled<E>(
        &'static self,
        len: usize,
        fill: impl FnOnce(&mut [u8]) -> Result<(), E>,
    ) -> Result<Bytes, E> {
        if len < MIN_POOLED {
            let mut data = vec![0; len];
            fill(&mut data)?;
            return Ok(data.into());
        }
        let mut buffer = Buffer { data: self.take(len.next_power_of_two()), len, pool: self };
        fill(&mut buffer.data[..len])?;
        Ok(Bytes::from_owner(buffer))
    }

    fn take(&self, size: usize) -> Vec<u8> {
        {
            let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
            // The most recently used one is the likeliest to be in the CPU cache.
            if let Some(i) = free.buffers.iter().rposition(|b| b.len() == size) {
                free.bytes -= size;
                return free.buffers.remove(i);
            }
        }
        vec![0; size]
    }
}

impl AsRef<[u8]> for Buffer {
    fn as_ref(&self) -> &[u8] {
        &self.data[..self.len]
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        let data = std::mem::take(&mut self.data);
        let mut free = self.pool.free.lock().unwrap_or_else(PoisonError::into_inner);
        if free.bytes + data.len() <= self.pool.max_idle {
            free.bytes += data.len();
            free.buffers.push(data);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use super::*;

    fn get(pool: &'static Pool, len: usize, value: u8) -> Bytes {
        pool.filled(len, |b| {
            b.fill(value);
            Ok::<_, Infallible>(())
        })
        .unwrap()
    }

    #[test]
    fn buffers_are_reused_only_once_nothing_refers_to_them() {
        static POOL: Pool = Pool::new(1 << 20);
        let first = get(&POOL, 100_000, 1);
        let address = first.as_ptr();
        let part = first.slice(10..20);
        drop(first);
        let second = get(&POOL, 100_000, 2);
        assert_ne!(second.as_ptr(), address);
        assert_eq!(part, [1; 10][..]);
        drop(part);
        let third = get(&POOL, 120_000, 3);
        assert_eq!((third.as_ptr(), third.len()), (address, 120_000));
        assert!(third.iter().all(|&b| b == 3));
    }

    #[test]
    fn idle_memory_is_limited_and_errors_return_the_buffer() {
        static POOL: Pool = Pool::new(300_000);
        let buffers: Vec<_> = (0..5).map(|_| get(&POOL, 100_000, 0)).collect();
        drop(buffers);
        assert_eq!(POOL.free.lock().unwrap().bytes, 2 * 131_072);
        assert!(POOL.filled(100_000, |_| Err(())).is_err());
        assert_eq!(POOL.free.lock().unwrap().bytes, 2 * 131_072);
        // Too large to ever be kept.
        drop(get(&POOL, 400_000, 0));
        assert_eq!(POOL.free.lock().unwrap().buffers.len(), 2);
    }
}
