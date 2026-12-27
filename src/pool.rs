//! Reuse of large buffers for reading and writing.
//!
//! Consumers that are catching up need megabytes per fetch. Memory fresh from the
//! kernel costs a page fault per 4 KiB, more than reading cached data into it,
//! and whether malloc keeps freed blocks of this size depends on what the process
//! allocated before. Keeping some here makes fetch speed predictable.

use std::sync::{Mutex, PoisonError};

use bytes::Bytes;

use crate::disk::BLOCK;

/// Below this, malloc does well.
const MIN_POOLED: usize = 64 * 1024;

/// What direct I/O needs for the place in memory, too.
#[derive(Clone, Copy)]
#[repr(C, align(4096))]
struct Block([u8; BLOCK]);

fn bytes(blocks: &[Block]) -> &[u8] {
    // SAFETY: a `Block` is nothing but its bytes: size and alignment are the same.
    unsafe { std::slice::from_raw_parts(blocks.as_ptr().cast(), size_of_val(blocks)) }
}

fn bytes_mut(blocks: &mut [Block]) -> &mut [u8] {
    // SAFETY: as above, and any byte is valid.
    unsafe { std::slice::from_raw_parts_mut(blocks.as_mut_ptr().cast(), size_of_val(blocks)) }
}

pub struct Pool {
    free: Mutex<Free>,
    max_idle: usize,
}

struct Free {
    /// By the binary logarithm of their size.
    buffers: [Vec<Vec<Block>>; usize::BITS as usize],
    bytes: usize,
}

/// Goes back to its pool when the last `Bytes` that refers to it is dropped.
struct Buffer {
    data: Vec<Block>,
    len: usize,
    pool: &'static Pool,
}

impl Pool {
    /// Keeps at most `max_idle` bytes in unused buffers.
    pub const fn new(max_idle: usize) -> Self {
        Self { free: Mutex::new(Free { buffers: [const { Vec::new() }; _], bytes: 0 }), max_idle }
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
        self.aligned(len, fill)
    }

    /// The same, at an address that suits direct I/O.
    pub fn aligned<E>(
        &'static self,
        len: usize,
        fill: impl FnOnce(&mut [u8]) -> Result<(), E>,
    ) -> Result<Bytes, E> {
        let size = len.next_power_of_two().max(BLOCK);
        let mut buffer = Buffer { data: self.take(size), len, pool: self };
        fill(&mut bytes_mut(&mut buffer.data)[..len])?;
        Ok(Bytes::from_owner(buffer))
    }

    fn take(&self, size: usize) -> Vec<Block> {
        {
            let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
            // The most recently used one is the likeliest to be in the CPU cache.
            if let Some(buffer) = free.buffers[size.ilog2() as usize].pop() {
                free.bytes -= size;
                return buffer;
            }
        }
        vec![Block([0; BLOCK]); size / BLOCK]
    }
}

impl AsRef<[u8]> for Buffer {
    fn as_ref(&self) -> &[u8] {
        &bytes(&self.data)[..self.len]
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        let data = std::mem::take(&mut self.data);
        let mut free = self.pool.free.lock().unwrap_or_else(PoisonError::into_inner);
        let size = size_of_val(&data[..]);
        if free.bytes + size <= self.pool.max_idle {
            free.bytes += size;
            free.buffers[size.ilog2() as usize].push(data);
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
        assert_eq!(POOL.free.lock().unwrap().buffers.iter().map(Vec::len).sum::<usize>(), 2);
    }
}
