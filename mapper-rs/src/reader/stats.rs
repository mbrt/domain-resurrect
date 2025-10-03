//! Read statistics tracking

use std::io::{Read, Result};

/// Wrapper that tracks the number of bytes read
pub struct ReaderStatsTracker<R: Read> {
    inner: R,
    read_bytes: i64,
}

impl<R: Read> ReaderStatsTracker<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            read_bytes: 0,
        }
    }

    pub fn read_bytes(&self) -> i64 {
        self.read_bytes
    }
}

impl<R: Read> Read for ReaderStatsTracker<R> {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        let n = self.inner.read(buf)?;
        self.read_bytes += n as i64;
        Ok(n)
    }
}
