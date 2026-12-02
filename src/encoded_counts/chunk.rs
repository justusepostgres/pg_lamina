//! A bounded, immutable column-chunk range at its original file offset.
//! This adapter never performs I/O or accesses PostgreSQL itself.
use bytes::{Buf, Bytes};
use datafusion::parquet::{
    errors::{ParquetError, Result},
    file::reader::{ChunkReader, Length},
};

pub struct RangeBytes {
    start: u64,
    end: u64,
    bytes: Bytes,
}
impl RangeBytes {
    pub fn new(start: u64, bytes: Bytes) -> Result<Self> {
        let end = start
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| ParquetError::General("column range overflow".into()))?;
        Ok(Self { start, end, bytes })
    }
    fn offset(&self, start: u64) -> Result<usize> {
        if !(self.start..=self.end).contains(&start) {
            return Err(ParquetError::General("read outside column range".into()));
        }
        usize::try_from(start - self.start)
            .map_err(|_| ParquetError::General("column offset overflow".into()))
    }
}
impl Length for RangeBytes {
    fn len(&self) -> u64 {
        self.end
    }
}
impl ChunkReader for RangeBytes {
    type T = bytes::buf::Reader<Bytes>;
    fn get_read(&self, start: u64) -> Result<Self::T> {
        Ok(self.bytes.slice(self.offset(start)?..).reader())
    }
    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        let offset = self.offset(start)?;
        let end = offset
            .checked_add(length)
            .filter(|n| *n <= self.bytes.len())
            .ok_or_else(|| ParquetError::General("read exceeds column range".into()))?;
        Ok(self.bytes.slice(offset..end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    #[test]
    fn bounds_and_independent_cursors() {
        let chunk = RangeBytes::new(1000, Bytes::from_static(b"abcdef")).unwrap();
        assert_eq!(chunk.len(), 1006);
        assert_eq!(chunk.get_bytes(1002, 3).unwrap().as_ref(), b"cde");
        assert!(chunk.get_bytes(999, 0).is_err());
        assert!(chunk.get_bytes(1006, 1).is_err());
        assert!(chunk.get_bytes(1001, usize::MAX).is_err());
        assert!(chunk.get_read(1007).is_err());
        assert_eq!(chunk.get_bytes(1006, 0).unwrap().len(), 0);
        let mut a = chunk.get_read(1000).unwrap();
        let mut b = chunk.get_read(1003).unwrap();
        let mut first = vec![];
        let mut second = vec![];
        b.read_to_end(&mut second).unwrap();
        a.read_to_end(&mut first).unwrap();
        assert_eq!(first, b"abcdef");
        assert_eq!(second, b"def");
        assert!(RangeBytes::new(u64::MAX, Bytes::from_static(b"x")).is_err());
    }
}
