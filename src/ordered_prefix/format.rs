//! Fixed-offset secondary ordering in an otherwise ordinary Parquet file.
use std::collections::BinaryHeap;

pub const KEY: &str = "pg_analytics.ordered_prefix.v1";
pub const BLOCK: usize = 2048;
const CAPACITY: usize = 32;
const MAGIC: &[u8] = b"OPX1";
pub type Row = (i64, String);

#[derive(Default)]
pub struct Builder {
    rows: usize,
    first: BinaryHeap<Row>,
    unsupported: bool,
}

impl Builder {
    pub fn add(&mut self, time: Option<i64>, text: Option<&str>) {
        self.rows += 1;
        if self.unsupported {
            return;
        }
        let (Some(time), Some(text)) = (time, text) else {
            self.unsupported = true;
            return;
        };
        if self.first.len() == CAPACITY {
            let worst = self.first.peek().unwrap();
            if (time, text) >= (worst.0, worst.1.as_str()) {
                return;
            }
            self.first.pop();
        }
        if text.len() > BLOCK {
            self.unsupported = true;
            return;
        }
        self.first.push((time, text.to_owned()));
    }

    pub fn finish(self, columns: &[String; 2]) -> [u8; BLOCK] {
        let mut block = [0; BLOCK];
        if self.unsupported {
            return block;
        }
        let mut bytes = MAGIC.to_vec();
        for name in columns {
            bytes.push(name.len() as u8); // PostgreSQL names are at most 63 bytes.
            bytes.extend_from_slice(name.as_bytes());
        }
        bytes.extend_from_slice(&(self.rows as u32).to_le_bytes());
        let count_offset = bytes.len();
        bytes.push(0);
        for (t, s) in self.first.into_sorted_vec() {
            if bytes.len() + 10 + s.len() > BLOCK {
                break;
            }
            bytes.extend_from_slice(&t.to_le_bytes());
            bytes.extend_from_slice(&(s.len() as u16).to_le_bytes());
            bytes.extend_from_slice(s.as_bytes());
            bytes[count_offset] += 1;
        }
        block[..bytes.len()].copy_from_slice(&bytes);
        block
    }
}

pub fn decode(mut bytes: &[u8], columns: &[String; 2]) -> Option<(Vec<Row>, bool)> {
    bytes = bytes.strip_prefix(MAGIC)?;
    for name in columns {
        let (&len, rest) = bytes.split_first()?;
        if len as usize != name.len() {
            return None;
        }
        bytes = rest.strip_prefix(name.as_bytes())?;
    }
    let (rows, rest) = bytes.split_first_chunk::<4>()?;
    let rows = u32::from_le_bytes(*rows) as usize;
    let (&count, mut rest) = rest.split_first()?;
    let count = usize::from(count);
    if count > rows || count > CAPACITY || (rows != 0 && count == 0) {
        return None;
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let (time, next) = rest.split_first_chunk::<8>()?;
        let (len, next) = next.split_first_chunk::<2>()?;
        let (word, next) = next.split_at_checked(u16::from_le_bytes(*len) as usize)?;
        entries.push((
            i64::from_le_bytes(*time),
            std::str::from_utf8(word).ok()?.to_owned(),
        ));
        rest = next;
    }
    entries.is_sorted().then_some((entries, count < rows))
}
