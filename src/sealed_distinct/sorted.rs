//! Exact segment-local run counts for the first signed integer sort key.
use super::Error;
use crate::{frequency::integer, store::PgStore};
use datafusion::arrow::{
    array::{ArrayRef, Int16Array, Int32Array, Int64Array, StringArray},
    datatypes::Schema,
};
use object_store::path::Path;

pub const KEY: &str = "pg_lamina.sorted_distinct.v1";
const MAGIC: &[u8; 8] = b"LAMSRUN1";
const TEXT_MAGIC: &[u8; 8] = b"LAMSTR01";
pub const SIZE: usize = 104;

pub fn offset(schema: &Schema) -> usize {
    let slots = (0..integer::MAX_COLUMNS)
        .take_while(|slot| {
            schema
                .metadata()
                .contains_key(&integer::metadata_key(*slot))
        })
        .count();
    integer::offset(schema) + slots * integer::SIZE
}

#[derive(Default)]
pub struct Runs {
    count: u64,
    first: i64,
    last: i64,
}

impl Runs {
    fn observe(&mut self, value: i64) -> Result<(), &'static str> {
        if self.count == 0 {
            self.first = value;
        } else if value < self.last {
            return Err("sorted conversion received a decreasing integer key");
        } else if value == self.last {
            return Ok(());
        }
        self.last = value;
        self.count += 1;
        Ok(())
    }

    pub fn add(&mut self, array: &ArrayRef) -> Result<(), &'static str> {
        macro_rules! observe {
            ($ty:ty) => {
                if let Some(values) = array.as_any().downcast_ref::<$ty>() {
                    return values
                        .iter()
                        .flatten()
                        .try_for_each(|v| self.observe(i64::from(v)));
                }
            };
        }
        observe!(Int16Array);
        observe!(Int32Array);
        observe!(Int64Array);
        Err("unsupported sorted integer type")
    }

    pub fn write(self, file: &mut [u8], at: usize, name: &str, index: usize) {
        let block = &mut file[at..at + SIZE];
        block[..8].copy_from_slice(MAGIC);
        block[8..16].copy_from_slice(&(index as u64).to_le_bytes());
        block[16..16 + name.len()].copy_from_slice(name.as_bytes());
        block[80..88].copy_from_slice(&self.count.to_le_bytes());
        block[88..96].copy_from_slice(&self.first.to_le_bytes());
        block[96..104].copy_from_slice(&self.last.to_le_bytes());
    }
}

/// A text run may cross segment boundaries. Keep its exact value during conversion
/// and bind each segment's contribution to its original ordinal and conversion.
pub struct TextRuns {
    token: [u8; 16],
    previous: Option<String>,
    count: u64,
}

impl TextRuns {
    pub fn new(token: [u8; 16]) -> Self {
        Self {
            token,
            previous: None,
            count: 0,
        }
    }

    pub fn add(&mut self, array: &ArrayRef) -> Result<(), &'static str> {
        let values = array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected sorted text")?;
        for word in values.iter().flatten() {
            match self.previous.as_deref().map(|prev| prev.cmp(word)) {
                Some(std::cmp::Ordering::Greater) => return Err("decreasing sorted text key"),
                Some(std::cmp::Ordering::Equal) => continue,
                _ => {}
            }
            let last = self.previous.get_or_insert_with(String::new);
            last.clear();
            last.push_str(word);
            self.count += 1;
        }
        Ok(())
    }

    pub fn finish(&mut self, name: &str, index: usize, ordinal: i32) -> [u8; SIZE] {
        let mut block = [0; SIZE];
        block[..8].copy_from_slice(TEXT_MAGIC);
        block[8..12].copy_from_slice(&(index as u32).to_le_bytes());
        block[12..16].copy_from_slice(&ordinal.to_le_bytes());
        block[16..16 + name.len()].copy_from_slice(name.as_bytes());
        block[80..88].copy_from_slice(&std::mem::take(&mut self.count).to_le_bytes());
        block[88..104].copy_from_slice(&self.token);
        block
    }
}

pub fn finish_block(
    runs: &mut Runs,
    text: &mut Option<TextRuns>,
    name: &str,
    index: usize,
    ordinal: i32,
) -> [u8; SIZE] {
    if let Some(text) = text {
        return text.finish(name, index, ordinal);
    }
    let mut block = [0; SIZE];
    std::mem::take(runs).write(&mut block, 0, name, index);
    block
}

pub async fn count(
    store: &PgStore,
    table: &str,
    name: &str,
    index: usize,
    at: usize,
    text: bool,
) -> Result<Option<(i64, usize)>, Error> {
    let prefix = Path::from(table);
    let mut segments: Vec<_> = store
        .segments
        .iter()
        .filter(|(path, _)| path.prefix_match(&prefix).is_some())
        .map(|(_, segment)| segment)
        .collect();
    segments.sort_unstable_by_key(|segment| segment.ordinal);
    let Some(first) = segments.first() else {
        return Ok(None);
    };
    let id = first.table_id;
    let end = (at + SIZE) as u64;
    if name.len() > 63
        || segments
            .iter()
            .enumerate()
            .any(|(i, s)| s.ordinal as usize != i || s.table_id != id || s.meta.size < end)
    {
        return Ok(None);
    }
    let mut total = 0i64;
    let mut previous = None;
    let mut token: Option<[u8; 16]> = None;
    for chunk in segments.chunks(64) {
        let blocks = store
            .read_ranges(id, chunk[0].ordinal, chunk.len() as i32, at as u64..end)
            .await?;
        if blocks.len() != chunk.len() * SIZE {
            return Ok(None);
        }
        for (segment, block) in chunk.iter().zip(blocks.chunks_exact(SIZE)) {
            if &block[16..16 + name.len()] != name.as_bytes()
                || block[16 + name.len()..80].iter().any(|v| *v != 0)
            {
                return Ok(None);
            }
            let n = i64::from_le_bytes(block[80..88].try_into()?);
            if text {
                let current: [u8; 16] = block[88..104].try_into()?;
                if &block[..8] != TEXT_MAGIC
                    || block[8..12] != (index as u32).to_le_bytes()
                    || block[12..16] != segment.ordinal.to_le_bytes()
                    || token.is_some_and(|known| known != current)
                    || n < 0
                {
                    return Ok(None);
                }
                token = Some(current);
                total = total.checked_add(n).ok_or("distinct count overflow")?;
                continue;
            }
            if &block[..8] != MAGIC || block[8..16] != (index as u64).to_le_bytes() {
                return Ok(None);
            }
            let lo = i64::from_le_bytes(block[88..96].try_into()?);
            let hi = i64::from_le_bytes(block[96..104].try_into()?);
            if n == 0 && lo == 0 && hi == 0 {
                continue;
            }
            if n <= 0
                || i128::from(n) > i128::from(hi) - i128::from(lo) + 1
                || (n == 1) != (lo == hi)
                || previous.is_some_and(|last| lo < last)
            {
                return Ok(None);
            }
            total = total
                .checked_add(n - i64::from(previous == Some(lo)))
                .ok_or("distinct count overflow")?;
            previous = Some(hi);
        }
    }
    Ok(Some((total, 1)))
}
