//! Exact vocabulary counts plus bucket upper bounds for all other non-NULL strings.
//! Summing each bucket across segments bounds every residual group in it.
use super::lexical;
use std::collections::HashMap;
pub const KEY: &str = "pg_lamina.frequency_column.v1";
pub const BLOCK: usize = 32768;
pub(crate) const COUNTS_BYTES: usize = BLOCK - lexical::BYTES;
pub const OFFSET: usize = crate::convert::SegmentHeaderLayout::FREQUENCY_OFFSET;
const BINS: usize = 4096;
const LANES: usize = 8;
const MAGIC: &[u8; 4] = b"FQC2";

fn bucket_lane(word: &str) -> (usize, usize) {
    let h = word.bytes().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
    });
    let hash = (h ^ (h >> 32)) as usize;
    (hash % BINS, (hash / BINS) % LANES)
}

pub struct Writer {
    pub column: usize,
    name: String,
    words: Vec<String>,
    positions: HashMap<String, usize>,
    counts: Vec<u32>,
    bins: Vec<[u32; LANES]>,
    lexical: lexical::Writer,
}
impl Writer {
    pub fn new(column: usize, name: String, sampled: Vec<String>) -> Self {
        let mut bytes = 0;
        let mut words = sampled
            .into_iter()
            .take(128)
            .take_while(|s| {
                bytes += s.len() + 6;
                bytes <= BLOCK - lexical::BYTES - BINS * 4 - 128
            })
            .collect::<Vec<_>>();
        words.sort();
        words.dedup();
        let positions = words
            .iter()
            .enumerate()
            .map(|(i, s)| (s.clone(), i))
            .collect();
        Self {
            column,
            name,
            counts: vec![0; words.len()],
            positions,
            words,
            bins: vec![[0; LANES]; BINS],
            lexical: Default::default(),
        }
    }
    pub fn position(&self, word: &str) -> Option<usize> {
        self.positions.get(word).copied()
    }
    pub fn word_count(&self) -> usize {
        self.words.len()
    }
    pub fn add(&mut self, word: &str) {
        self.lexical.add(word);
        if let Some(&i) = self.positions.get(word) {
            self.counts[i] += 1;
            return;
        }
        let (bucket, lane) = bucket_lane(word);
        self.bins[bucket][lane] += 1;
    }
    pub fn flush(&mut self, dest: &mut [u8]) {
        let mut b = Vec::with_capacity(BLOCK);
        b.extend_from_slice(MAGIC);
        b.push(self.name.len() as u8);
        b.extend_from_slice(self.name.as_bytes());
        b.push(self.words.len() as u8);
        for (w, n) in self.words.iter().zip(&mut self.counts) {
            b.extend_from_slice(&(w.len() as u16).to_le_bytes());
            b.extend_from_slice(w.as_bytes());
            b.extend_from_slice(&std::mem::take(n).to_le_bytes());
        }
        // Every omitted word belongs to a single lane. A segment's largest
        // lane bounds its count, including when merged with legacy bucket totals.
        for lanes in &mut self.bins {
            let upper = std::mem::take(lanes).into_iter().max().unwrap();
            b.extend_from_slice(&upper.to_le_bytes());
        }
        let (counts, suffix) = dest.split_at_mut(BLOCK - lexical::BYTES);
        counts[..b.len()].copy_from_slice(&b);
        self.lexical.flush(suffix);
    }
}

#[derive(Default)]
pub struct Totals {
    words: Option<Vec<String>>,
    counts: Vec<u64>,
    bins: Vec<u64>,
    first: lexical::First,
    missing_prefix: bool,
}
impl Totals {
    pub fn words(&self) -> Option<&[String]> {
        self.words.as_deref()
    }
    pub fn merge(&mut self, name: &str, data: &[u8]) -> Option<()> {
        let bytes = if let Some(bytes) = data.strip_prefix(MAGIC) {
            let (counts, suffix) = bytes.split_at_checked(BLOCK - lexical::BYTES - MAGIC.len())?;
            self.first.merge(suffix)?;
            counts
        } else {
            self.missing_prefix = true;
            data.strip_prefix(b"FQC1")?
        };
        let (&len, rest) = bytes.split_first()?;
        if usize::from(len) != name.len() {
            return None;
        }
        let (&n, mut bytes) = rest.strip_prefix(name.as_bytes())?.split_first()?;
        let n = usize::from(n);
        if n > 128 || self.words.as_ref().is_some_and(|w| w.len() != n) {
            return None;
        }
        let mut words = Vec::with_capacity(n);
        self.counts.resize(n, 0);
        for i in 0..n {
            let (len, next) = bytes.split_first_chunk::<2>()?;
            let (s, next) = next.split_at_checked(u16::from_le_bytes(*len) as usize)?;
            let word = std::str::from_utf8(s).ok()?;
            if let Some(existing) = &self.words {
                if existing[i] != word {
                    return None;
                }
            } else {
                words.push(word.to_owned());
            }
            let (v, next) = next.split_first_chunk::<4>()?;
            self.counts[i] = self.counts[i].checked_add(u64::from(u32::from_le_bytes(*v)))?;
            bytes = next;
        }
        if self.words.is_none() {
            if !words.windows(2).all(|w| w[0] < w[1]) {
                return None;
            }
            self.words = Some(words);
        }
        self.bins.resize(BINS, 0);
        for b in &mut self.bins {
            let (v, next) = bytes.split_first_chunk::<4>()?;
            *b = b.checked_add(u64::from(u32::from_le_bytes(*v)))?;
            bytes = next;
        }
        Some(())
    }

    pub fn first(&self, k: usize) -> Option<&[String]> {
        if self.missing_prefix {
            return None;
        }
        self.first.winners(k)
    }
    fn ranked(&self, excluded: &str) -> Option<Vec<(Option<&str>, u64)>> {
        let mut ranked: Vec<_> = self
            .words
            .as_ref()?
            .iter()
            .zip(&self.counts)
            .filter(|(s, n)| s.as_str() != excluded && **n > 0)
            .map(|(s, n)| (Some(s.as_str()), *n))
            .collect();
        ranked.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Some(ranked)
    }

    pub fn distinct_candidates(&self, excluded: &str, limit: usize) -> Option<(Vec<&str>, u64)> {
        let ranked = self.ranked(excluded)?;
        let upper = (*self.bins.iter().max()?).max(ranked.get(32).map_or(0, |r| r.1));
        let keys: Vec<_> = ranked
            .iter()
            .take_while(|r| r.1 > upper)
            .filter_map(|r| r.0)
            .collect();
        (keys.len() >= limit && limit > 0).then_some((keys, upper))
    }

    pub fn top(&self, excluded: &str, k: usize) -> Option<Vec<(Option<&str>, u64)>> {
        let mut ranked = self.ranked(excluded)?;
        if *self.bins.iter().max()? >= ranked.get(k.checked_sub(1)?)?.1 {
            return None;
        }
        ranked.truncate(k);
        Some(ranked)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn residual_bounds_merge_across_legacy_and_split_buckets() {
        let keys = vec!["tracked".to_owned()];
        let mut writer = Writer::new(0, "k".into(), keys);
        // Create two omitted values in the same bucket but different lanes.
        let mut seen = HashMap::new();
        let (a, b, bin) = (0..)
            .find_map(|i| {
                let word = format!("other{i}");
                let (bin, lane) = bucket_lane(&word);
                let (prior, previous_lane) = seen.insert(bin, (word.clone(), lane))?;
                (previous_lane != lane).then_some((prior, word, bin))
            })
            .unwrap();
        let mut segment = [0; BLOCK];
        for _ in 0..3 {
            writer.add(&a);
            writer.add(&b);
        }
        for _ in 0..5 {
            writer.add("tracked");
        }
        writer.flush(&mut segment);
        let mut totals = Totals::default();
        totals.merge("k", &segment).unwrap();
        assert_eq!(totals.bins[bin], 3);
        assert_eq!(totals.top("", 1).unwrap(), [(Some("tracked"), 5)]);

        // A prior writer stored the sum (6) in that same serialized slot.
        let pos = 4 + 2 + 1 + 2 + "tracked".len() + 4 + bin * 4;
        segment[pos..pos + 4].copy_from_slice(&6u32.to_le_bytes());
        totals.merge("k", &segment).unwrap();
        assert_eq!(totals.bins[bin], 9);
        assert_eq!(totals.top("", 1).unwrap(), [(Some("tracked"), 10)]);
        writer.add(&a);
        writer.flush(&mut segment);
        totals.merge("k", &segment).unwrap();
        assert_eq!(totals.bins[bin], 10);
        assert!(totals.top("", 1).is_none());
    }
}
