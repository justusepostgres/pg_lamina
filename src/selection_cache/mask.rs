//! Bounded masks of rows selected from one immutable segment.
//! Captures file-relative positions; only an exhausted scan may call `complete`.
//! Retained bitmap bytes and temporary run expansion have separate bounds.
use std::mem::size_of;

#[derive(Debug)]
pub struct Capture {
    mask: RowMask,
    failed: bool,
}

#[derive(Debug)]
pub struct RowMask {
    rows: usize,
    selected: usize,
    words: Vec<u64>,
    // None denotes a bitmap. With ordinals, this is the value at each listed row.
    listed_value: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Run {
    pub selected: bool,
    pub rows: usize,
}

impl Capture {
    pub fn new(rows: u64, max_bytes: usize) -> Option<Self> {
        let rows = usize::try_from(rows).ok()?;
        let words = rows.checked_add(63)?.checked_div(64)?;
        let cost = words
            .checked_mul(size_of::<u64>())?
            .checked_add(size_of::<RowMask>())?;
        if cost > max_bytes {
            return None;
        }
        let mut bitmap = Vec::new();
        bitmap.try_reserve_exact(words).ok()?;
        if bitmap
            .capacity()
            .checked_mul(size_of::<u64>())?
            .checked_add(size_of::<RowMask>())?
            > max_bytes
        {
            return None;
        }
        bitmap.resize(words, 0);
        Some(Self {
            mask: RowMask {
                rows,
                selected: 0,
                words: bitmap,
                listed_value: None,
            },
            failed: false,
        })
    }

    /// Positions can arrive out of order, but must belong to this whole file.
    /// Duplicates are idempotent. An invalid position poisons the capture.
    pub fn observe(&mut self, position: u64) -> bool {
        let Ok(position) = usize::try_from(position) else {
            self.failed = true;
            return false;
        };
        if self.failed || position >= self.mask.rows {
            self.failed = true;
            return false;
        }
        let word = &mut self.mask.words[position / 64];
        let bit = 1u64 << (position % 64);
        if *word & bit == 0 {
            self.mask.selected += 1;
            *word |= bit;
        }
        true
    }

    pub fn fail(&mut self) {
        self.failed = true;
    }

    /// Consuming this is an explicit completion assertion by the scan adapter.
    /// On cancellation, limits or errors the adapter must drop/fail the capture.
    pub fn complete(self) -> Option<RowMask> {
        (!self.failed).then_some(self.mask)
    }
}

impl RowMask {
    pub fn rows(&self) -> usize {
        self.rows
    }
    pub fn selected(&self) -> usize {
        self.selected
    }
    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.words.capacity() * size_of::<u64>()
    }

    /// After capture, a sparse mask can store sorted row ordinals in the same
    /// vector type. Only replace sizeable bitmaps and require a fourfold saving.
    pub fn sparse_allocation(&self) -> Option<usize> {
        let minority = self.selected.min(self.rows - self.selected);
        let bytes = minority.checked_mul(size_of::<u64>())?;
        (self.listed_value.is_none() && self.words.len() >= 128 && minority <= self.words.len() / 4)
            .then_some(bytes)
    }

    pub fn compact(&mut self, temporary_bytes: usize) {
        let Some(bytes) = self.sparse_allocation() else {
            return;
        };
        if bytes > temporary_bytes {
            return;
        }
        let mut positions = Vec::new();
        if positions
            .try_reserve_exact(bytes / size_of::<u64>())
            .is_err()
            || positions.capacity() > temporary_bytes / size_of::<u64>()
        {
            return;
        }
        let listed_value = self.selected <= self.rows - self.selected;
        for (index, &word) in self.words.iter().enumerate() {
            let mut set = if listed_value {
                word
            } else {
                // Padding in the last word is outside both sets.
                let valid = (self.rows - index * 64).min(64);
                !word & (u64::MAX >> (64 - valid))
            };
            while set != 0 {
                positions.push((index * 64 + set.trailing_zeros() as usize) as u64);
                set &= set - 1;
            }
        }
        self.words = positions;
        self.listed_value = Some(listed_value);
    }

    pub fn contains(&self, row: usize) -> Option<bool> {
        (row < self.rows).then(|| {
            if let Some(value) = self.listed_value {
                self.words.binary_search(&(row as u64)).is_ok() == value
            } else {
                self.words[row / 64] & (1u64 << (row % 64)) != 0
            }
        })
    }

    pub fn runs(&self) -> Runs<'_> {
        Runs {
            mask: self,
            next: 0,
            ordinal: 0,
        }
    }

    /// Count adjacent bit transitions without expanding the selection into runs.
    /// Ignore padding in the last word and the artificial transition before row 0.
    pub fn run_count(&self) -> usize {
        if self.rows == 0 {
            return 0;
        }
        if self.listed_value.is_some() {
            // Each gap starts two transitions, except at the file boundaries.
            let Some((&first, rest)) = self.words.split_first() else {
                return 1;
            };
            let mut transitions = usize::from(first != 0);
            let mut last = first;
            for &position in rest {
                transitions += 2 * usize::from(position - last > 1);
                last = position;
            }
            return 1 + transitions + usize::from(last < self.rows as u64 - 1);
        }
        let mut count = 1;
        let mut previous = 0;
        for (index, &word) in self.words.iter().enumerate() {
            let valid = (self.rows - index * 64).min(64);
            let mask = if valid == 64 {
                u64::MAX
            } else {
                (1u64 << valid) - 1
            };
            let mut changes = (word ^ ((word << 1) | previous)) & mask;
            if index == 0 {
                changes &= !1;
            }
            count += changes.count_ones() as usize;
            previous = word >> 63;
        }
        count
    }

    /// Count before allocating: fragmented masks must never silently expand
    /// beyond the temporary selector allowance. The caller then falls back.
    pub fn bounded_runs(&self, max_bytes: usize) -> Option<Vec<Run>> {
        let count = self.run_count();
        let cost = count
            .checked_mul(size_of::<Run>())?
            .checked_add(size_of::<Vec<Run>>())?;
        if cost > max_bytes {
            return None;
        }
        let mut runs = Vec::new();
        runs.try_reserve_exact(count).ok()?;
        if runs
            .capacity()
            .checked_mul(size_of::<Run>())?
            .checked_add(size_of::<Vec<Run>>())?
            > max_bytes
        {
            return None;
        }
        runs.extend(self.runs());
        Some(runs)
    }
}

#[derive(Clone)]
pub struct Runs<'a> {
    mask: &'a RowMask,
    next: usize,
    ordinal: usize,
}

impl Iterator for Runs<'_> {
    type Item = Run;
    fn next(&mut self) -> Option<Run> {
        if let Some(value) = self.mask.listed_value {
            if self.next >= self.mask.rows {
                return None;
            }
            let start = self.next;
            let first = self
                .mask
                .words
                .get(self.ordinal)
                .map_or(self.mask.rows, |&p| p as usize);
            if first > start {
                self.next = first;
                return Some(Run {
                    selected: !value,
                    rows: first - start,
                });
            }
            for &p in &self.mask.words[self.ordinal..] {
                if p as usize != self.next {
                    break;
                }
                self.next += 1;
                self.ordinal += 1;
            }
            return Some(Run {
                selected: value,
                rows: self.next - start,
            });
        }
        let selected = self.mask.contains(self.next)?;
        let start = self.next;
        while self.next < self.mask.rows {
            let offset = self.next % 64;
            let bits = self.mask.words[self.next / 64] >> offset;
            let available = (64 - offset).min(self.mask.rows - self.next);
            let same = if selected {
                bits.trailing_ones()
            } else {
                bits.trailing_zeros()
            } as usize;
            let take = same.min(available);
            self.next += take;
            if take < available {
                break;
            }
        }
        Some(Run {
            selected,
            rows: self.next - start,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(values: &[bool]) {
        let mut capture = Capture::new(values.len() as u64, 1024 * 1024).unwrap();
        for (i, value) in values.iter().enumerate().rev() {
            if *value {
                assert!(capture.observe(i as u64));
                assert!(capture.observe(i as u64));
            }
        }
        let mask = capture.complete().unwrap();
        assert_eq!(mask.rows(), values.len());
        assert_eq!(mask.selected(), values.iter().filter(|v| **v).count());
        assert_eq!(mask.run_count(), mask.runs().count());
        let runs = mask.bounded_runs(32 * 1024 * 1024).unwrap();
        assert!(runs.iter().all(|r| r.rows > 0));
        assert!(runs.windows(2).all(|r| r[0].selected != r[1].selected));
        let expanded: Vec<bool> = runs
            .iter()
            .flat_map(|r| std::iter::repeat_n(r.selected, r.rows))
            .collect();
        assert_eq!(expanded, values);
        assert_eq!(mask.contains(values.len()), None);
        let exact = size_of::<Vec<Run>>() + runs.len() * size_of::<Run>();
        assert!(mask.bounded_runs(exact).is_some());
        assert!(mask.bounded_runs(exact - 1).is_none());
    }

    #[test]
    fn exhaustive_small_selections_and_word_boundaries() {
        for len in 0..=12 {
            for bits in 0..(1u64 << len) {
                check(&(0..len).map(|i| bits & (1 << i) != 0).collect::<Vec<_>>());
            }
        }
        for len in [63, 64, 65, 127, 128, 129, 1024, 131072] {
            check(&vec![false; len]);
            check(&vec![true; len]);
            for period in [2, 3, 64, 65, 257] {
                check(&(0..len).map(|i| i % period == 0).collect::<Vec<_>>());
            }
        }
    }

    #[test]
    fn compact_masks_preserve_both_polarities_and_ignore_word_padding() {
        for rows in [8192, 8193, 8255] {
            for exceptions in [
                vec![],
                vec![0],
                vec![rows - 1],
                vec![31, 32],
                vec![0, 63, 64, 65, rows - 1],
            ] {
                for majority in [true, false] {
                    let mut capture = Capture::new(rows as u64, 65536).unwrap();
                    for row in 0..rows {
                        if majority != exceptions.contains(&row) {
                            assert!(capture.observe(row as u64));
                        }
                    }
                    let mut mask = capture.complete().unwrap();
                    let runs = mask.bounded_runs(65536).unwrap();
                    let bytes = exceptions.len() * size_of::<u64>();
                    assert_eq!(mask.sparse_allocation(), Some(bytes));
                    mask.compact(bytes);
                    assert_eq!(mask.listed_value, Some(!majority));
                    assert_eq!(mask.retained_bytes(), size_of::<RowMask>() + bytes);
                    assert_eq!(mask.run_count(), runs.len());
                    assert_eq!(mask.bounded_runs(65536).unwrap(), runs);
                    assert_eq!(mask.contains(rows), None);
                    for row in 0..rows {
                        assert_eq!(
                            mask.contains(row),
                            Some(majority != exceptions.contains(&row))
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn invalid_or_failed_capture_never_publishes() {
        let mut capture = Capture::new(10, 1024).unwrap();
        assert!(capture.observe(2));
        assert!(!capture.observe(10));
        assert!(!capture.observe(3));
        assert!(capture.complete().is_none());
        let mut capture = Capture::new(10, 1024).unwrap();
        capture.observe(2);
        capture.fail();
        assert!(capture.complete().is_none());
    }

    #[test]
    fn bitmap_and_fragmentation_have_separate_bounds() {
        assert!(Capture::new(u64::MAX, 1024).is_none());
        assert!(Capture::new(100_000_000, 8 * 1024 * 1024).is_none());
        let rows = 131072;
        let exact = size_of::<RowMask>() + rows / 8;
        assert!(Capture::new(rows as u64, exact - 1).is_none());
        let mut capture = Capture::new(rows as u64, exact).unwrap();
        for i in (0..rows).step_by(2) {
            capture.observe(i as u64);
        }
        let mask = capture.complete().unwrap();
        assert_eq!(mask.retained_bytes(), exact);
        assert!(mask.bounded_runs(1024 * 1024).is_none());
        assert_eq!(mask.runs().count(), rows);
    }
}
