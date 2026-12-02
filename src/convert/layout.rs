//! Unified binary header layout for Parquet segment extensions.
//!
//! Every segment starts with the 4-byte `PAR1` magic, followed by zero or more
//! fixed-size header blocks before the first Parquet page/column data, and
//! optional variable-size payloads appended before the Parquet footer.
//!
//! Preserves the legacy reservation implication:
//! - `frequency` forces `ordered_prefix` and `distinct` reservation
//! - `ordered_prefix` forces `distinct` reservation
use std::collections::HashMap;

use datafusion::arrow::datatypes::Schema;

use crate::{
    frequency::{format as freq, integer, sets},
    grouped_distinct::pairs,
    grouped_lengths::{self, text},
    ordered_prefix::format as prefix,
    sealed_distinct::{format as distinct, sorted, COLUMN_KEY},
};

pub const PAR1_LEN: usize = 4;
pub const DISTINCT_OFFSET: usize = PAR1_LEN;
pub const ORDERED_PREFIX_OFFSET: usize = DISTINCT_OFFSET + distinct::HEADER;
pub const FREQUENCY_OFFSET: usize = ORDERED_PREFIX_OFFSET + prefix::BLOCK;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeaderLayout {
    pub distinct: Option<usize>,
    pub ordered_prefix: Option<usize>,
    pub frequency: Option<usize>,
    pub integer_frequency_base: usize,
    pub integer_frequency_slots: usize,
    pub sorted_distinct: Option<usize>,
    pub grouped_lengths: Option<usize>,
    pub frequency_sets: Option<usize>,
    pub text_lengths: Option<usize>,
    pub grouped_pairs: Option<usize>,
    pub header_end: usize,
}

impl SegmentHeaderLayout {
    pub const DISTINCT_OFFSET: usize = DISTINCT_OFFSET;
    pub const ORDERED_PREFIX_OFFSET: usize = ORDERED_PREFIX_OFFSET;
    pub const FREQUENCY_OFFSET: usize = FREQUENCY_OFFSET;

    #[allow(clippy::too_many_arguments)]
    pub fn from_flags(
        distinct_key: bool,
        ordered_prefix_key: bool,
        frequency_key: bool,
        integer_slots: usize,
        sorted_key: bool,
        grouped_lengths_key: bool,
        frequency_sets_key: bool,
        text_lengths_key: bool,
        grouped_pairs_key: bool,
    ) -> Self {
        let has_freq = frequency_key;
        let has_ordered = has_freq || ordered_prefix_key;
        let has_distinct = has_ordered || distinct_key;

        let mut cursor = PAR1_LEN;

        let distinct = has_distinct.then_some(cursor);
        cursor += usize::from(has_distinct) * distinct::HEADER;

        let ordered_prefix = has_ordered.then_some(cursor);
        cursor += usize::from(has_ordered) * prefix::BLOCK;

        let frequency = has_freq.then_some(cursor);
        cursor += usize::from(has_freq) * freq::BLOCK;

        let integer_frequency_slots = integer_slots.min(integer::MAX_COLUMNS);
        let integer_frequency_base = cursor;
        cursor += integer_frequency_slots * integer::SIZE;

        let sorted_distinct = sorted_key.then_some(cursor);
        cursor += usize::from(sorted_key) * sorted::SIZE;

        let grouped_lengths = grouped_lengths_key.then_some(cursor);
        cursor += usize::from(grouped_lengths_key) * grouped_lengths::SIZE;

        let frequency_sets = frequency_sets_key.then_some(cursor);
        cursor += usize::from(frequency_sets_key) * sets::HEADER;

        let text_lengths = text_lengths_key.then_some(cursor);
        cursor += usize::from(text_lengths_key) * text::SIZE;

        let grouped_pairs = grouped_pairs_key.then_some(cursor);
        cursor += usize::from(grouped_pairs_key) * pairs::HEADER;

        Self {
            distinct,
            ordered_prefix,
            frequency,
            integer_frequency_base,
            integer_frequency_slots,
            sorted_distinct,
            grouped_lengths,
            frequency_sets,
            text_lengths,
            grouped_pairs,
            header_end: cursor,
        }
    }

    pub fn from_metadata(m: &HashMap<String, String>) -> Self {
        let integer_slots = (0..integer::MAX_COLUMNS)
            .take_while(|slot| m.contains_key(&integer::metadata_key(*slot)))
            .count();
        Self::from_flags(
            m.contains_key(COLUMN_KEY),
            m.contains_key(prefix::KEY),
            m.contains_key(freq::KEY),
            integer_slots,
            m.contains_key(sorted::KEY),
            m.contains_key(grouped_lengths::KEY),
            m.contains_key(sets::KEY),
            m.contains_key(text::KEY),
            m.contains_key(pairs::KEY),
        )
    }

    pub fn from_schema(schema: &Schema) -> Self {
        Self::from_metadata(schema.metadata())
    }

    pub fn reserved_bytes(&self) -> usize {
        self.header_end - PAR1_LEN
    }

    pub fn integer_frequency(&self, slot: usize) -> Option<usize> {
        (slot < self.integer_frequency_slots)
            .then_some(self.integer_frequency_base + slot * integer::SIZE)
    }

    /// Slot offset for `sorted_distinct` (valid both before and after inserting `sorted::KEY`).
    pub fn sorted_distinct_offset(&self) -> usize {
        self.integer_frequency_base + self.integer_frequency_slots * integer::SIZE
    }

    /// Slot offset for `grouped_lengths` (valid both before and after inserting `grouped_lengths::KEY`).
    pub fn grouped_lengths_offset(&self) -> usize {
        self.sorted_distinct_offset() + usize::from(self.sorted_distinct.is_some()) * sorted::SIZE
    }

    /// Slot offset for `frequency_sets` (valid both before and after inserting `sets::KEY`).
    pub fn frequency_sets_offset(&self) -> usize {
        self.grouped_lengths_offset()
            + usize::from(self.grouped_lengths.is_some()) * grouped_lengths::SIZE
    }

    /// Slot offset for `text_lengths` (valid both before and after inserting `text::KEY`).
    pub fn text_lengths_offset(&self) -> usize {
        self.frequency_sets_offset() + usize::from(self.frequency_sets.is_some()) * sets::HEADER
    }

    /// Slot offset for `grouped_pairs` (valid both before and after inserting `pairs::KEY`).
    pub fn grouped_pairs_offset(&self) -> usize {
        self.text_lengths_offset() + usize::from(self.text_lengths.is_some()) * text::SIZE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};

    /// Legacy chained offset calculator reproduced verbatim to prove 100% parity.
    fn legacy_offsets(schema: &Schema) -> (usize, usize, usize, usize, usize, usize) {
        let m = schema.metadata();
        let int_off = if m.contains_key(freq::KEY) {
            (4 + 96 + 2048) + 32768
        } else if m.contains_key(prefix::KEY) {
            4 + 96 + 2048
        } else if m.contains_key(COLUMN_KEY) {
            4 + 96
        } else {
            4
        };
        let slots = (0..integer::MAX_COLUMNS)
            .take_while(|slot| m.contains_key(&integer::metadata_key(*slot)))
            .count();
        let sorted_off = int_off + slots * 2200;
        let gl_off = sorted_off + usize::from(m.contains_key(sorted::KEY)) * 104;
        let sets_off = gl_off + usize::from(m.contains_key(grouped_lengths::KEY)) * 2578;
        let text_off = sets_off + usize::from(m.contains_key(sets::KEY)) * 92;
        let pairs_off = text_off + usize::from(m.contains_key(text::KEY)) * 32768;
        (int_off, sorted_off, gl_off, sets_off, text_off, pairs_off)
    }

    #[test]
    fn exhaustive_layout_parity_all_2304_combinations() {
        assert_eq!(SegmentHeaderLayout::DISTINCT_OFFSET, 4);
        assert_eq!(SegmentHeaderLayout::ORDERED_PREFIX_OFFSET, 100);
        assert_eq!(SegmentHeaderLayout::FREQUENCY_OFFSET, 2148);
        assert_eq!(freq::OFFSET, 2148);

        let mut tested = 0usize;
        for bits in 0u16..256 {
            let distinct_k = (bits & (1 << 0)) != 0;
            let ordered_k = (bits & (1 << 1)) != 0;
            let freq_k = (bits & (1 << 2)) != 0;
            let sorted_k = (bits & (1 << 3)) != 0;
            let gl_k = (bits & (1 << 4)) != 0;
            let sets_k = (bits & (1 << 5)) != 0;
            let text_k = (bits & (1 << 6)) != 0;
            let pairs_k = (bits & (1 << 7)) != 0;

            for integer_slots in 0..=integer::MAX_COLUMNS {
                tested += 1;
                let mut metadata = HashMap::new();
                if distinct_k {
                    metadata.insert(COLUMN_KEY.to_owned(), "col".to_owned());
                }
                if ordered_k {
                    metadata.insert(prefix::KEY.to_owned(), "[\"t\",\"s\"]".to_owned());
                }
                if freq_k {
                    metadata.insert(freq::KEY.to_owned(), "word".to_owned());
                }
                for slot in 0..integer_slots {
                    metadata.insert(integer::metadata_key(slot), format!("i{slot}"));
                }
                if sorted_k {
                    metadata.insert(sorted::KEY.to_owned(), "k".to_owned());
                }
                if gl_k {
                    metadata.insert(grouped_lengths::KEY.to_owned(), "[\"id\",\"s\"]".to_owned());
                }
                if sets_k {
                    metadata.insert(sets::KEY.to_owned(), "uid".to_owned());
                }
                if text_k {
                    metadata.insert(text::KEY.to_owned(), "[\"k\",\"v\"]".to_owned());
                }
                if pairs_k {
                    metadata.insert(pairs::KEY.to_owned(), "[\"r\",\"u\"]".to_owned());
                }

                let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)])
                    .with_metadata(metadata);
                let layout = SegmentHeaderLayout::from_schema(&schema);
                let direct = SegmentHeaderLayout::from_flags(
                    distinct_k,
                    ordered_k,
                    freq_k,
                    integer_slots,
                    sorted_k,
                    gl_k,
                    sets_k,
                    text_k,
                    pairs_k,
                );
                assert_eq!(layout, direct);

                // Parity against legacy offset chain and module `offset(&schema)` helpers.
                let (int_off, sorted_off, gl_off, sets_off, text_off, pairs_off) =
                    legacy_offsets(&schema);
                assert_eq!(layout.integer_frequency_base, int_off);
                assert_eq!(layout.sorted_distinct_offset(), sorted_off);
                assert_eq!(layout.grouped_lengths_offset(), gl_off);
                assert_eq!(layout.frequency_sets_offset(), sets_off);
                assert_eq!(layout.text_lengths_offset(), text_off);
                assert_eq!(layout.grouped_pairs_offset(), pairs_off);

                assert_eq!(integer::offset(&schema), int_off);
                assert_eq!(sorted::offset(&schema), sorted_off);
                assert_eq!(grouped_lengths::offset(&schema), gl_off);
                assert_eq!(sets::offset(&schema), sets_off);
                assert_eq!(text::offset(&schema), text_off);
                assert_eq!(pairs::offset(&schema), pairs_off);

                // Verify present intervals never overlap and pack contiguously from PAR1_LEN.
                let mut intervals: Vec<(usize, usize)> = Vec::new();
                if let Some(off) = layout.distinct {
                    assert_eq!(off, 4);
                    intervals.push((off, off + distinct::HEADER));
                }
                if let Some(off) = layout.ordered_prefix {
                    assert!(layout.distinct.is_some());
                    assert_eq!(off, 100);
                    intervals.push((off, off + prefix::BLOCK));
                }
                if let Some(off) = layout.frequency {
                    assert!(layout.distinct.is_some() && layout.ordered_prefix.is_some());
                    assert_eq!(off, 2148);
                    intervals.push((off, off + freq::BLOCK));
                }
                for slot in 0..integer_slots {
                    let off = layout.integer_frequency(slot).unwrap();
                    intervals.push((off, off + integer::SIZE));
                }
                assert!(layout.integer_frequency(integer_slots).is_none());
                if let Some(off) = layout.sorted_distinct {
                    assert_eq!(off, sorted_off);
                    intervals.push((off, off + sorted::SIZE));
                }
                if let Some(off) = layout.grouped_lengths {
                    assert_eq!(off, gl_off);
                    intervals.push((off, off + grouped_lengths::SIZE));
                }
                if let Some(off) = layout.frequency_sets {
                    assert_eq!(off, sets_off);
                    intervals.push((off, off + sets::HEADER));
                }
                if let Some(off) = layout.text_lengths {
                    assert_eq!(off, text_off);
                    intervals.push((off, off + text::SIZE));
                }
                if let Some(off) = layout.grouped_pairs {
                    assert_eq!(off, pairs_off);
                    intervals.push((off, off + pairs::HEADER));
                }

                let mut cursor = PAR1_LEN;
                for (start, end) in intervals {
                    assert_eq!(
                        start, cursor,
                        "gap or overlap at bits={bits}, slots={integer_slots}"
                    );
                    assert!(end > start);
                    cursor = end;
                }
                assert_eq!(cursor, layout.header_end);
                assert_eq!(layout.reserved_bytes(), cursor - PAR1_LEN);
            }
        }
        assert_eq!(tested, 2304);
    }

    #[test]
    fn non_contiguous_integer_slots_stop_at_first_gap() {
        let mut metadata = HashMap::new();
        metadata.insert(integer::metadata_key(0), "a".to_owned());
        metadata.insert(integer::metadata_key(2), "c".to_owned());
        let schema =
            Schema::new(vec![Field::new("a", DataType::Int64, true)]).with_metadata(metadata);
        let layout = SegmentHeaderLayout::from_schema(&schema);
        assert_eq!(layout.integer_frequency_slots, 1);
        assert_eq!(layout.integer_frequency_base, 4);
        assert_eq!(layout.sorted_distinct_offset(), 4 + integer::SIZE);
    }

    #[test]
    fn implication_chain_distinct_ordered_frequency() {
        // Frequency alone reserves distinct + ordered_prefix + frequency.
        let freq_only = SegmentHeaderLayout::from_flags(
            false, false, true, 0, false, false, false, false, false,
        );
        assert_eq!(freq_only.distinct, Some(4));
        assert_eq!(freq_only.ordered_prefix, Some(100));
        assert_eq!(freq_only.frequency, Some(2148));
        assert_eq!(freq_only.header_end, 2148 + 32768);

        // Ordered prefix alone reserves distinct + ordered_prefix.
        let ord_only = SegmentHeaderLayout::from_flags(
            false, true, false, 0, false, false, false, false, false,
        );
        assert_eq!(ord_only.distinct, Some(4));
        assert_eq!(ord_only.ordered_prefix, Some(100));
        assert_eq!(ord_only.frequency, None);
        assert_eq!(ord_only.header_end, 2148);
    }
}
