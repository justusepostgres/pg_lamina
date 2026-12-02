//! Exact weighted statistics using the shared bounded Parquet parser.
pub use super::super::decoder::{Error, MAX_GROUPS};
use datafusion::parquet::column::page::PageReader;
type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Decoded {
    pub sum: i128,
    pub absolute_sum: u128,
    pub non_null: u64,
    pub nulls: u64,
    pub rows: u64,
    pub minimum: Option<i32>,
    pub maximum: Option<i32>,
}
impl Decoded {
    pub fn merge(&mut self, part: &Self) -> Result<()> {
        if part.non_null.checked_add(part.nulls) != Some(part.rows) {
            return Err("inconsistent partial counts".into());
        }
        let sum = self.sum.checked_add(part.sum).ok_or("sum overflow")?;
        let absolute_sum = self
            .absolute_sum
            .checked_add(part.absolute_sum)
            .ok_or("absolute sum overflow")?;
        let non_null = self
            .non_null
            .checked_add(part.non_null)
            .ok_or("count overflow")?;
        let nulls = self
            .nulls
            .checked_add(part.nulls)
            .ok_or("null count overflow")?;
        let rows = self
            .rows
            .checked_add(part.rows)
            .ok_or("row count overflow")?;
        let minimum = self.minimum.into_iter().chain(part.minimum).min();
        let maximum = self.maximum.into_iter().chain(part.maximum).max();
        *self = Self {
            sum,
            absolute_sum,
            non_null,
            nulls,
            rows,
            minimum,
            maximum,
        };
        Ok(())
    }
}

fn add(result: &mut Decoded, value: i32, count: u64) -> Result<()> {
    if count == 0 {
        return Ok(());
    }
    result.non_null = result.non_null.checked_add(count).ok_or("count overflow")?;
    let contribution = i128::from(value) * i128::from(count);
    result.sum = result.sum.checked_add(contribution).ok_or("sum overflow")?;
    result.absolute_sum = result
        .absolute_sum
        .checked_add(contribution.unsigned_abs())
        .ok_or("absolute sum overflow")?;
    result.minimum = Some(result.minimum.map_or(value, |v| v.min(value)));
    result.maximum = Some(result.maximum.map_or(value, |v| v.max(value)));
    Ok(())
}
pub fn decode(
    pages: &mut dyn PageReader,
    max_definition: i16,
    expected_rows: u64,
    max_groups: usize,
) -> Result<Decoded> {
    if max_groups == 0 || max_groups > MAX_GROUPS {
        return Err("unsupported decoding limits".into());
    }
    let mut result = Decoded::default();
    let (rows, nulls) = super::super::decoder::decode_into(
        pages,
        max_definition,
        expected_rows,
        |value, count| add(&mut result, value, count),
    )?;
    result.rows = rows;
    result.nulls = nulls;
    if result.non_null.checked_add(nulls) != Some(rows) {
        return Err("inconsistent decoded counts".into());
    }
    Ok(result)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn partial_merges_are_checked_before_mutation() {
        let mut total = Decoded::default();
        let part = Decoded {
            sum: -4,
            absolute_sum: 8,
            non_null: 3,
            nulls: 2,
            rows: 5,
            minimum: Some(-3),
            maximum: Some(2),
        };
        total.merge(&part).unwrap();
        total.merge(&part).unwrap();
        assert_eq!(
            (
                total.rows,
                total.non_null,
                total.nulls,
                total.sum,
                total.absolute_sum
            ),
            (10, 6, 4, -8, 16)
        );
        let invalid = Decoded {
            rows: 1,
            ..Decoded::default()
        };
        assert!(total.merge(&invalid).is_err());
        let huge = Decoded {
            rows: u64::MAX,
            nulls: u64::MAX,
            ..Decoded::default()
        };
        assert!(total.merge(&huge).is_err());
        assert_eq!((total.rows, total.sum), (10, -8));
    }
    #[test]
    fn weighted_statistics_preserve_cancellation_and_extremes() {
        let mut result = Decoded::default();
        add(&mut result, i32::MIN, 2).unwrap();
        add(&mut result, i32::MAX, 2).unwrap();
        add(&mut result, 0, 4).unwrap();
        assert_eq!(
            (result.non_null, result.sum, result.absolute_sum),
            (8, -2, 8589934590)
        );
        assert_eq!(
            (result.minimum, result.maximum),
            (Some(i32::MIN), Some(i32::MAX))
        );
        let mut large = Decoded::default();
        add(&mut large, i32::MIN, u64::MAX).unwrap();
        assert!(add(&mut large, 1, 1).is_err());
    }
}
