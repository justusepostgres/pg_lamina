//! Exact integer statistics from encoded frequencies. SQL admission and output
//! typing belong to the caller; no affine-expression rewrite is performed here.
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq)]
pub struct Statistics {
    pub non_null: u64,
    pub rows: u64,
    pub sum: i128,
    pub absolute_sum: u128,
}

pub fn statistics(counts: &BTreeMap<i32, u64>, nulls: u64) -> Result<Statistics, &'static str> {
    let mut result = Statistics {
        non_null: 0,
        rows: nulls,
        sum: 0,
        absolute_sum: 0,
    };
    for (&key, &count) in counts {
        if count == 0 {
            return Err("zero frequency");
        }
        result.non_null = result.non_null.checked_add(count).ok_or("count overflow")?;
        result.rows = result.rows.checked_add(count).ok_or("row count overflow")?;
        let contribution = i128::from(key) * i128::from(count);
        result.sum = result.sum.checked_add(contribution).ok_or("sum overflow")?;
        result.absolute_sum = result
            .absolute_sum
            .checked_add(contribution.unsigned_abs())
            .ok_or("absolute sum overflow")?;
    }
    Ok(result)
}

impl Statistics {
    pub fn signed_sum(&self) -> Result<Option<i64>, &'static str> {
        if self.non_null == 0 {
            return Ok(None);
        }
        // Every possible partial sum fits, independent of parallel ordering.
        // Fall back even if cancellation makes the final sum representable.
        if self.absolute_sum > i64::MAX as u128 {
            return Err("signed partial sum may overflow");
        }
        Ok(Some(
            i64::try_from(self.sum).map_err(|_| "signed sum overflow")?,
        ))
    }
    /// Match Float64 AVG only while every possible integer partial sum and
    /// the non-null count are exactly representable, regardless of partitioning.
    pub fn average(&self) -> Result<Option<f64>, &'static str> {
        if self.non_null == 0 {
            return Ok(None);
        }
        const EXACT: u128 = 1u128 << 53;
        if self.absolute_sum > EXACT || u128::from(self.non_null) > EXACT {
            return Err("floating average may depend on accumulation order");
        }
        Ok(Some(self.sum as f64 / self.non_null as f64))
    }
    pub fn unsigned_sum(&self) -> Result<Option<u64>, &'static str> {
        if self.non_null == 0 {
            return Ok(None);
        }
        // The caller also validates that all keys fit an unsigned source type.
        if self.sum < 0 || self.absolute_sum != self.sum as u128 {
            return Err("negative unsigned input");
        }
        Ok(Some(
            u64::try_from(self.sum).map_err(|_| "unsigned sum overflow")?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_empty_and_zero_are_distinct() {
        for nulls in [0, 1, 100] {
            let s = statistics(&BTreeMap::new(), nulls).unwrap();
            assert_eq!(s.rows, nulls);
            assert_eq!(s.signed_sum().unwrap(), None);
            assert_eq!(s.unsigned_sum().unwrap(), None);
        }
        let s = statistics(&BTreeMap::from([(0, 7)]), 3).unwrap();
        assert_eq!(
            (s.rows, s.non_null, s.signed_sum().unwrap()),
            (10, 7, Some(0))
        );
    }

    #[test]
    fn frequencies_match_independent_row_reduction() {
        let mut seed = 13u64;
        for length in [1, 7, 1024, 10000] {
            let mut counts = BTreeMap::new();
            let (mut nulls, mut non_null, mut sum) = (0, 0, 0i64);
            for _ in 0..length {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                if seed % 7 == 0 {
                    nulls += 1;
                    continue;
                }
                let value = ((seed >> 32) as i32) % 32768;
                *counts.entry(value).or_default() += 1;
                non_null += 1;
                sum += i64::from(value);
            }
            let s = statistics(&counts, nulls).unwrap();
            assert_eq!(s.rows, length);
            assert_eq!(s.non_null, non_null);
            assert_eq!(s.signed_sum().unwrap(), (non_null > 0).then_some(sum));
        }
    }

    #[test]
    fn count_and_partial_sum_overflow_request_fallback() {
        assert!(statistics(&BTreeMap::from([(1, u64::MAX)]), 1).is_err());
        assert!(statistics(&BTreeMap::from([(1, 0)]), 0).is_err());
        let s = statistics(
            &BTreeMap::from([(-1, i64::MAX as u64), (1, i64::MAX as u64)]),
            0,
        )
        .unwrap();
        assert_eq!(s.sum, 0);
        assert!(s.signed_sum().is_err());
        assert!(s.unsigned_sum().is_err());
        let s = statistics(&BTreeMap::from([(1, u64::MAX)]), 0).unwrap();
        assert!(s.signed_sum().is_err());
        assert_eq!(s.unsigned_sum().unwrap(), Some(u64::MAX));
    }
}

#[cfg(test)]
mod average_tests {
    use super::*;
    #[test]
    fn averages_preserve_nulls_and_reject_rounding_sensitive_input() {
        assert_eq!(
            statistics(&BTreeMap::new(), 10).unwrap().average().unwrap(),
            None
        );
        let s = statistics(&BTreeMap::from([(-3, 4), (7, 2)]), 9).unwrap();
        assert_eq!(s.average().unwrap(), Some(2.0 / 6.0));
        assert_eq!(
            statistics(&BTreeMap::from([(1, 1u64 << 53)]), 0)
                .unwrap()
                .average()
                .unwrap(),
            Some(1.0)
        );
        assert!(statistics(&BTreeMap::from([(1, (1u64 << 53) + 1)]), 0)
            .unwrap()
            .average()
            .is_err());
        assert!(statistics(
            &BTreeMap::from([(-1, (1u64 << 52) + 1), (1, (1u64 << 52) + 1)]),
            0
        )
        .unwrap()
        .average()
        .is_err());
        assert!(statistics(&BTreeMap::from([(0, (1u64 << 53) + 1)]), 0)
            .unwrap()
            .average()
            .is_err());
    }
}
