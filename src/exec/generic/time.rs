//! Proleptic-Gregorian calendar helpers (UTC) for the generic evaluator.

pub(crate) const US_PER_SEC: i64 = 1_000_000;
pub(crate) const US_PER_MIN: i64 = 60 * US_PER_SEC;
pub(crate) const US_PER_HOUR: i64 = 60 * US_PER_MIN;
pub(crate) const US_PER_DAY: i64 = 24 * US_PER_HOUR;

#[inline]
pub(crate) fn floor_div(a: i64, b: i64) -> i64 {
    let q = a / b;
    if (a % b != 0) && ((a < 0) != (b < 0)) {
        q - 1
    } else {
        q
    }
}

/// Days since 1970-01-01 -> (year, month 1..=12, day 1..=31).
#[inline]
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// (year, month, day) -> days since 1970-01-01.
#[inline]
pub(crate) fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let (m, d) = (m as u64, d as u64);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

pub(crate) fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

pub(crate) fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if is_leap(y) {
                29
            } else {
                28
            }
        }
    }
}

/// ISO weekday: Monday = 1 .. Sunday = 7.
#[inline]
pub(crate) fn iso_weekday(days: i64) -> i64 {
    // 1970-01-01 was a Thursday (4).
    (days + 3).rem_euclid(7) + 1
}

pub(crate) fn day_of_year(days: i64) -> i64 {
    let (y, _, _) = civil_from_days(days);
    days - days_from_civil(y, 1, 1) + 1
}

/// Add `months` calendar months to a day number, clamping the day of month.
pub(crate) fn add_months_days(days: i64, months: i64) -> i64 {
    let (y, m, d) = civil_from_days(days);
    let total = y * 12 + (m as i64 - 1) + months;
    let ny = total.div_euclid(12);
    let nm = (total.rem_euclid(12) + 1) as u32;
    let nd = d.min(days_in_month(ny, nm));
    days_from_civil(ny, nm, nd)
}

pub(crate) fn add_months_us(us: i64, months: i64) -> i64 {
    let days = floor_div(us, US_PER_DAY);
    let rem = us - days * US_PER_DAY;
    add_months_days(days, months) * US_PER_DAY + rem
}

/// Truncation units shared by `date_trunc` and the ClickHouse `toStartOf*` family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl Unit {
    pub(crate) fn parse(s: &str) -> Option<Self> {
        let s = s.trim().trim_matches('\'').to_ascii_lowercase();
        Some(match s.trim_end_matches('s') {
            "microsecond" | "us" | "u" => Unit::Microsecond,
            "millisecond" | "ms" => Unit::Millisecond,
            "second" | "sec" | "ss" | "s" => Unit::Second,
            "minute" | "min" | "mi" | "n" => Unit::Minute,
            "hour" | "hh" | "h" => Unit::Hour,
            "day" | "dd" | "d" => Unit::Day,
            "week" | "wk" | "ww" => Unit::Week,
            "month" | "mm" | "m" => Unit::Month,
            "quarter" | "qq" | "q" => Unit::Quarter,
            "year" | "yyyy" | "yy" => Unit::Year,
            _ => return None,
        })
    }

    pub(crate) fn fixed_us(self) -> Option<i64> {
        Some(match self {
            Unit::Microsecond => 1,
            Unit::Millisecond => 1_000,
            Unit::Second => US_PER_SEC,
            Unit::Minute => US_PER_MIN,
            Unit::Hour => US_PER_HOUR,
            Unit::Day => US_PER_DAY,
            Unit::Week => 7 * US_PER_DAY,
            _ => return None,
        })
    }

    pub(crate) fn months(self) -> Option<i64> {
        match self {
            Unit::Month => Some(1),
            Unit::Quarter => Some(3),
            Unit::Year => Some(12),
            _ => None,
        }
    }
}

/// Truncate microseconds to the start of `n` x `unit` (weeks start on Monday).
pub(crate) fn trunc_us(us: i64, unit: Unit, n: i64) -> i64 {
    let n = n.max(1);
    match unit {
        Unit::Week => {
            let days = floor_div(us, US_PER_DAY);
            let monday = days - (iso_weekday(days) - 1);
            // Align multi-week buckets on the Monday 1969-12-29 epoch.
            let base = -3i64;
            let k = floor_div(monday - base, 7 * n);
            (base + k * 7 * n) * US_PER_DAY
        }
        Unit::Month | Unit::Quarter | Unit::Year => {
            let days = floor_div(us, US_PER_DAY);
            trunc_months_days(days, unit.months().unwrap() * n) * US_PER_DAY
        }
        _ => {
            let step = unit.fixed_us().unwrap() * n;
            floor_div(us, step) * step
        }
    }
}

/// Truncate a day number to the start of a `step_months`-month bucket.
pub(crate) fn trunc_months_days(days: i64, step_months: i64) -> i64 {
    let (y, m, _) = civil_from_days(days);
    let total = y * 12 + (m as i64 - 1);
    let t = floor_div(total, step_months) * step_months;
    days_from_civil(t.div_euclid(12), (t.rem_euclid(12) + 1) as u32, 1)
}

pub(crate) fn trunc_days(days: i64, unit: Unit, n: i64) -> i64 {
    floor_div(trunc_us(days * US_PER_DAY, unit, n), US_PER_DAY)
}

/// Relative ordinal of `us` in `unit` (used by `dateDiff`, which counts crossed boundaries).
pub(crate) fn relative_num(us: i64, unit: Unit) -> i64 {
    match unit {
        Unit::Month | Unit::Quarter | Unit::Year => {
            let (y, m, _) = civil_from_days(floor_div(us, US_PER_DAY));
            let months = y * 12 + (m as i64 - 1);
            floor_div(months, unit.months().unwrap())
        }
        Unit::Week => floor_div(trunc_us(us, Unit::Week, 1), 7 * US_PER_DAY),
        _ => floor_div(us, unit.fixed_us().unwrap()),
    }
}

/// Parse `YYYY-MM-DD` to a day number.
pub(crate) fn parse_date(s: &str) -> Option<i64> {
    let s = s.trim();
    let mut it = s.splitn(3, '-');
    let y_part = it.next()?;
    let m_part = it.next()?;
    let d_part = it.next()?;
    if [y_part, m_part, d_part]
        .iter()
        .any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let y: i64 = y_part.parse().ok()?;
    let m: u32 = m_part.parse().ok()?;
    let d: u32 = d_part.parse().ok()?;
    if y < 1 || !(1..=12).contains(&m) || d == 0 || d > days_in_month(y, m) {
        return None;
    }
    Some(days_from_civil(y, m, d))
}

/// Parse `YYYY-MM-DD[ T]HH:MM[:SS[.ffffff]]` (or a bare date) to microseconds,
/// enforcing PG17 calendar/time bounds and leap-second (`:60`) rollover.
pub(crate) fn parse_timestamp(s: &str) -> Option<i64> {
    let s = s.trim();
    let (date_part, time_part) = match s
        .split_once(' ')
        .or_else(|| s.split_once('T'))
        .or_else(|| s.split_once('t'))
    {
        Some((d, t)) => (d, Some(t.trim_start().trim_end_matches('Z'))),
        None => (s, None),
    };
    let days = parse_date(date_part)?;
    let Some(t) = time_part else {
        return days.checked_mul(US_PER_DAY);
    };
    let (hms, frac) = match t.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (t, None),
    };
    let parts: Vec<&str> = hms.split(':').collect();
    if (parts.len() != 2 && parts.len() != 3)
        || parts
            .iter()
            .any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let hh: i64 = parts[0].parse().ok()?;
    let mm: i64 = parts[1].parse().ok()?;
    let mut ss: i64 = if parts.len() == 3 {
        parts[2].parse().ok()?
    } else {
        0
    };
    let valid_input_hms =
        ((0..=23).contains(&hh) && (0..=59).contains(&mm) && (0..=60).contains(&ss))
            || (hh == 24 && mm == 0 && ss == 0);
    if !valid_input_hms {
        return None;
    }
    let mut micros = 0i64;
    if let Some(f) = frac {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let fb = f.as_bytes();
        let mut base = 0i64;
        for i in 0..6 {
            let d = if i < fb.len() {
                (fb[i] - b'0') as i64
            } else {
                0
            };
            base = base * 10 + d;
        }
        if fb.len() > 6 {
            let d7 = fb[6];
            let round_up = if d7 > b'5' {
                true
            } else if d7 == b'5' {
                let has_nonzero_tail = fb[7..].iter().any(|&b| b != b'0');
                has_nonzero_tail || (base % 2 != 0)
            } else {
                false
            };
            if round_up {
                base += 1;
            }
        }
        if base == 1_000_000 {
            ss += 1;
            base = 0;
        }
        micros = base;
    }
    let day_micros = hh
        .checked_mul(US_PER_HOUR)?
        .checked_add(mm.checked_mul(US_PER_MIN)?)?
        .checked_add(ss.checked_mul(US_PER_SEC)?)?
        .checked_add(micros)?;
    if day_micros > US_PER_DAY {
        return None;
    }
    days.checked_mul(US_PER_DAY)?.checked_add(day_micros)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calendar_roundtrip() {
        for d in [-800_000i64, -1, 0, 1, 15_887, 19_000, 2_000_000] {
            let (y, m, dd) = civil_from_days(d);
            assert_eq!(days_from_civil(y, m, dd), d);
        }
        assert_eq!(iso_weekday(0), 4); // Thursday
        assert_eq!(parse_date("2013-07-01"), Some(15_887));
        assert_eq!(
            parse_timestamp("2013-07-01 10:20:30.5"),
            Some(
                15_887 * US_PER_DAY
                    + 10 * US_PER_HOUR
                    + 20 * US_PER_MIN
                    + 30 * US_PER_SEC
                    + 500_000
            )
        );
        // 2013-07-03 (Wed) -> Monday 2013-07-01.
        assert_eq!(trunc_days(15_889, Unit::Week, 1), 15_887);
        assert_eq!(trunc_days(15_889, Unit::Month, 1), 15_887);
        assert_eq!(
            add_months_days(days_from_civil(2013, 1, 31), 1),
            days_from_civil(2013, 2, 28)
        );
    }
}
