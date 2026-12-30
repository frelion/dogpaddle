//! Pure-Rust proleptic Gregorian `DATE`, `TIMESTAMP`, and `TIMESTAMPTZ` codec.
//!
//! Canonical internal representations:
//! - `DATE`: days since `1970-01-01` (`i32`).
//! - `TIMESTAMP`: microseconds since `1970-01-01 00:00:00` (`i64`, timezone-naive).
//! - `TIMESTAMPTZ`: UTC microseconds since `1970-01-01 00:00:00+00` (`i64`).
//!
//! Formatting always uses `div_euclid`/`rem_euclid` so pre-1970 values roundtrip
//! accurately, and `TIMESTAMPTZ` always emits explicit `+00` for session
//! `TimeZone` independence. Non-finite values (`infinity`/`-infinity`) and `BC`
//! dates are rejected fail-closed.

use super::ValueError;

pub const US_PER_SEC: i64 = 1_000_000;
pub const US_PER_DAY: i64 = 86_400 * US_PER_SEC;

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Howard Hinnant's proleptic Gregorian `days_from_civil` (epoch `1970-01-01 = 0`).
pub fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i32> {
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return None;
    }
    let dim = days_in_month(year, month);
    if day < 1 || day > dim {
        return None;
    }
    let y = i64::from(year) - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400; // [0, 399]
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    let days = era * 146_097 + doe - 719_468;
    i32::try_from(days).ok()
}

/// Howard Hinnant's proleptic Gregorian `civil_from_days` (epoch `1970-01-01 = 0`).
pub fn civil_from_days(days: i32) -> (i32, u32, u32) {
    let z = i64::from(days) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = y + if m <= 2 { 1 } else { 0 };
    (year as i32, m as u32, d as u32)
}

fn reject_special(ty: &'static str, s: &str) -> Result<(), ValueError> {
    let lower = s.to_ascii_lowercase();
    if lower == "infinity" || lower == "-infinity" || lower.ends_with(" bc") {
        return Err(ValueError::InvalidValue {
            ty,
            detail: format!("unsupported special date/time literal '{s}'"),
        });
    }
    Ok(())
}

fn parse_ascii_uint(ty: &'static str, raw: &str, full: &str) -> Result<u32, ValueError> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ValueError::InvalidValue {
            ty,
            detail: full.to_string(),
        });
    }
    raw.parse::<u32>().map_err(|_| ValueError::InvalidValue {
        ty,
        detail: full.to_string(),
    })
}

fn parse_date_part(ty: &'static str, date_s: &str, full: &str) -> Result<i32, ValueError> {
    let mut parts = date_s.split('-');
    let (Some(ys), Some(ms), Some(ds), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(ValueError::InvalidValue {
            ty,
            detail: full.to_string(),
        });
    };
    if ys.len() != 4 || ms.len() != 2 || ds.len() != 2 {
        return Err(ValueError::InvalidValue {
            ty,
            detail: full.to_string(),
        });
    }
    let y = parse_ascii_uint(ty, ys, full)? as i32;
    let m = parse_ascii_uint(ty, ms, full)?;
    let d = parse_ascii_uint(ty, ds, full)?;
    days_from_civil(y, m, d).ok_or_else(|| ValueError::InvalidValue {
        ty,
        detail: full.to_string(),
    })
}

fn parse_time_us(ty: &'static str, time_s: &str, full: &str) -> Result<i64, ValueError> {
    let (hms, frac_s) = match time_s.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (time_s, None),
    };
    let mut parts = hms.split(':');
    let (Some(hs), Some(ms), Some(ss), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(ValueError::InvalidValue {
            ty,
            detail: full.to_string(),
        });
    };
    let hh = parse_ascii_uint(ty, hs, full)?;
    let mm = parse_ascii_uint(ty, ms, full)?;
    let ss = parse_ascii_uint(ty, ss, full)?;
    if hh > 23 || mm > 59 || ss > 59 {
        return Err(ValueError::InvalidValue {
            ty,
            detail: full.to_string(),
        });
    }
    let frac_us = match frac_s {
        None => 0i64,
        Some(f) if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) => {
            return Err(ValueError::InvalidValue {
                ty,
                detail: full.to_string(),
            });
        }
        Some(f) => {
            let mut acc = 0i64;
            let bytes = f.as_bytes();
            for i in 0..6 {
                let d = bytes.get(i).map_or(0, |&b| i64::from(b - b'0'));
                acc = acc * 10 + d;
            }
            if bytes.len() > 6 && bytes[6] >= b'5' {
                acc += 1;
            }
            acc
        }
    };
    let secs = i64::from(hh) * 3600 + i64::from(mm) * 60 + i64::from(ss);
    Ok(secs * US_PER_SEC + frac_us)
}

fn parse_tz_offset_us(off_s: &str, full: &str) -> Result<i64, ValueError> {
    if off_s == "Z" || off_s == "z" {
        return Ok(0);
    }
    let (sign, rest) = match off_s.as_bytes().first() {
        Some(b'+') => (1i64, &off_s[1..]),
        Some(b'-') => (-1i64, &off_s[1..]),
        _ => {
            return Err(ValueError::InvalidValue {
                ty: "timestamptz",
                detail: full.to_string(),
            });
        }
    };
    let mut parts = rest.split(':');
    let hh = parse_ascii_uint("timestamptz", parts.next().unwrap_or(""), full)?;
    let mm = match parts.next() {
        Some(m) => parse_ascii_uint("timestamptz", m, full)?,
        None => 0,
    };
    let ss = match parts.next() {
        Some(s) => parse_ascii_uint("timestamptz", s, full)?,
        None => 0,
    };
    if parts.next().is_some() || hh > 15 || mm > 59 || ss > 59 {
        return Err(ValueError::InvalidValue {
            ty: "timestamptz",
            detail: full.to_string(),
        });
    }
    Ok(sign * (i64::from(hh) * 3600 + i64::from(mm) * 60 + i64::from(ss)) * US_PER_SEC)
}

fn split_date_time<'a>(ty: &'static str, s: &'a str) -> Result<(&'a str, &'a str), ValueError> {
    let trimmed = s.trim();
    reject_special(ty, trimmed)?;
    trimmed
        .split_once([' ', 'T'])
        .ok_or_else(|| ValueError::InvalidValue {
            ty,
            detail: s.to_string(),
        })
}

fn split_time_and_tz(rest: &str) -> Result<(&str, &str), ValueError> {
    if let Some(t) = rest.strip_suffix(['Z', 'z']) {
        return Ok((t, "Z"));
    }
    let idx = rest
        .rfind(['+', '-'])
        .ok_or_else(|| ValueError::InvalidValue {
            ty: "timestamptz",
            detail: format!("missing timezone offset in '{rest}'"),
        })?;
    Ok((&rest[..idx], &rest[idx..]))
}

pub fn parse_pg_date(s: &str) -> Result<i32, ValueError> {
    let trimmed = s.trim();
    reject_special("date", trimmed)?;
    parse_date_part("date", trimmed, s)
}

pub fn format_pg_date(days: i32) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

pub fn parse_pg_timestamp(s: &str) -> Result<i64, ValueError> {
    let (date_s, time_s) = split_date_time("timestamp", s)?;
    let days = parse_date_part("timestamp", date_s, s)?;
    let time_us = parse_time_us("timestamp", time_s, s)?;
    Ok(i64::from(days) * US_PER_DAY + time_us)
}

pub fn format_pg_timestamp(us: i64) -> String {
    let days = us.div_euclid(US_PER_DAY) as i32;
    let day_us = us.rem_euclid(US_PER_DAY);
    let secs = day_us / US_PER_SEC;
    let frac = day_us % US_PER_SEC;
    let hh = secs / 3600;
    let mm = (secs % 3600) / 60;
    let ss = secs % 60;
    let (y, m, d) = civil_from_days(days);
    if frac == 0 {
        format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}")
    } else {
        let frac_s = format!("{frac:06}");
        let trimmed = frac_s.trim_end_matches('0');
        format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{trimmed}")
    }
}

pub fn parse_pg_timestamptz(s: &str) -> Result<i64, ValueError> {
    let (date_s, rest) = split_date_time("timestamptz", s)?;
    let (time_s, off_s) = split_time_and_tz(rest)?;
    let days = parse_date_part("timestamptz", date_s, s)?;
    let time_us = parse_time_us("timestamptz", time_s, s)?;
    let off_us = parse_tz_offset_us(off_s, s)?;
    Ok(i64::from(days) * US_PER_DAY + time_us - off_us)
}

pub fn format_pg_timestamptz(us: i64) -> String {
    format!("{}+00", format_pg_timestamp(us))
}

fn decimal_from_scaled_i64(val: i64, scale_digits: usize) -> crate::types::PgNumeric {
    use crate::types::PgNumeric;
    let factor = 10i64.pow(scale_digits as u32);
    let abs = val.unsigned_abs() as i128;
    let whole = abs / i128::from(factor);
    let frac = abs % i128::from(factor);
    let text = if val < 0 {
        format!("-{whole}.{frac:0width$}", width = scale_digits)
    } else {
        format!("{whole}.{frac:0width$}", width = scale_digits)
    };
    PgNumeric::parse(&text).expect("formatted scaled decimal must parse")
}

/// Truncate a timezone-naive `TIMESTAMP` (microseconds since 1970-01-01) to `field`.
pub(crate) fn date_trunc_timestamp(field: &str, us: i64) -> Result<i64, String> {
    let f = field.to_ascii_lowercase();
    let days = us.div_euclid(US_PER_DAY) as i32;
    match f.as_str() {
        "microseconds" => Ok(us),
        "milliseconds" => Ok(us.div_euclid(1_000) * 1_000),
        "second" => Ok(us.div_euclid(US_PER_SEC) * US_PER_SEC),
        "minute" => Ok(us.div_euclid(60 * US_PER_SEC) * (60 * US_PER_SEC)),
        "hour" => Ok(us.div_euclid(3_600 * US_PER_SEC) * (3_600 * US_PER_SEC)),
        "day" => Ok(i64::from(days) * US_PER_DAY),
        "week" => {
            // 1970-01-01 (day 0) is Thursday; ISO week starts on Monday.
            let since_mon = (i64::from(days) + 3).rem_euclid(7);
            Ok((i64::from(days) - since_mon) * US_PER_DAY)
        }
        "month" | "quarter" | "year" => {
            let (y, m, _) = civil_from_days(days);
            let target_m = match f.as_str() {
                "month" => m,
                "quarter" => ((m - 1) / 3) * 3 + 1,
                _ => 1,
            };
            let trunc_days = days_from_civil(y, target_m, 1)
                .ok_or_else(|| format!("date_trunc('{field}') overflow for year {y}"))?;
            Ok(i64::from(trunc_days) * US_PER_DAY)
        }
        _ => Err(format!(
            "unsupported DATE_TRUNC unit '{field}' (supported: microseconds, milliseconds, second, minute, hour, day, week, month, quarter, year)"
        )),
    }
}

fn extract_from_parts(field: &str, days: i32, day_us: i64) -> Result<crate::types::PgNumeric, String> {
    use crate::types::PgNumeric;
    let f = field.to_ascii_lowercase();
    let (y, m, d) = civil_from_days(days);
    let secs = day_us / US_PER_SEC;
    let frac = day_us % US_PER_SEC;
    let ss = secs % 60;
    let total_us = i64::from(days) * US_PER_DAY + day_us;
    match f.as_str() {
        "year" => Ok(PgNumeric::from_i64(i64::from(y))),
        "quarter" => Ok(PgNumeric::from_i64(i64::from((m - 1) / 3 + 1))),
        "month" => Ok(PgNumeric::from_i64(i64::from(m))),
        "day" => Ok(PgNumeric::from_i64(i64::from(d))),
        "dow" => Ok(PgNumeric::from_i64((i64::from(days) + 4).rem_euclid(7))),
        "isodow" => Ok(PgNumeric::from_i64((i64::from(days) + 3).rem_euclid(7) + 1)),
        "doy" => {
            let jan1 = days_from_civil(y, 1, 1).expect("Jan 1 must be valid");
            Ok(PgNumeric::from_i64(i64::from(days - jan1 + 1)))
        }
        "hour" => Ok(PgNumeric::from_i64(secs / 3600)),
        "minute" => Ok(PgNumeric::from_i64((secs % 3600) / 60)),
        "second" => Ok(decimal_from_scaled_i64(ss * US_PER_SEC + frac, 6)),
        "milliseconds" => Ok(decimal_from_scaled_i64(ss * US_PER_SEC + frac, 3)),
        "microseconds" => Ok(PgNumeric::from_i64(ss * US_PER_SEC + frac)),
        "epoch" => Ok(decimal_from_scaled_i64(total_us, 6)),
        _ => Err(format!(
            "unsupported EXTRACT field '{field}' (supported: year, quarter, month, day, dow, isodow, doy, hour, minute, second, milliseconds, microseconds, epoch)"
        )),
    }
}

pub(crate) fn extract_date(field: &str, days: i32) -> Result<crate::types::PgNumeric, String> {
    if field.eq_ignore_ascii_case("epoch") {
        return Ok(crate::types::PgNumeric::from_i64(i64::from(days) * 86_400));
    }
    extract_from_parts(field, days, 0)
}

pub(crate) fn extract_timestamp(field: &str, us: i64) -> Result<crate::types::PgNumeric, String> {
    let days = us.div_euclid(US_PER_DAY) as i32;
    let day_us = us.rem_euclid(US_PER_DAY);
    extract_from_parts(field, days, day_us)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_roundtrip_and_leap_years() {
        for s in ["1970-01-01", "1969-12-31", "1900-02-28", "2000-02-29", "2024-02-29", "2026-12-28"] {
            let d = parse_pg_date(s).unwrap();
            assert_eq!(format_pg_date(d), s);
        }
        assert_eq!(parse_pg_date("1970-01-01").unwrap(), 0);
        assert_eq!(parse_pg_date("1969-12-31").unwrap(), -1);
        assert!(parse_pg_date("1900-02-29").is_err());
        assert!(parse_pg_date("2025-02-29").is_err());
        assert!(parse_pg_date("infinity").is_err());
        assert!(parse_pg_date("-infinity").is_err());
        assert!(parse_pg_date("0001-01-01 BC").is_err());
    }

    #[test]
    fn timestamp_pre_epoch_and_fractional_roundtrip() {
        for (input, expected) in [
            ("1970-01-01 00:00:00", "1970-01-01 00:00:00"),
            ("1969-12-31 23:59:59.5", "1969-12-31 23:59:59.5"),
            ("1969-12-31 23:59:59.000001", "1969-12-31 23:59:59.000001"),
            ("2026-03-15T12:34:56.123400", "2026-03-15 12:34:56.1234"),
        ] {
            let ts = parse_pg_timestamp(input).unwrap();
            assert_eq!(format_pg_timestamp(ts), expected);
        }
        assert_eq!(parse_pg_timestamp("1969-12-31 23:59:59.5").unwrap(), -500_000);
        assert!(parse_pg_timestamp("infinity").is_err());
    }

    #[test]
    fn timestamptz_offsets_normalize_to_utc() {
        let base = parse_pg_timestamptz("2026-06-01 12:00:00Z").unwrap();
        assert_eq!(parse_pg_timestamptz("2026-06-01 20:00:00+08").unwrap(), base);
        assert_eq!(parse_pg_timestamptz("2026-06-01 06:30:00-05:30").unwrap(), base);
        assert_eq!(format_pg_timestamptz(base), "2026-06-01 12:00:00+00");
        assert!(parse_pg_timestamptz("2026-06-01 12:00:00").is_err());
        assert!(parse_pg_timestamptz("-infinity").is_err());
    }

    #[test]
    fn date_trunc_and_extract_match_pg_semantics() {
        let ts = parse_pg_timestamp("2026-05-17 14:35:42.125").unwrap(); // Sunday
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("year", ts).unwrap()), "2026-01-01 00:00:00");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("quarter", ts).unwrap()), "2026-04-01 00:00:00");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("month", ts).unwrap()), "2026-05-01 00:00:00");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("week", ts).unwrap()), "2026-05-11 00:00:00");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("day", ts).unwrap()), "2026-05-17 00:00:00");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("hour", ts).unwrap()), "2026-05-17 14:00:00");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("minute", ts).unwrap()), "2026-05-17 14:35:00");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("second", ts).unwrap()), "2026-05-17 14:35:42");
        assert!(date_trunc_timestamp("century", ts).is_err());

        assert_eq!(extract_timestamp("year", ts).unwrap().to_pg_string(), "2026");
        assert_eq!(extract_timestamp("quarter", ts).unwrap().to_pg_string(), "2");
        assert_eq!(extract_timestamp("dow", ts).unwrap().to_pg_string(), "0");
        assert_eq!(extract_timestamp("isodow", ts).unwrap().to_pg_string(), "7");
        assert_eq!(extract_timestamp("second", ts).unwrap().to_pg_string(), "42.125000");
        assert_eq!(extract_timestamp("milliseconds", ts).unwrap().to_pg_string(), "42125.000");
        assert_eq!(extract_timestamp("microseconds", ts).unwrap().to_pg_string(), "42125000");

        let leap = parse_pg_date("2024-12-31").unwrap();
        assert_eq!(extract_date("doy", leap).unwrap().to_pg_string(), "366");
        assert_eq!(extract_date("hour", leap).unwrap().to_pg_string(), "0");
        assert_eq!(extract_date("epoch", leap).unwrap().to_pg_string(), "1735603200");
        let pre = parse_pg_timestamp("1969-12-31 23:59:59.5").unwrap();
        assert_eq!(extract_timestamp("epoch", pre).unwrap().to_pg_string(), "-0.500000");
        assert_eq!(format_pg_timestamp(date_trunc_timestamp("day", pre).unwrap()), "1969-12-31 00:00:00");
    }
}
