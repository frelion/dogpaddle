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
}
