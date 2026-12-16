//! Timestamps (API-008 §Documents): RFC 3339 text, and microseconds since the
//! Unix epoch. The checker parses every timestamp in a program here, so no
//! backend reads one by rules of its own.

/// A shared source of RFC 3339 timestamps for an executor.
///
/// The source may be called concurrently by different transactions. Each
/// transaction that uses time samples it once, including each retry attempt.
/// An invalid timestamp causes the operation to fail with [`crate::Error::Invalid`].
pub type Clock = std::sync::Arc<dyn Fn() -> String + Send + Sync>;

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// The number `b` spells, if it is all digits.
fn num(b: &[u8]) -> Option<i64> {
    b.iter().try_fold(0, |n, c| {
        c.is_ascii_digit().then(|| n * 10 + i64::from(c - b'0'))
    })
}

/// Parses an RFC 3339 timestamp, `YYYY-MM-DDTHH:MM:SS[.f…](Z|±HH:MM)`, to
/// microseconds since the Unix epoch. As RFC 3339 allows, `T` and `Z` may be
/// lower case and a space may stand for the `T`. Digits past the microsecond
/// are dropped, and second 60 is the next minute's first. `None` for anything
/// else, and for an instant outside the years 1 to 9999 in UTC.
pub fn parse(s: &str) -> Option<i64> {
    let (head, rest) = s.as_bytes().split_at_checked(19)?;
    if head[4] != b'-'
        || head[7] != b'-'
        || !matches!(head[10], b'T' | b't' | b' ')
        || head[13] != b':'
        || head[16] != b':'
    {
        return None;
    }
    let (y, m, d) = (num(&head[..4])?, num(&head[5..7])?, num(&head[8..10])?);
    let (h, mi, sec) = (num(&head[11..13])?, num(&head[14..16])?, num(&head[17..])?);
    if !(1..=12).contains(&m) || d < 1 || d > month_days(y, m) || h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let (micros, zone) = match rest.strip_prefix(b".") {
        None => (0, rest),
        Some(f) => {
            let n = f.iter().take_while(|c| c.is_ascii_digit()).count();
            if n == 0 {
                return None;
            }
            let kept = n.min(6);
            (num(&f[..kept])? * 10i64.pow(6 - kept as u32), &f[n..])
        }
    };
    let offset_s = match zone {
        b"Z" | b"z" => 0,
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let (oh, om) = (num(&[*h1, *h2])?, num(&[*m1, *m2])?);
            if oh > 23 || om > 59 {
                return None;
            }
            (oh * 3600 + om * 60) * if *sign == b'+' { 1 } else { -1 }
        }
        _ => return None,
    };
    let secs = days_from_civil(y, m, d) * 86_400 + h * 3600 + mi * 60 + sec - offset_s;
    let years = days_from_civil(1, 1, 1) * 86_400..days_from_civil(10_000, 1, 1) * 86_400;
    years.contains(&secs).then_some(secs * 1_000_000 + micros)
}

fn month_days(y: i64, m: i64) -> i64 {
    match m {
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Renders microseconds since the Unix epoch as RFC 3339 in UTC, the way
/// PostgreSQL renders a `timestamptz` in JSON (`2030-01-01T10:00:00.5+00:00`).
pub fn format(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let frac = us.rem_euclid(1_000_000);
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let s = secs.rem_euclid(86_400);
    let mut out = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        s / 3600,
        s / 60 % 60,
        s % 60
    );
    if frac != 0 {
        let f = format!("{frac:06}");
        out.push('.');
        out.push_str(f.trim_end_matches('0'));
    }
    out.push_str("+00:00");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        for (text, back) in [
            ("2030-01-01T00:00:00Z", "2030-01-01T00:00:00+00:00"),
            ("2030-01-01t00:00:00z", "2030-01-01T00:00:00+00:00"),
            ("2030-01-01 00:00:00-00:00", "2030-01-01T00:00:00+00:00"),
            ("2026-11-16T09:30:00.5+01:00", "2026-11-16T08:30:00.5+00:00"),
            (
                "2000-02-29T23:59:59.123456789Z",
                "2000-02-29T23:59:59.123456+00:00",
            ),
            (
                "1969-12-31T23:59:59.999999Z",
                "1969-12-31T23:59:59.999999+00:00",
            ),
            ("2016-12-31T23:59:60Z", "2017-01-01T00:00:00+00:00"),
            ("0001-01-01T00:00:00Z", "0001-01-01T00:00:00+00:00"),
            (
                "9999-12-31T23:59:59.999999Z",
                "9999-12-31T23:59:59.999999+00:00",
            ),
        ] {
            let us = parse(text).unwrap_or_else(|| panic!("{text}"));
            assert_eq!(format(us), back, "{text}");
            assert_eq!(parse(back), Some(us), "{back}");
        }
        assert_eq!(parse("1970-01-01T00:00:00Z"), Some(0));
    }

    #[test]
    fn refuses_what_is_not_rfc_3339() {
        for bad in [
            "",
            "nope",
            // Words and forms PostgreSQL reads as times.
            "now",
            "tomorrow",
            "infinity",
            "Jan 1 2030",
            "2030-01-01",
            "2030-01-01T00:00:00",
            "2030-01-01T00:00Z",
            "2030-01-01T00:00:00+01",
            "2030-01-01T00:00:00+0100",
            " 2030-01-01T00:00:00Z",
            "2030-01-01T00:00:00Z ",
            "2030-01-01T00:00:00,5Z",
            "2030-01-01T00:00:00.Z",
            "2030-01-01T00:00:00X",
            // No such date, time or offset.
            "2030-00-01T00:00:00Z",
            "2030-13-01T00:00:00Z",
            "2030-01-00T00:00:00Z",
            "2030-02-30T00:00:00Z",
            "2100-02-29T00:00:00Z",
            "2030-01-01T24:00:00Z",
            "2030-01-01T00:60:00Z",
            "2030-01-01T00:00:61Z",
            "2030-01-01T00:00:00+24:00",
            "2030-01-01T00:00:00+00:60",
            // Outside the years 1 to 9999 in UTC.
            "0000-12-31T23:59:59Z",
            "0001-01-01T00:00:00+00:01",
            "9999-12-31T23:59:59-00:01",
            // Not ASCII.
            "2030-01-01T00:00:00+\u{1f600}",
            "2030-01-01T00:00:0\u{e9}Z",
            "\u{662}030-01-01T00:00:00Z",
        ] {
            assert_eq!(parse(bad), None, "{bad:?}");
        }
    }
}
