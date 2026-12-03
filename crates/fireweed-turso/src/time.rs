//! Timestamps: stored as microseconds since the Unix epoch (UTC), read and
//! written as RFC 3339 text the way PostgreSQL renders a `timestamptz` in
//! JSON with `TimeZone = 'UTC'` (`2030-01-01T10:00:00.5+00:00`).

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

fn num(s: &str) -> Option<i64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// Parses `YYYY-MM-DD[(T| )HH:MM[:SS[.ffffff]]][Z|±HH[:MM]]`. A time without
/// an offset is UTC. Fractions beyond microseconds are truncated.
pub fn parse(s: &str) -> Option<i64> {
    let s = s.trim();
    let date = s.get(..10)?;
    let (y, m, d) = (
        num(date.get(0..4)?)?,
        num(date.get(5..7)?)?,
        num(date.get(8..10)?)?,
    );
    if date.as_bytes()[4] != b'-' || date.as_bytes()[7] != b'-' {
        return None;
    }
    if !(1..=12).contains(&m) || d < 1 || d > month_days(y, m) {
        return None;
    }
    let mut rest = &s[10..];
    let (mut h, mut mi, mut sec, mut micros) = (0, 0, 0, 0i64);
    if let Some(r) = rest.strip_prefix(['T', 't', ' ']) {
        h = num(r.get(0..2)?)?;
        if r.as_bytes().get(2) != Some(&b':') {
            return None;
        }
        mi = num(r.get(3..5)?)?;
        rest = &r[5..];
        if let Some(r) = rest.strip_prefix(':') {
            sec = num(r.get(0..2)?)?;
            rest = &r[2..];
            if let Some(r) = rest.strip_prefix(['.', ',']) {
                let n = r.bytes().take_while(u8::is_ascii_digit).count();
                if n == 0 {
                    return None;
                }
                let digits = &r[..n];
                let mut us = 0i64;
                for (i, b) in digits.bytes().take(6).enumerate() {
                    us += i64::from(b - b'0') * 10i64.pow(5 - i as u32);
                }
                micros = us;
                rest = &r[n..];
            }
        }
        if h > 23 || mi > 59 || sec > 60 {
            return None;
        }
    }
    let offset_s = match rest {
        "" | "Z" | "z" => 0,
        o => {
            let sign = match o.as_bytes()[0] {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            let o = &o[1..];
            let (oh, om) = match o.len() {
                2 => (num(o)?, 0),
                4 => (num(&o[..2])?, num(&o[2..])?),
                5 if o.as_bytes()[2] == b':' => (num(&o[..2])?, num(&o[3..])?),
                _ => return None,
            };
            sign * (oh * 3600 + om * 60)
        }
    };
    let secs = days_from_civil(y, m, d) * 86_400 + h * 3600 + mi * 60 + sec - offset_s;
    secs.checked_mul(1_000_000)?.checked_add(micros)
}

fn month_days(y: i64, m: i64) -> i64 {
    match m {
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Renders microseconds as PostgreSQL renders a UTC `timestamptz` in JSON.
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

/// The current time in microseconds.
pub fn system_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        for (text, back) in [
            ("2030-01-01T00:00:00Z", "2030-01-01T00:00:00+00:00"),
            ("2026-11-16T09:30:00.5+01:00", "2026-11-16T08:30:00.5+00:00"),
            (
                "2000-02-29 23:59:59.123456789",
                "2000-02-29T23:59:59.123456+00:00",
            ),
            (
                "1969-12-31T23:59:59.999999Z",
                "1969-12-31T23:59:59.999999+00:00",
            ),
            ("2030-01-01", "2030-01-01T00:00:00+00:00"),
        ] {
            assert_eq!(format(parse(text).unwrap()), back, "{text}");
        }
        for bad in [
            "2030-02-30T00:00:00Z",
            "nope",
            "2030-01-01T25:00:00Z",
            "2030-01-01T00:00:00X",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
    }
}
