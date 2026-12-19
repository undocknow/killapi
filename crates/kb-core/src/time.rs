pub fn parse_esi_time(value: &str) -> Option<u32> {
    let b = value.as_bytes();
    if b.len() != 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
        || b[19] != b'Z'
    {
        return None;
    }
    let year = number(b, 0, 4)? as i32;
    let month = number(b, 5, 7)? as u32;
    let day = number(b, 8, 10)? as u32;
    let hour = number(b, 11, 13)?;
    let minute = number(b, 14, 16)?;
    let second = number(b, 17, 19)?;
    if !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let seconds = days
        .checked_mul(86_400)?
        .checked_add((hour * 3_600 + minute * 60 + second) as i64)?;
    u32::try_from(seconds).ok()
}

pub fn rfc3339(timestamp: u32) -> String {
    let days = (timestamp / 86_400) as i64;
    let seconds = timestamp % 86_400;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        seconds / 3_600,
        seconds % 3_600 / 60,
        seconds % 60
    )
}

fn number(bytes: &[u8], start: usize, end: usize) -> Option<u32> {
    let mut value = 0_u32;
    for &byte in &bytes[start..end] {
        if !byte.is_ascii_digit() {
            return None;
        }
        value = value * 10 + u32::from(byte - b'0');
    }
    Some(value)
}

const fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => 0,
    }
}

// Howard Hinnant's civil calendar algorithms, with Unix epoch adjustment.
const fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let year = year - if month <= 2 { 1 } else { 0 };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let yoe = year - era * 400;
    let mp = month as i32 + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day as i32 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146_097 + doe - 719_468) as i64
}

const fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = (yoe + era * 400) as i32;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (mp + if mp < 10 { 3 } else { -9 }) as u32;
    year += if month <= 2 { 1 } else { 0 };
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_every_day() {
        let mut timestamp = parse_esi_time("2007-12-05T00:00:00Z").unwrap();
        let end = parse_esi_time("2030-12-31T23:59:59Z").unwrap();
        while timestamp <= end {
            let rendered = rfc3339(timestamp);
            assert_eq!(parse_esi_time(&rendered), Some(timestamp), "{rendered}");
            timestamp += 86_399;
            if timestamp % 3 == 0 {
                timestamp += 1;
            }
        }
        for boundary in [0, 951_782_400, u32::MAX] {
            assert_eq!(parse_esi_time(&rfc3339(boundary)), Some(boundary));
        }
    }

    #[test]
    fn malformed_table() {
        for invalid in [
            "",
            "2020-01-01",
            "2020-01-01T00:00:00",
            "2020-01-01t00:00:00Z",
            "2020-01-01T00:00:00+00:00",
            "2020-1-01T00:00:00Z",
            "2020-01-01T00:00:00z",
            "2020-00-01T00:00:00Z",
            "2020-13-01T00:00:00Z",
            "2020-01-00T00:00:00Z",
            "2019-02-29T00:00:00Z",
            "2000-02-29T00:00:00Z",
            "1900-02-29T00:00:00Z",
            "2020-04-31T00:00:00Z",
            "2020-01-01T24:00:00Z",
            "2020-01-01T00:60:00Z",
            "2020-01-01T00:00:60Z",
            "1969-12-31T23:59:59Z",
            "abcd-01-01T00:00:00Z",
            "2020/01/01T00:00:00Z",
            "2020-01-01X00:00:00Z",
        ] {
            let expected = invalid == "2000-02-29T00:00:00Z";
            assert_eq!(parse_esi_time(invalid).is_some(), expected, "{invalid}");
        }
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(parse_esi_time("2106-02-07T06:28:15Z"), Some(u32::MAX));
        assert_eq!(parse_esi_time("2106-02-07T06:28:16Z"), None);
    }
}
