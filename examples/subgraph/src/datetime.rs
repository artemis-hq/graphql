//! The `DateTime` custom scalar's coercion: seconds since the Unix epoch internally,
//! RFC 3339 UTC strings (`2024-01-31T12:00:00Z`) on the wire.

use artemis_schema_first::Scalar;
use artemis_server::{Error, Value, codes};

/// An instant in UTC, stored as seconds since the Unix epoch and serialized on
/// the wire as an RFC 3339 string (`2024-01-31T12:00:00Z`).
#[derive(Scalar, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[graphql(serialize = serialize, parse = parse_value)]
pub struct DateTime(pub i64);

/// Serialize a resolver's value (an `Int` of epoch seconds) to the wire
/// string.
pub fn serialize(value: &Value) -> Result<Value, Error> {
    match value {
        Value::Int(secs) => Ok(Value::String(format(*secs))),
        Value::String(s) if parse(s).is_some() => Ok(value.clone()),
        Value::SharedStr(s) if parse(s).is_some() => Ok(value.clone()),
        _ => Err(Error::internal_message(format!(
            "DateTime cannot serialize {value}"
        ))),
    }
}

/// Parse client input (an RFC 3339 UTC string) to epoch seconds.
pub fn parse_value(value: &Value) -> Result<Value, Error> {
    value
        .as_str()
        .and_then(parse)
        .map(Value::Int)
        .ok_or_else(|| {
            Error::new(format!(
                "DateTime must be an RFC 3339 UTC string like \"2024-01-31T12:00:00Z\", got {value}"
            ))
            .with_code(codes::BAD_USER_INPUT)
        })
}

/// Format epoch seconds as `YYYY-MM-DDTHH:MM:SSZ`.
pub fn format(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let time = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        time / 3600,
        time % 3600 / 60,
        time % 60
    )
}

/// Parse `YYYY-MM-DDTHH:MM:SSZ` to epoch seconds.
pub fn parse(text: &str) -> Option<i64> {
    let b = text.as_bytes();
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
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        let part = &text[range];
        part.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| part.parse().ok())
            .flatten()
    };
    let (y, m, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (hh, mm, ss) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if !(1..=12).contains(&m) || d < 1 || d > days_in_month(y, m) || hh > 23 || mm > 59 || ss > 59 {
        return None;
    }
    Some(days_from_civil(y, m, d) * 86_400 + hh * 3600 + mm * 60 + ss)
}

const fn is_leap(y: i64) -> bool {
    y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
}

const fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        2 if is_leap(y) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

// Howard Hinnant's civil calendar algorithms.
const fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

const fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    (y, m, d)
}
