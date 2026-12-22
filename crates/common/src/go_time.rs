//! Go's `time.Parse` (`time/format.go`) for the layouts Kubernetes validates
//! strings with, including its error text.

use chrono::{NaiveDate, NaiveDateTime};

/// A supported Go layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// `time.RFC3339`.
    Rfc3339,
    /// `strfmt.RFC3339FullDate`, `2006-01-02`.
    Date,
    /// `strfmt.ISO8601LocalTime`, `2006-01-02T15:04:05`.
    LocalDateTime,
}

impl Layout {
    fn text(self) -> &'static str {
        match self {
            Layout::Rfc3339 => "2006-01-02T15:04:05Z07:00",
            Layout::Date => "2006-01-02",
            Layout::LocalDateTime => "2006-01-02T15:04:05",
        }
    }
}

/// A parsed time: the wall clock and its offset from UTC in seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Parsed {
    pub local: NaiveDateTime,
    pub offset_secs: i32,
}

/// The number made of the first `min` to `max` digits of `rest`
/// (`getnum`, `atoi`).
fn number(rest: &mut &str, min: usize, max: usize) -> Option<u32> {
    let n = rest
        .bytes()
        .take(max)
        .take_while(u8::is_ascii_digit)
        .count();
    if n < min {
        return None;
    }
    let v = rest[..n].parse().ok()?;
    *rest = &rest[n..];
    Some(v)
}

/// `time.Parse(layout, value)`.
pub fn parse(layout: Layout, value: &str) -> Result<Parsed, String> {
    let text = layout.text();
    let bad = |layout_elem: &str, value_elem: &str| {
        format!(
            "parsing time {value:?} as {text:?}: cannot parse {value_elem:?} as {layout_elem:?}"
        )
    };
    let message = |msg: &str| format!("parsing time {value:?}{msg}");
    let range = |name: &str| message(&format!(": {name} out of range"));
    let mut rest = value;
    // `hour` is the only number of these layouts that may be one digit.
    let take = |rest: &mut &str, min: usize, max: usize, std: &str| {
        number(rest, min, max).ok_or_else(|| bad(std, rest))
    };
    let skip = |rest: &mut &str, prefix: &str| match rest.strip_prefix(prefix) {
        Some(r) => {
            *rest = r;
            Ok(())
        }
        None => Err(bad(prefix, rest)),
    };

    let year = take(&mut rest, 4, 4, "2006")?;
    skip(&mut rest, "-")?;
    let month = take(&mut rest, 2, 2, "01")?;
    if !(1..=12).contains(&month) {
        return Err(range("month"));
    }
    skip(&mut rest, "-")?;
    let day = take(&mut rest, 2, 2, "02")?;
    let (mut hour, mut min, mut sec, mut nanos) = (0, 0, 0, 0);
    if layout != Layout::Date {
        skip(&mut rest, "T")?;
        hour = take(&mut rest, 1, 2, "15")?;
        if hour >= 24 {
            return Err(range("hour"));
        }
        skip(&mut rest, ":")?;
        min = take(&mut rest, 2, 2, "04")?;
        if min >= 60 {
            return Err(range("minute"));
        }
        skip(&mut rest, ":")?;
        sec = take(&mut rest, 2, 2, "05")?;
        if sec >= 60 {
            return Err(range("second"));
        }
        // A fractional second is accepted although the layout has none
        // ("Special case: do we have a fractional second but no fractional
        // second in the format?"). Digits past nanoseconds are dropped.
        let b = rest.as_bytes();
        if b.len() >= 2 && (b[0] == b'.' || b[0] == b',') && b[1].is_ascii_digit() {
            let n = b[1..].iter().take_while(|c| c.is_ascii_digit()).count();
            let digits = &rest[1..1 + n.min(9)];
            nanos = digits.parse::<u32>().unwrap_or(0) * 10u32.pow(9 - digits.len() as u32);
            rest = &rest[1 + n..];
        }
    }
    let mut offset_secs = 0;
    if layout == Layout::Rfc3339 {
        if let Some(r) = rest.strip_prefix('Z') {
            rest = r;
        } else {
            let b = rest.as_bytes();
            if b.len() < 6 || b[3] != b':' || (b[0] != b'+' && b[0] != b'-') {
                return Err(bad("Z07:00", rest));
            }
            let two = |at: usize| {
                rest.get(at..at + 2)
                    .filter(|s| s.bytes().all(|c| c.is_ascii_digit()))
                    .and_then(|s| s.parse::<i32>().ok())
            };
            let (Some(hh), Some(mm)) = (two(1), two(4)) else {
                return Err(bad("Z07:00", rest));
            };
            if hh > 24 {
                return Err(message(": time zone offset hour out of range"));
            }
            if mm > 60 {
                return Err(message(": time zone offset minute out of range"));
            }
            offset_secs = (hh * 3600 + mm * 60) * if b[0] == b'-' { -1 } else { 1 };
            rest = &rest[6..];
        }
    }
    if !rest.is_empty() {
        return Err(message(&format!(": extra text: {rest:?}")));
    }
    let local = NaiveDate::from_ymd_opt(year as i32, month, day)
        .and_then(|d| d.and_hms_nano_opt(hour, min, sec, nanos))
        .ok_or_else(|| range("day"))?;
    Ok(Parsed { local, offset_secs })
}
