//! Port of `github.com/robfig/cron/v3` as Kubernetes uses it through
//! `cron.ParseStandard` (`vendor/github.com/robfig/cron/v3/parser.go`,
//! `spec.go`, `constantdelay.go`): `Minute | Hour | Dom | Month | Dow |
//! Descriptor`, and the `Next` of both schedule kinds.
//!
//! Shared by `validateScheduleFormat`
//! (pkg/apis/batch/validation/validation.go:833-857) and the CronJob
//! controller, so a schedule the API accepts is exactly one that gets run.
//! The panic recovery of `ParseCronScheduleWithPanicRecovery`
//! (pkg/util/parsers/parsers.go:59-69) is part of [`parse_standard`].

use chrono::{
    DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, Offset, TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;

/// The top bit, set when a field was `*` or `?` (spec.go:52-55).
const STAR_BIT: u64 = 1 << 63;

/// The zone a schedule without one of its own is read in: `time.Local` (from
/// `TZ` or `/etc/localtime`), or a named one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Zone {
    Local,
    Named(Tz),
}

impl From<Tz> for Zone {
    fn from(tz: Tz) -> Self {
        Zone::Named(tz)
    }
}

impl Zone {
    fn offset_seconds(self, utc: &NaiveDateTime) -> i64 {
        let offset = match self {
            Zone::Local => chrono::Local.offset_from_utc_datetime(utc).fix(),
            Zone::Named(tz) => tz.offset_from_utc_datetime(utc).fix(),
        };
        i64::from(offset.local_minus_utc())
    }

    /// The wall clock at `t`, as Go's `t.In(loc)` accessors read it.
    fn wall(self, t: DateTime<Utc>) -> NaiveDateTime {
        t.naive_utc() + Duration::seconds(self.offset_seconds(&t.naive_utc()))
    }
}

/// `SpecSchedule` (spec.go:6-12): one bit per permitted value of each field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecSchedule {
    second: u64,
    minute: u64,
    hour: u64,
    dom: u64,
    month: u64,
    dow: u64,
    /// `None` is `time.Local` to `Next` (spec.go:66-77): the zone of the time
    /// handed to it.
    location: Option<Tz>,
}

/// `cron.Schedule`: a crontab spec, or the `ConstantDelaySchedule` of
/// `@every` (constantdelay.go:5-9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Schedule {
    Spec(SpecSchedule),
    /// Whole seconds, at least one.
    Every(Duration),
}

impl Schedule {
    /// `Next(t)`: the first activation after `t`, where `zone` is the zone
    /// `t` is in. `None` is Go's zero time (nothing within five years).
    pub fn next(&self, zone: impl Into<Zone>, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Schedule::Spec(spec) => spec.next(zone.into(), t),
            // constantdelay.go:24-26.
            Schedule::Every(delay) => {
                Some(t + *delay - Duration::nanoseconds(i64::from(t.nanosecond())))
            }
        }
    }
}

/// `time.Date(year, month, day, hour, minute, second, 0, loc)`: out-of-range
/// month and day roll over, and a skipped or repeated wall time resolves the
/// way Go's `Date` does (look the offset up as if the wall time were UTC, then
/// correct it once if that lands in another zone period).
fn go_date(loc: Zone, year: i32, month: u32, day: u32, h: u32, m: u32, s: u32) -> DateTime<Utc> {
    let (year, month) = if month > 12 {
        (year + 1, month - 12)
    } else {
        (year, month)
    };
    // In range: `month` is 1..=12 and `next` stops within six years.
    let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap_or(NaiveDate::MAX);
    let wall = first.and_hms_opt(0, 0, 0).unwrap_or_default()
        + Duration::days(i64::from(day) - 1)
        + Duration::seconds(i64::from(h * 3600 + m * 60 + s));
    let offset_at = |utc| loc.offset_seconds(&utc);
    let mut offset = offset_at(wall);
    if offset != 0 {
        offset = offset_at(wall - Duration::seconds(offset));
    }
    Utc.from_utc_datetime(&(wall - Duration::seconds(offset)))
}

impl SpecSchedule {
    /// `SpecSchedule.Next` (spec.go:58-173).
    fn next(&self, zone: Zone, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let loc = self.location.map_or(zone, Zone::Named);
        let local = |t: DateTime<Utc>| loc.wall(t);
        let has = |bits: u64, value: u32| (1u64 << value) & bits != 0;

        // Start at the upcoming second.
        let mut t = t + Duration::seconds(1) - Duration::nanoseconds(i64::from(t.nanosecond()));
        // Whether a field has been incremented.
        let mut added = false;
        let year_limit = local(t).year() + 5;

        'wrap: loop {
            if local(t).year() > year_limit {
                return None;
            }

            while !has(self.month, local(t).month()) {
                if !added {
                    added = true;
                    let l = local(t);
                    t = go_date(loc, l.year(), l.month(), 1, 0, 0, 0);
                }
                // `t.AddDate(0, 1, 0)`.
                let l = local(t);
                t = go_date(
                    loc,
                    l.year(),
                    l.month() + 1,
                    l.day(),
                    l.hour(),
                    l.minute(),
                    l.second(),
                );
                if local(t).month() == 1 {
                    continue 'wrap;
                }
            }

            while !self.day_matches(local(t).day(), local(t).weekday().num_days_from_sunday()) {
                if !added {
                    added = true;
                    let l = local(t);
                    t = go_date(loc, l.year(), l.month(), l.day(), 0, 0, 0);
                }
                // `t.AddDate(0, 0, 1)`.
                let l = local(t);
                t = go_date(
                    loc,
                    l.year(),
                    l.month(),
                    l.day() + 1,
                    l.hour(),
                    l.minute(),
                    l.second(),
                );
                // DST may have moved us off midnight.
                let hour = local(t).hour();
                if hour != 0 {
                    if hour > 12 {
                        t += Duration::hours(i64::from(24 - hour));
                    } else {
                        t -= Duration::hours(i64::from(hour));
                    }
                }
                if local(t).day() == 1 {
                    continue 'wrap;
                }
            }

            while !has(self.hour, local(t).hour()) {
                if !added {
                    added = true;
                    let l = local(t);
                    t = go_date(loc, l.year(), l.month(), l.day(), l.hour(), 0, 0);
                }
                t += Duration::hours(1);
                if local(t).hour() == 0 {
                    continue 'wrap;
                }
            }

            while !has(self.minute, local(t).minute()) {
                if !added {
                    added = true;
                    // `t.Truncate(time.Minute)` works on the absolute time.
                    t -= Duration::seconds(t.timestamp().rem_euclid(60));
                }
                t += Duration::minutes(1);
                if local(t).minute() == 0 {
                    continue 'wrap;
                }
            }

            while !has(self.second, local(t).second()) {
                added = true;
                t += Duration::seconds(1);
                if local(t).second() == 0 {
                    continue 'wrap;
                }
            }

            return Some(t);
        }
    }

    /// `dayMatches` (spec.go:177-187): when either day field is a star both
    /// must match, otherwise either one will do.
    fn day_matches(&self, day: u32, weekday: u32) -> bool {
        let dom = (1u64 << day) & self.dom != 0;
        let dow = (1u64 << weekday) & self.dow != 0;
        if (self.dom | self.dow) & STAR_BIT != 0 {
            dom && dow
        } else {
            dom || dow
        }
    }
}

/// `bounds` (spec.go:14-18) plus its `names` map.
struct Bounds {
    min: u64,
    max: u64,
    names: &'static [(&'static str, u64)],
}

/// `seconds.min` (spec.go:21).
const SECONDS_MIN: u64 = 0;
const MINUTES: Bounds = Bounds {
    min: 0,
    max: 59,
    names: &[],
};
const HOURS: Bounds = Bounds {
    min: 0,
    max: 23,
    names: &[],
};
const DOM: Bounds = Bounds {
    min: 1,
    max: 31,
    names: &[],
};
const MONTHS: Bounds = Bounds {
    min: 1,
    max: 12,
    names: &[
        ("jan", 1),
        ("feb", 2),
        ("mar", 3),
        ("apr", 4),
        ("may", 5),
        ("jun", 6),
        ("jul", 7),
        ("aug", 8),
        ("sep", 9),
        ("oct", 10),
        ("nov", 11),
        ("dec", 12),
    ],
};
const DOW: Bounds = Bounds {
    min: 0,
    max: 6,
    names: &[
        ("sun", 0),
        ("mon", 1),
        ("tue", 2),
        ("wed", 3),
        ("thu", 4),
        ("fri", 5),
        ("sat", 6),
    ],
};

/// `strconv.Atoi` (the base-10 int64 path): optional sign, digits only.
fn atoi(expr: &str) -> Result<i64, String> {
    let digits = expr.strip_prefix(['+', '-']).unwrap_or(expr);
    let syntax = || format!("strconv.Atoi: parsing {expr:?}: invalid syntax");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(syntax());
    }
    expr.parse::<i64>()
        .map_err(|_| format!("strconv.Atoi: parsing {expr:?}: value out of range"))
}

/// `mustParseInt` (parser.go:333-343).
fn must_parse_int(expr: &str) -> Result<u64, String> {
    let num = atoi(expr).map_err(|e| format!("failed to parse int from {expr}: {e}"))?;
    if num < 0 {
        return Err(format!("negative number ({num}) not allowed: {expr}"));
    }
    Ok(num as u64)
}

/// `parseIntOrName` (parser.go:326-331).
fn parse_int_or_name(expr: &str, names: &[(&str, u64)]) -> Result<u64, String> {
    let lower = expr.to_lowercase();
    if let Some((_, v)) = names.iter().find(|(n, _)| *n == lower) {
        return Ok(*v);
    }
    must_parse_int(expr)
}

/// `getBits` (parser.go:346-359): bits `min..=max`, every `step`-th one.
fn get_bits(min: u64, max: u64, step: u64) -> u64 {
    let step = usize::try_from(step).unwrap_or(usize::MAX);
    (min..=max).step_by(step).fold(0, |bits, i| bits | (1 << i))
}

/// `all` (parser.go:362-364).
fn all(r: &Bounds) -> u64 {
    get_bits(r.min, r.max, 1) | STAR_BIT
}

/// `getRange` (parser.go:252-322).
fn get_range(expr: &str, r: &Bounds) -> Result<u64, String> {
    let range_and_step: Vec<&str> = expr.split('/').collect();
    let low_and_high: Vec<&str> = range_and_step[0].split('-').collect();
    let single_digit = low_and_high.len() == 1;
    let (start, mut end);
    let mut extra = 0;
    if low_and_high[0] == "*" || low_and_high[0] == "?" {
        start = r.min;
        end = r.max;
        extra = STAR_BIT;
    } else {
        start = parse_int_or_name(low_and_high[0], r.names)?;
        end = match low_and_high.len() {
            1 => start,
            2 => parse_int_or_name(low_and_high[1], r.names)?,
            _ => return Err(format!("too many hyphens: {expr}")),
        };
    }
    let step = match range_and_step.len() {
        1 => 1,
        2 => {
            let step = must_parse_int(range_and_step[1])?;
            // Special handling: "N/step" means "N-max/step".
            if single_digit {
                end = r.max;
            }
            if step > 1 {
                extra = 0;
            }
            step
        }
        _ => return Err(format!("too many slashes: {expr}")),
    };
    if start < r.min {
        return Err(format!(
            "beginning of range ({start}) below minimum ({}): {expr}",
            r.min
        ));
    }
    if end > r.max {
        return Err(format!(
            "end of range ({end}) above maximum ({}): {expr}",
            r.max
        ));
    }
    if start > end {
        return Err(format!(
            "beginning of range ({start}) beyond end of range ({end}): {expr}"
        ));
    }
    if step == 0 {
        return Err(format!("step of range should be a positive number: {expr}"));
    }
    Ok(get_bits(start, end, step) | extra)
}

/// `getField` (parser.go:233-246): a comma-separated list of ranges
/// (`strings.FieldsFunc` drops empty items).
fn get_field(field: &str, r: &Bounds) -> Result<u64, String> {
    let mut bits = 0;
    for expr in field.split(',').filter(|s| !s.is_empty()) {
        bits |= get_range(expr, r)?;
    }
    Ok(bits)
}

/// `ParseCronScheduleWithPanicRecovery` over `cron.ParseStandard`
/// (`Parser.Parse`, parser.go:88-150).
///
/// A leading `TZ=<zone>` / `CRON_TZ=<zone>` is stripped and its zone resolved
/// first (parser.go:95-103).
pub fn parse_standard(spec: &str) -> Result<Schedule, String> {
    if spec.is_empty() {
        return Err("empty spec string".to_string());
    }
    let mut spec = spec;
    let mut location = None;
    if spec.starts_with("TZ=") || spec.starts_with("CRON_TZ=") {
        let Some(i) = spec.find(' ') else {
            // `spec[eq+1 : i]` with `i = strings.Index(spec, " ") = -1`: Go's
            // runtime panics with the high bound alone, and the recovery turns
            // that into this error.
            return Err(
                "invalid schedule format: runtime error: slice bounds out of range [:-1]"
                    .to_string(),
            );
        };
        let eq = spec.find('=').unwrap_or(0);
        let name = &spec[eq + 1..i];
        // `time.LoadLocation`: "" and "UTC" are UTC, "Local" is the local zone.
        location =
            match name {
                "" => Some(Tz::UTC),
                "Local" => None,
                _ => Some(name.parse::<Tz>().map_err(|_| {
                    format!("provided bad location {name}: unknown time zone {name}")
                })?),
            };
        spec = spec[i..].trim();
    }

    // Named schedules (parser.go:108-113, :367-433).
    if spec.starts_with('@') {
        return parse_descriptor(spec, location);
    }
    // `normalizeFields` (parser.go:156-212): exactly five fields.
    let fields: Vec<&str> = spec.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(format!(
            "expected exactly 5 fields, found {}: [{}]",
            fields.len(),
            fields.join(" ")
        ));
    }
    // Second defaults to 0; the remaining fields are read in order and the
    // first error wins (parser.go:120-137). Struct fields evaluate in order.
    Ok(Schedule::Spec(SpecSchedule {
        second: 1 << 0,
        minute: get_field(fields[0], &MINUTES)?,
        hour: get_field(fields[1], &HOURS)?,
        dom: get_field(fields[2], &DOM)?,
        month: get_field(fields[3], &MONTHS)?,
        dow: get_field(fields[4], &DOW)?,
        location,
    }))
}

/// `parseDescriptor` (parser.go:367-433).
fn parse_descriptor(spec: &str, location: Option<Tz>) -> Result<Schedule, String> {
    // Every descriptor starts from midnight on any day of any month.
    let daily = SpecSchedule {
        second: 1 << SECONDS_MIN,
        minute: 1 << MINUTES.min,
        hour: 1 << HOURS.min,
        dom: all(&DOM),
        month: all(&MONTHS),
        dow: all(&DOW),
        location,
    };
    let schedule = match spec {
        "@yearly" | "@annually" => SpecSchedule {
            dom: 1 << DOM.min,
            month: 1 << MONTHS.min,
            ..daily
        },
        "@monthly" => SpecSchedule {
            dom: 1 << DOM.min,
            ..daily
        },
        "@weekly" => SpecSchedule {
            dow: 1 << DOW.min,
            ..daily
        },
        "@daily" | "@midnight" => daily,
        "@hourly" => SpecSchedule {
            hour: all(&HOURS),
            ..daily
        },
        _ => {
            let Some(d) = spec.strip_prefix("@every ") else {
                return Err(format!("unrecognized descriptor: {spec}"));
            };
            let nanos = crate::go_duration::parse_go_duration(d)
                .map_err(|e| format!("failed to parse duration {spec}: {e}"))?;
            // `Every` (constantdelay.go:13-21): at least a second, and whole.
            let secs = nanos.max(1_000_000_000) / 1_000_000_000;
            return Ok(Schedule::Every(Duration::seconds(secs)));
        }
    };
    Ok(Schedule::Spec(schedule))
}
