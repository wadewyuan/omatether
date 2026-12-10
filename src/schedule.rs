//! Persistent scheduled prompts: parsing, 5-field cron evaluation, time
//! zones, and human-readable formatting.
//!
//! Everything here is pure logic over explicit timestamps and a [`Zone`], so
//! tests never touch the system clock. Times are evaluated in a named IANA
//! zone through `jiff`, not a fixed UTC offset: `30 8 * * *` stays 08:30
//! local across a daylight-saving change. `jiff` reads the system zone
//! safely from any thread, which `time`'s local offset does not on Unix (it
//! refuses once a second thread exists, and `serve` has one by then).

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use jiff::civil::{Date, DateTime, Time};
use jiff::tz::{Offset, TimeZone};
use jiff::Timestamp;

/// Default misfire grace window: 30 minutes. A job missed by less than this
/// (a restart, a laptop asleep) runs as soon as `omatether` notices; older
/// one-shot jobs expire instead of surprising the chat hours later. `0`
/// means no limit: run however late.
pub const DEFAULT_MISFIRE_SECS: i64 = 30 * 60;

/// A time zone and the name it is stored under: an IANA name
/// (`Asia/Shanghai`), or a fixed offset (`+05:30`, `UTC`) when that is all
/// there is.
#[derive(Debug, Clone)]
pub struct Zone {
    pub tz: TimeZone,
    pub name: String,
}

impl Zone {
    pub fn utc() -> Self {
        Self {
            tz: TimeZone::UTC,
            name: "UTC".to_string(),
        }
    }

    /// This machine's zone. One with no IANA name (a POSIX `TZ` string) is
    /// stored as the offset it has now, and that is logged: daylight saving
    /// will not be followed for it.
    pub fn system() -> Self {
        match TimeZone::try_system() {
            Ok(tz) => match tz.iana_name() {
                Some(name) => Self {
                    name: name.to_string(),
                    tz,
                },
                None => {
                    let offset = tz.to_offset(Timestamp::now());
                    tracing::warn!(
                        "the system time zone has no IANA name; schedules use \
                         the fixed offset {offset}"
                    );
                    Self::fixed(offset)
                }
            },
            Err(e) => {
                tracing::warn!("cannot read the system time zone ({e}); schedules use UTC");
                Self::utc()
            }
        }
    }

    pub fn fixed(offset: Offset) -> Self {
        if offset.seconds() == 0 {
            return Self::utc();
        }
        Self {
            tz: TimeZone::fixed(offset),
            name: offset_label(offset.seconds()),
        }
    }

    /// The zone a stored name stands for. An unknown name (a zone database
    /// that lost it) falls back to UTC with a warning rather than dropping
    /// the job.
    pub fn named(name: &str) -> Self {
        if name.eq_ignore_ascii_case("utc") || name.is_empty() {
            return Self::utc();
        }
        if name.starts_with(['+', '-']) {
            if let Ok(offset) = parse_offset(name) {
                return Self::fixed(offset);
            }
        }
        match TimeZone::get(name) {
            Ok(tz) => Self {
                tz,
                name: name.to_string(),
            },
            Err(e) => {
                tracing::warn!("unknown time zone '{name}' ({e}); using UTC");
                Self::utc()
            }
        }
    }

    /// The UTC timestamp of a wall-clock time here. A time skipped by a
    /// daylight-saving jump moves forward past it; a repeated one takes its
    /// first occurrence.
    fn timestamp_of(&self, dt: DateTime) -> Option<i64> {
        dt.to_zoned_datetime(self.tz.clone())
            .ok()
            .map(|z| z.timestamp().as_second())
    }

    fn civil(&self, unix_secs: i64) -> Option<DateTime> {
        Some(
            Timestamp::from_second(unix_secs)
                .ok()?
                .to_zoned_datetime(self.tz.clone())
                .datetime(),
        )
    }
}

/// Current wall-clock UTC timestamp in whole seconds.
pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Once,
    Cron,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Once => "once",
            Kind::Cron => "cron",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "once" => Ok(Kind::Once),
            "cron" => Ok(Kind::Cron),
            other => bail!("unknown schedule kind '{other}'"),
        }
    }
}

/// Parsed schedule specification ready to persist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSpec {
    pub kind: Kind,
    /// Canonical string stored in SQLite (RFC-like timestamp or 5-field cron).
    pub spec: String,
    /// The [`Zone`] name the job is evaluated in.
    pub tz: String,
    pub next_run_at: i64,
    pub remaining_runs: Option<u32>,
}

/// Parse a relative delay like `30s`, `15m`, `2h`, `1h30m`, `2d`, or bare
/// seconds (`90`) into seconds.
pub fn parse_duration_secs(input: &str) -> Result<i64> {
    let s = input.trim();
    if s.is_empty() {
        bail!("delay cannot be empty (examples: 30m, 2h, 1h30m)");
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        let secs: i64 = s
            .parse()
            .with_context(|| format!("invalid seconds '{s}'"))?;
        if secs <= 0 {
            bail!("delay must be greater than zero");
        }
        return Ok(secs);
    }

    let mut total: i64 = 0;
    let mut num = String::new();
    let mut saw_part = false;
    for ch in s.chars() {
        if ch.is_ascii_digit() {
            num.push(ch);
        } else if ch.is_ascii_whitespace() {
            continue;
        } else {
            if num.is_empty() {
                bail!("invalid delay '{s}' (examples: 30s, 15m, 2h, 1h30m, 2d)");
            }
            let value: i64 = num
                .parse()
                .with_context(|| format!("invalid number in delay '{s}'"))?;
            num.clear();
            let mult: i64 = match ch.to_ascii_lowercase() {
                's' => 1,
                'm' => 60,
                'h' => 3600,
                'd' => 86_400,
                _ => bail!("unknown duration unit '{ch}' in '{s}' (use s, m, h, or d)"),
            };
            total = total
                .checked_add(
                    value
                        .checked_mul(mult)
                        .ok_or_else(|| anyhow::anyhow!("delay '{s}' is too large"))?,
                )
                .ok_or_else(|| anyhow::anyhow!("delay '{s}' is too large"))?;
            saw_part = true;
        }
    }
    if !num.is_empty() || !saw_part || total <= 0 {
        bail!("invalid delay '{s}' (examples: 30s, 15m, 2h, 1h30m, 2d)");
    }
    Ok(total)
}

/// Build a one-shot schedule from a relative delay (`--in`).
pub fn parse_in(delay: &str, now_utc: i64, zone: &Zone) -> Result<ParsedSpec> {
    let secs = parse_duration_secs(delay)?;
    let next_run_at = now_utc
        .checked_add(secs)
        .ok_or_else(|| anyhow::anyhow!("scheduled time overflow"))?;
    Ok(ParsedSpec {
        kind: Kind::Once,
        spec: format_timestamp(next_run_at, zone),
        tz: zone.name.clone(),
        next_run_at,
        remaining_runs: Some(1),
    })
}

/// Build a one-shot schedule from a wall-clock time (`--at`).
///
/// Accepts:
/// - `HH:MM` or `HH:MM:SS` in `zone`; if already passed today, tomorrow
/// - `YYYY-MM-DD HH:MM[:SS]` or `YYYY-MM-DDTHH:MM[:SS]`, optionally followed
///   by `Z` or `±HH:MM` / `±HHMM`, which then wins over `zone`
pub fn parse_at(input: &str, now_utc: i64, zone: &Zone) -> Result<ParsedSpec> {
    let s = input.trim();
    if s.is_empty() {
        bail!("time cannot be empty (examples: 02:00, 08:30, 2026-12-10 08:30)");
    }

    // Bare `HH:MM` or `HH:MM:SS` — next occurrence in local time.
    if !s.contains('-') && !s.contains(' ') && !s.contains('T') && !s.contains('t') {
        let time = parse_hms(s)?;
        let today = zone
            .civil(now_utc)
            .context("invalid current timestamp")?
            .date();
        let mut ts = zone
            .timestamp_of(today.to_datetime(time))
            .context("time out of range")?;
        if ts <= now_utc {
            let tomorrow = today
                .tomorrow()
                .map_err(|_| anyhow::anyhow!("date overflow"))?;
            ts = zone
                .timestamp_of(tomorrow.to_datetime(time))
                .context("time out of range")?;
        }
        return Ok(ParsedSpec {
            kind: Kind::Once,
            spec: format_timestamp(ts, zone),
            tz: zone.name.clone(),
            next_run_at: ts,
            remaining_runs: Some(1),
        });
    }

    let (date_part, rest) = s
        .split_once('T')
        .or_else(|| s.split_once('t'))
        .or_else(|| s.split_once(' '))
        .ok_or_else(|| {
            anyhow::anyhow!("invalid timestamp '{s}' (use HH:MM or YYYY-MM-DD HH:MM)")
        })?;
    let date = parse_ymd(date_part.trim())?;
    let (time_part, offset) = split_time_and_offset(rest.trim())?;
    let time = parse_hms(time_part)?;
    let zone = match offset {
        Some(offset) => Zone::fixed(offset),
        None => zone.clone(),
    };
    let ts = zone
        .timestamp_of(date.to_datetime(time))
        .context("time out of range")?;
    if ts <= now_utc {
        bail!(
            "scheduled time {} is already in the past",
            format_timestamp(ts, &zone)
        );
    }
    Ok(ParsedSpec {
        kind: Kind::Once,
        spec: format_timestamp(ts, &zone),
        tz: zone.name.clone(),
        next_run_at: ts,
        remaining_runs: Some(1),
    })
}

/// Build a recurring (or capped `--max-runs`) schedule from a 5-field cron
/// expression (`minute hour day-of-month month day-of-week`).
pub fn parse_cron_spec(
    expr: &str,
    now_utc: i64,
    zone: &Zone,
    max_runs: Option<u32>,
) -> Result<ParsedSpec> {
    if max_runs == Some(0) {
        bail!("--max-runs must be at least 1");
    }
    let cron = CronExpr::parse(expr)?;
    let next_run_at = cron
        .next_after(now_utc, zone)
        .ok_or_else(|| anyhow::anyhow!("cron expression '{expr}' has no upcoming run"))?;
    Ok(ParsedSpec {
        kind: Kind::Cron,
        spec: expr.split_whitespace().collect::<Vec<_>>().join(" "),
        tz: zone.name.clone(),
        next_run_at,
        remaining_runs: max_runs,
    })
}

/// Standard 5-field cron expression: `min hour dom month dow`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpr {
    minutes: [bool; 60],
    hours: [bool; 24],
    dom: [bool; 32], // 1..=31
    dom_any: bool,
    months: [bool; 13], // 1..=12
    dow: [bool; 7],     // 0=Sun..=6=Sat
    dow_any: bool,
}

impl CronExpr {
    pub fn parse(expr: &str) -> Result<Self> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            bail!(
                "cron expression must have 5 fields (minute hour day month weekday), got {}",
                fields.len()
            );
        }

        let (minutes, _) = parse_field::<60>(fields[0], 0, 59, false)?;
        let (hours, _) = parse_field::<24>(fields[1], 0, 23, false)?;
        let (dom, dom_any) = parse_field::<32>(fields[2], 1, 31, false)?;
        let (months, _) = parse_field::<13>(fields[3], 1, 12, false)?;
        let (dow, dow_any) = parse_field::<7>(fields[4], 0, 7, true)?;

        Ok(Self {
            minutes,
            hours,
            dom,
            dom_any,
            months,
            dow,
            dow_any,
        })
    }

    /// The earliest UTC timestamp strictly after `after_utc` whose wall-clock
    /// time in `zone` matches. Walks civil time, so a daylight-saving change
    /// moves the UTC instant and not the local one. A wall-clock time skipped
    /// by a jump runs just after it; one repeated by a fall-back runs once.
    pub fn next_after(&self, after_utc: i64, zone: &Zone) -> Option<i64> {
        let start = zone.civil(after_utc)?;
        let mut year = start.year();
        let mut month = start.month();
        let mut day = start.day();
        let mut hour = start.hour();
        let mut minute = start.minute();
        let max_year = year.checked_add(8)?;

        while year <= max_year {
            if !self.months[month as usize] {
                (year, month) = next_month(year, month);
                (day, hour, minute) = (1, 0, 0);
                continue;
            }
            let Ok(date) = Date::new(year, month, day) else {
                // Past the end of this month.
                (year, month) = next_month(year, month);
                (day, hour, minute) = (1, 0, 0);
                continue;
            };
            let dow = date.weekday().to_sunday_zero_offset() as usize;
            if !self.day_matches(day as usize, dow) {
                day += 1;
                (hour, minute) = (0, 0);
                continue;
            }
            if hour >= 24 {
                day += 1;
                (hour, minute) = (0, 0);
                continue;
            }
            if !self.hours[hour as usize] {
                hour += 1;
                minute = 0;
                continue;
            }
            if minute >= 60 || !self.minutes[minute as usize] {
                if minute >= 59 {
                    hour += 1;
                    minute = 0;
                } else {
                    minute += 1;
                }
                continue;
            }

            let time = Time::new(hour, minute, 0, 0).ok()?;
            if let Some(ts) = zone.timestamp_of(date.to_datetime(time)) {
                if ts > after_utc {
                    return Some(ts);
                }
            }
            if minute >= 59 {
                hour += 1;
                minute = 0;
            } else {
                minute += 1;
            }
        }
        None
    }

    fn day_matches(&self, day: usize, dow: usize) -> bool {
        let dom_ok = self.dom[day];
        let dow_ok = self.dow[dow];
        match (self.dom_any, self.dow_any) {
            (true, true) => true,
            (true, false) => dow_ok,
            (false, true) => dom_ok,
            // Standard Vixie cron: if both DOM and DOW are restricted, match either.
            (false, false) => dom_ok || dow_ok,
        }
    }
}

fn parse_field<const N: usize>(
    field: &str,
    min: u8,
    max: u8,
    wrap_sunday: bool,
) -> Result<([bool; N], bool)> {
    let mut set = [false; N];
    let any = field == "*";
    for part in field.split(',') {
        if part.is_empty() {
            bail!("empty item in cron field '{field}'");
        }
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => {
                let step: u8 = s
                    .parse()
                    .with_context(|| format!("invalid cron step '{s}' in '{field}'"))?;
                if step == 0 {
                    bail!("cron step cannot be 0 in '{field}'");
                }
                (r, step)
            }
            None => (part, 1),
        };

        let (start, end) = if range_part == "*" {
            (min, if wrap_sunday { 6 } else { max })
        } else if let Some((a, b)) = range_part.split_once('-') {
            let a = parse_cron_num(a, min, max, field)?;
            let b = parse_cron_num(b, min, max, field)?;
            if a > b {
                bail!("cron range {a}-{b} is reversed in '{field}'");
            }
            (a, b)
        } else {
            let v = parse_cron_num(range_part, min, max, field)?;
            if part.contains('/') {
                (v, if wrap_sunday { 6 } else { max })
            } else {
                (v, v)
            }
        };

        let mut v = start;
        while v <= end {
            let idx = if wrap_sunday && v == 7 { 0 } else { v as usize };
            set[idx] = true;
            match v.checked_add(step) {
                Some(next) => v = next,
                None => break,
            }
        }
    }

    if !set.iter().any(|&b| b) {
        bail!("cron field '{field}' matched no values");
    }
    Ok((set, any))
}

fn next_month(year: i16, month: i8) -> (i16, i8) {
    if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    }
}

fn parse_cron_num(s: &str, min: u8, max: u8, field: &str) -> Result<u8> {
    let v: u8 = s
        .parse()
        .with_context(|| format!("invalid number '{s}' in cron field '{field}'"))?;
    if v < min || v > max {
        bail!("value {v} out of range {min}..={max} in cron field '{field}'");
    }
    Ok(v)
}

fn parse_ymd(s: &str) -> Result<Date> {
    let bad = || anyhow::anyhow!("invalid date '{s}' (use YYYY-MM-DD)");
    let mut parts = s.split('-');
    let y: i16 = parts.next().and_then(|v| v.parse().ok()).ok_or_else(bad)?;
    let m: i8 = parts.next().and_then(|v| v.parse().ok()).ok_or_else(bad)?;
    let d: i8 = parts.next().and_then(|v| v.parse().ok()).ok_or_else(bad)?;
    if parts.next().is_some() {
        return Err(bad());
    }
    Date::new(y, m, d).map_err(|_| anyhow::anyhow!("invalid calendar date '{s}'"))
}

fn parse_hms(s: &str) -> Result<Time> {
    let parts: Vec<&str> = s.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        bail!("invalid time '{s}' (use HH:MM or HH:MM:SS)");
    }
    let num = |p: &str, what: &str| -> Result<i8> {
        p.parse()
            .with_context(|| format!("invalid {what} in '{s}'"))
    };
    let h = num(parts[0], "hour")?;
    let m = num(parts[1], "minute")?;
    let sec = if parts.len() == 3 {
        num(parts[2], "second")?
    } else {
        0
    };
    Time::new(h, m, sec, 0).map_err(|_| anyhow::anyhow!("invalid time '{s}'"))
}

/// A time with an optional trailing `Z` or `±HH:MM`.
fn split_time_and_offset(s: &str) -> Result<(&str, Option<Offset>)> {
    if let Some(t) = s.strip_suffix('Z').or_else(|| s.strip_suffix('z')) {
        return Ok((t, Some(Offset::UTC)));
    }
    if let Some(pos) = s.rfind(['+', '-']) {
        let (t, tz) = s.split_at(pos);
        return Ok((t, Some(parse_offset(tz)?)));
    }
    Ok((s, None))
}

fn parse_offset(s: &str) -> Result<Offset> {
    let sign: i32 = match s.as_bytes().first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => bail!("invalid timezone offset '{s}'"),
    };
    let rest = &s[1..];
    let bad = || anyhow::anyhow!("invalid timezone offset '{s}' (use Z or ±HH:MM)");
    let (h, m): (i32, i32) = if let Some((hs, ms)) = rest.split_once(':') {
        (
            hs.parse().map_err(|_| bad())?,
            ms.parse().map_err(|_| bad())?,
        )
    } else if rest.len() == 4 && rest.is_ascii() {
        (
            rest[..2].parse().map_err(|_| bad())?,
            rest[2..].parse().map_err(|_| bad())?,
        )
    } else {
        return Err(bad());
    };
    if !(0..=59).contains(&m) || !(0..=23).contains(&h) {
        bail!("timezone offset '{s}' out of range");
    }
    Offset::from_seconds(sign * (h * 3600 + m * 60))
        .map_err(|_| anyhow::anyhow!("timezone offset '{s}' out of range"))
}

fn offset_label(seconds: i32) -> String {
    if seconds == 0 {
        return "UTC".to_string();
    }
    let sign = if seconds >= 0 { '+' } else { '-' };
    let abs = seconds.unsigned_abs();
    format!("{sign}{:02}:{:02}", abs / 3600, (abs % 3600) / 60)
}

/// Format a UTC Unix timestamp in `zone` as `YYYY-MM-DD HH:MM ±HH:MM` (or
/// with `:SS` when the seconds are not zero). The offset shown is the one in
/// force at that instant, so it follows daylight saving.
pub fn format_timestamp(unix_secs: i64, zone: &Zone) -> String {
    let Ok(ts) = Timestamp::from_second(unix_secs) else {
        return unix_secs.to_string();
    };
    let zoned = ts.to_zoned_datetime(zone.tz.clone());
    let local = zoned.datetime();
    let tz = offset_label(zoned.offset().seconds());
    let base = format!(
        "{:04}-{:02}-{:02} {:02}:{:02}",
        local.year(),
        local.month(),
        local.day(),
        local.hour(),
        local.minute()
    );
    if local.second() == 0 {
        format!("{base} {tz}")
    } else {
        format!("{base}:{:02} {tz}", local.second())
    }
}

/// Format a short human-readable duration (e.g. `45s`, `12m`, `2h 15m`).
pub fn format_duration(secs: i64) -> String {
    let secs = secs.max(0);
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        let m = secs / 60;
        let s = secs % 60;
        if s == 0 {
            format!("{m}m")
        } else {
            format!("{m}m {s}s")
        }
    } else if secs < 86_400 {
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        if m == 0 {
            format!("{h}h")
        } else {
            format!("{h}h {m}m")
        }
    } else {
        let d = secs / 86_400;
        let h = (secs % 86_400) / 3600;
        if h == 0 {
            format!("{d}d")
        } else {
            format!("{d}d {h}h")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shanghai() -> Zone {
        Zone::named("Asia/Shanghai")
    }

    fn ts(zone: &Zone, y: i16, m: i8, d: i8, hh: i8, mm: i8) -> i64 {
        zone.timestamp_of(
            Date::new(y, m, d)
                .unwrap()
                .to_datetime(Time::new(hh, mm, 0, 0).unwrap()),
        )
        .unwrap()
    }

    #[test]
    fn duration_parsing_covers_compound_and_invalid() {
        assert_eq!(parse_duration_secs("90").unwrap(), 90);
        assert_eq!(parse_duration_secs("30s").unwrap(), 30);
        assert_eq!(parse_duration_secs("15m").unwrap(), 900);
        assert_eq!(parse_duration_secs("2h").unwrap(), 7200);
        assert_eq!(parse_duration_secs("1h30m").unwrap(), 5400);
        assert_eq!(parse_duration_secs("1d 2h 3m 4s").unwrap(), 93_784);
        assert!(parse_duration_secs("").is_err());
        assert!(parse_duration_secs("0s").is_err());
        assert!(parse_duration_secs("5w").is_err());
        assert!(parse_duration_secs("abc").is_err());
    }

    #[test]
    fn zones_resolve_by_name_offset_and_fall_back_to_utc() {
        assert_eq!(shanghai().name, "Asia/Shanghai");
        assert_eq!(Zone::named("+05:30").name, "+05:30");
        assert_eq!(Zone::named("UTC").name, "UTC");
        assert_eq!(Zone::named("+00:00").name, "UTC");
        assert_eq!(Zone::named("Not/AZone").name, "UTC");
    }

    #[test]
    fn parse_at_rolls_bare_hhmm_to_tomorrow_when_passed() {
        let z = shanghai();
        let now = ts(&z, 2026, 12, 9, 23, 8);

        let midnight = parse_at("02:00", now, &z).unwrap();
        assert_eq!(midnight.next_run_at, ts(&z, 2026, 12, 10, 2, 0));
        assert_eq!(midnight.remaining_runs, Some(1));
        assert_eq!(midnight.tz, "Asia/Shanghai");

        let same_evening = parse_at("23:30", now, &z).unwrap();
        assert_eq!(same_evening.next_run_at, ts(&z, 2026, 12, 9, 23, 30));
    }

    #[test]
    fn parse_at_handles_explicit_dates_and_offsets() {
        let z = shanghai();
        let now = ts(&z, 2026, 12, 9, 23, 8);

        let local = parse_at("2026-12-10 08:30", now, &z).unwrap();
        assert_eq!(local.next_run_at, ts(&z, 2026, 12, 10, 8, 30));
        assert_eq!(local.tz, "Asia/Shanghai");
        assert_eq!(local.spec, "2026-12-10 08:30 +08:00");

        let utc = parse_at("2026-12-10T00:30:00Z", now, &z).unwrap();
        assert_eq!(utc.next_run_at, ts(&z, 2026, 12, 10, 8, 30));
        assert_eq!(utc.tz, "UTC");

        let ist = parse_at("2026-12-10 06:00+05:30", now, &z).unwrap();
        assert_eq!(ist.next_run_at, ts(&z, 2026, 12, 10, 8, 30));
        assert_eq!(ist.tz, "+05:30");

        assert!(parse_at("2026-12-09 22:00", now, &z).is_err());
        assert!(parse_at("2026-02-30 08:00", now, &z).is_err());
    }

    #[test]
    fn cron_finds_next_occurrence_in_the_zone() {
        let z = shanghai();
        let now = ts(&z, 2026, 12, 9, 23, 8);
        let next = |expr: &str| CronExpr::parse(expr).unwrap().next_after(now, &z);
        assert_eq!(next("0 2 * * *"), Some(ts(&z, 2026, 12, 10, 2, 0)));
        assert_eq!(next("30 8 * * *"), Some(ts(&z, 2026, 12, 10, 8, 30)));
        assert_eq!(next("*/15 * * * *"), Some(ts(&z, 2026, 12, 9, 23, 15)));
    }

    #[test]
    fn cron_handles_weekdays_sunday_7_and_leap_day() {
        let utc = Zone::utc();
        // 2026-12-10 is a Thursday. Next Sunday is 2026-12-13.
        let thu = ts(&utc, 2026, 12, 10, 12, 0);
        let sun = CronExpr::parse("0 9 * * 7").unwrap();
        assert_eq!(
            sun.next_after(thu, &utc),
            Some(ts(&utc, 2026, 12, 13, 9, 0))
        );

        let leap = CronExpr::parse("0 0 29 2 *").unwrap();
        assert_eq!(
            leap.next_after(thu, &utc),
            Some(ts(&utc, 2028, 2, 29, 0, 0))
        );

        assert_eq!(
            CronExpr::parse("0 0 31 2 *").unwrap().next_after(thu, &utc),
            None
        );
    }

    /// The bug a fixed offset had: `30 8 * * *` made in winter in New York
    /// ran at 09:30 local once daylight saving began.
    #[test]
    fn cron_keeps_local_time_across_daylight_saving() {
        let ny = Zone::named("America/New_York");
        let cron = CronExpr::parse("30 8 * * *").unwrap();
        // 2027-03-14 is the spring-forward day in the US.
        let before = ts(&ny, 2027, 3, 13, 9, 0);
        let next = cron.next_after(before, &ny).unwrap();
        assert_eq!(next, ts(&ny, 2027, 3, 14, 8, 30));
        assert_eq!(format_timestamp(next, &ny), "2027-03-14 08:30 -04:00");
        let winter = ts(&ny, 2027, 3, 13, 8, 30);
        assert_eq!(next - winter, 23 * 3600, "a 23-hour day, not 24");
    }

    #[test]
    fn cron_runs_a_skipped_time_once_and_a_repeated_time_once() {
        let ny = Zone::named("America/New_York");
        // 02:30 does not exist on 2027-03-14; it runs at 03:30 EDT that day.
        let gap = CronExpr::parse("30 2 * * *").unwrap();
        let next = gap.next_after(ts(&ny, 2027, 3, 14, 0, 0), &ny).unwrap();
        assert_eq!(format_timestamp(next, &ny), "2027-03-14 03:30 -04:00");

        // 01:30 happens twice on 2027-11-07; it runs at the first one only.
        let fold = CronExpr::parse("30 1 * * *").unwrap();
        let first = fold.next_after(ts(&ny, 2027, 11, 7, 0, 0), &ny).unwrap();
        assert_eq!(format_timestamp(first, &ny), "2027-11-07 01:30 -04:00");
        let again = fold.next_after(first, &ny).unwrap();
        assert_eq!(format_timestamp(again, &ny), "2027-11-08 01:30 -05:00");
    }

    #[test]
    fn cron_rejects_malformed_expressions() {
        assert!(CronExpr::parse("* * *").is_err());
        assert!(CronExpr::parse("60 * * * *").is_err());
        assert!(CronExpr::parse("*/0 * * * *").is_err());
        assert!(CronExpr::parse("10-5 * * * *").is_err());
    }
}
