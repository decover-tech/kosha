//! Range bounds with date math (`now-1d/d`, `2024-01-01||+1M`), epoch formats
//! (`epoch_millis`, `epoch_second`), and `time_zone` (both UTC offsets and
//! DST-aware IANA zone names), resolved to the UTC strings Kosha compares.

use chrono::{
    DateTime, Datelike, Duration, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone,
    Timelike, Utc,
};
use regex::Regex;
use serde_json::Value;
use std::sync::OnceLock;

use crate::util::{scalar, unsupported, Res};

fn date_math() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^(?:([+-])(\d+)([yMwdhHms])|/([yMwdhHms]))").unwrap())
}

#[derive(Clone)]
enum ResolvedZone {
    Fixed(FixedOffset),
    Iana(jiff::tz::TimeZone),
}

impl ResolvedZone {
    fn offset_at_utc(&self, utc: DateTime<Utc>) -> FixedOffset {
        match self {
            Self::Fixed(off) => *off,
            Self::Iana(tz) => {
                let secs = jiff::Timestamp::from_millisecond(utc.timestamp_millis())
                    .map(|ts| tz.to_offset(ts).seconds())
                    .unwrap_or(0);
                FixedOffset::east_opt(secs).unwrap_or_else(|| FixedOffset::east_opt(0).unwrap())
            }
        }
    }

    /// Resolve a wall-clock `NaiveDateTime` in this zone to a `DateTime<Utc>`,
    /// using the zone's active offset (DST-aware for IANA zones).
    fn local_to_utc(&self, naive: NaiveDateTime) -> Option<DateTime<Utc>> {
        match self {
            Self::Fixed(off) => off
                .from_local_datetime(&naive)
                .single()
                .map(|dt| dt.with_timezone(&Utc)),
            Self::Iana(tz) => {
                let civil = jiff::civil::DateTime::new(
                    naive.year() as i16,
                    naive.month() as i8,
                    naive.day() as i8,
                    naive.hour() as i8,
                    naive.minute() as i8,
                    naive.second() as i8,
                    naive.nanosecond() as i32,
                )
                .ok()?;
                let ts = tz.to_ambiguous_timestamp(civil).compatible().ok()?;
                DateTime::from_timestamp_millis(ts.as_millisecond())
            }
        }
    }

    fn utc_to_local(&self, utc: DateTime<Utc>) -> NaiveDateTime {
        utc.with_timezone(&self.offset_at_utc(utc)).naive_local()
    }
}

fn time_zone(zone: Option<&str>) -> Res<ResolvedZone> {
    let zone = match zone {
        None | Some("") | Some("Z") | Some("UTC") | Some("Etc/UTC") | Some("GMT") => {
            return Ok(ResolvedZone::Fixed(FixedOffset::east_opt(0).unwrap()))
        }
        Some(z) => z,
    };
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^([+-])(\d{2}):?(\d{2})$").unwrap());
    if let Some(c) = re.captures(zone) {
        let secs = c[2].parse::<i32>().unwrap() * 3600 + c[3].parse::<i32>().unwrap() * 60;
        let secs = if &c[1] == "+" { secs } else { -secs };
        return FixedOffset::east_opt(secs)
            .map(ResolvedZone::Fixed)
            .ok_or_else(|| {
                crate::Unsupported::new(format!("time_zone {}", crate::util::repr_str(zone)))
            });
    }
    if let Ok(tz) = jiff::tz::TimeZone::get(zone) {
        return Ok(ResolvedZone::Iana(tz));
    }
    unsupported(format!(
        "time_zone {} (expected an IANA zone name such as America/New_York or UTC offset such as +05:30)",
        crate::util::repr_str(zone)
    ))
}

fn parse_anchor(text: &str, tz: &ResolvedZone) -> Option<DateTime<Utc>> {
    let text = text.replace('Z', "+00:00");
    if let Ok(dt) = DateTime::parse_from_rfc3339(&text) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M%:z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(&text, fmt) {
            return Some(dt.with_timezone(&Utc));
        }
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(&text, fmt) {
            return tz.local_to_utc(naive);
        }
    }
    let day = NaiveDate::parse_from_str(&text, "%Y-%m-%d").ok()?;
    tz.local_to_utc(day.and_time(NaiveTime::MIN))
}

fn days_in_month(year: i32, month: u32) -> u32 {
    let (ny, nm) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    NaiveDate::from_ymd_opt(ny, nm, 1)
        .unwrap()
        .pred_opt()
        .unwrap()
        .day()
}

fn add(when: DateTime<Utc>, tz: &ResolvedZone, unit: &str, n: i64) -> Res<DateTime<Utc>> {
    let out = match unit {
        "y" | "M" => {
            let local = tz.utc_to_local(when);
            let months = local.month0() as i64 + n * if unit == "y" { 12 } else { 1 };
            let year = local.year() as i64 + months.div_euclid(12);
            let month = months.rem_euclid(12) as u32 + 1;
            let day = local.day().min(days_in_month(year as i32, month));
            NaiveDate::from_ymd_opt(year as i32, month, day)
                .and_then(|d| tz.local_to_utc(d.and_time(local.time())))
        }
        "d" if matches!(tz, ResolvedZone::Iana(_)) => {
            let local = tz.utc_to_local(when);
            local
                .date()
                .checked_add_signed(Duration::days(n))
                .and_then(|d| tz.local_to_utc(d.and_time(local.time())))
        }
        "w" if matches!(tz, ResolvedZone::Iana(_)) => {
            let local = tz.utc_to_local(when);
            local
                .date()
                .checked_add_signed(Duration::weeks(n))
                .and_then(|d| tz.local_to_utc(d.and_time(local.time())))
        }
        "w" => when.checked_add_signed(Duration::weeks(n)),
        "d" => when.checked_add_signed(Duration::days(n)),
        "h" | "H" => when.checked_add_signed(Duration::hours(n)),
        "m" => when.checked_add_signed(Duration::minutes(n)),
        _ => when.checked_add_signed(Duration::seconds(n)),
    };
    out.ok_or_else(|| crate::Unsupported::new("date math out of range"))
}

fn round(when: DateTime<Utc>, tz: &ResolvedZone, unit: &str, up: bool) -> Res<DateTime<Utc>> {
    let local = tz.utc_to_local(when);
    let d = local.date();
    let t = local.time();
    let start_naive = match unit {
        "y" => NaiveDate::from_ymd_opt(d.year(), 1, 1)
            .unwrap()
            .and_time(NaiveTime::MIN),
        "M" => NaiveDate::from_ymd_opt(d.year(), d.month(), 1)
            .unwrap()
            .and_time(NaiveTime::MIN),
        "w" => {
            (d - Duration::days(d.weekday().num_days_from_monday() as i64)).and_time(NaiveTime::MIN)
        }
        "d" => d.and_time(NaiveTime::MIN),
        "h" | "H" => d.and_hms_opt(t.hour(), 0, 0).unwrap(),
        "m" => d.and_hms_opt(t.hour(), t.minute(), 0).unwrap(),
        _ => d.and_hms_opt(t.hour(), t.minute(), t.second()).unwrap(),
    };
    let start = tz
        .local_to_utc(start_naive)
        .ok_or_else(|| crate::Unsupported::new("date rounding"))?;
    if !up {
        return Ok(start);
    }
    Ok(add(start, tz, unit, 1)? - Duration::milliseconds(1))
}

fn parse_epoch_int(value: &Value) -> Option<i64> {
    match value {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f.trunc() as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn format_utc_millis(ms: i64) -> Res<String> {
    let dt = DateTime::from_timestamp_millis(ms)
        .ok_or_else(|| crate::Unsupported::new(format!("epoch_millis out of range: {ms}")))?;
    Ok(dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
}

fn format_has(format: Option<&str>, needle: &str) -> bool {
    format.is_some_and(|f| f.split("||").any(|part| part.trim() == needle))
}

/// A range bound as Kosha compares it. Date math is resolved, rounding up
/// for `gt` / `lte` as OpenSearch does; `time_zone` shifts zone-less dates
/// and rounding to UTC. Anything else passes through unchanged.
#[cfg(test)]
pub fn date_bound(value: &Value, bound: &str, zone: Option<&str>) -> Res<String> {
    date_bound_with_format(value, bound, zone, None, false)
}

/// Like [`date_bound`], also translating `epoch_millis` / `epoch_second`
/// bounds (including Grafana's `"format": "epoch_millis"` and numeric epoch-ms
/// bounds on `@timestamp` / `timestamp`) into canonical RFC 3339 UTC strings.
pub fn date_bound_with_format(
    value: &Value,
    bound: &str,
    zone: Option<&str>,
    format: Option<&str>,
    field_is_timestamp: bool,
) -> Res<String> {
    if format_has(format, "epoch_millis") {
        if let Some(ms) = parse_epoch_int(value) {
            return format_utc_millis(ms);
        }
    }
    if format_has(format, "epoch_second") {
        if let Some(secs) = parse_epoch_int(value) {
            let ms = secs.checked_mul(1000).ok_or_else(|| {
                crate::Unsupported::new(format!("epoch_second out of range: {secs}"))
            })?;
            return format_utc_millis(ms);
        }
    }
    // Grafana and ES clients often send bare integer epoch-ms bounds on
    // `@timestamp` even without `"format": "epoch_millis"`.
    if field_is_timestamp && format.is_none() {
        if let Value::Number(n) = value {
            if let Some(ms) = n.as_i64().filter(|m| m.abs() >= 100_000_000_000) {
                return format_utc_millis(ms);
            }
        }
    }

    let Value::String(value) = value else {
        return scalar(value);
    };
    let is_math = value.starts_with("now") || value.contains("||");
    let utc = matches!(
        zone.unwrap_or("UTC"),
        "UTC" | "Z" | "+00:00" | "-00:00" | "+0000" | "Etc/UTC"
    );
    if !is_math && utc {
        return Ok(value.clone());
    }
    let tz = time_zone(zone)?;
    let up = matches!(bound, "gt" | "lte");
    let (mut anchor, mut math) = if let Some(rest) = value.strip_prefix("now") {
        (Utc::now(), rest.to_string())
    } else {
        let (text, math) = value.split_once("||").unwrap_or((value.as_str(), ""));
        let Some(anchor) = parse_anchor(text, &tz) else {
            if is_math {
                return unsupported(format!("date {}", crate::util::repr_str(text)));
            }
            return Ok(value.clone());
        };
        let mut math = math.to_string();
        if !is_math && text.len() <= 10 && up {
            math = "/d".into();
        }
        (anchor, math)
    };
    while !math.is_empty() {
        let Some(c) = date_math().captures(&math) else {
            return unsupported(format!("date math {}", crate::util::repr_str(value)));
        };
        let len = c[0].len();
        if let Some(unit) = c.get(4) {
            anchor = round(anchor, &tz, unit.as_str(), up)?;
        } else {
            let n: i64 = c[2]
                .parse()
                .map_err(|_| crate::Unsupported::new("date math"))?;
            let n = if &c[1] == "+" { n } else { -n };
            anchor = add(anchor, &tz, &c[3], n)?;
        }
        math = math[len..].to_string();
    }
    if matches!(bound, "gte" | "lt") && anchor.time() == NaiveTime::MIN {
        return Ok(anchor.format("%Y-%m-%d").to_string());
    }
    Ok(anchor.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bounds() {
        assert_eq!(
            date_bound(&json!("2024-01-01"), "gte", None).unwrap(),
            "2024-01-01"
        );
        assert_eq!(
            date_bound(&json!("2024-01-31||+1M"), "gte", None).unwrap(),
            "2024-02-29T00:00:00.000Z".replace("T00:00:00.000Z", "")
        );
        assert_eq!(
            date_bound(&json!("2024-01-15||/M"), "lte", None).unwrap(),
            "2024-01-31T23:59:59.999Z"
        );
        assert_eq!(
            date_bound(&json!("2024-01-15"), "lte", Some("+02:00")).unwrap(),
            "2024-01-15T21:59:59.999Z"
        );
        assert_eq!(date_bound(&json!(5), "gte", None).unwrap(), "5");
        assert!(date_bound(&json!("now-1x"), "gte", None).is_err());
    }

    #[test]
    fn epoch_formats_and_iana_time_zones() {
        // Grafana sends epoch_millis integers (and sometimes stringified millis).
        assert_eq!(
            date_bound_with_format(
                &json!(1700000000000_i64),
                "gte",
                None,
                Some("epoch_millis"),
                true
            )
            .unwrap(),
            "2023-11-14T22:13:20.000Z"
        );
        assert_eq!(
            date_bound_with_format(
                &json!("1700000000000"),
                "lte",
                None,
                Some("strict_date_optional_time||epoch_millis"),
                true
            )
            .unwrap(),
            "2023-11-14T22:13:20.000Z"
        );
        // Bare epoch-ms on `@timestamp` without format still converts cleanly.
        assert_eq!(
            date_bound_with_format(&json!(1700000000000_i64), "gte", None, None, true).unwrap(),
            "2023-11-14T22:13:20.000Z"
        );
        // epoch_second support.
        assert_eq!(
            date_bound_with_format(
                &json!(1700000000_i64),
                "gte",
                None,
                Some("epoch_second"),
                true
            )
            .unwrap(),
            "2023-11-14T22:13:20.000Z"
        );
        // DST-aware IANA time zones: America/New_York is -05:00 in Jan, -04:00 in Jul.
        assert_eq!(
            date_bound(&json!("2024-01-15"), "gte", Some("America/New_York")).unwrap(),
            "2024-01-15T05:00:00.000Z"
        );
        assert_eq!(
            date_bound(&json!("2024-07-15"), "gte", Some("America/New_York")).unwrap(),
            "2024-07-15T04:00:00.000Z"
        );
        // Unknown IANA zone is still rejected.
        assert!(date_bound(&json!("2024-01-15"), "gte", Some("Mars/Olympus")).is_err());
    }
}
