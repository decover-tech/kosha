//! Range bounds with date math (`now-1d/d`, `2024-01-01||+1M`) and
//! `time_zone`, resolved to the UTC strings Kosha compares.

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

fn time_zone(zone: Option<&str>) -> Res<FixedOffset> {
    let zone = match zone {
        None | Some("") | Some("Z") | Some("UTC") | Some("Etc/UTC") | Some("GMT") => {
            return Ok(FixedOffset::east_opt(0).unwrap())
        }
        Some(z) => z,
    };
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^([+-])(\d{2}):?(\d{2})$").unwrap());
    let Some(c) = re.captures(zone) else {
        return unsupported(format!(
            "time_zone {} (only UTC offsets such as +05:30)",
            crate::util::repr_str(zone)
        ));
    };
    let secs = c[2].parse::<i32>().unwrap() * 3600 + c[3].parse::<i32>().unwrap() * 60;
    let secs = if &c[1] == "+" { secs } else { -secs };
    FixedOffset::east_opt(secs).ok_or_else(|| {
        crate::Unsupported::new(format!("time_zone {}", crate::util::repr_str(zone)))
    })
}

fn parse_anchor(text: &str, tz: FixedOffset) -> Option<DateTime<FixedOffset>> {
    let text = text.replace('Z', "+00:00");
    if let Ok(dt) = DateTime::parse_from_rfc3339(&text) {
        return Some(dt.with_timezone(&tz));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M%:z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(&text, fmt) {
            return Some(dt.with_timezone(&tz));
        }
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(&text, fmt) {
            return tz.from_local_datetime(&naive).single();
        }
    }
    let day = NaiveDate::parse_from_str(&text, "%Y-%m-%d").ok()?;
    tz.from_local_datetime(&day.and_time(NaiveTime::MIN))
        .single()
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

fn add(when: DateTime<FixedOffset>, unit: &str, n: i64) -> Res<DateTime<FixedOffset>> {
    let out = match unit {
        "y" | "M" => {
            let months = when.month0() as i64 + n * if unit == "y" { 12 } else { 1 };
            let year = when.year() as i64 + months.div_euclid(12);
            let month = months.rem_euclid(12) as u32 + 1;
            let day = when.day().min(days_in_month(year as i32, month));
            let date = NaiveDate::from_ymd_opt(year as i32, month, day);
            date.and_then(|d| {
                when.timezone()
                    .from_local_datetime(&d.and_time(when.time()))
                    .single()
            })
        }
        "w" => when.checked_add_signed(Duration::weeks(n)),
        "d" => when.checked_add_signed(Duration::days(n)),
        "h" | "H" => when.checked_add_signed(Duration::hours(n)),
        "m" => when.checked_add_signed(Duration::minutes(n)),
        _ => when.checked_add_signed(Duration::seconds(n)),
    };
    out.ok_or_else(|| crate::Unsupported::new("date math out of range"))
}

fn round(when: DateTime<FixedOffset>, unit: &str, up: bool) -> Res<DateTime<FixedOffset>> {
    let tz = when.timezone();
    let d = when.date_naive();
    let t = when.time();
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
        .from_local_datetime(&start_naive)
        .single()
        .ok_or_else(|| crate::Unsupported::new("date rounding"))?;
    if !up {
        return Ok(start);
    }
    Ok(add(start, unit, 1)? - Duration::milliseconds(1))
}

/// A range bound as Kosha compares it. Date math is resolved, rounding up
/// for `gt` / `lte` as OpenSearch does; `time_zone` shifts zone-less dates
/// and rounding to UTC. Anything else passes through unchanged.
pub fn date_bound(value: &Value, bound: &str, zone: Option<&str>) -> Res<String> {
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
        (Utc::now().with_timezone(&tz), rest.to_string())
    } else {
        let (text, math) = value.split_once("||").unwrap_or((value.as_str(), ""));
        let Some(anchor) = parse_anchor(text, tz) else {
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
            anchor = round(anchor, unit.as_str(), up)?;
        } else {
            let n: i64 = c[2]
                .parse()
                .map_err(|_| crate::Unsupported::new("date math"))?;
            let n = if &c[1] == "+" { n } else { -n };
            anchor = add(anchor, &c[3], n)?;
        }
        math = math[len..].to_string();
    }
    let out = anchor.with_timezone(&Utc);
    if matches!(bound, "gte" | "lt") && out.time() == NaiveTime::MIN {
        return Ok(out.format("%Y-%m-%d").to_string());
    }
    Ok(out.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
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
}
