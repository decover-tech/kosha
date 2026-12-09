//! Geo filter and `_geo_distance` sort translation for OpenSearch DSL (#944).

use serde_json::{json, Map, Value};

use crate::util::{repr, unknown_keys, unsupported, Res};

const MAX_POLYGON_VERTICES: usize = 10_000;

const VALID_UNITS: &[&str] = &[
    "m",
    "meters",
    "km",
    "kilometers",
    "cm",
    "mm",
    "mi",
    "miles",
    "yd",
    "yards",
    "ft",
    "feet",
    "in",
    "inch",
    "inches",
    "nmi",
    "NM",
    "nauticalmiles",
];

fn valid_geo(lat: f64, lon: f64) -> Option<(f64, f64)> {
    (lat.is_finite()
        && lon.is_finite()
        && (-90.0..=90.0).contains(&lat)
        && (-180.0..=180.0).contains(&lon))
    .then_some((lat, lon))
}

fn finite_num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        _ => None,
    }
}

/// Parse `{"lat": .., "lon": ..}`, `"lat,lon"`, or `[lon, lat]`.
pub fn parse_geo_point(v: &Value) -> Option<(f64, f64)> {
    match v {
        Value::Object(o) => {
            if o.len() != 2 {
                return None;
            }
            valid_geo(finite_num(o.get("lat")?)?, finite_num(o.get("lon")?)?)
        }
        Value::Array(a) if a.len() == 2 => valid_geo(a[1].as_f64()?, a[0].as_f64()?),
        Value::String(s) => {
            let s = s.trim();
            if s.starts_with('{') || s.starts_with('[') {
                return parse_geo_point(&serde_json::from_str(s).ok()?);
            }
            let (lat, lon) = s.split_once(',')?;
            valid_geo(lat.trim().parse().ok()?, lon.trim().parse().ok()?)
        }
        _ => None,
    }
}

fn valid_distance(v: &Value) -> bool {
    match v {
        Value::Number(n) => n.as_f64().is_some_and(|d| d.is_finite() && d >= 0.0),
        Value::String(s) => {
            let s = s.trim();
            let end = s
                .find(|c: char| {
                    !(c.is_ascii_digit()
                        || c == '.'
                        || c == '-'
                        || c == '+'
                        || c == 'e'
                        || c == 'E')
                })
                .unwrap_or(s.len());
            let Ok(num) = s[..end].trim().parse::<f64>() else {
                return false;
            };
            if !num.is_finite() || num < 0.0 {
                return false;
            }
            let unit = s[end..].trim();
            unit.is_empty() || VALID_UNITS.contains(&unit)
        }
        _ => false,
    }
}

pub fn translate_geo_distance(clause: &Value, spec: &Map<String, Value>) -> Res<Value> {
    let Some(distance) = spec.get("distance") else {
        return unsupported(format!("geo_distance without distance {}", repr(clause)));
    };
    if !valid_distance(distance) {
        return unsupported(format!("geo_distance distance {}", repr(distance)));
    }
    let ignored = [
        "distance",
        "distance_type",
        "validation_method",
        "ignore_unmapped",
        "_name",
        "boost",
    ];
    let fields: Vec<(&String, &Value)> = spec
        .iter()
        .filter(|(k, _)| !ignored.contains(&k.as_str()))
        .collect();
    if fields.len() != 1 || fields[0].0.trim().is_empty() {
        return unsupported(format!("geo_distance clause {}", repr(clause)));
    }
    let (field, raw_pt) = fields[0];
    let Some((lat, lon)) = parse_geo_point(raw_pt) else {
        return unsupported(format!("geo_distance point {}", repr(raw_pt)));
    };
    Ok(json!({
        "geo_distance": {
            "distance": distance,
            field: {"lat": lat, "lon": lon},
        }
    }))
}

pub fn translate_geo_bounding_box(clause: &Value, spec: &Map<String, Value>) -> Res<Value> {
    let ignored = [
        "validation_method",
        "type",
        "ignore_unmapped",
        "_name",
        "boost",
    ];
    let fields: Vec<(&String, &Value)> = spec
        .iter()
        .filter(|(k, _)| !ignored.contains(&k.as_str()))
        .collect();
    if fields.len() != 1 || fields[0].0.trim().is_empty() {
        return unsupported(format!("geo_bounding_box clause {}", repr(clause)));
    }
    let (field, raw_box) = fields[0];
    let Some(box_obj) = raw_box.as_object() else {
        return unsupported(format!("geo_bounding_box {}", repr(raw_box)));
    };
    let (top, left, bottom, right) = if box_obj.contains_key("top_left")
        || box_obj.contains_key("bottom_right")
    {
        if box_obj.len() != 2
            || !box_obj.contains_key("top_left")
            || !box_obj.contains_key("bottom_right")
        {
            return unsupported(format!("geo_bounding_box corners {}", repr(raw_box)));
        }
        let Some((top, left)) = parse_geo_point(&box_obj["top_left"]) else {
            return unsupported(format!(
                "geo_bounding_box top_left {}",
                repr(&box_obj["top_left"])
            ));
        };
        let Some((bottom, right)) = parse_geo_point(&box_obj["bottom_right"]) else {
            return unsupported(format!(
                "geo_bounding_box bottom_right {}",
                repr(&box_obj["bottom_right"])
            ));
        };
        (top, left, bottom, right)
    } else if box_obj.contains_key("top_right") || box_obj.contains_key("bottom_left") {
        if box_obj.len() != 2
            || !box_obj.contains_key("top_right")
            || !box_obj.contains_key("bottom_left")
        {
            return unsupported(format!("geo_bounding_box corners {}", repr(raw_box)));
        }
        let Some((top, right)) = parse_geo_point(&box_obj["top_right"]) else {
            return unsupported(format!(
                "geo_bounding_box top_right {}",
                repr(&box_obj["top_right"])
            ));
        };
        let Some((bottom, left)) = parse_geo_point(&box_obj["bottom_left"]) else {
            return unsupported(format!(
                "geo_bounding_box bottom_left {}",
                repr(&box_obj["bottom_left"])
            ));
        };
        (top, left, bottom, right)
    } else {
        if let Some(extra) = unknown_keys(box_obj, &["top", "left", "bottom", "right"]) {
            return unsupported(format!("geo_bounding_box option(s) {extra}"));
        }
        if box_obj.len() != 4 {
            return unsupported(format!("geo_bounding_box bounds {}", repr(raw_box)));
        }
        let edge = |k: &str, lo: f64, hi: f64| -> Res<f64> {
            finite_num(&box_obj[k])
                .filter(|v| (lo..=hi).contains(v))
                .ok_or_else(|| {
                    crate::Unsupported::new(format!("geo_bounding_box {k} {}", repr(&box_obj[k])))
                })
        };
        (
            edge("top", -90.0, 90.0)?,
            edge("left", -180.0, 180.0)?,
            edge("bottom", -90.0, 90.0)?,
            edge("right", -180.0, 180.0)?,
        )
    };
    if top < bottom {
        return unsupported(format!("geo_bounding_box top ({top}) < bottom ({bottom})"));
    }
    Ok(json!({
        "geo_bounding_box": {
            field: {
                "top_left": {"lat": top, "lon": left},
                "bottom_right": {"lat": bottom, "lon": right},
            }
        }
    }))
}

pub fn translate_geo_polygon(clause: &Value, spec: &Map<String, Value>) -> Res<Value> {
    let ignored = ["validation_method", "ignore_unmapped", "_name", "boost"];
    let fields: Vec<(&String, &Value)> = spec
        .iter()
        .filter(|(k, _)| !ignored.contains(&k.as_str()))
        .collect();
    if fields.len() != 1 || fields[0].0.trim().is_empty() {
        return unsupported(format!("geo_polygon clause {}", repr(clause)));
    }
    let (field, raw) = fields[0];
    let mut points: Vec<(f64, f64)> = match raw {
        Value::Array(arr) => parse_points(arr)?,
        Value::Object(map) => {
            if let Some(pts) = map.get("points") {
                if let Some(extra) = unknown_keys(map, &["points"]) {
                    return unsupported(format!("geo_polygon option(s) {extra}"));
                }
                let Some(arr) = pts.as_array() else {
                    return unsupported(format!("geo_polygon points {}", repr(pts)));
                };
                parse_points(arr)?
            } else if let Some(kind) = map.get("type") {
                if kind.as_str() != Some("Polygon") {
                    return unsupported(format!("geo_polygon GeoJSON type {}", repr(kind)));
                }
                if let Some(extra) = unknown_keys(map, &["type", "coordinates"]) {
                    return unsupported(format!("geo_polygon GeoJSON option(s) {extra}"));
                }
                let Some(coords) = map.get("coordinates").and_then(Value::as_array) else {
                    return unsupported(format!("geo_polygon coordinates {}", repr(raw)));
                };
                if coords.len() != 1 {
                    return unsupported(
                        "geo_polygon GeoJSON requires a single outer ring without holes",
                    );
                }
                let Some(outer) = coords[0].as_array() else {
                    return unsupported(format!("geo_polygon outer ring {}", repr(&coords[0])));
                };
                if outer.len() > MAX_POLYGON_VERTICES + 1 {
                    return unsupported("geo_polygon exceeds vertex limit");
                }
                let mut out = Vec::with_capacity(outer.len());
                for pos in outer {
                    let Some(pair) = pos.as_array().filter(|a| a.len() == 2) else {
                        return unsupported(format!("geo_polygon GeoJSON position {}", repr(pos)));
                    };
                    let (Some(lon), Some(lat)) = (pair[0].as_f64(), pair[1].as_f64()) else {
                        return unsupported(format!("geo_polygon GeoJSON position {}", repr(pos)));
                    };
                    let Some(pt) = valid_geo(lat, lon) else {
                        return unsupported(format!("geo_polygon coordinate {}", repr(pos)));
                    };
                    out.push(pt);
                }
                out
            } else {
                return unsupported(format!("geo_polygon {}", repr(raw)));
            }
        }
        _ => return unsupported(format!("geo_polygon {}", repr(raw))),
    };
    while points.len() > 1 && points.last() == points.first() {
        points.pop();
    }
    if points.len() < 3 || points.len() > MAX_POLYGON_VERTICES {
        return unsupported(format!(
            "geo_polygon requires between 3 and {MAX_POLYGON_VERTICES} vertices, got {}",
            points.len()
        ));
    }
    let wire_pts: Vec<Value> = points
        .into_iter()
        .map(|(lat, lon)| json!({"lat": lat, "lon": lon}))
        .collect();
    Ok(json!({
        "geo_polygon": {
            field: {"points": wire_pts}
        }
    }))
}

fn parse_points(arr: &[Value]) -> Res<Vec<(f64, f64)>> {
    if arr.len() > MAX_POLYGON_VERTICES + 1 {
        return unsupported("geo_polygon exceeds vertex limit");
    }
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(pt) = parse_geo_point(item) else {
            return unsupported(format!("geo_polygon point {}", repr(item)));
        };
        out.push(pt);
    }
    Ok(out)
}

pub fn translate_geo_distance_sort(spec: &Value) -> Res<Value> {
    let Some(map) = spec.as_object() else {
        return unsupported(format!("_geo_distance sort {}", repr(spec)));
    };
    let options = [
        "order",
        "unit",
        "missing",
        "mode",
        "distance_type",
        "ignore_unmapped",
    ];
    let fields: Vec<(&String, &Value)> = map
        .iter()
        .filter(|(k, _)| !options.contains(&k.as_str()))
        .collect();
    if fields.len() != 1 || fields[0].0.trim().is_empty() {
        return unsupported(format!("_geo_distance sort {}", repr(spec)));
    }
    let (field, raw_pt) = fields[0];
    if matches!(field.as_str(), "_id" | "_score" | "_geo_distance") {
        return unsupported(format!("_geo_distance sort field '{field}'"));
    }
    let Some((lat, lon)) = parse_geo_point(raw_pt) else {
        return unsupported(format!("_geo_distance sort point {}", repr(raw_pt)));
    };
    let order = match map.get("order") {
        None | Some(Value::Null) => "asc".to_string(),
        Some(Value::String(s)) => {
            let lower = s.to_ascii_lowercase();
            if lower != "asc" && lower != "desc" {
                return unsupported(format!("_geo_distance sort order {}", repr(&map["order"])));
            }
            lower
        }
        Some(other) => return unsupported(format!("_geo_distance sort order {}", repr(other))),
    };
    let unit = match map.get("unit") {
        None | Some(Value::Null) => "m".to_string(),
        Some(Value::String(s)) if VALID_UNITS.contains(&s.trim()) => s.trim().to_string(),
        Some(other) => return unsupported(format!("_geo_distance sort unit {}", repr(other))),
    };
    let mut out = Map::new();
    out.insert(field.clone(), json!({"lat": lat, "lon": lon}));
    out.insert("order".into(), json!(order));
    out.insert("unit".into(), json!(unit));
    if let Some(m) = map.get("missing").filter(|v| !v.is_null()) {
        if !matches!(m.as_str(), Some("_first" | "_last")) {
            return unsupported(format!("_geo_distance sort missing {}", repr(m)));
        }
        out.insert("missing".into(), m.clone());
    }
    if let Some(m) = map.get("mode").filter(|v| !v.is_null()) {
        if !m
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("min") || s.eq_ignore_ascii_case("max"))
        {
            return unsupported(format!("_geo_distance sort mode {}", repr(m)));
        }
        out.insert(
            "mode".into(),
            json!(m.as_str().unwrap().to_ascii_lowercase()),
        );
    }
    if let Some(dt) = map.get("distance_type").filter(|v| !v.is_null()) {
        if !matches!(dt.as_str(), Some("arc" | "plane")) {
            return unsupported(format!("_geo_distance sort distance_type {}", repr(dt)));
        }
    }
    if let Some(iu) = map.get("ignore_unmapped").filter(|v| !v.is_null()) {
        if !iu.is_boolean() {
            return unsupported(format!("_geo_distance sort ignore_unmapped {}", repr(iu)));
        }
    }
    Ok(json!({"_geo_distance": Value::Object(out)}))
}

#[cfg(test)]
mod tests {
    use crate::search::translate_search;
    use serde_json::{json, Map};

    #[test]
    fn translates_geo_filters_and_distance_sort() {
        let body = json!({
            "query": {
                "bool": {
                    "must": [{"match": {"title": "coffee"}}],
                    "filter": [
                        {"geo_bounding_box": {"loc": {"top": 41.0, "left": -74.5, "bottom": 40.5, "right": -73.5}}},
                        {"geo_polygon": {"loc": {"type": "Polygon", "coordinates": [[[-74.5, 40.5], [-73.5, 40.5], [-73.5, 41.0], [-74.5, 41.0], [-74.5, 40.5]]]}}},
                        {"geo_distance": {"distance": "5km", "loc": {"lat": 40.71, "lon": -74.0}}}
                    ]
                }
            },
            "sort": [
                {"_geo_distance": {"loc": {"lat": 40.71, "lon": -74.0}, "order": "asc", "unit": "km"}},
                {"_id": "asc"}
            ]
        });
        let (kosha, ctx) = translate_search(body.as_object().unwrap(), &Map::new()).unwrap();
        assert_eq!(kosha["query_text"], "coffee");
        assert_eq!(
            kosha["filter"]["bool"]["must"][0],
            json!({"geo_bounding_box": {"loc": {"top_left": {"lat": 41.0, "lon": -74.5}, "bottom_right": {"lat": 40.5, "lon": -73.5}}}})
        );
        assert_eq!(
            kosha["filter"]["bool"]["must"][1]["geo_polygon"]["loc"]["points"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            kosha["filter"]["bool"]["must"][2],
            json!({"geo_distance": {"distance": "5km", "loc": {"lat": 40.71, "lon": -74.0}}})
        );
        assert_eq!(
            kosha["sort"],
            json!([
                {"_geo_distance": {"loc": {"lat": 40.71, "lon": -74.0}, "order": "asc", "unit": "km"}},
                {"_id": {"order": "asc"}}
            ])
        );
        assert_eq!(ctx.sort.len(), 2);

        // Response shaper passes through native `sort` distance values directly.
        let shaped = crate::response::build_search_response(
            "places",
            &json!({"results": [{"doc_id": "d1", "score": 1.0, "fields": [], "sort": [1.25, "d1"]}], "total_hits": 1}),
            0,
            &ctx,
        );
        assert_eq!(shaped["hits"]["hits"][0]["sort"], json!([1.25, "d1"]));
    }

    #[test]
    fn rejects_invalid_geo_clauses_and_geo_shape() {
        for bad in [
            json!({"query": {"geo_shape": {"loc": {"shape": {"type": "envelope"}}}}}),
            json!({"query": {"geo_bounding_box": {"loc": {"top": 10, "left": 0, "bottom": 20, "right": 10}}}}),
            json!({"query": {"geo_polygon": {"loc": {"type": "Polygon", "coordinates": [
                [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]],
                [[2, 2], [4, 2], [4, 4], [2, 4], [2, 2]]
            ]}}}}),
            json!({"query": {"geo_polygon": {"loc": {"points": [{"lat": 0, "lon": 0}, {"lat": 1, "lon": 1}]}}}}),
            json!({"query": {"match_all": {}}, "sort": [{"_geo_distance": {"loc": {"lat": 0, "lon": 0}, "unit": "parsecs"}}]}),
            json!({"query": {"match_all": {}}, "sort": [{"_geo_distance": {"loc": {"lat": 0, "lon": 0}, "mode": "avg"}}]}),
        ] {
            assert!(
                translate_search(bad.as_object().unwrap(), &Map::new()).is_err(),
                "expected error for {bad}"
            );
        }
    }
}
