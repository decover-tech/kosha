//! Geo filters (`geo_bounding_box`, `geo_polygon`), distance sorting
//! (`_geo_distance`), distance units, and segment-pruning bounds (issue #944).

use serde::{Deserialize, Serialize};

use crate::rank::{self, EARTH_RADIUS_M};

/// Maximum number of vertices accepted in a `geo_polygon` clause.
pub const MAX_GEO_POLYGON_VERTICES: usize = 10_000;

/// Meters per named distance unit, matching [`rank::parse_distance_meters`].
pub fn meters_per_unit(unit: &str) -> Option<f64> {
    match unit.trim() {
        "m" | "meters" => Some(1.0),
        "km" | "kilometers" => Some(1_000.0),
        "cm" => Some(0.01),
        "mm" => Some(0.001),
        "mi" | "miles" => Some(1_609.344),
        "yd" | "yards" => Some(0.9144),
        "ft" | "feet" => Some(0.3048),
        "in" | "inch" | "inches" => Some(0.0254),
        "nmi" | "NM" | "nauticalmiles" => Some(1_852.0),
        _ => None,
    }
}

/// Parse a geo point from any JSON value: `{"lat": .., "lon": ..}`,
/// `"lat,lon"`, or GeoJSON `[lon, lat]`.
pub fn parse_geo_value(v: &serde_json::Value) -> Option<(f64, f64)> {
    match v {
        serde_json::Value::String(s) => rank::parse_geo_str(s),
        other => rank::parse_geo_json(other),
    }
}

fn parse_finite_number(v: &serde_json::Value) -> Option<f64> {
    match v {
        serde_json::Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        _ => None,
    }
}

fn check_field_name(kind: &str, field: &str) -> Result<(), String> {
    if field.trim().is_empty() || field.contains('\0') {
        return Err(format!("{kind} needs a non-empty field name"));
    }
    Ok(())
}

// ─── geo_bounding_box ──────────────────────────────────────────────────────

/// Body of a `geo_bounding_box` clause (issue #944).
///
/// Accepts either corner form:
/// `{"<field>": {"top_left": <point>, "bottom_right": <point>}}` (or
/// `top_right` + `bottom_left`), or edge form:
/// `{"<field>": {"top": lat, "left": lon, "bottom": lat, "right": lon}}`.
///
/// `top < bottom` is rejected. `left > right` is valid and represents a box
/// crossing the antimeridian (`lon >= left || lon <= right`).
#[derive(Debug, Clone, PartialEq)]
pub struct GeoBoundingBoxFilter {
    pub field: String,
    pub top: f64,
    pub left: f64,
    pub bottom: f64,
    pub right: f64,
}

impl GeoBoundingBoxFilter {
    /// Whether `(lat, lon)` lies inside (or on the boundary of) this box.
    #[inline]
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        if lat < self.bottom || lat > self.top {
            return false;
        }
        if self.left <= self.right {
            lon >= self.left && lon <= self.right
        } else {
            lon >= self.left || lon <= self.right
        }
    }

    /// Whether a segment whose points all lie within
    /// `[min_lat, max_lat] × [min_lon, max_lon]` can contain any point inside
    /// this box.
    #[inline]
    pub fn overlaps_bounds(&self, min_lat: f64, max_lat: f64, min_lon: f64, max_lon: f64) -> bool {
        if max_lat < self.bottom || min_lat > self.top {
            return false;
        }
        if self.left <= self.right {
            !(max_lon < self.left || min_lon > self.right)
        } else {
            max_lon >= self.left || min_lon <= self.right
        }
    }
}

impl Serialize for GeoBoundingBoxFilter {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry(
            &self.field,
            &serde_json::json!({
                "top_left": {"lat": self.top, "lon": self.left},
                "bottom_right": {"lat": self.bottom, "lon": self.right},
            }),
        )?;
        map.end()
    }
}

impl<'de> Deserialize<'de> for GeoBoundingBoxFilter {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let mut obj = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        // Harmless ES execution-strategy hints accepted and ignored (matching
        // `GeoDistanceFilter`).
        obj.remove("validation_method");
        obj.remove("type");
        obj.remove("ignore_unmapped");
        let mut fields = obj.into_iter();
        let (field, raw_box) = fields
            .next()
            .ok_or_else(|| D::Error::custom("geo_bounding_box needs a field and box bounds"))?;
        if let Some((extra, _)) = fields.next() {
            return Err(D::Error::custom(format!(
                "geo_bounding_box takes one field, found `{field}` and `{extra}`"
            )));
        }
        check_field_name("geo_bounding_box", &field).map_err(D::Error::custom)?;
        let box_obj = raw_box.as_object().ok_or_else(|| {
            D::Error::custom(format!(
                "geo_bounding_box for `{field}` must be an object with \
                 top_left/bottom_right or top/left/bottom/right"
            ))
        })?;
        let (top, left, bottom, right) = if box_obj.contains_key("top_left")
            || box_obj.contains_key("bottom_right")
        {
            if box_obj.len() != 2
                || !box_obj.contains_key("top_left")
                || !box_obj.contains_key("bottom_right")
            {
                return Err(D::Error::custom(format!(
                    "geo_bounding_box for `{field}` with corners requires exactly \
                     `top_left` and `bottom_right`"
                )));
            }
            let (top, left) = parse_geo_value(&box_obj["top_left"]).ok_or_else(|| {
                D::Error::custom(format!(
                    "geo_bounding_box `{field}.top_left` must be {{\"lat\": .., \"lon\": ..}}, \
                     \"lat,lon\" or [lon, lat] within range"
                ))
            })?;
            let (bottom, right) = parse_geo_value(&box_obj["bottom_right"]).ok_or_else(|| {
                D::Error::custom(format!(
                    "geo_bounding_box `{field}.bottom_right` must be {{\"lat\": .., \"lon\": ..}}, \
                     \"lat,lon\" or [lon, lat] within range"
                ))
            })?;
            (top, left, bottom, right)
        } else if box_obj.contains_key("top_right") || box_obj.contains_key("bottom_left") {
            if box_obj.len() != 2
                || !box_obj.contains_key("top_right")
                || !box_obj.contains_key("bottom_left")
            {
                return Err(D::Error::custom(format!(
                    "geo_bounding_box for `{field}` with corners requires exactly \
                     `top_right` and `bottom_left`"
                )));
            }
            let (top, right) = parse_geo_value(&box_obj["top_right"]).ok_or_else(|| {
                D::Error::custom(format!(
                    "geo_bounding_box `{field}.top_right` must be {{\"lat\": .., \"lon\": ..}}, \
                     \"lat,lon\" or [lon, lat] within range"
                ))
            })?;
            let (bottom, left) = parse_geo_value(&box_obj["bottom_left"]).ok_or_else(|| {
                D::Error::custom(format!(
                    "geo_bounding_box `{field}.bottom_left` must be {{\"lat\": .., \"lon\": ..}}, \
                     \"lat,lon\" or [lon, lat] within range"
                ))
            })?;
            (top, left, bottom, right)
        } else {
            if box_obj.len() != 4
                || !box_obj.contains_key("top")
                || !box_obj.contains_key("left")
                || !box_obj.contains_key("bottom")
                || !box_obj.contains_key("right")
            {
                return Err(D::Error::custom(format!(
                    "geo_bounding_box for `{field}` must specify either `top_left`+`bottom_right` \
                     or all four of `top`, `left`, `bottom`, `right`"
                )));
            }
            let edge = |name: &str, lo: f64, hi: f64| -> Result<f64, D::Error> {
                parse_finite_number(&box_obj[name])
                    .filter(|v| (lo..=hi).contains(v))
                    .ok_or_else(|| {
                        D::Error::custom(format!(
                            "geo_bounding_box `{field}.{name}` must be a number in [{lo}, {hi}]"
                        ))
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
            return Err(D::Error::custom(format!(
                "geo_bounding_box for `{field}`: top ({top}) must be >= bottom ({bottom})"
            )));
        }
        Ok(Self {
            field,
            top,
            left,
            bottom,
            right,
        })
    }
}

// ─── geo_polygon ───────────────────────────────────────────────────────────

/// Body of a `geo_polygon` clause (issue #944).
///
/// Accepts a simple polygon given as:
/// * `{"<field>": {"points": [<point>, ...]}}` (Elasticsearch shape),
/// * `{"<field>": [<point>, ...]}` (plain list of points), or
/// * `{"<field>": {"type": "Polygon", "coordinates": [[[lon, lat], ...]]}}`
///   (GeoJSON `Polygon`, outer ring only; inner rings / holes are rejected).
#[derive(Debug, Clone, PartialEq)]
pub struct GeoPolygonFilter {
    pub field: String,
    /// Open ring of `(lat, lon)` vertices (at least 3). When any edge crosses
    /// the antimeridian (`|dlon| > 180`), `unwrapped` holds the continuously
    /// unwrapped `(lat, lon)` ring used for ray casting.
    pub points: Vec<(f64, f64)>,
    unwrapped: Option<Vec<(f64, f64)>>,
    pub min_lat: f64,
    pub max_lat: f64,
    /// Bounding longitude interval for pruning. When `crosses_antimeridian` is
    /// true and the polygon spans < 360°, `min_lon > max_lon` (same convention
    /// as an antimeridian `GeoBoundingBoxFilter`); `None` when it spans ≥ 360°.
    pub lon_bounds: Option<(f64, f64)>,
}

impl GeoPolygonFilter {
    pub fn new(field: String, mut points: Vec<(f64, f64)>) -> Result<Self, String> {
        check_field_name("geo_polygon", &field)?;
        // Drop closing duplicate vertex if the caller sent a closed ring.
        while points.len() > 1 && points.last() == points.first() {
            points.pop();
        }
        if points.len() < 3 {
            return Err(format!(
                "geo_polygon for `{field}` needs at least 3 distinct vertices, got {}",
                points.len()
            ));
        }
        if points.len() > MAX_GEO_POLYGON_VERTICES {
            return Err(format!(
                "geo_polygon for `{field}` has {} vertices, exceeding limit of {MAX_GEO_POLYGON_VERTICES}",
                points.len()
            ));
        }
        for &(lat, lon) in &points {
            if !(lat.is_finite()
                && lon.is_finite()
                && (-90.0..=90.0).contains(&lat)
                && (-180.0..=180.0).contains(&lon))
            {
                return Err(format!(
                    "geo_polygon for `{field}` has out-of-range coordinate ({lat}, {lon})"
                ));
            }
        }
        let mut min_lat = f64::INFINITY;
        let mut max_lat = f64::NEG_INFINITY;
        let mut min_lon = f64::INFINITY;
        let mut max_lon = f64::NEG_INFINITY;
        let mut crosses = false;
        let n = points.len();
        for i in 0..n {
            let (lat, lon) = points[i];
            min_lat = min_lat.min(lat);
            max_lat = max_lat.max(lat);
            min_lon = min_lon.min(lon);
            max_lon = max_lon.max(lon);
            let (_, next_lon) = points[(i + 1) % n];
            if (next_lon - lon).abs() > 180.0 {
                crosses = true;
            }
        }
        let (unwrapped, lon_bounds) = if crosses {
            // Unwrap consecutive vertices so every edge has |dlon| <= 180°.
            let mut u = Vec::with_capacity(n);
            let mut cur_lon = points[0].1;
            u.push((points[0].0, cur_lon));
            let mut u_min = cur_lon;
            let mut u_max = cur_lon;
            for &(lat, lon) in &points[1..] {
                let mut d = lon - cur_lon;
                while d > 180.0 {
                    d -= 360.0;
                }
                while d < -180.0 {
                    d += 360.0;
                }
                cur_lon += d;
                u_min = u_min.min(cur_lon);
                u_max = u_max.max(cur_lon);
                u.push((lat, cur_lon));
            }
            let bounds = if u_max - u_min >= 360.0 {
                None
            } else {
                let wrap = |mut x: f64| {
                    while x > 180.0 {
                        x -= 360.0;
                    }
                    while x < -180.0 {
                        x += 360.0;
                    }
                    x
                };
                Some((wrap(u_min), wrap(u_max)))
            };
            (Some(u), bounds)
        } else {
            (None, Some((min_lon, max_lon)))
        };
        Ok(Self {
            field,
            points,
            unwrapped,
            min_lat,
            max_lat,
            lon_bounds,
        })
    }

    /// Whether a segment's bounding box `[min_lat, max_lat] × [min_lon, max_lon]`
    /// overlaps this polygon's bounding box.
    #[inline]
    pub fn overlaps_bounds(&self, min_lat: f64, max_lat: f64, min_lon: f64, max_lon: f64) -> bool {
        if max_lat < self.min_lat || min_lat > self.max_lat {
            return false;
        }
        let Some((left, right)) = self.lon_bounds else {
            return true;
        };
        if left <= right {
            !(max_lon < left || min_lon > right)
        } else {
            max_lon >= left || min_lon <= right
        }
    }

    /// Whether `(lat, lon)` lies inside (or on the boundary of) this polygon.
    #[inline]
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        if lat < self.min_lat || lat > self.max_lat {
            return false;
        }
        if let Some((left, right)) = self.lon_bounds {
            let in_lon = if left <= right {
                lon >= left && lon <= right
            } else {
                lon >= left || lon <= right
            };
            if !in_lon {
                return false;
            }
        }
        if let Some(ref ring) = self.unwrapped {
            // Test shifted copies of `lon` in case the unwrapped ring sits in
            // (180, 540] or [-540, -180).
            ring_contains(ring, lat, lon)
                || ring_contains(ring, lat, lon + 360.0)
                || ring_contains(ring, lat, lon - 360.0)
        } else {
            ring_contains(&self.points, lat, lon)
        }
    }
}

/// Inclusive point-in-polygon test (boundary inclusive + half-open ray cast).
fn ring_contains(ring: &[(f64, f64)], py: f64, px: f64) -> bool {
    const EPS: f64 = 1e-12;
    let n = ring.len();
    let mut inside = false;
    let mut j = n - 1;
    for i in 0..n {
        let (yi, xi) = ring[i];
        let (yj, xj) = ring[j];
        // Boundary inclusion check (vertex or edge).
        if px >= xi.min(xj) - EPS
            && px <= xi.max(xj) + EPS
            && py >= yi.min(yj) - EPS
            && py <= yi.max(yj) + EPS
        {
            let dx = xj - xi;
            let dy = yj - yi;
            let cross = (px - xi) * dy - (py - yi) * dx;
            if cross.abs() <= EPS * dx.hypot(dy).max(1.0) {
                return true;
            }
        }
        // Half-open y-interval avoids double counting horizontal rays through
        // shared vertices.
        if (yi > py) != (yj > py) {
            let x_int = xi + (py - yi) * (xj - xi) / (yj - yi);
            if px < x_int {
                inside = !inside;
            }
        }
        j = i;
    }
    inside
}

impl Serialize for GeoPolygonFilter {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let pts: Vec<serde_json::Value> = self
            .points
            .iter()
            .map(|&(lat, lon)| serde_json::json!({"lat": lat, "lon": lon}))
            .collect();
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry(&self.field, &serde_json::json!({"points": pts}))?;
        map.end()
    }
}

impl<'de> Deserialize<'de> for GeoPolygonFilter {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let mut obj = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        obj.remove("validation_method");
        obj.remove("ignore_unmapped");
        let mut fields = obj.into_iter();
        let (field, raw) = fields
            .next()
            .ok_or_else(|| D::Error::custom("geo_polygon needs a field and polygon coordinates"))?;
        if let Some((extra, _)) = fields.next() {
            return Err(D::Error::custom(format!(
                "geo_polygon takes one field, found `{field}` and `{extra}`"
            )));
        }
        check_field_name("geo_polygon", &field).map_err(D::Error::custom)?;
        let points = parse_polygon_spec(&field, &raw).map_err(D::Error::custom)?;
        GeoPolygonFilter::new(field, points).map_err(D::Error::custom)
    }
}

fn parse_polygon_spec(field: &str, raw: &serde_json::Value) -> Result<Vec<(f64, f64)>, String> {
    match raw {
        serde_json::Value::Array(arr) => parse_point_list(field, arr),
        serde_json::Value::Object(map) => {
            if let Some(pts) = map.get("points") {
                if map.len() != 1 {
                    let extra: Vec<&str> = map
                        .keys()
                        .filter(|k| k.as_str() != "points")
                        .map(String::as_str)
                        .collect();
                    return Err(format!(
                        "geo_polygon for `{field}` has unexpected key(s): {}",
                        extra.join(", ")
                    ));
                }
                let arr = pts.as_array().ok_or_else(|| {
                    format!("geo_polygon `{field}.points` must be an array of geo points")
                })?;
                return parse_point_list(field, arr);
            }
            if let Some(kind) = map.get("type") {
                let kind_str = kind.as_str().unwrap_or("");
                if kind_str != "Polygon" {
                    return Err(format!(
                        "geo_polygon for `{field}`: GeoJSON type must be \"Polygon\", got {kind}"
                    ));
                }
                for key in map.keys() {
                    if key != "type" && key != "coordinates" {
                        return Err(format!(
                            "geo_polygon for `{field}` has unexpected GeoJSON key `{key}`"
                        ));
                    }
                }
                let coords = map
                    .get("coordinates")
                    .and_then(serde_json::Value::as_array)
                    .ok_or_else(|| {
                        format!(
                            "geo_polygon for `{field}`: GeoJSON Polygon needs a `coordinates` array of rings"
                        )
                    })?;
                if coords.is_empty() {
                    return Err(format!(
                        "geo_polygon for `{field}`: GeoJSON Polygon `coordinates` must not be empty"
                    ));
                }
                if coords.len() > 1 {
                    return Err(format!(
                        "geo_polygon for `{field}`: GeoJSON Polygon holes (inner rings) are not \
                         supported; pass only the outer ring"
                    ));
                }
                let outer = coords[0].as_array().ok_or_else(|| {
                    format!(
                        "geo_polygon for `{field}`: GeoJSON Polygon outer ring must be an array of [lon, lat]"
                    )
                })?;
                if outer.len() > MAX_GEO_POLYGON_VERTICES + 1 {
                    return Err(format!(
                        "geo_polygon for `{field}` has {} vertices, exceeding limit of {MAX_GEO_POLYGON_VERTICES}",
                        outer.len()
                    ));
                }
                let mut out = Vec::with_capacity(outer.len());
                for (idx, pos) in outer.iter().enumerate() {
                    let Some(pair) = pos.as_array().filter(|a| a.len() == 2) else {
                        return Err(format!(
                            "geo_polygon for `{field}`: GeoJSON position {idx} must be [lon, lat]"
                        ));
                    };
                    let (Some(lon), Some(lat)) = (pair[0].as_f64(), pair[1].as_f64()) else {
                        return Err(format!(
                            "geo_polygon for `{field}`: GeoJSON position {idx} must be numeric [lon, lat]"
                        ));
                    };
                    if !(lat.is_finite()
                        && lon.is_finite()
                        && (-90.0..=90.0).contains(&lat)
                        && (-180.0..=180.0).contains(&lon))
                    {
                        return Err(format!(
                            "geo_polygon for `{field}`: GeoJSON position {idx} [{lon}, {lat}] out of range"
                        ));
                    }
                    out.push((lat, lon));
                }
                return Ok(out);
            }
            Err(format!(
                "geo_polygon for `{field}` must be {{\"points\": [...]}} or a GeoJSON \
                 {{\"type\": \"Polygon\", \"coordinates\": [[...]]}}"
            ))
        }
        _ => Err(format!(
            "geo_polygon for `{field}` must be {{\"points\": [...]}}, a point array, or a GeoJSON Polygon"
        )),
    }
}

fn parse_point_list(field: &str, arr: &[serde_json::Value]) -> Result<Vec<(f64, f64)>, String> {
    if arr.len() > MAX_GEO_POLYGON_VERTICES + 1 {
        return Err(format!(
            "geo_polygon for `{field}` has {} vertices, exceeding limit of {MAX_GEO_POLYGON_VERTICES}",
            arr.len()
        ));
    }
    let mut out = Vec::with_capacity(arr.len());
    for (idx, item) in arr.iter().enumerate() {
        let pt = parse_geo_value(item).ok_or_else(|| {
            format!(
                "geo_polygon for `{field}`: point {idx} must be {{\"lat\": .., \"lon\": ..}}, \
                 \"lat,lon\" or [lon, lat] within range"
            )
        })?;
        out.push(pt);
    }
    Ok(out)
}

// ─── geo_distance segment-bounds pruning ───────────────────────────────────

/// Sound spherical lower bound: whether any point in `[min_lat, max_lat] × [min_lon, max_lon]`
/// can lie within `distance_m` meters of `(clat, clon)`.
pub fn geo_distance_overlaps_bounds(
    clat: f64,
    clon: f64,
    distance_m: f64,
    min_lat: f64,
    max_lat: f64,
    min_lon: f64,
    max_lon: f64,
) -> bool {
    let clamped_lat = clat.clamp(min_lat, max_lat);
    let dlat = (clat - clamped_lat).abs();
    // Shortest angular longitude distance from `clon` to `[min_lon, max_lon]`.
    let dlon = if clon >= min_lon && clon <= max_lon {
        0.0
    } else {
        let angular = |a: f64, b: f64| {
            let mut d = (a - b).abs();
            if d > 180.0 {
                d = 360.0 - d;
            }
            d
        };
        angular(clon, min_lon).min(angular(clon, max_lon))
    };
    // `cos(lat)` is minimized over `[min_lat, max_lat]` at largest `|lat|`.
    let max_abs_lat = min_lat.abs().max(max_lat.abs()).min(90.0);
    let a = (dlat.to_radians() / 2.0).sin().powi(2)
        + clat.to_radians().cos()
            * max_abs_lat.to_radians().cos()
            * (dlon.to_radians() / 2.0).sin().powi(2);
    let min_dist = 2.0 * EARTH_RADIUS_M * a.sqrt().min(1.0).asin();
    min_dist <= distance_m
}

// ─── _geo_distance sort ────────────────────────────────────────────────────

/// Multi-value selection mode for `_geo_distance` sort.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeoSortMode {
    Min,
    Max,
}

/// Body of a `_geo_distance` sort entry (issue #944):
/// `{"_geo_distance": {"<field>": {lat, lon}, "order": "asc", "unit": "km"}}`.
#[derive(Debug, Clone, PartialEq)]
pub struct GeoDistanceSort {
    pub field: String,
    pub lat: f64,
    pub lon: f64,
    /// `"asc"` or `"desc"`. Default `"asc"`.
    pub order: String,
    /// Unit name (e.g. `"m"`, `"km"`, `"mi"`). Default `"m"`.
    pub unit: String,
    /// Meters per unit (precomputed from `unit`).
    pub meters_per_unit: f64,
    /// `"_first"` or `"_last"`; when `None`, missing values sort last.
    pub missing: Option<String>,
    /// Multi-valued field mode; when `None`, ascending uses `Min` and
    /// descending uses `Max`.
    pub mode: Option<GeoSortMode>,
}

impl GeoDistanceSort {
    pub fn is_descending(&self) -> bool {
        self.order == "desc"
    }

    /// Whether documents lacking the geo field sort first (`true`) or last (`false`).
    /// Defaults to `false` (last) so missing-location hits never crowd out
    /// nearby results.
    pub fn missing_first(&self) -> bool {
        matches!(self.missing.as_deref(), Some("_first"))
    }

    /// Whether to pick the farthest point (`true`) or closest point (`false`)
    /// for a multi-valued `GeoPoint` field.
    pub fn pick_max(&self) -> bool {
        match self.mode {
            Some(GeoSortMode::Min) => false,
            Some(GeoSortMode::Max) => true,
            None => self.is_descending(),
        }
    }

    /// Great-circle distance from the origin to `(lat, lon)` in `self.unit`.
    #[inline]
    pub fn distance(&self, lat: f64, lon: f64) -> f64 {
        rank::haversine_meters(self.lat, self.lon, lat, lon) / self.meters_per_unit
    }
}

impl Serialize for GeoDistanceSort {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let len = 3 + usize::from(self.missing.is_some()) + usize::from(self.mode.is_some());
        let mut map = serializer.serialize_map(Some(len))?;
        map.serialize_entry(
            &self.field,
            &serde_json::json!({"lat": self.lat, "lon": self.lon}),
        )?;
        map.serialize_entry("order", &self.order)?;
        map.serialize_entry("unit", &self.unit)?;
        if let Some(ref missing) = self.missing {
            map.serialize_entry("missing", missing)?;
        }
        if let Some(mode) = self.mode {
            map.serialize_entry(
                "mode",
                match mode {
                    GeoSortMode::Min => "min",
                    GeoSortMode::Max => "max",
                },
            )?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for GeoDistanceSort {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let mut obj = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;

        let order = match obj.remove("order") {
            None | Some(serde_json::Value::Null) => "asc".to_string(),
            Some(serde_json::Value::String(s)) => {
                let lower = s.to_ascii_lowercase();
                if lower != "asc" && lower != "desc" {
                    return Err(D::Error::custom(format!(
                        "_geo_distance.order must be \"asc\" or \"desc\", got {s:?}"
                    )));
                }
                lower
            }
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "_geo_distance.order must be \"asc\" or \"desc\", got {other}"
                )));
            }
        };

        let unit = match obj.remove("unit") {
            None | Some(serde_json::Value::Null) => "m".to_string(),
            Some(serde_json::Value::String(s)) => s,
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "_geo_distance.unit must be a unit string (e.g. \"km\", \"m\", \"mi\"), got {other}"
                )));
            }
        };
        let meters_per_unit = meters_per_unit(&unit).ok_or_else(|| {
            D::Error::custom(format!(
                "_geo_distance.unit {unit:?} is not supported (expected m, km, mi, ft, yd, cm, mm, in, nmi)"
            ))
        })?;

        let missing = match obj.remove("missing") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) if s == "_first" || s == "_last" => Some(s),
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "_geo_distance.missing must be \"_first\" or \"_last\", got {other}"
                )));
            }
        };

        let mode = match obj.remove("mode") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) if s.eq_ignore_ascii_case("min") => {
                Some(GeoSortMode::Min)
            }
            Some(serde_json::Value::String(s)) if s.eq_ignore_ascii_case("max") => {
                Some(GeoSortMode::Max)
            }
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "_geo_distance.mode must be \"min\" or \"max\", got {other}"
                )));
            }
        };

        // Accepted Elasticsearch compatibility hints.
        if let Some(dt) = obj.remove("distance_type") {
            if !dt.is_null() && !matches!(dt.as_str(), Some("arc" | "plane")) {
                return Err(D::Error::custom(format!(
                    "_geo_distance.distance_type must be \"arc\" or \"plane\", got {dt}"
                )));
            }
        }
        if let Some(iu) = obj.remove("ignore_unmapped") {
            if !iu.is_boolean() && !iu.is_null() {
                return Err(D::Error::custom(format!(
                    "_geo_distance.ignore_unmapped must be a boolean, got {iu}"
                )));
            }
        }

        let mut fields = obj.into_iter();
        let (field, point) = fields
            .next()
            .ok_or_else(|| D::Error::custom("_geo_distance sort needs a field and a point"))?;
        if let Some((extra, _)) = fields.next() {
            return Err(D::Error::custom(format!(
                "_geo_distance sort takes one field, found `{field}` and `{extra}`"
            )));
        }
        if field.trim().is_empty()
            || field.contains('\0')
            || field == "_id"
            || field == "_score"
            || field == "_geo_distance"
        {
            return Err(D::Error::custom(format!(
                "_geo_distance sort field must name a GeoPoint field, not {field:?}"
            )));
        }
        let (lat, lon) = parse_geo_value(&point).ok_or_else(|| {
            D::Error::custom(format!(
                "_geo_distance point for `{field}` must be {{\"lat\": .., \"lon\": ..}}, \
                 \"lat,lon\" or [lon, lat] within range"
            ))
        })?;

        Ok(Self {
            field,
            lat,
            lon,
            order,
            unit,
            meters_per_unit,
            missing,
            mode,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bounding_box_parses_all_forms_and_validates() {
        let corners: GeoBoundingBoxFilter = serde_json::from_value(json!({
            "loc": {"top_left": {"lat": 41.0, "lon": -75.0}, "bottom_right": {"lat": 40.0, "lon": -73.0}}
        }))
        .unwrap();
        assert_eq!(corners.field, "loc");
        assert_eq!(
            (corners.top, corners.left, corners.bottom, corners.right),
            (41.0, -75.0, 40.0, -73.0)
        );
        assert!(corners.contains(40.7, -74.0));
        assert!(corners.contains(41.0, -75.0), "inclusive boundary");
        assert!(!corners.contains(41.1, -74.0));

        let edges: GeoBoundingBoxFilter = serde_json::from_value(json!({
            "loc": {"top": 41.0, "left": -75.0, "bottom": 40.0, "right": -73.0}
        }))
        .unwrap();
        assert_eq!(edges, corners);

        // Antimeridian crossing: left=170, right=-170.
        let anti: GeoBoundingBoxFilter = serde_json::from_value(json!({
            "loc": {"top_left": [170.0, 20.0], "bottom_right": "-20,-170"}
        }))
        .unwrap();
        assert!(anti.contains(0.0, 175.0));
        assert!(anti.contains(0.0, -175.0));
        assert!(anti.contains(0.0, 180.0));
        assert!(anti.contains(0.0, -180.0));
        assert!(!anti.contains(0.0, 0.0));
        assert!(!anti.contains(0.0, 169.9));
        assert!(!anti.contains(0.0, -169.9));
        assert!(anti.overlaps_bounds(-10.0, 10.0, 175.0, 179.0));
        assert!(anti.overlaps_bounds(-10.0, 10.0, -179.0, -175.0));
        assert!(!anti.overlaps_bounds(-10.0, 10.0, -100.0, 100.0));

        // Round-trip serialization.
        let round: GeoBoundingBoxFilter =
            serde_json::from_value(serde_json::to_value(&anti).unwrap()).unwrap();
        assert_eq!(round, anti);

        for bad in [
            json!({}),
            json!({"a": {"top": 1, "left": 0, "bottom": 0, "right": 1}, "b": {"top": 1, "left": 0, "bottom": 0, "right": 1}}),
            json!({"": {"top": 1, "left": 0, "bottom": 0, "right": 1}}),
            json!({"loc": {"top": 10, "left": 0, "bottom": 20, "right": 10}}), // top < bottom
            json!({"loc": {"top_left": {"lat": 10, "lon": 0}, "bottom_right": {"lat": 20, "lon": 10}}}),
            json!({"loc": {"top_left": {"lat": 91, "lon": 0}, "bottom_right": {"lat": 0, "lon": 10}}}),
            json!({"loc": {"top": 10, "left": -181, "bottom": 0, "right": 10}}),
            json!({"loc": {"top_left": {"lat": 10, "lon": 0}}}), // missing bottom_right
            json!({"loc": {"top_left": {"lat": 10, "lon": 0}, "bottom": 0}}), // mixed
            json!({"loc": {"top": 10, "left": 0, "bottom": 0, "right": 10, "extra": 1}}),
        ] {
            assert!(
                serde_json::from_value::<GeoBoundingBoxFilter>(bad.clone()).is_err(),
                "expected error for {bad}"
            );
        }
    }

    #[test]
    fn polygon_parses_all_forms_and_handles_concave_boundary_and_antimeridian() {
        // Concave L-shaped polygon.
        let poly: GeoPolygonFilter = serde_json::from_value(json!({
            "loc": {
                "points": [
                    {"lat": 0, "lon": 0},
                    {"lat": 0, "lon": 10},
                    {"lat": 5, "lon": 10},
                    {"lat": 5, "lon": 5},
                    {"lat": 10, "lon": 5},
                    {"lat": 10, "lon": 0}
                ]
            }
        }))
        .unwrap();
        assert!(poly.contains(2.0, 2.0));
        assert!(poly.contains(2.0, 8.0));
        assert!(poly.contains(8.0, 2.0));
        assert!(!poly.contains(8.0, 8.0), "concave notch is outside");
        assert!(poly.contains(5.0, 5.0), "interior vertex inclusive");
        assert!(poly.contains(0.0, 5.0), "edge inclusive");
        assert!(
            poly.contains(5.0, 2.0),
            "ray through vertex (5,5) and (5,10)"
        );
        assert!(!poly.contains(5.0, 12.0));

        // GeoJSON Polygon form (note [lon, lat] order and closing vertex).
        let gj: GeoPolygonFilter = serde_json::from_value(json!({
            "loc": {
                "type": "Polygon",
                "coordinates": [[[0.0, 0.0], [10.0, 0.0], [10.0, 5.0], [5.0, 5.0], [5.0, 10.0], [0.0, 10.0], [0.0, 0.0]]]
            }
        }))
        .unwrap();
        assert_eq!(gj.points, poly.points);

        // Antimeridian polygon around Fiji.
        let anti: GeoPolygonFilter = serde_json::from_value(json!({
            "loc": [
                {"lat": -20, "lon": 175},
                {"lat": -20, "lon": -175},
                {"lat": -10, "lon": -175},
                {"lat": -10, "lon": 175}
            ]
        }))
        .unwrap();
        assert!(anti.contains(-15.0, 178.0));
        assert!(anti.contains(-15.0, -178.0));
        assert!(anti.contains(-15.0, 180.0));
        assert!(!anti.contains(-15.0, 0.0));
        assert!(!anti.overlaps_bounds(-18.0, -12.0, -100.0, 100.0));
        assert!(anti.overlaps_bounds(-18.0, -12.0, -179.0, -176.0));

        for bad in [
            json!({"loc": {"points": [{"lat": 0, "lon": 0}, {"lat": 1, "lon": 1}]}}), // < 3 points
            json!({"loc": {"points": [{"lat": 0, "lon": 0}, {"lat": 1, "lon": 1}, {"lat": 0, "lon": 0}]}}), // only 2 distinct
            json!({"loc": {"type": "MultiPolygon", "coordinates": []}}),
            json!({"loc": {"type": "Polygon", "coordinates": []}}),
            // Hole (2 rings) rejected rather than silently dropped.
            json!({"loc": {"type": "Polygon", "coordinates": [
                [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]],
                [[2, 2], [4, 2], [4, 4], [2, 4], [2, 2]]
            ]}}),
            json!({"loc": {"points": [{"lat": 95, "lon": 0}, {"lat": 0, "lon": 0}, {"lat": 0, "lon": 1}]}}),
            json!({"loc": {"points": [{"lat": 0, "lon": 0}, {"lat": 1, "lon": 0}, {"lat": 0, "lon": 1}], "extra": 1}}),
        ] {
            assert!(
                serde_json::from_value::<GeoPolygonFilter>(bad.clone()).is_err(),
                "expected error for {bad}"
            );
        }
    }

    #[test]
    fn geo_distance_sort_parses_and_validates() {
        let s: GeoDistanceSort = serde_json::from_value(json!({
            "loc": {"lat": 48.8566, "lon": 2.3522},
            "order": "asc",
            "unit": "km"
        }))
        .unwrap();
        assert_eq!(s.field, "loc");
        assert_eq!(s.order, "asc");
        assert_eq!(s.unit, "km");
        assert!(!s.missing_first());
        let d_berlin = s.distance(52.52, 13.405);
        assert!(
            (d_berlin - 877.5).abs() < 5.0,
            "Paris->Berlin ~877km, got {d_berlin}"
        );

        // Defaults: order=asc, unit=m.
        let def: GeoDistanceSort = serde_json::from_value(json!({"loc": "0,0"})).unwrap();
        assert_eq!(def.order, "asc");
        assert_eq!(def.unit, "m");

        // Round-trip.
        let rt: GeoDistanceSort =
            serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
        assert_eq!(rt, s);

        for bad in [
            json!({"order": "asc"}),         // missing field
            json!({"a": "0,0", "b": "1,1"}), // two fields
            json!({"_id": "0,0"}),
            json!({"loc": "0,0", "order": "sideways"}),
            json!({"loc": "0,0", "unit": "parsecs"}),
            json!({"loc": "0,0", "missing": "0"}),
            json!({"loc": "0,0", "mode": "avg"}),
            json!({"loc": {"lat": 91, "lon": 0}}),
            json!({"loc": [[0, 0], [1, 1]]}), // multi-point array rejected
        ] {
            assert!(
                serde_json::from_value::<GeoDistanceSort>(bad.clone()).is_err(),
                "expected error for {bad}"
            );
        }
    }

    #[test]
    fn geo_distance_bounds_pruning_is_sound() {
        // Paris (48.8566, 2.3522), 100 km radius.
        assert!(geo_distance_overlaps_bounds(
            48.8566, 2.3522, 100_000.0, 48.0, 49.0, 2.0, 3.0
        ));
        // Tokyo segment should be pruned.
        assert!(!geo_distance_overlaps_bounds(
            48.8566, 2.3522, 100_000.0, 35.0, 36.0, 139.0, 140.0
        ));
        // Across antimeridian: center at (0, 179.9), 50 km reaches (0, -179.9) (~22 km).
        assert!(geo_distance_overlaps_bounds(
            0.0, 179.9, 50_000.0, -1.0, 1.0, -180.0, -179.5
        ));
        assert!(!geo_distance_overlaps_bounds(
            0.0, 179.9, 50_000.0, -1.0, 1.0, -170.0, -160.0
        ));
    }
}
