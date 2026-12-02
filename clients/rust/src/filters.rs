//! Native filter and aggregation clause builders (`clients/SDK.md`).
//!
//! Values are formatted as strings as the `/v1` wire expects.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

use crate::documents::{format_f64, format_number};

/// A native filter or aggregation JSON clause.
pub type Filter = Value;

/// Converts scalar values into the wire string representation used by filters.
pub trait FilterValue {
    fn to_filter_string(&self) -> String;
}

impl FilterValue for str {
    fn to_filter_string(&self) -> String {
        self.to_string()
    }
}

impl FilterValue for &str {
    fn to_filter_string(&self) -> String {
        (*self).to_string()
    }
}

impl FilterValue for String {
    fn to_filter_string(&self) -> String {
        self.clone()
    }
}

impl FilterValue for &String {
    fn to_filter_string(&self) -> String {
        (*self).clone()
    }
}

impl FilterValue for bool {
    fn to_filter_string(&self) -> String {
        self.to_string()
    }
}

macro_rules! impl_int_filter_value {
    ($($t:ty),*) => {
        $(
            impl FilterValue for $t {
                fn to_filter_string(&self) -> String {
                    self.to_string()
                }
            }
        )*
    };
}

impl_int_filter_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl FilterValue for f32 {
    fn to_filter_string(&self) -> String {
        format_f64("filter", f64::from(*self)).unwrap_or_else(|_| self.to_string())
    }
}

impl FilterValue for f64 {
    fn to_filter_string(&self) -> String {
        format_f64("filter", *self).unwrap_or_else(|_| self.to_string())
    }
}

impl FilterValue for Value {
    fn to_filter_string(&self) -> String {
        match self {
            Value::String(s) => s.clone(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => format_number("filter", n).unwrap_or_else(|_| n.to_string()),
            other => other.to_string(),
        }
    }
}

/// Bounds for [`F::range`]. `None` leaves a side unbounded.
#[derive(Debug, Clone, Default)]
pub struct Bounds {
    pub gt: Option<String>,
    pub gte: Option<String>,
    pub lt: Option<String>,
    pub lte: Option<String>,
}

impl Bounds {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn gt(mut self, v: impl FilterValue) -> Self {
        self.gt = Some(v.to_filter_string());
        self
    }

    pub fn gte(mut self, v: impl FilterValue) -> Self {
        self.gte = Some(v.to_filter_string());
        self
    }

    pub fn lt(mut self, v: impl FilterValue) -> Self {
        self.lt = Some(v.to_filter_string());
        self
    }

    pub fn lte(mut self, v: impl FilterValue) -> Self {
        self.lte = Some(v.to_filter_string());
        self
    }
}

/// Namespace of filter and aggregation clause constructors (`F::eq`, `F::range`, ...).
pub struct F;

impl F {
    /// Matches documents whose `field` equals `value`.
    pub fn eq(field: &str, value: impl FilterValue) -> Filter {
        json!({ "term": { field: value.to_filter_string() } })
    }

    /// Matches documents whose `field` equals any of `values`.
    pub fn any_of<I, V>(field: &str, values: I) -> Filter
    where
        I: IntoIterator<Item = V>,
        V: FilterValue,
    {
        let vs: Vec<String> = values.into_iter().map(|v| v.to_filter_string()).collect();
        json!({ "terms": { field: vs } })
    }

    /// Matches documents whose `field` falls within `bounds`.
    pub fn range(field: &str, bounds: Bounds) -> Filter {
        let mut r = Map::new();
        if let Some(v) = bounds.gt {
            r.insert("gt".to_string(), Value::String(v));
        }
        if let Some(v) = bounds.gte {
            r.insert("gte".to_string(), Value::String(v));
        }
        if let Some(v) = bounds.lt {
            r.insert("lt".to_string(), Value::String(v));
        }
        if let Some(v) = bounds.lte {
            r.insert("lte".to_string(), Value::String(v));
        }
        json!({ "range": { field: Value::Object(r) } })
    }

    /// Matches keyword values starting with `value`.
    pub fn prefix(field: &str, value: &str) -> Filter {
        json!({ "prefix": { field: value } })
    }

    /// Matches documents that contain `field`.
    pub fn exists(field: &str) -> Filter {
        json!({ "exists": { "field": field } })
    }

    /// Matches documents missing `field`.
    pub fn missing(field: &str) -> Filter {
        json!({ "bool": { "must_not": [Self::exists(field)] } })
    }

    /// Matches documents satisfying every clause (`AND`).
    pub fn all_of(clauses: impl IntoIterator<Item = Filter>) -> Filter {
        let list: Vec<Filter> = clauses.into_iter().collect();
        json!({ "bool": { "must": list } })
    }

    /// Matches documents satisfying at least one clause (`OR`).
    pub fn either(clauses: impl IntoIterator<Item = Filter>) -> Filter {
        let list: Vec<Filter> = clauses.into_iter().collect();
        json!({ "bool": { "should": list, "minimum_should_match": 1 } })
    }

    /// Matches documents satisfying none of `clauses` (`NOT`).
    pub fn not(clauses: impl IntoIterator<Item = Filter>) -> Filter {
        let list: Vec<Filter> = clauses.into_iter().collect();
        json!({ "bool": { "must_not": list } })
    }

    /// Matches geo points within `distance` (e.g. `"5km"`) of `lat`/`lon`.
    pub fn geo_distance(field: &str, lat: f64, lon: f64, distance: &str) -> Filter {
        json!({
            "geo_distance": {
                "distance": distance,
                field: { "lat": lat, "lon": lon }
            }
        })
    }

    /// Terms aggregation bucketing by `field`.
    pub fn terms(field: &str, size: usize, sub: Option<BTreeMap<String, Filter>>) -> Filter {
        with_sub(json!({ "terms": { "field": field, "size": size } }), sub)
    }

    /// Numeric histogram aggregation bucketing `field` by `interval`.
    pub fn histogram(field: &str, interval: f64, sub: Option<BTreeMap<String, Filter>>) -> Filter {
        with_sub(
            json!({ "histogram": { "field": field, "interval": interval } }),
            sub,
        )
    }

    /// Date histogram aggregation bucketing `field` by `fixed_interval` (e.g. `"1d"`)
    /// or `calendar_interval` (e.g. `"month"`).
    pub fn date_histogram(
        field: &str,
        fixed_interval: Option<&str>,
        calendar_interval: Option<&str>,
        sub: Option<BTreeMap<String, Filter>>,
    ) -> Filter {
        let mut body = Map::new();
        body.insert("field".to_string(), Value::String(field.to_string()));
        if let Some(fi) = fixed_interval {
            body.insert("fixed_interval".to_string(), Value::String(fi.to_string()));
        }
        if let Some(ci) = calendar_interval {
            body.insert(
                "calendar_interval".to_string(),
                Value::String(ci.to_string()),
            );
        }
        with_sub(json!({ "date_histogram": Value::Object(body) }), sub)
    }

    /// Metric aggregation (`"min"`, `"max"`, `"sum"`, `"avg"`, `"value_count"`, `"cardinality"`).
    pub fn metric(kind: &str, field: &str) -> Filter {
        json!({ kind: { "field": field } })
    }
}

fn with_sub(mut agg: Filter, sub: Option<BTreeMap<String, Filter>>) -> Filter {
    if let Some(s) = sub {
        if !s.is_empty() {
            if let Value::Object(ref mut map) = agg {
                map.insert("aggs".to_string(), json!(s));
            }
        }
    }
    agg
}
