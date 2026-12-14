package kosha

import (
	"fmt"
	"strconv"
	"time"
)

// Filter is a native filter or aggregation clause. The builders below
// write values as strings, as the /v1 wire expects.
type Filter = map[string]any

func filterValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	}
	if t, ok := integerText(v); ok {
		return t
	}
	if f, ok := asNumber(v); ok {
		if t, err := numberText("filter", f); err == nil {
			return t
		}
	}
	return fmt.Sprint(v)
}

// Eq matches documents whose field equals value.
func Eq(field string, value any) Filter {
	return Filter{"term": map[string]any{field: filterValue(value)}}
}

// AnyOf matches documents whose field equals any of values.
func AnyOf(field string, values ...any) Filter {
	vs := make([]string, len(values))
	for i, v := range values {
		vs[i] = filterValue(v)
	}
	return Filter{"terms": map[string]any{field: vs}}
}

// Bounds are a range's limits; nil means unbounded.
type Bounds struct{ Gt, Gte, Lt, Lte any }

// Range matches documents whose field is within b.
func Range(field string, b Bounds) Filter {
	r := map[string]any{}
	for k, v := range map[string]any{"gt": b.Gt, "gte": b.Gte, "lt": b.Lt, "lte": b.Lte} {
		if v != nil {
			r[k] = filterValue(v)
		}
	}
	return Filter{"range": map[string]any{field: r}}
}

// Prefix matches keyword values starting with value.
func Prefix(field, value string) Filter { return Filter{"prefix": map[string]any{field: value}} }

// Exists matches documents that have the field.
func Exists(field string) Filter { return Filter{"exists": map[string]any{"field": field}} }

// Missing matches documents without the field.
func Missing(field string) Filter {
	return Filter{"bool": map[string]any{"must_not": []Filter{Exists(field)}}}
}

// AllOf matches documents matching every clause.
func AllOf(clauses ...Filter) Filter { return Filter{"bool": map[string]any{"must": clauses}} }

// Either matches documents matching at least one clause.
func Either(clauses ...Filter) Filter {
	return Filter{"bool": map[string]any{"should": clauses, "minimum_should_match": 1}}
}

// Not matches documents matching none of the clauses.
func Not(clauses ...Filter) Filter { return Filter{"bool": map[string]any{"must_not": clauses}} }

// GeoDistance matches geo points within distance ("5km") of lat/lon.
func GeoDistance(field string, lat, lon float64, distance string) Filter {
	return Filter{"geo_distance": map[string]any{"distance": distance, field: map[string]any{"lat": lat, "lon": lon}}}
}

func withSub(agg Filter, sub map[string]Filter) Filter {
	if len(sub) > 0 {
		agg["aggs"] = sub
	}
	return agg
}

// TermsAgg buckets by the field's values.
func TermsAgg(field string, size int, sub map[string]Filter) Filter {
	if size <= 0 {
		size = 10
	}
	return withSub(Filter{"terms": map[string]any{"field": field, "size": size}}, sub)
}

// HistogramAgg buckets a numeric field by interval.
func HistogramAgg(field string, interval float64, sub map[string]Filter) Filter {
	return withSub(Filter{"histogram": map[string]any{"field": field, "interval": interval}}, sub)
}

// DateHistogramAgg buckets a date field by fixed ("1d") or calendar ("month") interval; set exactly one.
func DateHistogramAgg(field, fixedInterval, calendarInterval string, sub map[string]Filter) Filter {
	return DateHistogramAggWithTimeZone(field, fixedInterval, calendarInterval, "", sub)
}

// DateHistogramAggWithTimeZone is DateHistogramAgg with an optional IANA time zone (e.g. "UTC", "America/New_York").
func DateHistogramAggWithTimeZone(field, fixedInterval, calendarInterval, timeZone string, sub map[string]Filter) Filter {
	body := map[string]any{"field": field}
	if fixedInterval != "" {
		body["fixed_interval"] = fixedInterval
	}
	if calendarInterval != "" {
		body["calendar_interval"] = calendarInterval
	}
	if timeZone != "" {
		body["time_zone"] = timeZone
	}
	return withSub(Filter{"date_histogram": body}, sub)
}

// MetricAgg is min, max, sum, avg, value_count or cardinality of field.
func MetricAgg(kind, field string) Filter { return Filter{kind: map[string]any{"field": field}} }

// NormalizeFilter converts numeric, boolean, and time.Time values inside hand-written
// term/terms/range/prefix clauses to wire strings, matching Python and TypeScript SDKs.
func NormalizeFilter(clause Filter) Filter {
	if clause == nil {
		return nil
	}
	out := make(Filter, len(clause))
	for k, v := range clause {
		switch k {
		case "term", "terms", "range", "prefix":
			if fields, ok := v.(map[string]any); ok {
				norm := make(map[string]any, len(fields))
				for f, val := range fields {
					norm[f] = normalizeClauseValue(k, val)
				}
				out[k] = norm
				continue
			}
		}
		out[k] = normalizeFilterAny(v)
	}
	return out
}

func normalizeClauseValue(kind string, v any) any {
	if kind == "range" {
		if bounds, ok := v.(map[string]any); ok {
			out := make(map[string]any, len(bounds))
			for bk, bv := range bounds {
				switch bk {
				case "gt", "gte", "lt", "lte":
					out[bk] = filterValue(bv)
				default:
					out[bk] = bv
				}
			}
			return out
		}
	}
	if kind == "terms" {
		switch xs := v.(type) {
		case []any:
			out := make([]string, len(xs))
			for i, x := range xs {
				out[i] = filterValue(x)
			}
			return out
		case []string:
			return xs
		}
	}
	return filterValue(v)
}

func normalizeFilterAny(v any) any {
	switch x := v.(type) {
	case Filter:
		return NormalizeFilter(x)
	case []Filter:
		out := make([]Filter, len(x))
		for i, c := range x {
			out[i] = NormalizeFilter(c)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normalizeFilterAny(item)
		}
		return out
	}
	return v
}
