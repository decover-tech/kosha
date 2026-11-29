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
	return withSub(Filter{"terms": map[string]any{"field": field, "size": size}}, sub)
}

// HistogramAgg buckets a numeric field by interval.
func HistogramAgg(field string, interval float64, sub map[string]Filter) Filter {
	return withSub(Filter{"histogram": map[string]any{"field": field, "interval": interval}}, sub)
}

// DateHistogramAgg buckets a date field by fixed ("1d") or calendar ("month") interval; set exactly one.
func DateHistogramAgg(field, fixedInterval, calendarInterval string, sub map[string]Filter) Filter {
	body := map[string]any{"field": field}
	if fixedInterval != "" {
		body["fixed_interval"] = fixedInterval
	}
	if calendarInterval != "" {
		body["calendar_interval"] = calendarInterval
	}
	return withSub(Filter{"date_histogram": body}, sub)
}

// MetricAgg is min, max, sum, avg, value_count or cardinality of field.
func MetricAgg(kind, field string) Filter { return Filter{kind: map[string]any{"field": field}} }
