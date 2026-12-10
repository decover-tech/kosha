package kosha

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Doc is an ordinary document: an "id" (string or integer) plus plain
// values (clients/SDK.md). The mapping matches the Python and TypeScript
// SDKs; clients/conformance/sdk/*.json pins it.
type Doc = map[string]any

// MinVectorDim is the length below which a numeric slice is a keyword list, not an embedding.
const MinVectorDim = 8

var fieldTypeNames = map[string]FieldType{
	"text": FieldTypeText, "keyword": FieldTypeKeyword, "integer": FieldTypeInteger, "float": FieldTypeFloat,
	"date": FieldTypeDate, "boolean": FieldTypeBoolean, "vector": FieldTypeVector, "geo_point": FieldTypeGeoPoint,
}

// NormalizeTypes maps {"status": "keyword"} to wire field types; an unknown name is a ConfigError.
func NormalizeTypes(types map[string]string) (map[string]FieldType, error) {
	out := make(map[string]FieldType, len(types))
	for name, kind := range types {
		ft, ok := fieldTypeNames[strings.ReplaceAll(strings.ToLower(kind), "-", "_")]
		if !ok {
			for _, v := range fieldTypeNames {
				if string(v) == kind {
					ft, ok = v, true
				}
			}
		}
		if !ok {
			return nil, configErrorf("field %q: unknown type %q", name, kind)
		}
		out[name] = ft
	}
	return out, nil
}

func asNumber(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int8:
		return float64(x), true
	case int16:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint:
		return float64(x), true
	case uint8:
		return float64(x), true
	case uint16:
		return float64(x), true
	case uint32:
		return float64(x), true
	case uint64:
		return float64(x), true
	case float32:
		return float64(x), true
	case float64:
		return x, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	}
	return 0, false
}

// integerText formats Go integers exactly (float64 rounds above 2^53).
func integerText(v any) (string, bool) {
	if n, ok := v.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			return strconv.FormatInt(i, 10), true
		}
		return "", false
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10), true
	}
	return "", false
}

func numberText(name string, f float64) (string, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "", configErrorf("field %q: %v is not a finite number", name, f)
	}
	if f == 0 {
		return "0", nil
	}
	if f == math.Trunc(f) && math.Abs(f) < 1e21 {
		return strconv.FormatFloat(f, 'f', -1, 64), nil
	}
	return strconv.FormatFloat(f, 'g', -1, 64), nil
}

func numbers(v any) ([]float64, bool) {
	var items []any
	switch x := v.(type) {
	case []float64:
		return x, len(x) > 0
	case []float32:
		out := make([]float64, len(x))
		for i, f := range x {
			out[i] = float64(f)
		}
		return out, len(x) > 0
	case []int:
		out := make([]float64, len(x))
		for i, f := range x {
			out[i] = float64(f)
		}
		return out, len(x) > 0
	case []int64:
		out := make([]float64, len(x))
		for i, f := range x {
			out[i] = float64(f)
		}
		return out, len(x) > 0
	case []int32:
		out := make([]float64, len(x))
		for i, f := range x {
			out[i] = float64(f)
		}
		return out, len(x) > 0
	case []uint:
		out := make([]float64, len(x))
		for i, f := range x {
			out[i] = float64(f)
		}
		return out, len(x) > 0
	case []any:
		items = x
	default:
		return nil, false
	}
	out := make([]float64, len(items))
	for i, it := range items {
		f, ok := asNumber(it)
		if !ok {
			return nil, false
		}
		out[i] = f
	}
	return out, len(items) > 0
}

func vectorText(name string, fs []float64) (string, error) {
	parts := make([]string, len(fs))
	for i, f := range fs {
		t, err := numberText(name, f)
		if err != nil {
			return "", err
		}
		parts[i] = t
	}
	return "[" + strings.Join(parts, ",") + "]", nil
}

func jsonText(name string, v any) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", configErrorf("field %q: %v", name, err)
	}
	return strings.TrimRight(buf.String(), "\n"), nil
}

func isSlice(v any) bool {
	switch v.(type) {
	case []any, []string, []float64, []float32, []int, []int64, []int32, []uint, []bool, []map[string]any, [][]float64, [][]float32:
		return true
	}
	return false
}

// DocumentID is the document's id as a string, or a ConfigError.
func DocumentID(doc map[string]any) (string, error) {
	switch id := doc["id"].(type) {
	case string:
		if id != "" {
			return id, nil
		}
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprint(id), nil
	case float64:
		if !math.IsNaN(id) && !math.IsInf(id, 0) && id == math.Trunc(id) {
			if id == 0 {
				return "0", nil
			}
			return strconv.FormatFloat(id, 'f', -1, 64), nil
		}
	case json.Number:
		if _, err := id.Int64(); err == nil {
			return id.String(), nil
		}
	}
	return "", configErrorf("every document needs a non-empty string or integer \"id\", got %#v", doc["id"])
}

// EncodeValue maps one ordinary value to a wire field; declared may be "".
func EncodeValue(name string, v any, declared FieldType) (Field, error) {
	text, kind, err := encodeValue(name, v, declared)
	return Field{Name: name, FieldType: kind, Value: text}, err
}

func encodeValue(name string, v any, declared FieldType) (string, FieldType, error) {
	if declared != "" {
		t, err := encodeDeclared(name, v, declared)
		return t, declared, err
	}
	if b, ok := v.(bool); ok {
		return strconv.FormatBool(b), FieldTypeBoolean, nil
	}
	if f, ok := asNumber(v); ok {
		t, err := numberText(name, f)
		return t, FieldTypeFloat, err
	}
	switch x := v.(type) {
	case string:
		return x, FieldTypeText, nil
	case time.Time:
		return x.Format(time.RFC3339Nano), FieldTypeDate, nil
	case map[string]any, map[string]string:
		t, err := jsonText(name, x)
		return t, FieldTypeKeyword, err
	}
	if isSlice(v) {
		if fs, ok := numbers(v); ok && len(fs) >= MinVectorDim {
			t, err := vectorText(name, fs)
			return t, FieldTypeVector, err
		}
		t, err := jsonText(name, v)
		return t, FieldTypeKeyword, err
	}
	return "", "", configErrorf("field %q: unsupported value of type %T; use a string, number, bool, time.Time, slice or map, or declare the field's type", name, v)
}

func encodeDeclared(name string, v any, kind FieldType) (string, error) {
	switch kind {
	case FieldTypeText, FieldTypeKeyword:
		if s, ok := v.(string); ok {
			return s, nil
		}
		if kind == FieldTypeKeyword {
			if _, ok := v.(map[string]any); ok || isSlice(v) {
				return jsonText(name, v)
			}
			if _, ok := v.(map[string]string); ok {
				return jsonText(name, v)
			}
		}
	case FieldTypeInteger:
		if t, ok := integerText(v); ok {
			return t, nil
		}
		if f, ok := asNumber(v); ok && !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) {
			if f == 0 {
				return "0", nil
			}
			return strconv.FormatFloat(f, 'f', -1, 64), nil
		}
	case FieldTypeFloat:
		if f, ok := asNumber(v); ok {
			return numberText(name, f)
		}
	case FieldTypeBoolean:
		if b, ok := v.(bool); ok {
			return strconv.FormatBool(b), nil
		}
	case FieldTypeDate:
		if t, ok := v.(time.Time); ok {
			return t.Format(time.RFC3339Nano), nil
		}
		if s, ok := v.(string); ok && s != "" {
			return s, nil
		}
	case FieldTypeVector:
		if fs, ok := numbers(v); ok {
			return vectorText(name, fs)
		}
		if multi, ok := v.([][]float64); ok && len(multi) > 0 {
			parts := make([]string, 0, len(multi))
			for _, m := range multi {
				if len(m) == 0 {
					parts = nil
					break
				}
				t, err := vectorText(name, m)
				if err != nil {
					return "", err
				}
				parts = append(parts, t)
			}
			if parts != nil {
				return "[" + strings.Join(parts, ",") + "]", nil
			}
		}
		if multi, ok := v.([][]float32); ok && len(multi) > 0 {
			parts := make([]string, 0, len(multi))
			for _, m := range multi {
				fs, ok := numbers(m)
				if !ok {
					parts = nil
					break
				}
				t, err := vectorText(name, fs)
				if err != nil {
					return "", err
				}
				parts = append(parts, t)
			}
			if parts != nil {
				return "[" + strings.Join(parts, ",") + "]", nil
			}
		}
		if multi, ok := v.([]any); ok && len(multi) > 0 {
			parts := make([]string, 0, len(multi))
			for _, m := range multi {
				fs, ok := numbers(m)
				if !ok {
					parts = nil
					break
				}
				t, err := vectorText(name, fs)
				if err != nil {
					return "", err
				}
				parts = append(parts, t)
			}
			if parts != nil {
				return "[" + strings.Join(parts, ",") + "]", nil
			}
		}
	case FieldTypeGeoPoint:
		if s, ok := v.(string); ok && s != "" {
			return s, nil
		}
		if m, ok := v.(map[string]any); ok {
			if _, ok1 := asNumber(m["lat"]); ok1 {
				if _, ok2 := asNumber(m["lon"]); ok2 {
					return jsonText(name, map[string]any{"lat": m["lat"], "lon": m["lon"]})
				}
			}
		}
		if fs, ok := numbers(v); ok && len(fs) == 2 {
			return jsonText(name, fs)
		}
	}
	return "", configErrorf("field %q is declared %s but the value is %#v", name, kind, v)
}

// EncodeDocument maps an ordinary document to a wire document. nil values
// are left out of a full write; a partial write (update) rejects them.
func EncodeDocument(doc map[string]any, types map[string]FieldType, partial bool) (Document, error) {
	id, err := DocumentID(doc)
	if err != nil {
		return Document{}, err
	}
	names := make([]string, 0, len(doc))
	for k := range doc {
		names = append(names, k)
	}
	sort.Strings(names)
	fields := make([]Field, 0, len(doc))
	for _, name := range names {
		if name == "id" {
			continue
		}
		if name == "" {
			return Document{}, configErrorf("field names must be non-empty strings")
		}
		v := doc[name]
		if v == nil {
			if partial {
				return Document{}, configErrorf("document %q: Update cannot remove field %q; upsert the whole document instead", id, name)
			}
			continue
		}
		f, err := EncodeValue(name, v, types[name])
		if err != nil {
			return Document{}, err
		}
		fields = append(fields, f)
	}
	// The id is also a keyword field so filters, Delete(ids) and Get can select it.
	fields = append(fields, Field{Name: "id", FieldType: FieldTypeKeyword, Value: id})
	return Document{Id: id, Fields: fields}, nil
}

// DecodeValue maps a wire value back to an ordinary value.
func DecodeValue(value string, kind FieldType) any {
	switch kind {
	case FieldTypeInteger, FieldTypeFloat:
		if i, err := strconv.ParseInt(value, 10, 64); err == nil && kind == FieldTypeInteger && (i > 1<<53 || i < -(1<<53)) {
			return i
		}
		if strings.TrimSpace(value) != "" {
			if f, err := strconv.ParseFloat(value, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
				return f
			}
		}
	case FieldTypeBoolean:
		return value == "true"
	case FieldTypeVector, FieldTypeKeyword, FieldTypeGeoPoint:
		t := strings.TrimSpace(value)
		if strings.HasPrefix(t, "[") || strings.HasPrefix(t, "{") {
			var out any
			if json.Unmarshal([]byte(t), &out) == nil {
				return out
			}
		}
	}
	return value
}

// DecodeFields maps wire fields to an ordinary document carrying id.
func DecodeFields(id string, fields []Field) Doc {
	out := Doc{"id": id}
	for _, f := range fields {
		if f.Name == "" || f.Name == "id" {
			continue
		}
		out[f.Name] = DecodeValue(f.Value, f.FieldType)
	}
	return out
}

// SearchHit is one hit: the stored user data in Document, metadata beside it.
type SearchHit struct {
	ID          string              `json:"id"`
	Score       *float64            `json:"score,omitempty"`
	Document    Doc                 `json:"document"`
	Highlight   map[string][]string `json:"highlight,omitempty"`
	RankDetails map[string]any      `json:"rank_details,omitempty"`
	FusedScore  *float64            `json:"fused_score,omitempty"`
	RerankScore *float64            `json:"rerank_score,omitempty"`
	Sort        []any               `json:"sort,omitempty"`
}

// SearchDiagnostics are the correctness and degradation signals of one request.
type SearchDiagnostics struct {
	ConsistencyFallback       *string        `json:"consistency_fallback,omitempty"`
	ExhaustiveSearchCount     *int64         `json:"exhaustive_search_count,omitempty"`
	KnnDegradedSegments       *int64         `json:"knn_degraded_segments,omitempty"`
	KnnFilteredCandidates     *int64         `json:"knn_filtered_candidates,omitempty"`
	KnnMode                   *string        `json:"knn_mode,omitempty"`
	PrefixExpansionsTruncated *bool          `json:"prefix_expansions_truncated,omitempty"`
	RerankDegraded            *bool          `json:"rerank_degraded,omitempty"`
	RerankDegradedReason      *string        `json:"rerank_degraded_reason,omitempty"`
	Timings                   map[string]any `json:"timings,omitempty"`
}

// SearchResult is the normalized search response (clients/SDK.md).
type SearchResult struct {
	Hits  []SearchHit `json:"hits"`
	Total int64       `json:"total"`
	// TotalExact is false when Total is a lower bound (the server stopped counting at its cap).
	TotalExact   bool              `json:"total_exact"`
	Aggregations map[string]any    `json:"aggregations,omitempty"`
	Diagnostics  SearchDiagnostics `json:"diagnostics"`
}

type wireHit struct {
	DocID       string              `json:"doc_id"`
	Score       *float64            `json:"score"`
	Fields      []Field             `json:"fields"`
	Highlight   map[string][]string `json:"highlight"`
	RankDetails map[string]any      `json:"rank_details"`
	FusedScore  *float64            `json:"fused_score"`
	RerankScore *float64            `json:"rerank_score"`
	Sort        []any               `json:"sort"`
}

type wireSearch struct {
	SearchDiagnostics
	Results           []wireHit      `json:"results"`
	TotalHits         *int64         `json:"total_hits"`
	TotalHitsRelation string         `json:"total_hits_relation"`
	Aggregations      map[string]any `json:"aggregations"`
}

func decodeHit(h wireHit) SearchHit {
	return SearchHit{ID: h.DocID, Score: h.Score, Document: DecodeFields(h.DocID, h.Fields), Highlight: h.Highlight,
		RankDetails: h.RankDetails, FusedScore: h.FusedScore, RerankScore: h.RerankScore, Sort: h.Sort}
}

// DecodeSearch normalizes a raw /v1 search response body.
func DecodeSearch(raw []byte) (*SearchResult, error) {
	var w wireSearch
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, err
	}
	r := &SearchResult{Hits: make([]SearchHit, 0, len(w.Results)), TotalExact: w.TotalHitsRelation != "gte",
		Aggregations: w.Aggregations, Diagnostics: w.SearchDiagnostics}
	for _, h := range w.Results {
		r.Hits = append(r.Hits, decodeHit(h))
	}
	r.Total = int64(len(r.Hits))
	if w.TotalHits != nil {
		r.Total = *w.TotalHits
	}
	return r, nil
}
