package kosha

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func loadFixture(t *testing.T, name string, v any) {
	t.Helper()
	raw, err := os.ReadFile("../conformance/sdk/" + name)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	if err := dec.Decode(v); err != nil {
		t.Fatal(err)
	}
}

type docFixtures struct {
	Encode []struct {
		Name     string
		Document map[string]any
		Types    map[string]string
		Partial  bool
		Fields   [][3]string
	}
	EncodeErrors []struct {
		Name     string
		Document map[string]any
		Types    map[string]string
		Partial  bool
	} `json:"encode_errors"`
	Decode []struct {
		Name     string
		DocID    string `json:"doc_id"`
		Fields   [][3]string
		Document map[string]any
	}
}

func sortedFields(fs [][3]string) [][3]string {
	out := slices.Clone(fs)
	sort.Slice(out, func(i, j int) bool { return strings.Join(out[i][:], "\x00") < strings.Join(out[j][:], "\x00") })
	return out
}

func TestSharedDocumentFixtures(t *testing.T) {
	var f docFixtures
	loadFixture(t, "documents.json", &f)
	for _, c := range f.Encode {
		types, err := NormalizeTypes(c.Types)
		if err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		doc, err := EncodeDocument(c.Document, types, c.Partial)
		if err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		got := make([][3]string, len(doc.Fields))
		for i, fl := range doc.Fields {
			got[i] = [3]string{fl.Name, string(fl.FieldType), fl.Value}
		}
		if !reflect.DeepEqual(sortedFields(got), sortedFields(c.Fields)) {
			t.Errorf("encode %s:\n got %v\nwant %v", c.Name, sortedFields(got), sortedFields(c.Fields))
		}
	}
	for _, c := range f.EncodeErrors {
		types, err := NormalizeTypes(c.Types)
		if err == nil {
			_, err = EncodeDocument(c.Document, types, c.Partial)
		}
		if !errors.Is(err, ErrConfig) {
			t.Errorf("encode error %s: got %v", c.Name, err)
		}
	}
	for _, c := range f.Decode {
		fields := make([]Field, len(c.Fields))
		for i, fl := range c.Fields {
			fields[i] = Field{Name: fl[0], FieldType: FieldType(fl[1]), Value: fl[2]}
		}
		if got := DecodeFields(c.DocID, fields); !reflect.DeepEqual(roundTrip(t, got), roundTrip(t, c.Document)) {
			t.Errorf("decode %s:\n got %v\nwant %v", c.Name, got, c.Document)
		}
	}
}

func roundTrip(t *testing.T, v any) any {
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	_ = json.Unmarshal(raw, &out)
	return out
}

func TestSharedResultFixtures(t *testing.T) {
	var f struct {
		Cases []struct {
			Name   string
			Wire   json.RawMessage
			Result any
		}
	}
	loadFixture(t, "results.json", &f)
	for _, c := range f.Cases {
		r, err := DecodeSearch(c.Wire)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := roundTrip(t, r), roundTrip(t, c.Result); !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n got %v\nwant %v", c.Name, got, want)
		}
	}
}

type sdkCall struct {
	Method, Path string
	Body         map[string]any
}

func sdkServer(t *testing.T, handle func(path string, body map[string]any) (int, any)) (*Client, *[]sdkCall) {
	var mu sync.Mutex
	calls := &[]sdkCall{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		*calls = append(*calls, sdkCall{r.Method, r.URL.Path, body})
		mu.Unlock()
		status, out := handle(r.URL.Path, body)
		w.Header().Set("content-type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(WithBaseURL(srv.URL), WithAPIKey("k"), WithRetryPolicy(RetryPolicy{MaxAttempts: 1}))
	if err != nil {
		t.Fatal(err)
	}
	return c, calls
}

func TestNamespaceFacade(t *testing.T) {
	ctx := context.Background()
	c, calls := sdkServer(t, func(path string, body map[string]any) (int, any) {
		switch {
		case strings.HasSuffix(path, "/search") && body["search_after"] != nil:
			return 200, map[string]any{"results": []any{map[string]any{"doc_id": "a", "fields": []any{map[string]any{"name": "t", "field_type": "Text", "value": "x"}}}}}
		case strings.HasSuffix(path, "/search") && body["query_text"] == "boom":
			return 400, map[string]any{"error": "bad", "code": "invalid_argument"}
		case strings.HasSuffix(path, "/search"):
			return 200, map[string]any{"results": []any{}, "total_hits": 10000, "total_hits_relation": "gte", "consistency_fallback": "publication in progress"}
		case strings.HasSuffix(path, "/delete"):
			return 200, map[string]any{"deleted": 2}
		case strings.HasSuffix(path, "/branches"):
			return 200, map[string]any{"branches": []any{map[string]any{"name": "b"}}}
		case path == "/v1/namespaces":
			return 409, map[string]any{"error": "exists", "code": "already_exists"}
		}
		return 200, map[string]any{"indexed_count": 1}
	})
	ns := c.Namespace("docs", WithTypes(map[string]string{"status": "keyword"}), WithConsistency(ConsistencyEventual))
	if n, err := ns.Upsert(ctx, []Doc{{"id": "1", "status": "open", "year": 2024}}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	fields := (*calls)[0].Body["documents"].([]any)[0].(map[string]any)["fields"].([]any)
	if fields[0].(map[string]any)["field_type"] != "Keyword" {
		t.Errorf("declared type ignored: %v", fields)
	}
	if _, err := ns.Update(ctx, []Doc{{"id": "1", "status": nil}}); !errors.Is(err, ErrConfig) {
		t.Errorf("update with nil: %v", err)
	}
	r, err := ns.Search(ctx, "q", SearchOptions{Filter: AllOf(Eq("status", "open"), Range("year", Bounds{Gte: 2020})), Sort: []string{"-year"}, Limit: 5})
	if err != nil || r.TotalExact || r.Total != 10000 || r.Diagnostics.ConsistencyFallback == nil {
		t.Fatalf("%+v %v", r, err)
	}
	want := map[string]any{"query_text": "q", "max_results": float64(5), "consistency": "eventual",
		"filter": map[string]any{"bool": map[string]any{"must": []any{map[string]any{"term": map[string]any{"status": "open"}}, map[string]any{"range": map[string]any{"year": map[string]any{"gte": "2020"}}}}}},
		"sort":   []any{map[string]any{"year": map[string]any{"order": "desc"}}}}
	if got := (*calls)[len(*calls)-1].Body; !reflect.DeepEqual(got, want) {
		t.Errorf("search body\n got %v\nwant %v", got, want)
	}
	if doc, found, err := ns.Get(ctx, "a"); err != nil || !found || doc["t"] != "x" {
		t.Errorf("get: %v %v %v", doc, found, err)
	}
	if _, found, _ := ns.Get(ctx, "zz"); found {
		t.Error("get of a missing id found something")
	}
	if n, err := ns.Delete(ctx, []string{"1", "2"}); err != nil || n != 2 {
		t.Error(n, err)
	}
	if cnt, err := ns.Count(ctx, nil, false); err != nil || cnt.Exact || cnt.Count != 10000 {
		t.Error(cnt, err)
	}
	if _, err := ns.SemanticSearch(ctx, "emb", SemanticOptions{}); !errors.Is(err, ErrConfig) {
		t.Error("semantic search without text or vector", err)
	}
	out, err := ns.SearchMany(ctx, []SearchQuery{{Text: "a"}, {Text: "boom"}, {Text: "c"}}, 2)
	if err != nil || out[0].Err != nil || out[1].Err == nil || out[2].Err != nil || out[2].Index != 2 {
		t.Errorf("search many: %+v %v", out, err)
	}
	if _, err := ns.SearchMany(ctx, nil, 1000); !errors.Is(err, ErrConfig) {
		t.Error("unbounded concurrency accepted")
	}
	b, err := ns.CreateBranch(ctx, "b")
	if err != nil || b.Name() != "b" {
		t.Fatal(b, err)
	}
	if br, err := ns.ListBranches(ctx); err != nil || len(br) != 1 {
		t.Error(br, err)
	}
	if err := b.DeleteBranch(ctx); err != nil || (*calls)[len(*calls)-1].Method != http.MethodDelete {
		t.Error(err)
	}
	if created, err := ns.Create(ctx, nil, true); err != nil || created {
		t.Error(created, err)
	}
	if _, err := c.Namespace("x", WithTypes(map[string]string{"n": "money"})).Upsert(ctx, []Doc{{"id": "1"}}); !errors.Is(err, ErrConfig) {
		t.Error("unknown type accepted", err)
	}
	for _, err := range ns.Iterate(ctx, "", SearchOptions{Offset: 3}, 10) {
		if !errors.Is(err, ErrConfig) {
			t.Error("iterate with offset", err)
		}
	}
}

func TestDeclaredIntegerKeepsInt64Precision(t *testing.T) {
	types, err := NormalizeTypes(map[string]string{"n": "integer"})
	if err != nil {
		t.Fatal(err)
	}
	doc, err := EncodeDocument(Doc{"id": "1", "n": int64(9007199254740993)}, types, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range doc.Fields {
		if f.Name == "n" && f.Value != "9007199254740993" {
			t.Fatalf("encoded %v", f.Value)
		}
	}
	if got := DecodeValue("9007199254740993", FieldTypeInteger); got != int64(9007199254740993) {
		t.Fatalf("decoded %v", got)
	}
	if got := Eq("n", int64(9007199254740993))["term"].(map[string]any)["n"]; got != "9007199254740993" {
		t.Fatalf("filter %v", got)
	}
}

func TestSearchOperatorAndHighlightTags(t *testing.T) {
	tags := [2]string{"<mark>", "</mark>"}
	b, err := SearchBody("what does the user prefer?", SearchOptions{Operator: OperatorOr, Highlight: []string{"body"}, HighlightTags: &tags})
	if err != nil {
		t.Fatal(err)
	}
	if b["operator"] != OperatorOr {
		t.Fatalf("operator: %v", b)
	}
	h := b["highlight"].(map[string]any)
	if got := h["pre_tags"].([]string)[0] + h["post_tags"].([]string)[0]; got != "<mark></mark>" {
		t.Fatalf("tags: %v", h)
	}
	if b, _ := SearchBody("x", SearchOptions{}); b["operator"] != nil {
		t.Fatalf("no operator by default: %v", b)
	}
	if _, err := SearchBody("x", SearchOptions{Operator: "any"}); err == nil {
		t.Fatal("bad operator accepted")
	}
	if _, err := SearchBody("x", SearchOptions{HighlightTags: &tags}); err == nil {
		t.Fatal("HighlightTags without Highlight accepted")
	}
	s := NaturalLanguageSchema()
	if (*s.DefaultAnalyzer)[2] != "stem" || *s.DefaultOperator != "or" {
		t.Fatalf("schema: %+v", s)
	}
}

func TestWhoAmIAndEmbeddingModels(t *testing.T) {
	ctx := context.Background()
	c, calls := sdkServer(t, func(path string, _ map[string]any) (int, any) {
		if path == "/v1/whoami" {
			return 200, map[string]any{"tenant": "acme", "key": map[string]any{"masked": "sk-abc…wxyz"}}
		}
		return 200, map[string]any{"models": []any{map[string]any{"model": "*", "provider": "mock"}}}
	})
	who, err := c.WhoAmI(ctx)
	if err != nil || *who.Tenant != "acme" || *who.Key.Masked != "sk-abc…wxyz" {
		t.Fatalf("whoami: %+v %v", who, err)
	}
	models, err := c.ListEmbeddingModels(ctx)
	if err != nil || *(*models.Models)[0].Provider != "mock" {
		t.Fatalf("models: %+v %v", models, err)
	}
	if (*calls)[0].Path != "/v1/whoami" || (*calls)[1].Path != "/v1/embedding-models" {
		t.Fatalf("calls: %+v", *calls)
	}
}

func TestSetShardsThenWrite(t *testing.T) {
	ctx := context.Background()
	written := 0
	c, calls := sdkServer(t, func(path string, body map[string]any) (int, any) {
		switch path {
		case "/v1/namespaces/big/shards":
			return 200, map[string]any{"namespace": "big", "shards": body["shards"], "changed": true}
		case "/v1/namespaces/big/documents":
			written++
			return 200, map[string]any{"indexed_count": 1}
		default:
			return 404, map[string]any{"code": "not_found", "error": "unexpected path"}
		}
	})
	resp, err := c.SetShards(ctx, "big", 8)
	if err != nil || *resp.Shards != 8 || !*resp.Changed {
		t.Fatalf("SetShards: %+v %v", resp, err)
	}
	if _, err := c.Namespace("big").Upsert(ctx, []Doc{{"id": "1", "body": "hello"}}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if written != 1 || (*calls)[0].Path != "/v1/namespaces/big/shards" {
		t.Fatalf("written=%d calls=%+v", written, *calls)
	}
	if _, err := c.SetShards(ctx, "big", 0); err == nil {
		t.Fatal("expected config error for shards=0")
	}
}

func TestSetShardsOnNonemptyIs400(t *testing.T) {
	ctx := context.Background()
	nonEmpty := false
	c, _ := sdkServer(t, func(path string, _ map[string]any) (int, any) {
		if path == "/v1/namespaces/used/documents" {
			nonEmpty = true
			return 200, map[string]any{"indexed_count": 1}
		}
		if path == "/v1/namespaces/used/shards" && nonEmpty {
			return 400, map[string]any{"code": "invalid_argument", "error": "cannot shard non-empty namespace"}
		}
		return 200, map[string]any{"namespace": "used", "shards": 4, "changed": true}
	})
	ns := c.Namespace("used")
	if _, err := ns.Upsert(ctx, []Doc{{"id": "1", "body": "x"}}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	_, err := ns.SetShards(ctx, 4)
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 400 {
		t.Fatalf("expected 400 Error, got %v", err)
	}
}

func TestGAAuditFixes(t *testing.T) {
	ctx := context.Background()
	// Scheme and option validation on NewClient
	if _, err := NewClient(WithBaseURL("localhost:8080"), WithAPIKey("k")); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError for schemeless URL, got %v", err)
	}
	if _, err := NewClient(WithBaseURL("http://x"), WithAPIKey("k"), WithTimeout(0)); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError for zero timeout, got %v", err)
	}
	if _, err := NewClient(WithBaseURL("http://x"), WithAPIKey("k"), WithHTTPClient(nil)); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError for nil http client, got %v", err)
	}
	// DocumentID & Integer reject +Inf/-Inf and normalize -0.0
	if _, err := DocumentID(Doc{"id": math.Inf(1)}); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError for +Inf id, got %v", err)
	}
	if _, err := EncodeValue("n", math.Inf(-1), FieldTypeInteger); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError for -Inf integer, got %v", err)
	}
	negZero := math.Copysign(0, -1)
	if f, err := EncodeValue("n", negZero, ""); err != nil || f.Value != "0" {
		t.Fatalf("-0.0 encoded as %+v, %v", f, err)
	}
	// DecodeValue does not parse "NaN" as float
	if got := DecodeValue("NaN", FieldTypeFloat); got != "NaN" {
		t.Fatalf("NaN decoded as %#v", got)
	}
	// NormalizeFilter stringifies hand-written filter values
	norm := NormalizeFilter(Filter{"term": map[string]any{"year": 2024}})
	if norm["term"].(map[string]any)["year"] != "2024" {
		t.Fatalf("NormalizeFilter failed: %#v", norm)
	}
	// DateHistogramAggWithTimeZone includes time_zone
	dh := DateHistogramAggWithTimeZone("at", "", "day", "UTC", nil)
	if dh["date_histogram"].(map[string]any)["time_zone"] != "UTC" {
		t.Fatalf("missing time_zone: %#v", dh)
	}
	// cursorFor prefers server hit.Sort values
	sv := []any{"1.25", "d1"}
	if got := cursorFor(Hit{DocId: Ptr("d1"), Sort: &sv}, []string{"_geo_distance", "_id"}, []bool{false, false}); !slices.Equal(got, []string{"1.25", "d1"}) {
		t.Fatalf("cursorFor sort = %v", got)
	}
	// Namespace GetSchema, Drop, GetWithOptions, n.err guards, HybridSearch mutual exclusion
	c, calls := sdkServer(t, func(path string, body map[string]any) (int, any) {
		if strings.HasSuffix(path, "/schema") {
			return 200, map[string]any{"schema": map[string]any{"fields": map[string]any{"title": map[string]any{"type": "text"}}}}
		}
		if strings.HasSuffix(path, "/search") {
			return 200, map[string]any{"results": []any{map[string]any{"doc_id": "a", "fields": []any{map[string]any{"name": "title", "field_type": "Text", "value": "hi"}}}}}
		}
		return 200, map[string]any{"acknowledged": true}
	})
	badNS := c.Namespace("bad", WithTypes(map[string]string{"x": "nope"}))
	if _, err := badNS.GetSchema(ctx); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError on badNS.GetSchema, got %v", err)
	}
	if _, err := badNS.PutSchema(ctx, NamespaceSchema{}); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError on badNS.PutSchema, got %v", err)
	}
	if _, err := badNS.Stats(ctx); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError on badNS.Stats, got %v", err)
	}
	if _, err := badNS.SearchMany(ctx, nil, 1); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError on badNS.SearchMany, got %v", err)
	}
	ns := c.Namespace("good")
	if s, err := ns.GetSchema(ctx); err != nil || s.Schema == nil {
		t.Fatalf("GetSchema failed: %+v %v", s, err)
	}
	if doc, found, err := ns.GetWithOptions(ctx, "a", GetOptions{Select: []string{"title"}, Consistency: ConsistencyEventual}); err != nil || !found || doc["title"] != "hi" {
		t.Fatalf("GetWithOptions failed: %+v %v %v", doc, found, err)
	}
	if _, err := ns.HybridSearch(ctx, "q", "emb", HybridOptions{Vector: []float64{1, 2}, SemanticText: "both"}); !errors.Is(err, ErrConfig) {
		t.Fatalf("expected ConfigError for Vector+SemanticText, got %v", err)
	}
	if _, err := ns.Drop(ctx); err != nil {
		t.Fatalf("Drop failed: %v", err)
	}
	if (*calls)[len(*calls)-1].Method != http.MethodDelete {
		t.Fatalf("expected DELETE on Drop, got %+v", (*calls)[len(*calls)-1])
	}
	// Ensure WithTimeout positive works
	if _, err := NewClient(WithBaseURL("https://kosha.example.com"), WithAPIKey("k"), WithTimeout(5*time.Second)); err != nil {
		t.Fatalf("valid NewClient failed: %v", err)
	}
}
