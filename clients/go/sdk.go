package kosha

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

// Consistency is a read's freshness: ConsistencyStrong (the server default) or ConsistencyEventual.
type Consistency string

const (
	ConsistencyStrong   Consistency = "strong"
	ConsistencyEventual Consistency = "eventual"
)

// MaxSearchManyConcurrency caps SearchMany's client-side fan-out.
const MaxSearchManyConcurrency = 32

// NamespaceOption configures a Namespace handle.
type NamespaceOption func(*nsConfig)

type nsConfig struct {
	types       map[string]string
	consistency Consistency
}

// WithTypes declares field types: {"status": "keyword", "at": "date", "n": "integer"}.
func WithTypes(types map[string]string) NamespaceOption {
	return func(c *nsConfig) {
		for k, v := range types {
			c.types[k] = v
		}
	}
}

// WithConsistency sets the handle's default read consistency.
func WithConsistency(c Consistency) NamespaceOption { return func(n *nsConfig) { n.consistency = c } }

// Namespace is an immutable handle on one namespace that reads and writes
// ordinary documents (clients/SDK.md). It sends nothing until used and is
// safe for concurrent use.
type Namespace struct {
	native *NativeNamespace
	cfg    nsConfig
	types  map[string]FieldType
	err    error
}

// Namespace returns an ordinary-document handle. Invalid options surface on first use.
func (c *Client) Namespace(name string, opts ...NamespaceOption) *Namespace {
	return newNamespace(c.NativeNamespace(name), nsConfig{types: map[string]string{}}, opts)
}

func newNamespace(native *NativeNamespace, base nsConfig, opts []NamespaceOption) *Namespace {
	cfg := nsConfig{types: map[string]string{}, consistency: base.consistency}
	for k, v := range base.types {
		cfg.types[k] = v
	}
	for _, o := range opts {
		o(&cfg)
	}
	n := &Namespace{native: native, cfg: cfg}
	n.types, n.err = NormalizeTypes(cfg.types)
	if n.err == nil && cfg.consistency != "" && cfg.consistency != ConsistencyStrong && cfg.consistency != ConsistencyEventual {
		n.err = configErrorf("consistency must be %q or %q", ConsistencyStrong, ConsistencyEventual)
	}
	if n.err == nil && strings.TrimSpace(native.name) == "" {
		n.err = configErrorf("namespace name is empty")
	}
	return n
}

// Name is the namespace's name.
func (n *Namespace) Name() string { return n.native.name }

// Native is the wire-level handle: field arrays and raw bodies.
func (n *Namespace) Native() *NativeNamespace { return n.native }

// WithOptions returns a handle with more field types or another default consistency.
func (n *Namespace) WithOptions(opts ...NamespaceOption) *Namespace {
	return newNamespace(n.native, n.cfg, opts)
}

func (n *Namespace) post(ctx context.Context, action string, body, out any, opts []CallOption) error {
	if n.err != nil {
		return n.err
	}
	return n.native.do(ctx, http.MethodPost, action, body, out, opts)
}

func (n *Namespace) run(ctx context.Context, body map[string]any, opts []CallOption) (*SearchResult, error) {
	if n.cfg.consistency != "" {
		if _, ok := body["consistency"]; !ok {
			body["consistency"] = n.cfg.consistency
		}
	}
	var raw json.RawMessage
	if err := n.post(ctx, "search", body, &raw, opts); err != nil {
		return nil, err
	}
	return DecodeSearch(raw)
}

func (n *Namespace) encode(docs []Doc, partial bool) ([]Document, error) {
	if n.err != nil {
		return nil, n.err
	}
	out := make([]Document, len(docs))
	for i, d := range docs {
		w, err := EncodeDocument(d, n.types, partial)
		if err != nil {
			return nil, err
		}
		out[i] = w
	}
	return out, nil
}

// Create creates the namespace; an existing one is not an error when existOK.
func (n *Namespace) Create(ctx context.Context, schema *NamespaceSchema, existOK bool, opts ...CallOption) (created bool, err error) {
	if n.err != nil {
		return false, n.err
	}
	_, err = n.native.c.CreateNamespace(ctx, n.Name(), schema, opts...)
	var apiErr *Error
	if existOK && errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict && (apiErr.Code == "already_exists" || apiErr.Code == "unknown") {
		return false, nil
	}
	return err == nil, err
}

// GetSchema returns the namespace's schema.
func (n *Namespace) GetSchema(ctx context.Context, opts ...CallOption) (*GetSchemaResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	return n.native.GetSchema(ctx, opts...)
}

// PutSchema declares field types and embedding configuration; repeatable.
func (n *Namespace) PutSchema(ctx context.Context, schema NamespaceSchema, opts ...CallOption) (*PutSchemaResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	return n.native.PutSchema(ctx, schema, opts...)
}

// Drop deletes this namespace and all of its documents.
func (n *Namespace) Drop(ctx context.Context, opts ...CallOption) (*DeleteNamespaceResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	return n.native.c.DeleteNamespace(ctx, n.Name(), opts...)
}

// SetShards configures the shard count (1..=256) before the first write.
func (n *Namespace) SetShards(ctx context.Context, shards int64, opts ...CallOption) (*PutShardsResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	return n.native.SetShards(ctx, shards, opts...)
}

// Upsert writes whole documents: each replaces any stored document with its id.
func (n *Namespace) Upsert(ctx context.Context, docs []Doc, opts ...CallOption) (int64, error) {
	return n.write(ctx, "documents", docs, false, opts)
}

// Update merges the given fields into stored documents; other fields are kept.
func (n *Namespace) Update(ctx context.Context, docs []Doc, opts ...CallOption) (int64, error) {
	return n.write(ctx, "replace", docs, true, opts)
}

func (n *Namespace) write(ctx context.Context, action string, docs []Doc, partial bool, opts []CallOption) (int64, error) {
	wire, err := n.encode(docs, partial)
	if err != nil {
		return 0, err
	}
	var r struct {
		IndexedCount *int64 `json:"indexed_count"`
	}
	if err := n.post(ctx, action, map[string]any{"documents": wire}, &r, opts); err != nil {
		return 0, err
	}
	if r.IndexedCount == nil {
		return int64(len(wire)), nil
	}
	return *r.IndexedCount, nil
}

// BulkUpsert upserts any number of documents in capped batches (same document model as Upsert).
func (n *Namespace) BulkUpsert(ctx context.Context, docs iter.Seq[Doc], opts BulkOptions, callOpts ...CallOption) (*BulkResult, error) {
	if n.err != nil {
		return nil, n.err
	}
	bctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var encErr error
	wire := func(yield func(Document) bool) {
		for d := range docs {
			w, err := EncodeDocument(d, n.types, false)
			if err != nil {
				encErr = err
				cancel()
				return
			}
			if !yield(w) {
				return
			}
		}
	}
	r, err := n.native.BulkIndexSeq(bctx, wire, opts, callOpts...)
	if encErr != nil {
		return r, encErr
	}
	return r, err
}

func idList(ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, configErrorf("pass at least one id")
	}
	for _, id := range ids {
		if id == "" {
			return nil, configErrorf("ids must be non-empty")
		}
	}
	return ids, nil
}

// Delete deletes documents by id.
func (n *Namespace) Delete(ctx context.Context, ids []string, opts ...CallOption) (int64, error) {
	ids, err := idList(ids)
	if err != nil {
		return 0, err
	}
	return n.DeleteWhere(ctx, Filter{"terms": map[string]any{"id": ids}}, opts...)
}

// DeleteWhere deletes every document matching filter.
func (n *Namespace) DeleteWhere(ctx context.Context, filter Filter, opts ...CallOption) (int64, error) {
	if len(filter) == 0 {
		return 0, configErrorf("DeleteWhere needs a filter")
	}
	var r struct {
		Deleted int64 `json:"deleted"`
	}
	err := n.post(ctx, "delete", map[string]any{"filter": NormalizeFilter(filter)}, &r, opts)
	return r.Deleted, err
}

// Flush persists buffered writes now. Never needed before a read.
func (n *Namespace) Flush(ctx context.Context, opts ...CallOption) (*FlushResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	return n.native.Flush(ctx, opts...)
}

// Stats reports the namespace's document count and storage.
func (n *Namespace) Stats(ctx context.Context, opts ...CallOption) (*StatsResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	return n.native.Stats(ctx, opts...)
}

// GetOptions configures a GetWithOptions call.
type GetOptions struct {
	Select      []string
	Consistency Consistency
}

// Get returns the stored document; found is false when there is none with this id.
func (n *Namespace) Get(ctx context.Context, id string, opts ...CallOption) (doc Doc, found bool, err error) {
	return n.GetWithOptions(ctx, id, GetOptions{}, opts...)
}

// GetWithOptions returns the stored document with optional field projection and read consistency.
func (n *Namespace) GetWithOptions(ctx context.Context, id string, o GetOptions, opts ...CallOption) (doc Doc, found bool, err error) {
	if n.err != nil {
		return nil, false, n.err
	}
	if id == "" {
		return nil, false, configErrorf("id is empty")
	}
	body := map[string]any{
		"query_text": "", "filter": map[string]any{"match_all": map[string]any{}}, "max_results": 1,
		"sort": []any{map[string]any{"_id": map[string]any{"order": "desc"}}}, "search_after": []string{id + "\x00"},
	}
	if len(o.Select) > 0 {
		sel := make([]string, 0, len(o.Select)+1)
		hasID := false
		for _, f := range o.Select {
			if f == "" {
				return nil, false, configErrorf("select fields must be non-empty strings")
			}
			if f == "id" {
				hasID = true
			}
			sel = append(sel, f)
		}
		if !hasID {
			sel = append(sel, "id")
		}
		body["source_includes"] = sel
	}
	if o.Consistency != "" {
		if o.Consistency != ConsistencyStrong && o.Consistency != ConsistencyEventual {
			return nil, false, configErrorf("consistency must be %q or %q", ConsistencyStrong, ConsistencyEventual)
		}
		body["consistency"] = o.Consistency
	}
	r, err := n.run(ctx, body, opts)
	if err != nil {
		return nil, false, err
	}
	for _, h := range r.Hits {
		if h.ID == id {
			return h.Document, true, nil
		}
	}
	return nil, false, nil
}

// Exists reports which ids are stored.
func (n *Namespace) Exists(ctx context.Context, ids []string, opts ...CallOption) (*ExistsResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	if _, err := idList(ids); err != nil {
		return nil, err
	}
	return n.native.Exists(ctx, ids, opts...)
}

// SearchOptions shapes a lexical search. The zero value is 10 hits by relevance.
type SearchOptions struct {
	Filter Filter
	// Fields restricts the query to these Text fields, optionally boosted ("title^2").
	Fields []string
	// Select returns only these stored fields.
	Select []string
	// Limit is the number of hits (default 10; set NoHits for none).
	Limit  int
	NoHits bool
	Offset int
	// Sort is "field" or "-field" (descending), in order.
	Sort      []string
	Highlight []string
	// HighlightTags are the [pre, post] tags around each highlighted term
	// (default "<b>", "</b>"; "", "" for plain text). Needs Highlight.
	HighlightTags *[2]string
	// Operator is how the words of text combine: "and" (every word must
	// match) or "or" (any word; documents matching more words rank higher).
	// Empty: the namespace schema's default_operator, else "and". Use "or"
	// for natural-language questions.
	Operator    QueryOperator
	Rerank      map[string]any
	Consistency Consistency
	// ExactTotal counts every match instead of stopping at the server's cap.
	ExactTotal bool
	Timings    bool
}

// QueryOperator is how the words of a search's text combine.
type QueryOperator string

const (
	OperatorAnd QueryOperator = "and"
	OperatorOr  QueryOperator = "or"
)

// NaturalLanguageSchema is a namespace schema for agent memory and
// natural-language questions: standard tokenizing, English stopwords and
// stemming on every Text field, and match-any queries (documents matching
// more words rank higher). Add Fields as needed and pass it to Create.
func NaturalLanguageSchema() NamespaceSchema {
	or := V1NamespaceSchemaDefaultOperatorOr
	return NamespaceSchema{
		DefaultAnalyzer: &[]string{"standard", "stop", "stem"},
		DefaultOperator: &or,
	}
}

// SearchBody is the native search body for text and o.
func SearchBody(text string, o SearchOptions) (map[string]any, error) {
	if o.Limit < 0 || o.Offset < 0 {
		return nil, configErrorf("Limit and Offset must be >= 0")
	}
	limit := o.Limit
	if limit == 0 && !o.NoHits {
		limit = 10
	}
	b := map[string]any{"query_text": text, "max_results": limit}
	if o.Filter != nil {
		b["filter"] = NormalizeFilter(o.Filter)
	} else if text == "" {
		b["filter"] = map[string]any{"match_all": map[string]any{}}
	}
	if o.Fields != nil {
		for _, f := range o.Fields {
			if f == "" {
				return nil, configErrorf("Fields must contain non-empty strings")
			}
		}
		b["fields"] = o.Fields
	}
	if o.Select != nil {
		for _, f := range o.Select {
			if f == "" {
				return nil, configErrorf("Select must contain non-empty strings")
			}
		}
		b["source_includes"] = o.Select
	}
	if o.Offset > 0 {
		b["from"] = o.Offset
	}
	if len(o.Sort) > 0 {
		sorts := make([]any, len(o.Sort))
		for i, s := range o.Sort {
			if s == "" || s == "-" {
				return nil, configErrorf("empty sort field")
			}
			order := "asc"
			if s[0] == '-' {
				s, order = s[1:], "desc"
			}
			sorts[i] = map[string]any{s: map[string]any{"order": order}}
		}
		b["sort"] = sorts
	}
	if len(o.Highlight) > 0 {
		f := map[string]any{}
		for _, h := range o.Highlight {
			if h == "" {
				return nil, configErrorf("Highlight must contain non-empty strings")
			}
			f[h] = map[string]any{}
		}
		b["highlight"] = map[string]any{"fields": f}
	}
	if o.HighlightTags != nil {
		h, ok := b["highlight"].(map[string]any)
		if !ok {
			return nil, configErrorf("HighlightTags needs Highlight (the fields to highlight)")
		}
		h["pre_tags"] = []string{o.HighlightTags[0]}
		h["post_tags"] = []string{o.HighlightTags[1]}
	}
	switch o.Operator {
	case "":
	case OperatorAnd, OperatorOr:
		b["operator"] = o.Operator
	default:
		return nil, configErrorf("Operator must be %q or %q, got %q", OperatorAnd, OperatorOr, o.Operator)
	}
	if o.Rerank != nil {
		for k := range o.Rerank {
			switch k {
			case "provider", "model", "field", "query", "top_n", "timeout_ms":
			default:
				return nil, configErrorf("rerank: unsupported option %q", k)
			}
		}
		b["rerank"] = o.Rerank
	}
	if o.Consistency != "" {
		if o.Consistency != ConsistencyStrong && o.Consistency != ConsistencyEventual {
			return nil, configErrorf("consistency must be %q or %q", ConsistencyStrong, ConsistencyEventual)
		}
		b["consistency"] = o.Consistency
	}
	if o.ExactTotal {
		b["exact_total_hits"] = true
	}
	if o.Timings {
		b["timings"] = true
	}
	return b, nil
}

// Search is a lexical (BM25) search; it needs no embeddings.
func (n *Namespace) Search(ctx context.Context, text string, o SearchOptions, opts ...CallOption) (*SearchResult, error) {
	b, err := SearchBody(text, o)
	if err != nil {
		return nil, err
	}
	return n.run(ctx, b, opts)
}

// SemanticOptions is a kNN query: exactly one of Text (embedded by the
// namespace's configured model; see PutSchema) and Vector.
type SemanticOptions struct {
	Text          string
	Vector        []float64
	K             int
	NumCandidates int
	Filter        Filter
	Select        []string
	Rerank        map[string]any
	Consistency   Consistency
}

func knnClause(field, text string, vector []float64, k, numCandidates int, filter Filter) (map[string]any, error) {
	if field == "" {
		return nil, configErrorf("semantic search needs the vector field name")
	}
	if (text == "") == (vector == nil) {
		return nil, configErrorf("semantic search needs exactly one of Text (embedded by the namespace's configured model) and Vector")
	}
	if k < 1 {
		return nil, configErrorf("K must be >= 1")
	}
	if numCandidates < 0 {
		return nil, configErrorf("NumCandidates must be >= 0")
	}
	c := map[string]any{"field": field, "k": k}
	if text != "" {
		c["query_text"] = text
	} else {
		if len(vector) == 0 {
			return nil, configErrorf("Vector must be non-empty")
		}
		c["vector"] = vector
	}
	if numCandidates > 0 {
		c["num_candidates"] = numCandidates
	}
	if filter != nil {
		c["filter"] = NormalizeFilter(filter)
	}
	return c, nil
}

// SemanticSearch is a kNN search on field.
func (n *Namespace) SemanticSearch(ctx context.Context, field string, o SemanticOptions, opts ...CallOption) (*SearchResult, error) {
	k := o.K
	if k == 0 {
		k = 10
	}
	b, err := SearchBody("", SearchOptions{Limit: k, Select: o.Select, Rerank: o.Rerank, Consistency: o.Consistency})
	if err != nil {
		return nil, err
	}
	delete(b, "filter")
	if b["knn"], err = knnClause(field, o.Text, o.Vector, k, o.NumCandidates, o.Filter); err != nil {
		return nil, err
	}
	b["mode"] = "semantic"
	return n.run(ctx, b, opts)
}

// HybridOptions shapes a hybrid search; the kNN side embeds the query text
// unless Vector or SemanticText is set.
type HybridOptions struct {
	Vector       []float64
	SemanticText string
	K            int
	Limit        int
	Filter       Filter
	Select       []string
	Rerank       map[string]any
	RankConstant int
	Consistency  Consistency
}

// HybridSearch fuses lexical and kNN results with RRF.
func (n *Namespace) HybridSearch(ctx context.Context, text, field string, o HybridOptions, opts ...CallOption) (*SearchResult, error) {
	if text == "" {
		return nil, configErrorf("hybrid search needs the lexical text")
	}
	if o.Vector != nil && o.SemanticText != "" {
		return nil, configErrorf("HybridSearch accepts at most one of Vector and SemanticText")
	}
	if o.RankConstant < 0 {
		return nil, configErrorf("RankConstant must be >= 0")
	}
	b, err := SearchBody(text, SearchOptions{Limit: o.Limit, Filter: o.Filter, Select: o.Select, Rerank: o.Rerank, Consistency: o.Consistency})
	if err != nil {
		return nil, err
	}
	semantic := ""
	if o.Vector == nil {
		semantic = o.SemanticText
		if semantic == "" {
			semantic = text
		}
	}
	k := o.K
	if k == 0 {
		k = 50
	}
	if b["knn"], err = knnClause(field, semantic, o.Vector, k, 0, o.Filter); err != nil {
		return nil, err
	}
	b["mode"] = "hybrid"
	if o.RankConstant > 0 {
		b["rank"] = map[string]any{"rrf": map[string]any{"rank_constant": o.RankConstant}}
	}
	return n.run(ctx, b, opts)
}

// CountResult is a match count; Exact is false when Count is a lower bound.
type CountResult struct {
	Count       int64
	Exact       bool
	Diagnostics SearchDiagnostics
}

// Count counts documents matching filter (nil: all). exact=false may stop at the server's cap.
func (n *Namespace) Count(ctx context.Context, filter Filter, exact bool, opts ...CallOption) (*CountResult, error) {
	b, err := SearchBody("", SearchOptions{Filter: filter, NoHits: true})
	if err != nil {
		return nil, err
	}
	b["exact_total_hits"] = exact
	r, err := n.run(ctx, b, opts)
	if err != nil {
		return nil, err
	}
	return &CountResult{Count: r.Total, Exact: r.TotalExact, Diagnostics: r.Diagnostics}, nil
}

// Aggregate runs named aggregations over the documents matching filter (nil: all).
func (n *Namespace) Aggregate(ctx context.Context, aggs map[string]Filter, filter Filter, opts ...CallOption) (*SearchResult, error) {
	if len(aggs) == 0 {
		return nil, configErrorf("Aggregate needs named aggregations")
	}
	b, err := SearchBody("", SearchOptions{Filter: filter, NoHits: true})
	if err != nil {
		return nil, err
	}
	b["aggs"] = aggs
	return n.run(ctx, b, opts)
}

// Iterate yields every matching hit, page by page with a stable cursor
// (not a snapshot: concurrent writes may or may not be seen). Offset,
// Rerank and Highlight are not supported; use Search.
func (n *Namespace) Iterate(ctx context.Context, text string, o SearchOptions, pageSize int, opts ...CallOption) iter.Seq2[SearchHit, error] {
	return func(yield func(SearchHit, error) bool) {
		fail := func(err error) { yield(SearchHit{}, err) }
		if n.err != nil {
			fail(n.err)
			return
		}
		if o.Offset != 0 || o.Rerank != nil || o.Highlight != nil || o.Limit < 0 {
			fail(configErrorf("Iterate pages with a cursor; Offset, Rerank and Highlight are not supported (use Search)"))
			return
		}
		if pageSize < 0 {
			fail(configErrorf("pageSize must be >= 0"))
			return
		}
		if pageSize == 0 {
			pageSize = DefaultPageSize
		}
		o.Limit = pageSize
		if o.Consistency == "" {
			o.Consistency = n.cfg.consistency
		}
		b, err := SearchBody(text, o)
		if err != nil {
			fail(err)
			return
		}
		raw, err := json.Marshal(b)
		if err != nil {
			fail(configErrorf("encoding iterate request: %v", err))
			return
		}
		var req SearchRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			fail(err)
			return
		}
		for h, err := range n.native.SearchAll(ctx, req, pageSize, opts...) {
			if err != nil {
				fail(err)
				return
			}
			raw, _ := json.Marshal(h)
			var w wireHit
			_ = json.Unmarshal(raw, &w)
			if !yield(decodeHit(w), nil) {
				return
			}
		}
	}
}

// SearchQuery is one query of SearchMany.
type SearchQuery struct {
	Text    string
	Options SearchOptions
}

// SearchOutcome is one SearchMany result: Result or Err, at input Index.
type SearchOutcome struct {
	Index  int
	Result *SearchResult
	Err    error
}

// SearchMany runs independent searches with bounded client-side concurrency
// (not a server batch). Outcomes are in input order; one failure does not
// fail the others. Cancel ctx to stop them all.
func (n *Namespace) SearchMany(ctx context.Context, queries []SearchQuery, concurrency int, opts ...CallOption) ([]SearchOutcome, error) {
	if n.err != nil {
		return nil, n.err
	}
	if concurrency < 0 {
		return nil, configErrorf("concurrency must be >= 0")
	}
	if concurrency == 0 {
		concurrency = 4
	}
	if concurrency > MaxSearchManyConcurrency {
		return nil, configErrorf("concurrency is at most %d", MaxSearchManyConcurrency)
	}
	bodies := make([]map[string]any, len(queries))
	for i, q := range queries {
		b, err := SearchBody(q.Text, q.Options)
		if err != nil {
			return nil, err
		}
		bodies[i] = b
	}
	out := make([]SearchOutcome, len(queries))
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	for i := range bodies {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			out[i] = SearchOutcome{Index: i, Err: ctx.Err()}
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer func() { <-sem; wg.Done() }()
			r, err := n.run(ctx, bodies[idx], opts)
			out[idx] = SearchOutcome{Index: idx, Result: r, Err: err}
		}(i)
	}
	wg.Wait()
	return out, nil
}

// CreateBranch makes a copy-on-write branch and returns its handle.
// Sharded namespaces cannot be branched; the server's error is returned.
func (n *Namespace) CreateBranch(ctx context.Context, name string, opts ...CallOption) (*Namespace, error) {
	if n.err != nil {
		return nil, n.err
	}
	if strings.TrimSpace(name) == "" {
		return nil, configErrorf("branch name is empty")
	}
	if err := n.post(ctx, "branch", map[string]any{"name": name}, nil, opts); err != nil {
		return nil, err
	}
	return newNamespace(n.native.c.NativeNamespace(name), n.cfg, nil), nil
}

// Branch is one branch of a namespace.
type Branch = map[string]any

// ListBranches lists the namespace's branches.
func (n *Namespace) ListBranches(ctx context.Context, opts ...CallOption) ([]Branch, error) {
	if n.err != nil {
		return nil, n.err
	}
	var r struct {
		Branches []Branch `json:"branches"`
	}
	err := n.native.do(ctx, http.MethodGet, "branches", nil, &r, opts)
	return r.Branches, err
}

// DeleteBranch deletes this namespace, which must be a branch.
func (n *Namespace) DeleteBranch(ctx context.Context, opts ...CallOption) error {
	if n.err != nil {
		return n.err
	}
	return n.native.c.Do(ctx, http.MethodDelete, "/v1/namespaces/"+url.PathEscape(n.Name())+"/branch", nil, nil, opts...)
}
