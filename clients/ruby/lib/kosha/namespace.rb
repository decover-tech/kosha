# frozen_string_literal: true

require "cgi/escape"
require_relative "bulk"
require_relative "documents"
require_relative "errors"
require_relative "filters"
require_relative "native"
require_relative "transport"

module Kosha
  # Namespace schema preset for natural-language questions and agent memory:
  # standard tokenizing, English stopwords, stemming on every Text field,
  # and match-any (`or`) default operator (clients/SDK.md).
  NATURAL_LANGUAGE_SCHEMA = {
    "default_analyzer" => %w[standard stop stem].freeze,
    "default_operator" => "or"
  }.freeze

  MAX_SEARCH_MANY_CONCURRENCY = 32

  # Immutable handle on a single namespace reading and writing ordinary Ruby
  # documents (clients/SDK.md). Creating one sends nothing; share freely
  # across threads.
  class Namespace
    RERANK_KEYS = %w[provider model field query top_n timeout_ms].freeze
    ITERATE_FORBIDDEN_KEYS = %i[offset rerank highlight highlight_tags limit].freeze
    SEARCH_OPTION_KEYS = %i[
      filter
      fields
      select
      limit
      offset
      sort
      highlight
      highlight_tags
      operator
      rerank
      consistency
      exact_total
      timings
    ].freeze

    attr_reader :name, :types, :consistency, :native

    def initialize(transport, native, types: nil, consistency: nil, **extra)
      unless extra.empty?
        raise ConfigError, "namespace: unsupported option(s) #{extra.keys.join(', ')}"
      end

      @transport = transport
      @native = native
      @name = native.name
      @encoded_name = CGI.escape(@name).gsub("+", "%20").freeze
      @types = Documents.normalize_types(types)
      @consistency = normalize_consistency(consistency)
      freeze
    end

    # Returns a new frozen handle with additional/overridden field types or consistency.
    def with_options(types: nil, consistency: nil, **extra)
      unless extra.empty?
        raise ConfigError, "with_options: unsupported option(s) #{extra.keys.join(', ')}"
      end

      merged_types = types.nil? ? @types : @types.merge(Documents.normalize_types(types))
      next_consistency = consistency.nil? ? @consistency : normalize_consistency(consistency)
      self.class.new(@transport, @native, types: merged_types, consistency: next_consistency)
    end

    # Setup -----------------------------------------------------------------

    def create(schema: nil, exist_ok: true, **call_opts)
      Transport.validate_call_opts!(call_opts)
      body = { "namespace" => @name }
      body["schema"] = schema unless schema.nil?
      @transport.request("POST", "/v1/namespaces", body, **call_opts)
      { "created" => true }
    rescue Error => e
      if exist_ok && e.status == 409 && (e.code == "already_exists" || e.code == "unknown")
        return { "created" => false }
      end

      raise
    end

    def get_schema(**call_opts)
      @native.get_schema(**call_opts)
    end

    def put_schema(schema, **call_opts)
      @native.put_schema(schema, **call_opts)
    end

    def set_shards(shards, **call_opts)
      @native.set_shards(shards, **call_opts)
    end

    def drop(**call_opts)
      @transport.request("DELETE", path, nil, **call_opts)
    end

    # Writes ----------------------------------------------------------------

    def upsert(docs, **call_opts)
      encoded = encode_docs(docs, partial: false)
      res = @native.upsert(encoded, **call_opts)
      written = res.is_a?(Hash) && res["indexed_count"].is_a?(Integer) ? res["indexed_count"] : encoded.length
      { "written" => written }
    end

    def update(docs, **call_opts)
      encoded = encode_docs(docs, partial: true)
      res = @native.merge(encoded, **call_opts)
      written = res.is_a?(Hash) && res["indexed_count"].is_a?(Integer) ? res["indexed_count"] : encoded.length
      { "written" => written }
    end

    def bulk_upsert(docs, **bulk_opts)
      types = @types
      encoded = Enumerator.new do |yielder|
        if docs.is_a?(Hash)
          yielder << Documents.encode_document(docs, types, partial: false)
        else
          docs.each { |d| yielder << Documents.encode_document(d, types, partial: false) }
        end
      end
      @native.bulk_index(encoded, **bulk_opts)
    end

    def delete(ids, **call_opts)
      body = { "filter" => { "terms" => { "id" => normalize_id_list(ids) } } }
      res = @native.delete_by_query(body, **call_opts)
      deleted = res.is_a?(Hash) && res["deleted"].is_a?(Integer) ? res["deleted"] : 0
      { "deleted" => deleted }
    end

    def delete_where(filter, **call_opts)
      unless filter.is_a?(Hash) && !filter.empty?
        raise ConfigError, "delete_where needs a non-empty filter Hash"
      end

      res = @native.delete_by_query({ "filter" => F.normalize_filter(filter) }, **call_opts)
      deleted = res.is_a?(Hash) && res["deleted"].is_a?(Integer) ? res["deleted"] : 0
      { "deleted" => deleted }
    end

    def flush(**call_opts)
      @native.flush(**call_opts)
    end

    def stats(**call_opts)
      @native.stats(**call_opts)
    end

    # Reads -----------------------------------------------------------------

    def get(id, select: nil, consistency: nil, **call_opts)
      Transport.validate_call_opts!(call_opts)
      doc_id = Documents.document_id({ "id" => id })
      body = {
        "query_text" => "",
        "filter" => { "match_all" => {} },
        "max_results" => 1,
        "sort" => [{ "_id" => { "order" => "desc" } }],
        "search_after" => ["#{doc_id}\u0000"]
      }
      unless select.nil?
        body["source_includes"] = (validate_strings("select", select) + ["id"]).uniq
      end
      cons = normalize_consistency(consistency)
      body["consistency"] = cons unless cons.nil?

      raw = @native.search(with_default_consistency(body), **call_opts)
      hit = (raw["results"] || []).find { |h| h["doc_id"] == doc_id }
      hit ? Documents.decode_hit(hit)["document"] : nil
    end

    def exists(ids, **call_opts)
      @native.exists(normalize_id_list(ids), **call_opts)
    end

    def search(
      text = "",
      filter: nil,
      fields: nil,
      select: nil,
      limit: 10,
      offset: 0,
      sort: nil,
      highlight: nil,
      highlight_tags: nil,
      operator: nil,
      rerank: nil,
      consistency: nil,
      exact_total: false,
      timings: false,
      **call_opts
    )
      Transport.validate_call_opts!(call_opts)
      body = build_search_body(
        text,
        filter: filter,
        fields: fields,
        select: select,
        limit: limit,
        offset: offset,
        sort: sort,
        highlight: highlight,
        highlight_tags: highlight_tags,
        operator: operator,
        rerank: rerank,
        consistency: consistency,
        exact_total: exact_total,
        timings: timings
      )
      run_search(body, **call_opts)
    end

    def semantic_search(
      field,
      text: nil,
      vector: nil,
      k: 10,
      num_candidates: nil,
      filter: nil,
      select: nil,
      rerank: nil,
      consistency: nil,
      **call_opts
    )
      Transport.validate_call_opts!(call_opts)
      knn_clause = build_knn(field, text: text, vector: vector, k: k, num_candidates: num_candidates, filter: filter)
      body = build_search_body(
        "",
        limit: k,
        select: select,
        rerank: rerank,
        consistency: consistency
      )
      body.delete("filter")
      body["knn"] = knn_clause
      body["mode"] = "semantic"
      run_search(body, **call_opts)
    end

    def hybrid_search(
      text,
      field,
      vector: nil,
      semantic_text: nil,
      k: 50,
      limit: 10,
      filter: nil,
      select: nil,
      rerank: nil,
      rank_constant: nil,
      consistency: nil,
      **call_opts
    )
      Transport.validate_call_opts!(call_opts)
      unless text.is_a?(String) && !text.empty?
        raise ConfigError, "hybrid_search needs non-empty lexical text"
      end
      if !vector.nil? && !semantic_text.nil?
        raise ConfigError, "hybrid_search accepts at most one of vector and semantic_text"
      end

      sem_text = vector.nil? ? (semantic_text.nil? ? text : semantic_text) : nil
      knn_clause = build_knn(field, text: sem_text, vector: vector, k: k, num_candidates: nil, filter: filter)
      body = build_search_body(
        text,
        filter: filter,
        limit: limit,
        select: select,
        rerank: rerank,
        consistency: consistency
      )
      body["knn"] = knn_clause
      body["mode"] = "hybrid"
      unless rank_constant.nil?
        body["rank"] = { "rrf" => { "rank_constant" => int_at_least("rank_constant", rank_constant, 1) } }
      end
      run_search(body, **call_opts)
    end

    def count(filter = nil, text: "", exact: true, consistency: nil, **call_opts)
      Transport.validate_call_opts!(call_opts)
      body = build_search_body(text, filter: filter, limit: 0, consistency: consistency)
      body["exact_total_hits"] = exact == true
      res = run_search(body, **call_opts)
      { "count" => res["total"], "exact" => res["total_exact"], "diagnostics" => res["diagnostics"] }
    end

    def aggregate(aggs, filter: nil, text: "", consistency: nil, **call_opts)
      Transport.validate_call_opts!(call_opts)
      unless aggs.is_a?(Hash) && !aggs.empty?
        raise ConfigError, "aggregate needs a non-empty Hash of named aggregations"
      end

      body = build_search_body(text, filter: filter, limit: 0, consistency: consistency)
      body["aggs"] = aggs.each_with_object({}) { |(k, v), acc| acc[k.to_s] = v }
      run_search(body, **call_opts)
    end

    # Returns a lazy Enumerator yielding normalized hit Hashes page by page via cursor.
    def iterate(text = "", page_size: 500, **opts)
      ITERATE_FORBIDDEN_KEYS.each do |bad|
        if opts.key?(bad) && !opts[bad].nil?
          raise ConfigError, "iterate pages with a cursor; #{bad} is not supported (use search)"
        end
      end

      int_at_least("page_size", page_size, 1)
      search_opts, call_opts = split_search_and_call_opts("iterate", opts)
      body = with_default_consistency(build_search_body(text, **search_opts, limit: page_size))
      raw_enum = @native.search_all(body, page_size: page_size, **call_opts)

      Enumerator.new do |yielder|
        raw_enum.each { |raw_hit| yielder << Documents.decode_hit(raw_hit) }
      end
    end

    # Runs N independent searches with bounded client-side concurrency (max 32).
    # Preserves input order and isolates per-query Kosha::Error failures.
    def search_many(queries, concurrency: 4)
      limit = int_at_least("concurrency", concurrency, 1)
      if limit > MAX_SEARCH_MANY_CONCURRENCY
        raise ConfigError, "concurrency is at most #{MAX_SEARCH_MANY_CONCURRENCY}, got #{limit}"
      end

      query_list = queries.is_a?(Array) ? queries : queries.to_a
      prepared = query_list.map do |q|
        if q.is_a?(String)
          [build_search_body(q), {}]
        elsif q.is_a?(Hash)
          sym_q = q.each_with_object({}) { |(k, v), acc| acc[k.to_sym] = v }
          text = sym_q.delete(:text)
          text = "" if text.nil?
          search_opts, call_opts = split_search_and_call_opts("search_many", sym_q)
          [build_search_body(text, **search_opts), call_opts]
        else
          raise ConfigError, "search_many queries must be Strings or Hashes, got #{q.class}"
        end
      end

      return [] if prepared.empty?

      results = Array.new(prepared.length)
      mutex = Mutex.new
      next_idx = 0
      worker_count = [limit, prepared.length].min

      threads = Array.new(worker_count) do
        Thread.new do
          loop do
            idx = mutex.synchronize do
              if next_idx < prepared.length
                cur = next_idx
                next_idx += 1
                cur
              end
            end
            break if idx.nil?

            body, call_opts = prepared[idx]
            begin
              res = run_search(body, **call_opts)
              results[idx] = { "index" => idx, "ok" => true, "result" => res }
            rescue Error => e
              results[idx] = { "index" => idx, "ok" => false, "error" => e }
            end
          end
        end
      end

      threads.each(&:join)
      results
    end

    # Branches --------------------------------------------------------------

    def create_branch(name, **call_opts)
      Transport.validate_call_opts!(call_opts)
      unless name.is_a?(String) && !name.strip.empty?
        raise ConfigError, "branch name must be a non-empty string"
      end

      @transport.request("POST", path("branch"), { "name" => name }, **call_opts)
      self.class.new(
        @transport,
        NativeNamespace.new(@transport, name),
        types: @types,
        consistency: @consistency
      )
    end

    def list_branches(**call_opts)
      Transport.validate_call_opts!(call_opts)
      res = @transport.request("GET", path("branches"), nil, **call_opts)
      res.is_a?(Hash) && res["branches"].is_a?(Array) ? res["branches"] : []
    end

    def delete_branch(**call_opts)
      Transport.validate_call_opts!(call_opts)
      @transport.request("DELETE", path("branch"), nil, **call_opts)
    end

    private

    def path(action = nil)
      base = "/v1/namespaces/#{@encoded_name}"
      action ? "#{base}/#{action}" : base
    end

    def with_default_consistency(body)
      return body if @consistency.nil? || !body["consistency"].nil?

      body.merge("consistency" => @consistency)
    end

    def run_search(body, **call_opts)
      Documents.decode_search(@native.search(with_default_consistency(body), **call_opts))
    end

    def encode_docs(docs, partial:)
      list = docs.is_a?(Hash) ? [docs] : docs.to_a
      list.map { |d| Documents.encode_document(d, @types, partial: partial) }
    end

    def normalize_id_list(ids)
      raw = ids.is_a?(Array) ? ids : [ids]
      raise ConfigError, "pass at least one id" if raw.empty?

      raw.map { |id| Documents.document_id({ "id" => id }) }
    end

    def normalize_consistency(val)
      return nil if val.nil?

      str = val.is_a?(Symbol) ? val.to_s : val
      return str if str == "strong" || str == "eventual"

      raise ConfigError, 'consistency must be "strong" or "eventual"'
    end

    def normalize_operator(val)
      str = val.is_a?(Symbol) ? val.to_s : val
      return str if str == "and" || str == "or"

      raise ConfigError, "operator must be \"and\" or \"or\", got #{val.inspect}"
    end

    def int_at_least(name, val, min)
      unless val.is_a?(Integer) && val >= min
        raise ConfigError, "#{name} must be an integer >= #{min}, got #{val.inspect}"
      end
      val
    end

    def validate_strings(name, val, non_empty: false)
      unless val.is_a?(Array) && (!non_empty || !val.empty?) && val.all? { |s| s.is_a?(String) && !s.empty? }
        qualifier = non_empty ? "a non-empty" : "an"
        raise ConfigError, "#{name} must be #{qualifier} Array of non-empty Strings"
      end
      val
    end

    def normalize_sort(spec)
      entries = spec.is_a?(Array) ? spec : [spec]
      entries.map do |e|
        if e.is_a?(String) || e.is_a?(Symbol)
          str = e.to_s
          desc = str.start_with?("-")
          field = desc ? str[1..] : str
          if field.nil? || field.empty?
            raise ConfigError, "sort entries are \"field\", \"-field\" or { field => { order: ... } }, got #{e.inspect}"
          end
          { field => { "order" => desc ? "desc" : "asc" } }
        elsif e.is_a?(Hash) && e.length == 1
          k, v = e.first
          { k.to_s => v.is_a?(Hash) ? v.each_with_object({}) { |(sk, sv), h| h[sk.to_s] = sv } : v }
        else
          raise ConfigError, "sort entries are \"field\", \"-field\" or { field => { order: ... } }, got #{e.inspect}"
        end
      end
    end

    def normalize_rerank(val)
      unless val.is_a?(Hash)
        raise ConfigError, "rerank must be a Hash like { provider:, model:, field: }"
      end

      out = {}
      val.each do |k, v|
        ks = k.to_s
        unless RERANK_KEYS.include?(ks)
          raise ConfigError, "rerank: unsupported option #{k.inspect}"
        end
        out[ks] = v unless v.nil?
      end
      out
    end

    def build_search_body(
      text,
      filter: nil,
      fields: nil,
      select: nil,
      limit: 10,
      offset: 0,
      sort: nil,
      highlight: nil,
      highlight_tags: nil,
      operator: nil,
      rerank: nil,
      consistency: nil,
      exact_total: false,
      timings: false
    )
      raise ConfigError, "search text must be a String" unless text.is_a?(String)

      body = {
        "query_text" => text,
        "max_results" => int_at_least("limit", limit, 0)
      }

      if !filter.nil?
        body["filter"] = F.normalize_filter(filter)
      elsif text.empty?
        body["filter"] = { "match_all" => {} }
      end

      body["fields"] = validate_strings("fields", fields) unless fields.nil?
      body["source_includes"] = validate_strings("select", select) unless select.nil?

      off = int_at_least("offset", offset, 0)
      body["from"] = off if off > 0

      body["sort"] = normalize_sort(sort) unless sort.nil?

      unless highlight.nil?
        hl_fields = validate_strings("highlight", highlight, non_empty: true)
        body["highlight"] = { "fields" => hl_fields.each_with_object({}) { |f, h| h[f] = {} } }
      end

      unless highlight_tags.nil?
        if highlight.nil?
          raise ConfigError, "highlight_tags needs highlight (the fields to highlight)"
        end
        unless highlight_tags.is_a?(Array) && highlight_tags.length == 2 && highlight_tags.all? { |t| t.is_a?(String) }
          raise ConfigError, 'highlight_tags must be [pre, post], e.g. ["<mark>", "</mark>"]'
        end
        body["highlight"]["pre_tags"] = [highlight_tags[0]]
        body["highlight"]["post_tags"] = [highlight_tags[1]]
      end

      body["operator"] = normalize_operator(operator) unless operator.nil?
      body["rerank"] = normalize_rerank(rerank) unless rerank.nil?

      cons = normalize_consistency(consistency)
      body["consistency"] = cons unless cons.nil?

      body["exact_total_hits"] = true if exact_total
      body["timings"] = true if timings

      body
    end

    def build_knn(field, text:, vector:, k:, num_candidates:, filter:)
      field_s = field.is_a?(Symbol) ? field.to_s : field
      unless field_s.is_a?(String) && !field_s.empty?
        raise ConfigError, "semantic search needs the vector field name"
      end

      if text.nil? == vector.nil?
        raise ConfigError, "semantic search needs exactly one of text and vector"
      end

      out = { "field" => field_s, "k" => int_at_least("k", k, 1) }

      if !text.nil?
        unless text.is_a?(String) && !text.empty?
          raise ConfigError, "semantic text must be a non-empty String"
        end
        out["query_text"] = text
      else
        unless vector.is_a?(Array) && !vector.empty? &&
               vector.all? { |x| x.is_a?(Integer) || (x.is_a?(Float) && x.finite?) }
          raise ConfigError, "vector must be a non-empty Array of finite numbers"
        end
        out["vector"] = vector
      end

      unless num_candidates.nil?
        out["num_candidates"] = int_at_least("num_candidates", num_candidates, 1)
      end
      out["filter"] = F.normalize_filter(filter) unless filter.nil?
      out
    end

    def split_search_and_call_opts(caller_name, opts)
      search_opts = {}
      call_opts = {}
      opts.each do |k, v|
        if SEARCH_OPTION_KEYS.include?(k)
          search_opts[k] = v
        elsif Transport::CALL_OPTION_KEYS.include?(k)
          call_opts[k] = v
        else
          raise ConfigError, "#{caller_name}: unsupported option #{k.inspect}"
        end
      end
      [search_opts, call_opts]
    end
  end
end
