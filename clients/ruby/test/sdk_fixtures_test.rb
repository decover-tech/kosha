# frozen_string_literal: true

require_relative "test_helper"

class SdkFixturesTest < Minitest::Test
  CONFORMANCE_SDK_DIR = File.expand_path("../../conformance/sdk", __dir__)

  # -------------------------------------------------------------------------
  # Shared offline fixtures: clients/conformance/sdk/{documents,results}.json
  # -------------------------------------------------------------------------

  def test_shared_document_encode_fixtures
    fixture = JSON.parse(File.read(File.join(CONFORMANCE_SDK_DIR, "documents.json")))
    refute_empty fixture["encode"]

    fixture["encode"].each do |c|
      wire = Kosha::Documents.encode_document(
        c["document"],
        c["types"],
        partial: c["partial"] == true
      )
      got_fields = wire["fields"].map { |f| [f["name"], f["field_type"], f["value"]] }.sort_by(&:first)
      want_fields = c["fields"].sort_by(&:first)
      assert_equal want_fields, got_fields, "encode fixture failed: #{c['name']}"
      assert_equal c["document"]["id"].to_s, wire["id"], "encode id mismatch: #{c['name']}"
    end
  end

  def test_shared_document_encode_error_fixtures
    fixture = JSON.parse(File.read(File.join(CONFORMANCE_SDK_DIR, "documents.json")))
    refute_empty fixture["encode_errors"]

    fixture["encode_errors"].each do |c|
      assert_raises(Kosha::ConfigError, "expected ConfigError for encode_errors fixture: #{c['name']}") do
        Kosha::Documents.encode_document(
          c["document"],
          c["types"],
          partial: c["partial"] == true
        )
      end
    end
  end

  def test_shared_document_decode_fixtures
    fixture = JSON.parse(File.read(File.join(CONFORMANCE_SDK_DIR, "documents.json")))
    refute_empty fixture["decode"]

    fixture["decode"].each do |c|
      wire_fields = c["fields"].map { |name, ft, val| { "name" => name, "field_type" => ft, "value" => val } }
      got = Kosha::Documents.decode_fields(c["doc_id"], wire_fields)
      assert_equal c["document"], got, "decode fixture failed: #{c['name']}"
    end
  end

  def test_shared_result_normalization_fixtures
    fixture = JSON.parse(File.read(File.join(CONFORMANCE_SDK_DIR, "results.json")))
    refute_empty fixture["cases"]

    fixture["cases"].each do |c|
      got = Kosha::Documents.decode_search(c["wire"])
      assert_equal c["result"], got, "result fixture failed: #{c['name']}"
    end
  end

  # -------------------------------------------------------------------------
  # Ruby-specific ordinary-document encoding rules
  # -------------------------------------------------------------------------

  def test_ruby_document_types_dates_floats_symbols_and_nan
    t = Time.utc(2024, 1, 2, 3, 4, 5)
    d = Date.new(2024, 1, 2)
    dt = DateTime.new(2024, 1, 2, 3, 4, 5, "+00:00")

    wire = Kosha::Documents.encode_document(
      {
        id: "r1",
        integral_float: 2024.0,
        frac_float: 9.5,
        at_time: t,
        at_date: d,
        at_dt: dt,
        short_vec: [1, 2, 3, 4, 5, 6, 7],
        real_vec: [0.5, 1.0, 0.25, 0.0, 0.0, 0.0, 0.0, 1.0],
        loc: { lat: 37.77, lon: -122.41 },
        multi_vec: [[1.0, 2.5], [3.0, 4.0]],
        omitted: nil
      },
      { loc: :geo_point, multi_vec: :vector }
    )
    by_name = wire["fields"].each_with_object({}) { |f, h| h[f["name"]] = [f["field_type"], f["value"]] }

    assert_equal %w[Float 2024], by_name["integral_float"]
    assert_equal %w[Float 9.5], by_name["frac_float"]
    assert_equal ["Date", "2024-01-02T03:04:05Z"], by_name["at_time"]
    assert_equal %w[Date 2024-01-02], by_name["at_date"]
    assert_equal ["Date", "2024-01-02T03:04:05+00:00"], by_name["at_dt"]
    assert_equal ["Keyword", "[1,2,3,4,5,6,7]"], by_name["short_vec"]
    assert_equal ["Vector", "[0.5,1,0.25,0,0,0,0,1]"], by_name["real_vec"]
    assert_equal ["GeoPoint", '{"lat":37.77,"lon":-122.41}'], by_name["loc"]
    assert_equal ["Vector", "[[1,2.5],[3,4]]"], by_name["multi_vec"]
    assert_nil by_name["omitted"]
    assert_equal %w[Keyword r1], by_name["id"]

    [Float::NAN, Float::INFINITY, -Float::INFINITY].each do |bad|
      assert_raises(Kosha::ConfigError) { Kosha::Documents.encode_document({ "id" => "x", "n" => bad }) }
      assert_raises(Kosha::ConfigError) { Kosha::Documents.encode_document({ "id" => "x", "a" => [1, bad] }) }
      assert_raises(Kosha::ConfigError) { Kosha::Documents.encode_document({ "id" => "x", "v" => [0, 0, 0, 0, 0, 0, 0, bad] }) }
    end

    assert_raises(Kosha::ConfigError) { Kosha::Documents.encode_document({ "id" => "x", "o" => Object.new }) }
  end

  # -------------------------------------------------------------------------
  # OpenAPI generated models sanity check
  # -------------------------------------------------------------------------

  def test_generated_models_and_enums
    refute_empty Kosha::Generated::SCHEMAS
    refute_empty Kosha::Generated::ENUMS
    assert_equal "strong", Kosha::Generated::KOSHA_SERVICE_SEARCH_BODY_CONSISTENCY_STRONG

    doc = Kosha::Generated::V1Document.from_h({ "id" => "a1", "fields" => [], "future_unknown_field" => true })
    assert_equal "a1", doc.id
    assert_equal '{"fields":[],"id":"a1"}', doc.to_json

    flush_body = Kosha::Generated::KoshaServiceFlushBody.from_h({ "ignored" => 1 })
    assert_equal "{}", flush_body.to_json
  end

  # -------------------------------------------------------------------------
  # Client configuration, env fallback, and immutable Namespace handles
  # -------------------------------------------------------------------------

  def test_client_config_and_env_fallback
    with_env("KOSHA_HOST" => "http://env-host:8080", "KOSHA_API_KEY" => "sk-env") do
      c = Kosha.new
      assert_equal "http://env-host:8080", c.base_url
      assert_equal 30.0, c.timeout

      explicit = Kosha::Client.new(base_url: "https://explicit.example.com/", api_key: "sk-explicit", timeout: 12)
      assert_equal "https://explicit.example.com", explicit.base_url
      assert_equal 12.0, explicit.timeout

      # Explicit empty string must beat env and fail validation.
      assert_raises(Kosha::ConfigError) { Kosha.new(api_key: "") }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "") }
    end

    with_env("KOSHA_HOST" => nil, "KOSHA_API_KEY" => nil) do
      assert_raises(Kosha::ConfigError) { Kosha.new }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "http://localhost:8080") }
      assert_raises(Kosha::ConfigError) { Kosha.new(api_key: "sk-x") }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "ftp://localhost", api_key: "sk-x") }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "http://", api_key: "sk-x") }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "http://localhost:8080", api_key: "sk-x", timeout: 0) }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "http://localhost:8080", api_key: "sk-x", timeout: -1) }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "http://localhost:8080", api_key: "sk-x", bogus: 123) }
      assert_raises(Kosha::ConfigError) { Kosha.new(base_url: "http://localhost:8080", api_key: "sk-x", retry_policy: { bogus: 1 }) }
    end
  end

  def test_namespace_immutability_and_natural_language_schema
    assert Kosha::NATURAL_LANGUAGE_SCHEMA.frozen?
    assert_equal({ "default_analyzer" => %w[standard stop stem], "default_operator" => "or" }, Kosha::NATURAL_LANGUAGE_SCHEMA)

    client = Kosha.new(base_url: "http://localhost:8080", api_key: "sk-test")
    ns1 = client.namespace("docs", types: { status: "keyword" }, consistency: "strong")
    assert ns1.frozen?
    assert ns1.types.frozen?
    assert_equal({ "status" => "Keyword" }, ns1.types)
    assert_equal "strong", ns1.consistency

    ns2 = ns1.with_options(types: { year: "integer" }, consistency: "eventual")
    assert ns2.frozen?
    assert_equal({ "status" => "Keyword" }, ns1.types)
    assert_equal "strong", ns1.consistency
    assert_equal({ "status" => "Keyword", "year" => "Integer" }, ns2.types)
    assert_equal "eventual", ns2.consistency

    assert_raises(Kosha::ConfigError) { client.namespace("") }
    assert_raises(Kosha::ConfigError) { client.namespace("docs", consistency: "bogus") }
  end

  # -------------------------------------------------------------------------
  # Filter & aggregation builder (Kosha::F)
  # -------------------------------------------------------------------------

  def test_filter_and_aggregation_builders
    assert_equal({ "term" => { "status" => "open" } }, Kosha::F.eq("status", "open"))
    assert_equal({ "term" => { "active" => "true" } }, Kosha::F.eq("active", true))
    assert_equal({ "term" => { "year" => "2024" } }, Kosha::F.eq("year", 2024))
    assert_equal({ "terms" => { "tag" => %w[a b] } }, Kosha::F.any_of("tag", %w[a b]))
    assert_equal({ "range" => { "year" => { "gte" => "2020", "lt" => "2025" } } }, Kosha::F.range("year", gte: 2020, lt: 2025))
    assert_equal({ "prefix" => { "code" => "US-" } }, Kosha::F.prefix("code", "US-"))
    assert_equal({ "exists" => { "field" => "email" } }, Kosha::F.exists("email"))
    assert_equal({ "bool" => { "must_not" => [{ "exists" => { "field" => "email" } }] } }, Kosha::F.missing("email"))
    assert_equal(
      { "bool" => { "must" => [{ "term" => { "a" => "1" } }, { "term" => { "b" => "2" } }] } },
      Kosha::F.all_of(Kosha::F.eq("a", 1), Kosha::F.eq("b", 2))
    )
    assert_equal(
      { "bool" => { "should" => [{ "term" => { "a" => "1" } }], "minimum_should_match" => 1 } },
      Kosha::F.either(Kosha::F.eq("a", 1))
    )
    assert_equal(
      { "bool" => { "must_not" => [{ "term" => { "a" => "1" } }] } },
      Kosha::F.not(Kosha::F.eq("a", 1))
    )
    assert_equal(
      { "geo_distance" => { "distance" => "5km", "loc" => { "lat" => 37.7, "lon" => -122.4 } } },
      Kosha::F.geo_distance("loc", 37.7, -122.4, "5km")
    )

    assert_equal(
      { "terms" => { "field" => "status", "size" => 5 }, "aggs" => { "avg_price" => { "avg" => { "field" => "price" } } } },
      Kosha::F.terms("status", 5, avg_price: Kosha::F.metric("avg", "price"))
    )
    assert_equal({ "histogram" => { "field" => "price", "interval" => 10 } }, Kosha::F.histogram("price", 10))
    assert_equal(
      { "date_histogram" => { "field" => "at", "calendar_interval" => "month", "time_zone" => "UTC" } },
      Kosha::F.date_histogram("at", calendar_interval: "month", time_zone: "UTC")
    )

    hand = { bool: { must: [{ term: { year: 2024 } }, { range: { price: { gte: 10, lt: 20.5 } } }] } }
    assert_equal(
      { "bool" => { "must" => [{ "term" => { "year" => "2024" } }, { "range" => { "price" => { "gte" => "10", "lt" => "20.5" } } }] } },
      Kosha::F.normalize_filter(hand)
    )

    assert_raises(Kosha::ConfigError) { Kosha::F.any_of("tag", []) }
    assert_raises(Kosha::ConfigError) { Kosha::F.range("year") }
    assert_raises(Kosha::ConfigError) { Kosha::F.date_histogram("at") }
    assert_raises(Kosha::ConfigError) { Kosha::F.date_histogram("at", fixed_interval: "1d", calendar_interval: "day") }
    assert_raises(Kosha::ConfigError) { Kosha::F.metric("median", "price") }
  end

  # -------------------------------------------------------------------------
  # Normative retry policy (RETRY.md)
  # -------------------------------------------------------------------------

  def test_idempotency_table
    assert Kosha::Retry.idempotent?("GET", "/v1/namespaces")
    assert Kosha::Retry.idempotent?("HEAD", "/v1/whoami")
    assert Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/search")
    assert Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/exists")
    assert Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/documents")
    assert Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/replace")
    assert Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/delete")
    assert Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/flush")
    assert Kosha::Retry.idempotent?("DELETE", "/v1/namespaces/docs")

    refute Kosha::Retry.idempotent?("POST", "/v1/namespaces")
    refute Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/schema")
    refute Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/shards")
    refute Kosha::Retry.idempotent?("POST", "/v1/namespaces/docs/branch")
    refute Kosha::Retry.idempotent?("DELETE", "/v1/namespaces/docs/branch")
    refute Kosha::Retry.idempotent?("POST", "/v1/custom/action")
  end

  def test_retry_after_parsing_and_precedence
    now = Time.utc(2026, 12, 10, 12, 0, 0)
    http_date = (now + 5).httpdate

    assert_equal 2000, Kosha::Retry.parse_retry_after("2", now: now)
    assert_equal 5000, Kosha::Retry.parse_retry_after(http_date, now: now)
    assert_equal 0, Kosha::Retry.parse_retry_after((now - 10).httpdate, now: now)
    assert_nil Kosha::Retry.parse_retry_after("1.5", now: now)
    assert_nil Kosha::Retry.parse_retry_after("invalid", now: now)

    # Body retry_after_ms wins over Retry-After header.
    assert_equal 350, Kosha::Retry.server_delay_ms({ "retry_after_ms" => 350 }, { "Retry-After" => "5" }, now: now)
    assert_equal 5000, Kosha::Retry.server_delay_ms({ "error" => "slow" }, { "Retry-After" => "5" }, now: now)
  end

  def test_retry_outcome_unknown_overrides_retryable_and_respects_idempotency
    unknown_true = {
      "error" => "ingest unreachable",
      "code" => "unavailable",
      "retryable" => true,
      "retry_after_ms" => 10,
      "details" => { "outcome" => "unknown" }
    }
    unknown_false = unknown_true.merge("retryable" => false)
    create_calls = 0
    flush_calls = 0

    handler = lambda do |req, _n|
      if req.path == "/v1/namespaces"
        create_calls += 1
        if create_calls <= 2
          [503, {}, unknown_true]
        else
          [200, {}, { "namespace" => "docs" }]
        end
      elsif req.path == "/v1/namespaces/docs/flush"
        flush_calls += 1
        flush_calls == 1 ? [503, {}, unknown_false] : [200, {}, { "ok" => true }]
      else
        [200, {}, { "ok" => true }]
      end
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test", retry_policy: { base_delay_ms: 10, max_delay_ms: 20 })

      # Non-idempotent create_namespace with outcome=unknown and retryable=true must NOT retry.
      err = assert_raises(Kosha::Error) { client.create_namespace("docs") }
      assert_equal 503, err.status
      assert_equal "unavailable", err.code
      assert_equal 1, err.attempts

      # With retry_non_idempotent: true, create_namespace IS retried and succeeds.
      res_create = client.create_namespace("docs", retry_non_idempotent: true)
      assert_equal({ "namespace" => "docs" }, res_create)
      assert_equal 3, create_calls

      # Idempotent flush with outcome=unknown and retryable=false MUST retry and succeed.
      res = client.namespace("docs").flush
      assert_equal({ "ok" => true }, res)
      assert_equal 2, flush_calls
    end
  end

  def test_retry_body_retryable_wins_bare_502_503_504_max_retry_after_and_budget
    flush_hits = 0
    search_504_hits = 0
    handler = lambda do |req, _n|
      case req.path
      when "/v1/namespaces/docs/search"
        if req.json_body["query_text"] == "quota"
          [429, {}, { "error" => "quota", "code" => "namespace_quota_exceeded", "retryable" => false, "request_id" => "rid-1" }]
        else
          search_504_hits += 1
          search_504_hits == 1 ? [504, {}, { "error" => "gateway timeout" }] : [200, {}, { "results" => [], "total_hits" => 0 }]
        end
      when "/v1/namespaces/docs/flush"
        flush_hits += 1
        flush_hits <= 2 ? [503, {}, { "error" => "unavailable" }] : [200, {}, { "ok" => true }]
      when "/v1/namespaces"
        if req.method == "GET"
          [429, { "Retry-After" => "120" }, { "error" => "slow down" }]
        else
          [502, { "X-Request-Id" => "hdr-rid" }, { "error" => "bad gateway" }]
        end
      when "/v1/whoami"
        [503, {}, { "error" => "busy", "code" => "unavailable", "retryable" => true, "retry_after_ms" => 1000 }]
      else
        [200, {}, {}]
      end
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test", retry_policy: { base_delay_ms: 10, max_delay_ms: 20 })

      # 429 with retryable: false tried once.
      err1 = assert_raises(Kosha::Error) { client.namespace("docs").search("quota") }
      assert_equal 429, err1.status
      assert_equal "namespace_quota_exceeded", err1.code
      assert_equal false, err1.retryable
      assert_equal "rid-1", err1.request_id
      assert_equal 1, err1.attempts

      # Two bare 503s on flush -> succeeds on attempt 3.
      assert_equal({ "ok" => true }, client.namespace("docs").flush)
      assert_equal 3, flush_hits

      # Bare 504 on idempotent search -> retried and succeeds.
      assert_equal 0, client.namespace("docs").search("gateway")["total"]
      assert_equal 2, search_504_hits

      # Bare 502 on non-idempotent create_namespace -> NOT retried; X-Request-Id fallback works.
      err_502 = assert_raises(Kosha::Error) { client.create_namespace("badgw") }
      assert_equal 502, err_502.status
      assert_equal "hdr-rid", err_502.request_id
      assert_equal 1, err_502.attempts

      # Retry-After: 120 > max_retry_after_ms (30s): immediate abort without sleeping.
      t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      err2 = assert_raises(Kosha::Error) { client.list_namespaces }
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      assert_equal 429, err2.status
      assert_equal 120_000, err2.retry_after_ms
      assert_equal 1, err2.attempts
      assert_operator elapsed, :<, 1.0

      # total_budget_ms: 400 with retry_after_ms: 1000: immediate abort without sleeping.
      t1 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      err3 = assert_raises(Kosha::Error) { client.whoami(total_budget_ms: 400) }
      elapsed3 = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t1
      assert_equal 503, err3.status
      assert_equal 1, err3.attempts
      assert_operator elapsed3, :<, 0.5
    end
  end

  def test_retry_timeout_eof_and_byte_for_byte_utf8_replay
    raw_bodies = []
    handler = lambda do |req, _n|
      case req.path
      when "/v1/namespaces/docs/search"
        raw_bodies << req.raw_body
        if raw_bodies.length == 1
          { status: 200, delay_s: 0.35, body: { "results" => [] } }
        elsif raw_bodies.length == 2
          :close_immediately
        else
          [200, {}, { "results" => [], "total_hits" => 0 }]
        end
      when "/v1/namespaces"
        { status: 200, delay_s: 0.35, body: { "namespace" => "slow" } }
      else
        [200, {}, {}]
      end
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(
        base_url: srv.url,
        api_key: "sk-test",
        timeout: 0.12,
        retry_policy: { max_attempts: 3, base_delay_ms: 10, max_delay_ms: 20 }
      )

      # Non-idempotent create_namespace times out -> NOT retried (1 attempt).
      err = assert_raises(Kosha::TimeoutError) { client.create_namespace("slow") }
      assert_equal "transport", err.kind
      assert_equal 1, err.attempts

      # Idempotent search times out once, EOFs once, succeeds on attempt 3 with identical UTF-8 payload!
      res = client.namespace("docs").search("検索テスト")
      assert_equal 0, res["total"]
      assert_equal 3, raw_bodies.length
      assert_equal raw_bodies[0].bytes, raw_bodies[1].bytes
      assert_equal raw_bodies[1].bytes, raw_bodies[2].bytes
      assert_includes raw_bodies[0], "検索テスト"
    end
  end

  def test_retry_connect_refused_retries_even_non_idempotent
    sock = TCPServer.new("127.0.0.1", 0)
    closed_port = sock.addr[1]
    sock.close

    client = Kosha.new(
      base_url: "http://127.0.0.1:#{closed_port}",
      api_key: "sk-test",
      retry_policy: { max_attempts: 3, base_delay_ms: 5, max_delay_ms: 10 }
    )

    err = assert_raises(Kosha::ConnectionError) { client.create_namespace("x") }
    assert_equal "transport", err.kind
    assert_equal 3, err.attempts
  end

  # -------------------------------------------------------------------------
  # Bulk ingestion: count cap, UTF-8 byte cap, dedup, in-flight barriers, errors
  # -------------------------------------------------------------------------

  def test_bulk_utf8_byte_cap_matches_conformance_math
    received_sizes = []
    handler = lambda do |req, _n|
      received_sizes << req.raw_body.bytesize
      docs = req.json_body["documents"]
      [200, {}, { "indexed_count" => docs.length }]
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test")
      native = client.native_namespace("utf8")

      docs = Array.new(30) do |i|
        {
          "id" => format("u%02d", i),
          "fields" => [
            {
              "name" => "title",
              "field_type" => "Text",
              "value" => format("検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト %03d", i)
            }
          ]
        }
      end

      res = native.bulk_index(docs, max_bytes_per_batch: 4096, concurrency: 1, on_error: :continue)
      assert_equal 30, res.indexed
      assert_equal 2, res.batches
      assert_empty res.failures
      assert_equal 2, received_sizes.length
      received_sizes.each { |sz| assert_operator sz, :<=, 4096 }
    end
  end

  def test_bulk_dedup_inflight_barrier_and_error_modes
    events = []
    ev_mutex = Mutex.new

    handler = lambda do |req, _n|
      docs = req.json_body["documents"]
      ids = docs.map { |d| d["id"] }
      if ids.include?("fail-me")
        next [413, {}, { "error" => "too large", "code" => "payload_too_large", "retryable" => false }]
      end

      first_dup = docs.find { |d| d["id"] == "dup" }
      val = first_dup ? first_dup["fields"].find { |f| f["name"] == "v" }["value"] : nil
      if val == "v1"
        ev_mutex.synchronize { events << :v1_start }
        sleep 0.12
        ev_mutex.synchronize { events << :v1_end }
      elsif val == "v2"
        ev_mutex.synchronize { events << :v2_start }
      end
      [200, {}, { "indexed_count" => docs.length }]
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test")
      ns = client.namespace("bulk")

      # 1. Within-batch coalescing (dup -> v1 wins over v0), then "third" flushes
      #    batch 0 [dup:v1, other], then dup -> v2 hits the in-flight barrier and
      #    waits for batch 0 to finish before dispatching!
      res = ns.bulk_upsert(
        [
          { "id" => "dup", "v" => "v0" },
          { "id" => "dup", "v" => "v1" },
          { "id" => "other", "v" => "x" },
          { "id" => "third", "v" => "y" },
          { "id" => "dup", "v" => "v2" }
        ],
        max_docs_per_batch: 2,
        concurrency: 2
      )
      assert_equal 4, res.indexed
      assert_equal 3, res.batches
      assert_equal %i[v1_start v1_end v2_start], events

      # 2. on_error: "continue" collects failure and still lands subsequent batch.
      cont = ns.bulk_upsert(
        [
          { "id" => "ok1", "v" => "1" },
          { "id" => "fail-me", "v" => "big" },
          { "id" => "ok2", "v" => "2" }
        ],
        max_docs_per_batch: 1,
        concurrency: 1,
        on_error: "continue"
      )
      assert_equal 2, cont.indexed
      assert_equal 3, cont.batches
      assert_equal ["fail-me"], cont.failures.flat_map(&:ids)

      # 3. on_error: :stop raises Kosha::BulkError with partial result and stops before ok2.
      err = assert_raises(Kosha::BulkError) do
        ns.bulk_upsert(
          [
            { "id" => "ok1", "v" => "1" },
            { "id" => "fail-me", "v" => "big" },
            { "id" => "ok2", "v" => "2" }
          ],
          max_docs_per_batch: 1,
          concurrency: 1,
          on_error: :stop
        )
      end
      assert_equal 413, err.status
      assert_equal "payload_too_large", err.code
      assert_equal 1, err.result.indexed
      assert_equal 2, err.result.batches
      assert_equal ["fail-me"], err.result.failures.flat_map(&:ids)
    end
  end

  # -------------------------------------------------------------------------
  # Cursor pagination (iterate / search_all)
  # -------------------------------------------------------------------------

  def test_cursor_pagination_lazy_list_sort_and_rejections
    assert_equal "a", Kosha::Paginate.sort_value_of('["c","a","b"]', false)
    assert_equal "c", Kosha::Paginate.sort_value_of('["c","a","b"]', true)
    assert_equal "", Kosha::Paginate.sort_value_of("[]", false)
    assert_equal "plain", Kosha::Paginate.sort_value_of("plain", false)

    pages_seen = []
    handler = lambda do |req, _n|
      body = req.json_body
      pages_seen << body
      after = body["search_after"]
      hits = if after.nil?
               [
                 { "doc_id" => "d1", "score" => 1.0, "fields" => [{ "name" => "tags", "field_type" => "Keyword", "value" => '["b","a"]' }] },
                 { "doc_id" => "d2", "score" => 1.0, "fields" => [{ "name" => "tags", "field_type" => "Keyword", "value" => '["c","b"]' }] }
               ]
             else
               [
                 { "doc_id" => "d3", "score" => 1.0, "fields" => [{ "name" => "tags", "field_type" => "Keyword", "value" => '["d"]' }] }
               ]
             end
      [200, {}, { "results" => hits, "total_hits" => 3 }]
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test")
      ns = client.namespace("pages")

      # Rejects forbidden options eagerly BEFORE sending any HTTP request.
      assert_raises(Kosha::ConfigError) { ns.iterate("", offset: 5) }
      assert_raises(Kosha::ConfigError) { ns.iterate("", rerank: { provider: "cohere" }) }
      assert_raises(Kosha::ConfigError) { ns.iterate("", highlight: ["title"]) }
      assert_raises(Kosha::ConfigError) { ns.iterate("", limit: 10) }
      assert_raises(Kosha::ConfigError) { ns.native.search_all({ "from" => 1 }) }
      assert_raises(Kosha::ConfigError) { ns.native.search_all({ "mode" => "hybrid" }) }
      assert_empty srv.recorded_requests

      # Lazy Enumerator: taking 1 element only fetches page 1!
      enum = ns.iterate("", page_size: 2, sort: "tags", select: ["title"])
      assert_kind_of Enumerator, enum
      first_hit = enum.first
      assert_equal "d1", first_hit["id"]
      assert_equal 1, pages_seen.length
      assert_equal [{ "tags" => { "order" => "asc" } }, { "_id" => { "order" => "asc" } }], pages_seen[0]["sort"]
      assert_includes pages_seen[0]["source_includes"], "tags"

      # Strips sort fields from source_excludes too.
      pages_seen.clear
      all_hits = ns.native.search_all(
        { "query_text" => "", "sort" => [{ "tags" => { "order" => "asc" } }], "source_excludes" => %w[tags extra] },
        page_size: 2
      ).to_a
      assert_equal %w[d1 d2 d3], all_hits.map { |h| h["doc_id"] }
      assert_equal ["extra"], pages_seen[0]["source_excludes"]
      assert_equal %w[b d2], pages_seen[1]["search_after"]
    end
  end

  # -------------------------------------------------------------------------
  # Facade methods: search_many, set_shards, semantic/hybrid, count, get, branches
  # -------------------------------------------------------------------------

  def test_facade_endpoints_search_many_and_set_shards
    handler = lambda do |req, _n|
      case [req.method, req.path]
      when ["GET", "/v1/whoami"]
        [200, {}, { "tenant" => "acme", "key" => { "scopes" => %w[read write] } }]
      when ["GET", "/v1/namespaces"]
        [200, {}, { "namespaces" => [{ "name" => "docs", "documents" => 2 }] }]
      when ["GET", "/v1/embedding-models"]
        [200, {}, { "models" => [{ "model" => "text-embedding-3-small", "dims" => 1536 }] }]
      when ["POST", "/v1/namespaces"]
        if req.json_body["namespace"] == "existing"
          [409, {}, { "error" => "exists", "code" => "already_exists", "retryable" => false }]
        else
          [200, {}, { "namespace" => req.json_body["namespace"] }]
        end
      when ["POST", "/v1/namespaces/docs/shards"]
        [200, {}, { "shards" => req.json_body["shards"] }]
      when ["POST", "/v1/namespaces/docs/documents"], ["POST", "/v1/namespaces/docs/replace"]
        [200, {}, { "indexed_count" => req.json_body["documents"].length }]
      when ["POST", "/v1/namespaces/docs/delete"]
        [200, {}, { "deleted" => 2 }]
      when ["POST", "/v1/namespaces/docs/exists"]
        [200, {}, { "existing" => req.json_body["ids"] }]
      when ["GET", "/v1/namespaces/docs/stats"]
        [200, {}, { "documents" => 2 }]
      when ["POST", "/v1/namespaces/docs/search"]
        q = req.json_body["query_text"]
        if q == "boom"
          [400, {}, { "error" => "bad query", "code" => "invalid_argument", "retryable" => false }]
        elsif req.json_body["search_after"] == ["missing\u0000"]
          [200, {}, { "results" => [], "total_hits" => 0 }]
        elsif req.json_body["search_after"] == ["doc-1\u0000"]
          [200, {}, { "results" => [{ "doc_id" => "doc-1", "score" => 1.0, "fields" => [{ "name" => "title", "field_type" => "Text", "value" => "Hello" }] }], "total_hits" => 1 }]
        else
          [200, {}, { "results" => [{ "doc_id" => "hit-#{q}", "score" => 1.5, "fields" => [{ "name" => "title", "field_type" => "Text", "value" => q }] }], "total_hits" => 1 }]
        end
      when ["POST", "/v1/namespaces/docs/branch"]
        [200, {}, { "branch" => req.json_body["name"] }]
      when ["GET", "/v1/namespaces/docs/branches"]
        [200, {}, { "branches" => [{ "name" => "exp" }] }]
      when ["DELETE", "/v1/namespaces/exp/branch"]
        [200, {}, { "deleted" => true }]
      else
        [200, {}, { "ok" => true }]
      end
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test")
      assert_equal "acme", client.whoami["tenant"]
      assert_equal "docs", client.list_namespaces["namespaces"][0]["name"]
      assert_equal "text-embedding-3-small", client.list_embedding_models["models"][0]["model"]

      # create(exist_ok: true/false)
      assert_equal({ "created" => false }, client.namespace("existing").create(exist_ok: true))
      assert_raises(Kosha::Error) { client.namespace("existing").create(exist_ok: false) }

      # set_shards validation & wire call
      assert_equal({ "shards" => 8 }, client.set_shards("docs", 8))
      assert_equal({ "shards" => 4 }, client.namespace("docs").set_shards(4))
      assert_raises(Kosha::ConfigError) { client.set_shards("docs", 0) }
      assert_raises(Kosha::ConfigError) { client.set_shards("docs", 257) }

      ns = client.namespace("docs", types: { status: "keyword" })

      # upsert, update, delete, delete_where, exists, stats, drop
      assert_equal({ "written" => 1 }, ns.upsert({ id: "doc-1", title: "Hello", status: "open" }))
      assert_equal({ "written" => 1 }, ns.update([{ id: "doc-1", status: "closed" }]))
      assert_raises(Kosha::ConfigError) { ns.update({ id: "doc-1", status: nil }) }
      assert_equal({ "deleted" => 2 }, ns.delete(["doc-1", 2]))
      assert_equal({ "deleted" => 2 }, ns.delete_where(Kosha::F.eq("status", "closed")))
      assert_equal({ "existing" => %w[doc-1] }, ns.exists("doc-1"))
      assert_equal({ "documents" => 2 }, ns.stats)

      # get found vs nil
      assert_equal({ "id" => "doc-1", "title" => "Hello" }, ns.get("doc-1"))
      assert_nil ns.get("missing")

      # search with highlight + highlight_tags + operator + sort
      hl_res = ns.search("hello", highlight: ["title"], highlight_tags: ["<mark>", "</mark>"], operator: "or", sort: "-year", exact_total: true, timings: true)
      assert_equal "hit-hello", hl_res["hits"][0]["id"]
      assert_raises(Kosha::ConfigError) { ns.search("hello", highlight_tags: %w[<b> </b>]) }

      # semantic & hybrid search
      sem = ns.semantic_search("emb", vector: [0.1, 0.2], k: 5, filter: Kosha::F.eq("status", "open"))
      assert_equal 1, sem["hits"].length
      hyb = ns.hybrid_search("breach", "emb", k: 20, limit: 5, rank_constant: 60)
      assert_equal "hit-breach", hyb["hits"][0]["id"]
      assert_raises(Kosha::ConfigError) { ns.semantic_search("emb") }
      assert_raises(Kosha::ConfigError) { ns.hybrid_search("breach", "emb", vector: [1.0], semantic_text: "x") }

      # count & aggregate
      cnt = ns.count(Kosha::F.eq("status", "open"))
      assert_equal 1, cnt["count"]
      assert_equal true, cnt["exact"]
      agg = ns.aggregate({ by_status: Kosha::F.terms("status") })
      assert_equal 1, agg["total"]

      # search_many preserves input order & isolates errors
      outcomes = ns.search_many(["alpha", { text: "boom", limit: 3 }, "gamma"], concurrency: 2)
      assert_equal [0, 1, 2], outcomes.map { |o| o["index"] }
      assert_equal true, outcomes[0]["ok"]
      assert_equal "hit-alpha", outcomes[0]["result"]["hits"][0]["id"]
      assert_equal false, outcomes[1]["ok"]
      assert_equal 400, outcomes[1]["error"].status
      assert_equal true, outcomes[2]["ok"]
      assert_equal "hit-gamma", outcomes[2]["result"]["hits"][0]["id"]
      assert_raises(Kosha::ConfigError) { ns.search_many(["a"], concurrency: 33) }

      # Branches
      branch = ns.create_branch("exp")
      assert_equal "exp", branch.name
      assert_equal({ "status" => "Keyword" }, branch.types)
      assert_equal [{ "name" => "exp" }], ns.list_branches
      assert_equal({ "deleted" => true }, branch.delete_branch)
    end
  end

  def test_bulk_replacement_overflows_byte_cap
    batches = []
    handler = lambda do |req, _n|
      batches << { size: req.raw_body.bytesize, docs: req.json_body["documents"] }
      [200, {}, { "indexed_count" => req.json_body["documents"].length }]
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test")
      native = client.native_namespace("overflow")

      # Two small docs fit under 220 bytes, then a larger replacement for "a"
      # exceeds 220 bytes if kept with "b" -> earlier "a" is dropped (never sent)
      # and "b" flushes first, then new larger "a" is sent alone.
      docs = [
        { "id" => "a", "fields" => [{ "name" => "t", "field_type" => "Text", "value" => "s" }] },
        { "id" => "b", "fields" => [{ "name" => "t", "field_type" => "Text", "value" => "s" }] },
        { "id" => "a", "fields" => [{ "name" => "t", "field_type" => "Text", "value" => "x" * 110 }] }
      ]
      res = native.bulk_index(docs, max_bytes_per_batch: 220, concurrency: 1)
      assert_equal 2, res.batches
      assert_equal 2, res.indexed
      assert_equal [["b"], ["a"]], batches.map { |b| b[:docs].map { |d| d["id"] } }
      batches.each { |b| assert_operator b[:size], :<=, 220 }
    end
  end

  def test_cursor_stalled_raises_config_error
    handler = lambda do |_req, _n|
      [200, {}, { "results" => [{ "doc_id" => "stuck", "score" => 1.0, "fields" => [] }], "total_hits" => 10 }]
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test")
      assert_raises(Kosha::ConfigError) do
        client.namespace("stalled").iterate("", page_size: 1).to_a
      end
    end
  end

  def test_retry_after_http_date_and_error_reason_fallback
    calls = 0
    handler = lambda do |req, _n|
      calls += 1
      if req.path == "/v1/whoami" && calls == 1
        [429, { "Retry-After" => (Time.now.utc + 0).httpdate }, "rate limited"]
      elsif req.path == "/v1/namespaces/docs/stats"
        [403, {}, { "error" => "limit hit", "reason" => "tenant_quota", "retryable" => false }]
      else
        [200, {}, { "tenant" => "ok" }]
      end
    end

    MockHTTPServer.with_server(handler) do |srv|
      client = Kosha.new(base_url: srv.url, api_key: "sk-test")
      assert_equal({ "tenant" => "ok" }, client.whoami)
      assert_equal 2, calls

      err = assert_raises(Kosha::Error) { client.namespace("docs").stats }
      assert_equal 403, err.status
      assert_equal "tenant_quota", err.code
      assert_equal false, err.retryable
      assert_equal 1, err.attempts
    end
  end

  private

  def with_env(overrides)
    saved = {}
    overrides.each do |k, v|
      saved[k] = ENV.key?(k) ? ENV[k] : :__absent__
      v.nil? ? ENV.delete(k) : ENV[k] = v
    end
    yield
  ensure
    saved.each do |k, v|
      v == :__absent__ ? ENV.delete(k) : ENV[k] = v
    end
  end
end
