# frozen_string_literal: true

# Shared SDK conformance suite (`clients/conformance`), Ruby runner:
#
#   ruby -Ilib:test test/conformance_test.rb
#
# Live cases are skipped unless `KOSHA_CONFORMANCE_URL` is set; the schema
# self-check (`test_conformance_runner_implements_schema`) always runs.

require_relative "test_helper"
require "net/http"
require "uri"

class ConformanceTest < Minitest::Test
  CONF_LANG = "ruby"
  CONF_ROOT = File.expand_path("../../conformance", __dir__)

  SUPPORTED_OPS = %w[
    create_namespace
    list_namespaces
    delete_namespace
    put_schema
    get_schema
    upsert
    merge
    exists
    search
    search_all
    bulk_index
    delete_by_query
    flush
    stats
    whoami
    list_embedding_models
    raw_request
  ].freeze

  SUPPORTED_MATCHERS = %w[
    ok
    ids
    ids_unordered
    ids_include
    total_hits
    count
    unique
    indexed
    batches
    failed_ids
    error
    attempts
    attempts_min
    min_elapsed_ms
    max_elapsed_ms
  ].freeze

  ConfResult = Struct.new(:ids, :total_hits, :count, :indexed, :batches, :failed_ids, keyword_init: true)

  def test_conformance_runner_implements_schema
    schema = JSON.parse(File.read(File.join(CONF_ROOT, "case.schema.json")))

    want_ops = schema.dig("$defs", "op", "enum").sort
    assert_equal want_ops, SUPPORTED_OPS.sort, "conformance ops mismatch"

    want_matchers = schema.dig("$defs", "expect", "properties").keys.sort
    assert_equal want_matchers, SUPPORTED_MATCHERS.sort, "conformance matchers mismatch"

    assert_equal "d0007", render_template("d{i:04}", 7)
    assert_equal "t2", render_template("t{i%7}", 23)
    assert_equal "x02-23", render_template("x{i%7:02}-{i}", 23)
  end

  def test_conformance_suite
    conf_url = ENV["KOSHA_CONFORMANCE_URL"].to_s
    skip "KOSHA_CONFORMANCE_URL not set" if conf_url.empty?

    conf_control = ENV["KOSHA_CONFORMANCE_CONTROL"].to_s
    default_run_id = ((Time.now.to_f * 1000).to_i % 2_176_782_336).to_s(16)
    run_id = env_or("KOSHA_CONFORMANCE_RUN_ID", default_run_id)

    keys = {
      "default" => env_or("KOSHA_CONFORMANCE_API_KEY", "sk-kosha-dev"),
      "small" => env_or("KOSHA_CONFORMANCE_SMALL_KEY", "sk-conformance-small"),
      "limited" => env_or("KOSHA_CONFORMANCE_LIMITED_KEY", "sk-conformance-limited"),
      "invalid" => "sk-conformance-invalid"
    }

    big = "x" * 5000
    files = Dir.glob(File.join(CONF_ROOT, "cases", "*.json")).sort
    refute_empty files, "no conformance case files found"

    cases = files.flat_map { |f| JSON.parse(File.read(f)) }

    cases.each do |c|
      faults = c["faults"] || []
      steps = c["steps"] || []
      needs_proxy = !faults.empty? || steps.any? do |s|
        exp = s["expect"] || {}
        exp.key?("attempts") || exp.key?("attempts_min")
      end
      next if needs_proxy && conf_control.empty?

      case_id = c["id"]
      key = "#{CONF_LANG}-#{run_id}-#{case_id}"
      ns = "conf-#{CONF_LANG}-#{run_id}-#{case_id.gsub(/[^a-z0-9]+/, '-')}"
      tenant = c["tenant"].to_s.empty? ? "default" : c["tenant"]
      api_key = keys.fetch(tenant)

      failure = nil
      begin
        unless faults.empty?
          control_call(conf_control, "POST", "/faults", { "case" => key, "rules" => faults })
        end

        setup_client = build_client(conf_url, api_key, nil)
        (c["setup"] || []).each do |s|
          _, err = run_op(setup_client, s, ns, big, "#{key}#setup")
          raise "case #{case_id} setup #{s['op']} failed: #{err}" if err
        end

        steps.each_with_index do |step, idx|
          tag = "#{key}##{idx}"
          want = substitute(step["expect"] || {}, ns, big)

          step_client = build_client(conf_url, api_key, step["client"])
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond)
          res, err = run_op(step_client, step, ns, big, tag)
          elapsed_ms = (Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond) - started).round

          if !want.key?("error") && err
            failure = "case #{case_id} step #{idx} (#{step['op']}) failed unexpectedly: #{err.class}: #{err.message}"
            break
          end

          want.keys.sort.each do |matcher|
            msg = check_matcher(matcher, want[matcher], res, err, conf_control, key, tag, elapsed_ms)
            if msg
              failure = "case #{case_id} step #{idx} (#{step['op']}) matcher #{matcher}: #{msg}"
              break
            end
          end
          break if failure
        end
      ensure
        unless faults.empty?
          begin
            control_call(conf_control, "DELETE", "/faults?case=#{key}", nil)
          rescue StandardError
            nil
          end
        end
        begin
          cleanup_client = Kosha.new(
            base_url: conf_url,
            api_key: api_key,
            retry_policy: { max_attempts: 1 }
          )
          run_op(cleanup_client, { "op" => "delete_namespace" }, ns, big, "#{key}#cleanup")
        rescue StandardError
          nil
        end
      end

      flunk(failure) if failure
    end
  end

  private

  def env_or(name, default)
    val = ENV[name]
    val.nil? || val.empty? ? default : val
  end

  def render_template(tmpl, idx)
    tmpl.gsub(/\{i(?:%(\d+))?(?::0(\d+))?\}/) do
      n = Regexp.last_match(1) ? idx % Regexp.last_match(1).to_i : idx
      width = Regexp.last_match(2) ? Regexp.last_match(2).to_i : 0
      width > 0 ? format("%0#{width}d", n) : n.to_s
    end
  end

  def generate_docs(spec)
    count = spec["count"].to_i
    id_tmpl = spec["id"].to_s
    fields_map = spec["fields"] || {}
    field_names = fields_map.keys.sort

    Array.new(count) do |i|
      fields = field_names.map do |name|
        f = fields_map[name]
        {
          "name" => name,
          "field_type" => f["type"].to_s,
          "value" => render_template(f["value"].to_s, i)
        }
      end
      { "id" => render_template(id_tmpl, i), "fields" => fields }
    end
  end

  def substitute(val, ns, big)
    case val
    when String
      val.gsub("$NS", ns).gsub("$BIG", big)
    when Array
      val.map { |e| substitute(e, ns, big) }
    when Hash
      val.each_with_object({}) { |(k, v), acc| acc[k] = substitute(v, ns, big) }
    else
      val
    end
  end

  def parse_documents(val)
    if val.is_a?(Hash) && val["generate"].is_a?(Hash)
      return generate_docs(val["generate"])
    end
    val
  end

  def build_client(base_url, api_key, cfg)
    kwargs = { base_url: base_url, api_key: api_key }
    if cfg.is_a?(Hash)
      kwargs[:timeout] = cfg["timeout_ms"].to_f / 1000.0 if cfg["timeout_ms"]
      policy = {}
      policy[:max_attempts] = cfg["max_attempts"] if cfg["max_attempts"]
      policy[:total_budget_ms] = cfg["total_budget_ms"] if cfg["total_budget_ms"]
      kwargs[:retry_policy] = policy unless policy.empty?
    end
    Kosha.new(**kwargs)
  end

  def result_with_ids(ids)
    ConfResult.new(ids: ids, count: ids.length, failed_ids: [])
  end

  def empty_result
    ConfResult.new(ids: [], failed_ids: [])
  end

  def run_op(client, step, ns, big, tag)
    args = substitute(step["args"] || {}, ns, big)
    args = args.is_a?(Hash) ? args.dup : {}
    target = args.delete("namespace") || ns

    call_opts = { headers: { "X-Conformance-Case" => tag } }
    if step["client"].is_a?(Hash) && step["client"]["retry_non_idempotent"] == true
      call_opts[:retry_non_idempotent] = true
    end

    op = step["op"]
    case op
    when "create_namespace"
      client.create_namespace(target, schema: args["schema"], **call_opts)
      [empty_result, nil]
    when "list_namespaces"
      r = client.list_namespaces(**call_opts)
      ids = (r["namespaces"] || []).filter_map { |n| n["name"] }
      [result_with_ids(ids), nil]
    when "whoami"
      r = client.whoami(**call_opts)
      ids = r.dig("key", "scopes") || []
      [result_with_ids(ids), nil]
    when "list_embedding_models"
      r = client.list_embedding_models(**call_opts)
      ids = (r["models"] || []).filter_map { |m| m["model"] }
      [result_with_ids(ids), nil]
    when "delete_namespace"
      client.delete_namespace(target, **call_opts)
      [empty_result, nil]
    when "put_schema"
      client.native_namespace(target).put_schema(args["schema"], **call_opts)
      [empty_result, nil]
    when "get_schema"
      r = client.native_namespace(target).get_schema(**call_opts)
      ids = (r.dig("schema", "fields") || {}).keys.sort
      [result_with_ids(ids), nil]
    when "upsert"
      docs = parse_documents(args["documents"])
      r = client.native_namespace(target).upsert(docs, **call_opts)
      [ConfResult.new(ids: [], indexed: r["indexed_count"], failed_ids: []), nil]
    when "merge"
      docs = parse_documents(args["documents"])
      r = client.native_namespace(target).merge(docs, **call_opts)
      [ConfResult.new(ids: [], indexed: r["indexed_count"], failed_ids: []), nil]
    when "exists"
      r = client.native_namespace(target).exists(args["ids"], **call_opts)
      [result_with_ids(r["existing"] || []), nil]
    when "search"
      r = client.native_namespace(target).search(args["body"], **call_opts)
      ids = (r["results"] || []).map { |h| h["doc_id"].to_s }
      res = result_with_ids(ids)
      res.total_hits = r["total_hits"]
      [res, nil]
    when "search_all"
      ps = args["page_size"]
      ps = nil if ps.nil? || ps.to_i <= 0
      hits = client.native_namespace(target).search_all(args["body"], page_size: ps, **call_opts).to_a
      ids = hits.map { |h| h["doc_id"].to_s }
      [result_with_ids(ids), nil]
    when "bulk_index"
      docs = parse_documents(args["documents"])
      bopts = call_opts.dup
      bopts[:max_docs_per_batch] = args["max_docs_per_batch"] if args["max_docs_per_batch"].to_i > 0
      bopts[:max_bytes_per_batch] = args["max_bytes_per_batch"] if args["max_bytes_per_batch"].to_i > 0
      bopts[:concurrency] = args["concurrency"] if args["concurrency"].to_i > 0
      bopts[:on_error] = args["on_error"] if args["on_error"]
      r = client.native_namespace(target).bulk_index(docs, **bopts)
      failed_ids = r.failures.flat_map(&:ids)
      [ConfResult.new(ids: [], indexed: r.indexed, batches: r.batches, failed_ids: failed_ids), nil]
    when "delete_by_query"
      r = client.native_namespace(target).delete_by_query(args["body"], **call_opts)
      [ConfResult.new(ids: [], count: r["deleted"], failed_ids: []), nil]
    when "flush"
      client.native_namespace(target).flush(**call_opts)
      [empty_result, nil]
    when "stats"
      r = client.native_namespace(target).stats(**call_opts)
      [ConfResult.new(ids: [], count: r["documents"], failed_ids: []), nil]
    when "raw_request"
      method = args["method"] || "GET"
      path = args["path"] || "/"
      client.request(method, path, args["body"], **call_opts)
      [empty_result, nil]
    else
      raise "unknown conformance op #{op.inspect}"
    end
  rescue Kosha::BulkError => e
    failed_ids = e.result.failures.flat_map(&:ids)
    res = ConfResult.new(ids: [], indexed: e.result.indexed, batches: e.result.batches, failed_ids: failed_ids)
    [res, e]
  rescue Kosha::Error => e
    [empty_result, e]
  end

  def check_matcher(name, expected, res, err, conf_control, key, tag, elapsed_ms)
    case name
    when "ok"
      nil
    when "ids"
      want_ids = if expected.is_a?(Hash) && expected["generate"].is_a?(Hash)
                   generate_docs(expected["generate"]).map { |d| d["id"] }
                 else
                   expected
                 end
      res.ids == want_ids ? nil : "got #{res.ids.inspect}, want #{want_ids.inspect}"
    when "ids_unordered"
      res.ids.sort == expected.sort ? nil : "got #{res.ids.sort.inspect}, want #{expected.sort.inspect}"
    when "ids_include"
      missing = expected.reject { |id| res.ids.include?(id) }
      missing.empty? ? nil : "missing #{missing.inspect} in #{res.ids.inspect}"
    when "total_hits"
      res.total_hits == expected ? nil : "got #{res.total_hits.inspect}, want #{expected.inspect}"
    when "count"
      res.count == expected ? nil : "got #{res.count.inspect}, want #{expected.inspect}"
    when "indexed"
      res.indexed == expected ? nil : "got #{res.indexed.inspect}, want #{expected.inspect}"
    when "batches"
      res.batches == expected ? nil : "got #{res.batches.inspect}, want #{expected.inspect}"
    when "unique"
      seen = {}
      dup = res.ids.find { |id| seen[id] ? true : (seen[id] = true; false) }
      dup.nil? ? nil : "duplicate id #{dup.inspect}"
    when "failed_ids"
      res.failed_ids.sort == expected.sort ? nil : "got #{res.failed_ids.sort.inspect}, want #{expected.sort.inspect}"
    when "error"
      check_error(expected, err)
    when "attempts", "attempts_min"
      log = control_call(conf_control, "GET", "/log?case=#{key}", nil)
      reqs = log.is_a?(Hash) && log["requests"].is_a?(Array) ? log["requests"] : []
      n = reqs.count { |r| "#{key}##{r['step']}" == tag }
      if name == "attempts"
        n == expected ? nil : "attempts got #{n}, want #{expected}"
      else
        n >= expected ? nil : "attempts #{n} < #{expected}"
      end
    when "min_elapsed_ms"
      elapsed_ms >= expected ? nil : "elapsed #{elapsed_ms}ms < #{expected}ms"
    when "max_elapsed_ms"
      elapsed_ms <= expected ? nil : "elapsed #{elapsed_ms}ms > #{expected}ms"
    else
      "unknown matcher #{name.inspect}"
    end
  end

  def check_error(expected, err)
    return "expected an error, the call succeeded" if err.nil?

    if expected.key?("kind") && err.kind != expected["kind"]
      return "error kind #{err.kind.inspect}, want #{expected['kind'].inspect} (#{err})"
    end
    if expected.key?("status") && err.status != expected["status"]
      return "status #{err.status}, want #{expected['status']} (#{err})"
    end
    if expected.key?("code") && err.code != expected["code"]
      return "code #{err.code.inspect}, want #{expected['code'].inspect} (#{err})"
    end
    if expected.key?("retryable") && err.retryable != expected["retryable"]
      return "retryable #{err.retryable}, want #{expected['retryable']} (#{err})"
    end
    if expected.key?("has_request_id")
      got = !err.request_id.nil? && !err.request_id.empty?
      return "has_request_id #{got}, want #{expected['has_request_id']} (#{err})" if got != expected["has_request_id"]
    end
    if expected.key?("retry_after_ms")
      got = err.retry_after_ms || 0
      return "retry_after_ms #{got}, want #{expected['retry_after_ms']} (#{err})" if got != expected["retry_after_ms"]
    end
    nil
  end

  def control_call(control_url, method, path, body)
    uri = URI.parse("#{control_url.sub(%r{/+\z}, '')}#{path}")
    http = Net::HTTP.new(uri.host, uri.port)
    http.use_ssl = (uri.scheme == "https")
    http.max_retries = 0 if http.respond_to?(:max_retries=)
    req = case method
          when "GET" then Net::HTTP::Get.new(uri.request_uri)
          when "POST" then Net::HTTP::Post.new(uri.request_uri)
          when "DELETE" then Net::HTTP::Delete.new(uri.request_uri)
          else raise "unsupported control method #{method}"
          end
    unless body.nil?
      req["Content-Type"] = "application/json"
      req.body = JSON.generate(body)
    end
    res = http.request(req)
    assert_equal 200, res.code.to_i, "faultproxy #{method} #{path} returned #{res.code}"
    text = res.body.to_s.strip
    text.empty? ? nil : JSON.parse(text)
  end
end
