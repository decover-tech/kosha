# frozen_string_literal: true

require "time"
require_relative "errors"

module Kosha
  # Immutable retry policy configuration (clients/conformance/RETRY.md).
  class RetryPolicy
    DEFAULT_MAX_ATTEMPTS = 3
    DEFAULT_BASE_DELAY_MS = 250
    DEFAULT_MAX_DELAY_MS = 8_000
    DEFAULT_MAX_RETRY_AFTER_MS = 30_000
    DEFAULT_TOTAL_BUDGET_MS = 60_000

    ALLOWED_KEYS = %i[
      max_attempts
      base_delay_ms
      max_delay_ms
      max_retry_after_ms
      total_budget_ms
    ].freeze

    attr_reader :max_attempts, :base_delay_ms, :max_delay_ms, :max_retry_after_ms, :total_budget_ms

    def initialize(
      max_attempts: DEFAULT_MAX_ATTEMPTS,
      base_delay_ms: DEFAULT_BASE_DELAY_MS,
      max_delay_ms: DEFAULT_MAX_DELAY_MS,
      max_retry_after_ms: DEFAULT_MAX_RETRY_AFTER_MS,
      total_budget_ms: DEFAULT_TOTAL_BUDGET_MS,
      **extra
    )
      unless extra.empty?
        raise ConfigError, "retry_policy: unknown option(s) #{extra.keys.join(', ')}"
      end

      @max_attempts = validate_positive_int("retry_policy.max_attempts", max_attempts)
      @base_delay_ms = validate_positive_num("retry_policy.base_delay_ms", base_delay_ms)
      @max_delay_ms = validate_positive_num("retry_policy.max_delay_ms", max_delay_ms)
      @max_retry_after_ms = validate_positive_num("retry_policy.max_retry_after_ms", max_retry_after_ms)
      @total_budget_ms = validate_positive_num("retry_policy.total_budget_ms", total_budget_ms)
      freeze
    end

    def self.default
      @default ||= new
    end

    def self.coerce(value)
      return default if value.nil?
      return value if value.is_a?(self)

      unless value.is_a?(Hash)
        raise ConfigError, "retry_policy must be a Kosha::RetryPolicy or Hash, got #{value.class}"
      end

      kwargs = {}
      value.each do |k, v|
        sym = k.to_sym
        unless ALLOWED_KEYS.include?(sym)
          raise ConfigError, "retry_policy: unknown option #{k.inspect}"
        end
        kwargs[sym] = v
      end
      new(**kwargs)
    end

    private

    def validate_positive_int(name, val)
      unless val.is_a?(Integer) && val >= 1
        raise ConfigError, "#{name} must be a positive integer, got #{val.inspect}"
      end
      val
    end

    def validate_positive_num(name, val)
      unless (val.is_a?(Integer) || (val.is_a?(Float) && val.finite?)) && val > 0
        raise ConfigError, "#{name} must be a positive number, got #{val.inspect}"
      end
      val
    end
  end

  # Normative retry helpers implementing clients/conformance/RETRY.md.
  module Retry
    # POST actions under /v1/namespaces/{ns}/ that are safe to replay:
    # upserts are keyed by the required id; the rest read or converge.
    IDEMPOTENT_ACTIONS = %w[search exists documents replace delete flush].freeze

    module_function

    # Whether replaying `method path` cannot change the outcome.
    # Idempotent: every GET/HEAD, search, exists, upsert (documents), merge
    # (replace), delete_by_query (delete), flush, and namespace delete.
    # Not idempotent: namespace create, schema put, branch create/delete,
    # shards, and any route this table does not know.
    def idempotent?(method, path)
      m = method.to_s.upcase
      return true if m == "GET" || m == "HEAD"

      parts = path.to_s.split("?", 2).first.to_s.split("/").reject(&:empty?)
      return false unless parts[0] == "v1" && parts[1] == "namespaces"

      return parts.length == 3 if m == "DELETE"
      return IDEMPOTENT_ACTIONS.include?(parts[3]) if m == "POST" && parts.length == 4

      false
    end

    # Whether an HTTP error response may be retried (RETRY.md rules 1 and 2).
    # `replay_safe` is `idempotent` or the caller's `retry_non_idempotent` opt-in.
    def retryable_status?(status, body, idempotent:, replay_safe: idempotent)
      # Rule 1 exception: a forwarded write whose outcome is unknown may only
      # be replayed when replay_safe is true, regardless of body["retryable"].
      if body.is_a?(Hash) && body["details"].is_a?(Hash) && body["details"]["outcome"] == "unknown"
        return replay_safe == true
      end

      # Rule 1: explicit boolean `retryable` in JSON body wins over status code.
      if body.is_a?(Hash) && (body["retryable"] == true || body["retryable"] == false)
        return body["retryable"]
      end

      # Rule 2: fallback when no boolean `retryable` is present.
      return true if status == 429 || status == 503
      return idempotent == true if status == 502 || status == 504

      false
    end

    # Server-requested delay in milliseconds: body `retry_after_ms` takes
    # precedence over the `Retry-After` header (delta-seconds or HTTP-date).
    def server_delay_ms(body, headers, now: Time.now)
      if body.is_a?(Hash)
        ra = body["retry_after_ms"]
        if (ra.is_a?(Integer) || (ra.is_a?(Float) && ra.finite?)) && ra >= 0
          return ra == ra.to_i ? ra.to_i : ra.round
        end
      end

      header_val = extract_header(headers, "retry-after")
      parse_retry_after(header_val, now: now)
    end

    def parse_retry_after(value, now: Time.now)
      return nil if value.nil?

      v = value.to_s.strip
      return v.to_i * 1000 if /\A\d+\z/.match?(v)
      return nil unless /[A-Za-z]/.match?(v)

      at = Time.httpdate(v)
      delta = ((at - now) * 1000.0).round
      delta.negative? ? 0 : delta
    rescue ArgumentError
      nil
    end

    # Full jitter: rand(0, min(max_delay_ms, base_delay_ms * 2^retry_index)).
    def backoff_ms(retry_index, policy, rng: Kernel)
      cap = [policy.max_delay_ms, policy.base_delay_ms * (2**retry_index)].min
      (rng.rand * cap).floor
    end

    def extract_header(headers, name)
      return nil if headers.nil?
      return headers[name] if headers.respond_to?(:[]) && !headers.is_a?(Hash)
      return nil unless headers.is_a?(Hash)

      down = name.downcase
      headers.each do |k, v|
        return v if k.to_s.downcase == down
      end
      nil
    end
  end
end
