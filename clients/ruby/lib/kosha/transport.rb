# frozen_string_literal: true

require "json"
require "net/http"
require "openssl"
require "socket"
require "timeout"
require "uri"
require_relative "errors"
require_relative "retry"
require_relative "version"

module Kosha
  # Single stdlib Net::HTTP transport path shared by every SDK operation:
  # authentication, per-attempt timeouts, byte-for-byte UTF-8 JSON replay,
  # normative RETRY.md retries, and typed Kosha::Error responses.
  class Transport
    CALL_OPTION_KEYS = %i[
      timeout
      timeout_ms
      max_attempts
      total_budget_ms
      retry_non_idempotent
      headers
    ].freeze

    HTTP_CLASSES = {
      "GET" => Net::HTTP::Get,
      "POST" => Net::HTTP::Post,
      "PUT" => Net::HTTP::Put,
      "DELETE" => Net::HTTP::Delete,
      "PATCH" => Net::HTTP::Patch,
      "HEAD" => Net::HTTP::Head,
      "OPTIONS" => Net::HTTP::Options
    }.freeze

    POST_WRITE_TIMEOUT_ERRORS = [
      Net::ReadTimeout,
      Net::WriteTimeout,
      Timeout::Error,
      Errno::ETIMEDOUT,
      *(defined?(IO::TimeoutError) ? [IO::TimeoutError] : [])
    ].freeze

    attr_reader :base_url, :timeout, :retry_policy

    def initialize(base_url:, api_key:, timeout: 30, retry_policy: nil, headers: nil)
      @base_url = base_url.sub(%r{/+\z}, "")
      @api_key = api_key
      @timeout = timeout.to_f
      @retry_policy = RetryPolicy.coerce(retry_policy)
      @headers = normalize_headers(headers)
      @user_agent = "kosha-ruby/#{VERSION} (ruby/#{RUBY_VERSION}; #{RUBY_PLATFORM})"
      freeze
    end

    def self.validate_call_opts!(opts)
      opts.each_key do |k|
        unless CALL_OPTION_KEYS.include?(k)
          raise ConfigError, "unsupported call option #{k.inspect}"
        end
      end
      opts
    end

    def request(method, path, body = nil, **call_opts)
      self.class.validate_call_opts!(call_opts)

      method_up = method.to_s.upcase
      path_str = path.to_s
      norm_path = path_str.start_with?("/") ? path_str : "/#{path_str}"
      uri = URI.parse("#{@base_url}#{norm_path}")

      idempotent = Retry.idempotent?(method_up, norm_path)
      retry_non_idempotent = validate_bool("retry_non_idempotent", call_opts.fetch(:retry_non_idempotent, false))
      replay_safe = idempotent || retry_non_idempotent

      timeout_s = resolve_timeout(call_opts)
      max_attempts = resolve_max_attempts(call_opts)
      total_budget_ms = resolve_total_budget_ms(call_opts)
      req_headers = build_headers(call_opts[:headers])

      # Serialize request body ONCE as UTF-8 JSON so every retry attempt replays
      # the exact same bytes (RETRY.md "Bodies").
      payload = body.nil? ? nil : JSON.generate(body).encode(Encoding::UTF_8)
      req_headers["Content-Type"] = "application/json" unless payload.nil?

      started_ms = monotonic_ms
      attempt = 0

      loop do
        attempt += 1
        error = nil
        retry_allowed = false
        server_delay = nil

        begin
          response = execute_once(uri, method_up, req_headers, payload, timeout_s)
          status = response.code.to_i
          raw_text = (response.body || "").dup.force_encoding(Encoding::UTF_8)

          if response.is_a?(Net::HTTPSuccess)
            return {} if raw_text.strip.empty?

            begin
              return JSON.parse(raw_text)
            rescue JSON::ParserError => e
              raise Error.new(
                "invalid JSON in response: #{e.message}",
                status: status,
                attempts: attempt,
                body: raw_text,
                cause_error: e
              )
            end
          end

          parsed = parse_json_or_raw(raw_text)
          server_delay = Retry.server_delay_ms(parsed, response)
          error = Error.from_response(status, parsed, response, server_delay)
          retry_allowed = Retry.retryable_status?(
            status,
            parsed,
            idempotent: idempotent,
            replay_safe: replay_safe
          )
        rescue ConnectFailure => e
          # RETRY.md rule 3: failure occurred during DNS/TCP/TLS connect before
          # writing any request bytes; safe to retry every operation.
          inner = e.original
          is_timeout = inner.is_a?(Net::OpenTimeout) || inner.is_a?(Timeout::Error) ||
                       (defined?(IO::TimeoutError) && inner.is_a?(IO::TimeoutError))
          error = if is_timeout
                    TimeoutError.new("#{method_up} #{norm_path} connect timed out after #{(timeout_s * 1000).round} ms", cause_error: inner)
                  else
                    ConnectionError.new("#{method_up} #{norm_path} failed: #{inner.class}: #{inner.message}", cause_error: inner)
                  end
          retry_allowed = true
        rescue PostWriteTimeout => e
          # RETRY.md rule 4: timeout after request may have been written.
          inner = e.original
          error = TimeoutError.new("#{method_up} #{norm_path} timed out after #{(timeout_s * 1000).round} ms", cause_error: inner)
          retry_allowed = replay_safe
        rescue PostWriteFailure => e
          # RETRY.md rule 4: reset/EOF/IO error after request may have been written.
          inner = e.original
          error = ConnectionError.new("#{method_up} #{norm_path} failed: #{inner.class}: #{inner.message}", cause_error: inner)
          retry_allowed = replay_safe
        end

        error.attempts = attempt
        raise error if !retry_allowed || attempt >= max_attempts

        if !server_delay.nil?
          raise error if server_delay > @retry_policy.max_retry_after_ms

          delay_ms = server_delay + rand(100)
        else
          delay_ms = Retry.backoff_ms(attempt - 1, @retry_policy)
        end

        elapsed_ms = monotonic_ms - started_ms
        raise error if elapsed_ms + delay_ms > total_budget_ms

        sleep(delay_ms / 1000.0) if delay_ms > 0
      end
    end

    private

    class ConnectFailure < StandardError
      attr_reader :original

      def initialize(original)
        @original = original
        super(original.message)
      end
    end

    class PostWriteTimeout < StandardError
      attr_reader :original

      def initialize(original)
        @original = original
        super(original.message)
      end
    end

    class PostWriteFailure < StandardError
      attr_reader :original

      def initialize(original)
        @original = original
        super(original.message)
      end
    end

    def execute_once(uri, method_up, headers, payload, timeout_s)
      http = Net::HTTP.new(uri.host, uri.port)
      http.use_ssl = (uri.scheme == "https")
      http.open_timeout = timeout_s
      http.read_timeout = timeout_s
      http.write_timeout = timeout_s if http.respond_to?(:write_timeout=)
      # Disable Net::HTTP's internal auto-retry so Kosha::Transport owns every
      # attempt count and RETRY.md rule.
      http.max_retries = 0 if http.respond_to?(:max_retries=)

      req_class = HTTP_CLASSES[method_up]
      req = if req_class
              req_class.new(uri.request_uri)
            else
              Net::HTTPGenericRequest.new(method_up, !payload.nil?, method_up != "HEAD", uri.request_uri)
            end

      headers.each { |k, v| req[k] = v }
      req.body = payload unless payload.nil?

      begin
        http.start
      rescue Net::OpenTimeout, SocketError, SystemCallError, OpenSSL::SSL::SSLError, IOError, Timeout::Error => e
        raise ConnectFailure, e
      end

      begin
        http.request(req)
      rescue *POST_WRITE_TIMEOUT_ERRORS => e
        raise PostWriteTimeout, e
      rescue EOFError, IOError, SocketError, SystemCallError, OpenSSL::SSL::SSLError,
             Net::HTTPBadResponse, Net::HTTPHeaderSyntaxError, Net::ProtocolError => e
        raise PostWriteFailure, e
      ensure
        http.finish if http.started?
      end
    end

    def parse_json_or_raw(text)
      return text if text.strip.empty?

      JSON.parse(text)
    rescue JSON::ParserError
      text
    end

    def normalize_headers(headers)
      return {}.freeze if headers.nil?

      unless headers.is_a?(Hash)
        raise ConfigError, "headers must be a Hash, got #{headers.class}"
      end

      headers.each_with_object({}) { |(k, v), acc| acc[k.to_s] = v.to_s }.freeze
    end

    def build_headers(extra)
      merged = @headers.dup
      if extra
        unless extra.is_a?(Hash)
          raise ConfigError, "headers must be a Hash, got #{extra.class}"
        end
        extra.each { |k, v| merged[k.to_s] = v.to_s }
      end
      merged["Authorization"] = "Bearer #{@api_key}"
      merged["Accept"] = "application/json"
      merged["User-Agent"] = @user_agent
      merged
    end

    def resolve_timeout(opts)
      if opts.key?(:timeout_ms) && !opts[:timeout_ms].nil?
        ms = opts[:timeout_ms]
        validate_positive_num("timeout_ms", ms) / 1000.0
      elsif opts.key?(:timeout) && !opts[:timeout].nil?
        validate_positive_num("timeout", opts[:timeout]).to_f
      else
        @timeout
      end
    end

    def resolve_max_attempts(opts)
      return @retry_policy.max_attempts unless opts.key?(:max_attempts) && !opts[:max_attempts].nil?

      val = opts[:max_attempts]
      unless val.is_a?(Integer) && val >= 1
        raise ConfigError, "max_attempts must be a positive integer, got #{val.inspect}"
      end
      val
    end

    def resolve_total_budget_ms(opts)
      return @retry_policy.total_budget_ms unless opts.key?(:total_budget_ms) && !opts[:total_budget_ms].nil?

      validate_positive_num("total_budget_ms", opts[:total_budget_ms])
    end

    def validate_positive_num(name, val)
      unless (val.is_a?(Integer) || (val.is_a?(Float) && val.finite?)) && val > 0
        raise ConfigError, "#{name} must be a positive number, got #{val.inspect}"
      end
      val
    end

    def validate_bool(name, val)
      return val if val == true || val == false

      raise ConfigError, "#{name} must be true or false, got #{val.inspect}"
    end

    def monotonic_ms
      Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond)
    end
  end
end
