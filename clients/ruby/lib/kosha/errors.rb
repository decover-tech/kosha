# frozen_string_literal: true

module Kosha
  # Base error class for every failure returned by the Kosha SDK (clients/SDK.md).
  #
  # Branch on {#code} or {#status}, never on {#message}.
  class Error < StandardError
    attr_reader :status, :code, :retryable, :retry_after_ms, :request_id, :details, :body, :cause_error
    attr_accessor :attempts

    def initialize(
      message,
      status: 0,
      code: "unknown",
      retryable: false,
      retry_after_ms: nil,
      request_id: nil,
      details: nil,
      attempts: 1,
      body: nil,
      cause_error: nil
    )
      super(message)
      @status = status
      @code = code || "unknown"
      @retryable = retryable == true
      @retry_after_ms = retry_after_ms
      @request_id = request_id
      @details = details
      @attempts = attempts
      @body = body
      @cause_error = cause_error
    end

    # Conformance error kind: "http", "transport", or "config".
    def kind
      "http"
    end

    # Builds a Kosha::Error for a non-2xx HTTP response.
    def self.from_response(status, body, headers, retry_after_ms = nil)
      obj = body.is_a?(Hash) ? body : nil
      code = non_empty_string(obj && obj["code"]) ||
             non_empty_string(obj && obj["reason"]) ||
             "unknown"
      message = non_empty_string(obj && obj["error"]) || "HTTP #{status}"
      request_id = non_empty_string(obj && obj["request_id"]) ||
                   non_empty_string(lookup_header(headers, "x-request-id"))
      details = obj && obj["details"].is_a?(Hash) ? obj["details"] : nil

      new(
        message,
        status: status,
        code: code,
        retryable: obj && obj["retryable"] == true,
        retry_after_ms: retry_after_ms,
        request_id: request_id,
        details: details,
        body: body
      )
    end

    def self.non_empty_string(val)
      val.is_a?(String) && !val.empty? ? val : nil
    end
    private_class_method :non_empty_string

    def self.lookup_header(headers, name)
      return nil if headers.nil?

      if headers.respond_to?(:[]) && !headers.is_a?(Hash)
        return headers[name]
      end

      return nil unless headers.is_a?(Hash)

      down = name.downcase
      headers.each do |k, v|
        return v if k.to_s.downcase == down
      end
      nil
    end
    private_class_method :lookup_header
  end

  # Bad SDK configuration or arguments; raised before any request is sent.
  class ConfigError < Error
    def initialize(message)
      super(message, status: 0, attempts: 0)
    end

    def kind
      "config"
    end
  end

  # No HTTP response arrived (DNS, refused/reset connection, TLS failure, EOF).
  class ConnectionError < Error
    def initialize(message, cause_error: nil, attempts: 1)
      super(message, status: 0, attempts: attempts, cause_error: cause_error)
    end

    def kind
      "transport"
    end
  end

  # Per-attempt timeout elapsed before a complete response arrived.
  class TimeoutError < Error
    def initialize(message, cause_error: nil, attempts: 1)
      super(message, status: 0, attempts: attempts, cause_error: cause_error)
    end

    def kind
      "transport"
    end
  end

  # Raised when a bulk operation stops on a failed batch (`on_error: :stop`).
  # {#result} holds the partial BulkResult including completed and failed batches.
  class BulkError < Error
    attr_reader :result

    def initialize(result)
      @result = result
      first = result.failures.first
      err = first&.error
      msg = if first
              "bulk index stopped: batch #{first.batch_index} failed: #{err.message}"
            else
              "bulk index stopped"
            end
      super(
        msg,
        status: err ? err.status : 0,
        code: err ? err.code : "unknown",
        retryable: err ? err.retryable : false,
        retry_after_ms: err&.retry_after_ms,
        request_id: err&.request_id,
        details: err&.details,
        attempts: err ? err.attempts : 1,
        body: err&.body,
        cause_error: err
      )
    end

    def kind
      first = @result.failures.first
      first&.error ? first.error.kind : "http"
    end
  end
end
