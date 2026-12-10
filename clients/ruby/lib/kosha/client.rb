# frozen_string_literal: true

require "cgi/escape"
require "uri"
require_relative "errors"
require_relative "namespace"
require_relative "native"
require_relative "retry"
require_relative "transport"

module Kosha
  # Entry-point client for Kosha's /v1 HTTP API (clients/SDK.md).
  #
  #   kosha = Kosha.new # reads KOSHA_HOST and KOSHA_API_KEY
  #   docs = kosha.namespace("docs", types: { status: "keyword" })
  #   docs.upsert([{ id: "1", title: "Hello world", status: "open" }])
  #   result = docs.search("hello", filter: Kosha::F.eq("status", "open"))
  class Client
    attr_reader :base_url, :timeout, :retry_policy

    def initialize(
      base_url: nil,
      api_key: nil,
      timeout: 30,
      retry_policy: nil,
      headers: nil,
      **extra
    )
      unless extra.empty?
        raise ConfigError, "unknown option(s): #{extra.keys.join(', ')}"
      end

      resolved_url = base_url.nil? ? env_value("KOSHA_HOST") : base_url
      resolved_key = api_key.nil? ? env_value("KOSHA_API_KEY") : api_key

      unless resolved_key.is_a?(String) && !resolved_key.strip.empty?
        raise ConfigError, "no API key: pass api_key: or set KOSHA_API_KEY"
      end

      unless resolved_url.is_a?(String) && !resolved_url.empty?
        raise ConfigError, "no server URL: pass base_url: or set KOSHA_HOST"
      end

      unless /\Ahttps?:\/\//.match?(resolved_url)
        raise ConfigError, "server URL must start with http:// or https://, got #{resolved_url.inspect}"
      end

      begin
        parsed_uri = URI.parse(resolved_url)
        unless parsed_uri.is_a?(URI::HTTP) && !parsed_uri.host.nil? && !parsed_uri.host.empty?
          raise ConfigError, "invalid server URL #{resolved_url.inspect}"
        end
      rescue URI::InvalidURIError => e
        raise ConfigError, "invalid server URL #{resolved_url.inspect}: #{e.message}"
      end

      unless (timeout.is_a?(Integer) || (timeout.is_a?(Float) && timeout.finite?)) && timeout > 0
        raise ConfigError, "timeout must be a positive number, got #{timeout.inspect}"
      end

      policy = RetryPolicy.coerce(retry_policy)
      @transport = Transport.new(
        base_url: resolved_url,
        api_key: resolved_key,
        timeout: timeout,
        retry_policy: policy,
        headers: headers
      )
      @base_url = @transport.base_url
      @timeout = @transport.timeout
      @retry_policy = @transport.retry_policy
      freeze
    end

    # Immutable ordinary-document namespace handle. Sends nothing.
    def namespace(name, types: nil, consistency: nil, **extra)
      validate_namespace_name!(name)
      Namespace.new(
        @transport,
        NativeNamespace.new(@transport, name),
        types: types,
        consistency: consistency,
        **extra
      )
    end

    # Immutable wire-level namespace handle. Sends nothing.
    def native_namespace(name)
      validate_namespace_name!(name)
      NativeNamespace.new(@transport, name)
    end

    def whoami(**call_opts)
      @transport.request("GET", "/v1/whoami", nil, **call_opts)
    end

    def list_namespaces(**call_opts)
      @transport.request("GET", "/v1/namespaces", nil, **call_opts)
    end

    def list_embedding_models(**call_opts)
      @transport.request("GET", "/v1/embedding-models", nil, **call_opts)
    end

    def create_namespace(name, schema: nil, **call_opts)
      validate_namespace_name!(name)
      body = { "namespace" => name }
      body["schema"] = schema unless schema.nil?
      @transport.request("POST", "/v1/namespaces", body, **call_opts)
    end

    def delete_namespace(name, **call_opts)
      validate_namespace_name!(name)
      encoded = CGI.escape(name).gsub("+", "%20")
      @transport.request("DELETE", "/v1/namespaces/#{encoded}", nil, **call_opts)
    end

    def set_shards(name, shards, **call_opts)
      native_namespace(name).set_shards(shards, **call_opts)
    end

    # Arbitrary /v1 request through the same auth, retry, and error pipeline.
    def request(method, path, body = nil, **call_opts)
      @transport.request(method, path, body, **call_opts)
    end

    private

    def env_value(key)
      val = ENV[key]
      val.nil? || val.empty? ? nil : val
    end

    def validate_namespace_name!(name)
      unless name.is_a?(String) && !name.strip.empty?
        raise ConfigError, "namespace name must be a non-empty string"
      end
      name
    end
  end
end
