# frozen_string_literal: true

require "cgi/escape"
require_relative "bulk"
require_relative "errors"
require_relative "paginate"

module Kosha
  # Wire-level handle for a single namespace (field arrays and raw /v1 JSON
  # request/response bodies). Exposed as `Namespace#native` and
  # `Client#native_namespace`.
  class NativeNamespace
    attr_reader :name

    def initialize(transport, name)
      @transport = transport
      @name = name.dup.freeze
      @encoded_name = CGI.escape(@name).gsub("+", "%20").freeze
      freeze
    end

    def put_schema(schema, **call_opts)
      @transport.request("POST", path("schema"), schema, **call_opts)
    end

    def get_schema(**call_opts)
      @transport.request("GET", path("schema"), nil, **call_opts)
    end

    def set_shards(shards, **call_opts)
      unless shards.is_a?(Integer) && shards >= 1 && shards <= 256
        raise ConfigError, "shards must be an integer between 1 and 256, got #{shards.inspect}"
      end

      @transport.request("POST", path("shards"), { "shards" => shards }, **call_opts)
    end

    # Inserts each wire document, or replaces any stored document with the same id in full.
    def upsert(documents, **call_opts)
      @transport.request("POST", path("documents"), { "documents" => documents }, **call_opts)
    end

    # Merges partial wire documents onto stored copies by id; unknown ids are inserted.
    def merge(documents, **call_opts)
      @transport.request("POST", path("replace"), { "documents" => documents }, **call_opts)
    end

    def search(request, **call_opts)
      @transport.request("POST", path("search"), request, **call_opts)
    end

    # Returns a lazy Enumerator yielding every raw wire hit via `search_after`.
    def search_all(request, page_size: nil, **call_opts)
      Paginate.search_all(self, request, page_size: page_size, **call_opts)
    end

    # Indexes wire documents in byte/count-capped batches with bounded concurrency.
    def bulk_index(documents, **bulk_opts)
      Bulk.bulk_index(self, documents, **bulk_opts)
    end

    def exists(ids, **call_opts)
      @transport.request("POST", path("exists"), { "ids" => ids }, **call_opts)
    end

    def delete_by_query(request, **call_opts)
      @transport.request("POST", path("delete"), request, **call_opts)
    end

    def flush(**call_opts)
      @transport.request("POST", path("flush"), {}, **call_opts)
    end

    def stats(**call_opts)
      @transport.request("GET", path("stats"), nil, **call_opts)
    end

    private

    def path(action = nil)
      base = "/v1/namespaces/#{@encoded_name}"
      action ? "#{base}/#{action}" : base
    end
  end
end
