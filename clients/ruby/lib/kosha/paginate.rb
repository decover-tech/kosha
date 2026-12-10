# frozen_string_literal: true

require "json"
require_relative "errors"
require_relative "transport"

module Kosha
  # Stable `search_after` cursor pagination (clients/SDK.md, cases/pagination.json).
  module Paginate
    ID_ASC = { "_id" => { "order" => "asc" }.freeze }.freeze

    module_function

    # Extracts the field name from a sort entry (`"date"` or `{"date" => {"order" => "desc"}}`).
    def sort_key(entry)
      return entry.to_s if entry.is_a?(String) || entry.is_a?(Symbol)

      if entry.is_a?(Hash) && entry.length == 1
        return entry.keys.first.to_s
      end

      raise ConfigError, "search_all: unsupported sort entry #{entry.inspect}"
    end

    def descending?(entry, key)
      spec = entry[key]
      spec.is_a?(Hash) && (spec["order"] || spec[:order]).to_s == "desc"
    end

    # Builds the request sent for each page: appends `_id: asc` tie-break if
    # missing, keeps sort fields in `source_includes`, strips them from
    # `source_excludes`, and sets `max_results` to `page_size`.
    def paged_request(request, page_size)
      raise ConfigError, "search_all: request must be a Hash" unless request.is_a?(Hash)

      req = stringify_top_keys(request)
      raise ConfigError, "search_all pages with search_after; do not set from" unless req["from"].nil?
      raise ConfigError, "search_all sets search_after itself" unless req["search_after"].nil?
      raise ConfigError, "search_all cannot page a reranked search" unless req["rerank"].nil?

      if !req["knn"].nil? || !req["rank"].nil? || %w[semantic hybrid].include?(req["mode"].to_s)
        raise ConfigError, "search_all cannot page a kNN or hybrid search"
      end

      unless page_size.is_a?(Integer) && page_size >= 1
        raise ConfigError, "page_size must be a positive integer, got #{page_size.inspect}"
      end

      raw_sort = req["sort"] || []
      raise ConfigError, "sort must be an Array" unless raw_sort.is_a?(Array)

      sort = raw_sort.map do |entry|
        if entry.is_a?(String) || entry.is_a?(Symbol)
          { entry.to_s => { "order" => "asc" } }
        elsif entry.is_a?(Hash) && entry.length == 1
          k, v = entry.first
          { k.to_s => v.is_a?(Hash) ? stringify_top_keys(v) : v }
        else
          raise ConfigError, "search_all: unsupported sort entry #{entry.inspect}"
        end
      end

      keys = sort.map { |e| sort_key(e) }
      descending = sort.each_with_index.map { |e, i| descending?(e, keys[i]) }

      if keys.last != "_id"
        sort << ID_ASC
        keys << "_id"
        descending << false
      end

      body = req.merge("sort" => sort, "max_results" => page_size)

      unless req["source_includes"].nil?
        includes = req["source_includes"].map(&:to_s)
        keys.each do |k|
          next if k == "_id" || k == "_score" || includes.include?(k)

          includes << k
        end
        body["source_includes"] = includes
      end

      unless req["source_excludes"].nil?
        body["source_excludes"] = req["source_excludes"].map(&:to_s).reject { |f| keys.include?(f) }
      end

      [body, keys, descending]
    end

    # The value the server sorts a stored field value by: a JSON array (multi-valued
    # keyword) sorts by its smallest element ascending and its largest descending,
    # and an empty array sorts as missing (""). Mirrors the server's `list_elements`.
    def sort_value_of(value, descending)
      trimmed = value.strip
      return value unless value.start_with?("[") && trimmed.end_with?("]")

      parsed = begin
        JSON.parse(trimmed)
      rescue JSON::ParserError
        return value
      end
      return value unless parsed.is_a?(Array)

      elements = parsed.select { |e| e.is_a?(String) || e.is_a?(Integer) || e.is_a?(Float) || e == true || e == false }
                       .map(&:to_s)
      return "" if elements.empty?

      descending ? elements.max : elements.min
    end

    # Computes the `search_after` cursor for `hit`.
    def cursor_for(hit, keys, descending = [])
      sort_values = hit["sort"]
      if sort_values.is_a?(Array) && sort_values.length == keys.length
        return sort_values.map { |v| v.nil? ? "" : v.to_s }
      end

      fields = hit["fields"] || []
      keys.each_with_index.map do |key, i|
        if key == "_id"
          (hit["doc_id"] || "").to_s
        elsif key == "_score"
          (hit["score"] || 0).to_s
        else
          found = fields.find { |f| f["name"] == key }
          found.nil? ? "" : sort_value_of(found["value"].to_s, descending[i] == true)
        end
      end
    end

    # Returns a lazy Enumerator yielding raw wire hits across all pages.
    # Validates options and request shape eagerly before returning the Enumerator.
    def search_all(native_ns, request, page_size: nil, **call_opts)
      Transport.validate_call_opts!(call_opts)
      req_page_size = if !page_size.nil?
                        page_size
                      elsif request.is_a?(Hash) && !(request["max_results"] || request[:max_results]).nil?
                        (request["max_results"] || request[:max_results]).to_i
                      else
                        500
                      end

      body, keys, descending = paged_request(request, req_page_size)

      Enumerator.new do |yielder|
        cursor = nil
        loop do
          req_body = cursor ? body.merge("search_after" => cursor) : body
          page = native_ns.search(req_body, **call_opts)
          hits = page["results"] || []
          hits.each { |hit| yielder << hit }
          break if hits.length < req_page_size

          next_cursor = cursor_for(hits.last, keys, descending)
          if cursor && next_cursor == cursor
            raise ConfigError, "search_all: the cursor did not advance (is a sort field stored and returned?)"
          end

          cursor = next_cursor
        end
      end
    end

    def stringify_top_keys(hash)
      hash.each_with_object({}) { |(k, v), acc| acc[k.to_s] = v }
    end
  end
end
