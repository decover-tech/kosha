# frozen_string_literal: true

require "date"
require "json"
require "time"
require_relative "errors"

module Kosha
  # Ordinary documents <-> /v1 wire conversion (clients/SDK.md).
  # Shared fixtures in clients/conformance/sdk/{documents,results}.json pin it.
  module Documents
    FIELD_TYPES = {
      "text" => "Text",
      "keyword" => "Keyword",
      "integer" => "Integer",
      "float" => "Float",
      "date" => "Date",
      "boolean" => "Boolean",
      "vector" => "Vector",
      "geo_point" => "GeoPoint"
    }.freeze

    WIRE_FIELD_TYPES = FIELD_TYPES.values.freeze

    # Below this length a numeric array is stored as a Keyword JSON list, not a Vector.
    MIN_VECTOR_DIM = 8

    DIAGNOSTIC_KEYS = %w[
      consistency_fallback
      exhaustive_search_count
      knn_degraded_segments
      knn_filtered_candidates
      knn_mode
      prefix_expansions_truncated
      rerank_degraded
      rerank_degraded_reason
      timings
    ].freeze

    OPTIONAL_HIT_KEYS = %w[
      highlight
      rank_details
      fused_score
      rerank_score
      sort
    ].freeze

    module_function

    def normalize_types(types)
      return {}.freeze if types.nil?

      unless types.is_a?(Hash)
        raise ConfigError, "types must be a Hash, got #{types.class}"
      end

      out = {}
      types.each do |name, kind|
        field_name = check_field_name(name)
        key = kind.to_s.downcase.tr("-", "_")
        wire = FIELD_TYPES[key] || (WIRE_FIELD_TYPES.include?(kind.to_s) ? kind.to_s : nil)
        if wire.nil?
          raise ConfigError, "field #{field_name.inspect}: unknown type #{kind.inspect} (one of #{FIELD_TYPES.keys.join(', ')})"
        end
        out[field_name] = wire
      end
      out.freeze
    end

    def document_id(doc)
      unless doc.is_a?(Hash)
        raise ConfigError, "a document must be a Hash, got #{doc.class}"
      end

      id = if doc.key?("id")
             doc["id"]
           elsif doc.key?(:id)
             doc[:id]
           end

      if id.is_a?(Integer) || (id.is_a?(String) && !id.empty?)
        id.to_s
      else
        raise ConfigError, "every document needs a non-empty string or integer 'id', got #{id.inspect}"
      end
    end

    def encode_value(name, value, declared = nil)
      unless declared.nil?
        return {
          "name" => name,
          "field_type" => declared,
          "value" => encode_declared(name, value, declared)
        }
      end

      case value
      when TrueClass
        { "name" => name, "field_type" => "Boolean", "value" => "true" }
      when FalseClass
        { "name" => name, "field_type" => "Boolean", "value" => "false" }
      when Integer, Float
        { "name" => name, "field_type" => "Float", "value" => number_text(name, value) }
      when String
        { "name" => name, "field_type" => "Text", "value" => value }
      when Time, DateTime, Date
        { "name" => name, "field_type" => "Date", "value" => date_text(value) }
      when Array
        if value.length >= MIN_VECTOR_DIM && value.all? { |x| numeric?(x) }
          { "name" => name, "field_type" => "Vector", "value" => vector_text(name, value) }
        else
          { "name" => name, "field_type" => "Keyword", "value" => json_encode(name, value) }
        end
      when Hash
        { "name" => name, "field_type" => "Keyword", "value" => json_encode(name, value) }
      else
        raise ConfigError,
              "field #{name.inspect}: unsupported value of type #{value.class}; " \
              "use a String, Numeric, Boolean, Time, Date, Array or Hash, or declare the field's type"
      end
    end

    # Encodes an ordinary Ruby Hash document to wire format `{"id" => ..., "fields" => [...]}`.
    # `nil` values are omitted on full upsert (`partial: false`) and rejected on
    # partial update (`partial: true`).
    def encode_document(doc, types = nil, partial: false)
      ident = document_id(doc)
      type_map = types.nil? ? {} : normalize_types(types)
      fields = []

      doc.each do |raw_name, value|
        name = check_field_name(raw_name)
        next if name == "id"

        if value.nil?
          if partial
            raise ConfigError,
                  "document #{ident.inspect}: update() cannot remove field #{name.inspect}; " \
                  "upsert the whole document instead"
          end
          next
        end

        fields << encode_value(name, value, type_map[name])
      end

      # Always promote `id` to a Keyword field so filters, delete(ids), and get() can select it.
      fields << { "name" => "id", "field_type" => "Keyword", "value" => ident }
      { "id" => ident, "fields" => fields }
    end

    def decode_value(value, kind)
      return value unless value.is_a?(String)

      case kind
      when "Integer"
        begin
          Integer(value, 10)
        rescue ArgumentError
          value
        end
      when "Float"
        return value.to_i if /\A-?\d+\z/.match?(value)

        begin
          f = Float(value)
          f.finite? ? f : value
        rescue ArgumentError
          value
        end
      when "Boolean"
        value == "true"
      when "Vector", "Keyword", "GeoPoint"
        trimmed = value.strip
        if trimmed.start_with?("[", "{")
          begin
            JSON.parse(trimmed)
          rescue JSON::ParserError
            value
          end
        else
          value
        end
      else
        value
      end
    end

    def decode_fields(doc_id_value, fields)
      out = doc_id_value.nil? ? {} : { "id" => doc_id_value }
      (fields || []).each do |f|
        name = f["name"]
        next if name.nil? || name.empty? || (name == "id" && !doc_id_value.nil?)

        out[name] = decode_value(f["value"], f["field_type"])
      end
      out
    end

    def decode_hit(raw)
      doc_id = (raw["doc_id"] || "").to_s
      hit = {
        "id" => doc_id,
        "score" => raw["score"],
        "document" => decode_fields(doc_id, raw["fields"])
      }
      OPTIONAL_HIT_KEYS.each do |key|
        hit[key] = raw[key] unless raw[key].nil?
      end
      hit
    end

    def decode_search(raw)
      hits = (raw["results"] || []).map { |h| decode_hit(h) }
      relation = raw["total_hits_relation"] || "eq"
      diagnostics = {}
      DIAGNOSTIC_KEYS.each do |key|
        diagnostics[key] = raw[key] unless raw[key].nil?
      end

      result = {
        "hits" => hits,
        "total" => raw["total_hits"].nil? ? hits.length : raw["total_hits"],
        "total_exact" => relation != "gte",
        "diagnostics" => diagnostics
      }
      result["aggregations"] = raw["aggregations"] unless raw["aggregations"].nil?
      result
    end

    # Internal helpers ------------------------------------------------------

    def numeric?(val)
      val.is_a?(Integer) || val.is_a?(Float)
    end

    def check_field_name(name)
      str = name.is_a?(Symbol) ? name.to_s : name
      unless str.is_a?(String) && !str.empty?
        raise ConfigError, "field names must be non-empty strings, got #{name.inspect}"
      end
      str
    end

    def number_text(name, val)
      return val.to_s if val.is_a?(Integer)

      unless val.is_a?(Float) && val.finite?
        raise ConfigError, "field #{name.inspect}: #{val.inspect} is not a finite number"
      end

      return val.to_i.to_s if val == val.truncate && val.abs < 1e21

      val.to_s
    end

    def date_text(val)
      case val
      when Time
        val.subsec.zero? ? val.iso8601 : val.iso8601(6).sub(/0+(?=[Z+-])/, "")
      when DateTime
        val.sec_fraction.zero? ? val.iso8601 : val.iso8601(6).sub(/0+(?=[Z+-])/, "")
      when Date
        val.iso8601
      else
        raise ConfigError, "invalid date value #{val.inspect}"
      end
    end

    def vector_text(name, values)
      "[#{values.map { |x| number_text(name, x) }.join(',')}]"
    end

    def json_encode(name, val)
      sanitized = sanitize_json_value(name, val)
      JSON.generate(sanitized)
    rescue JSON::GeneratorError => e
      raise ConfigError, "field #{name.inspect}: #{e.message}"
    end

    def sanitize_json_value(name, val)
      case val
      when NilClass, TrueClass, FalseClass, String, Integer
        val
      when Float
        raise ConfigError, "field #{name.inspect}: #{val} is not a finite number" unless val.finite?

        val
      when Time, DateTime, Date
        date_text(val)
      when Array
        val.map { |item| sanitize_json_value(name, item) }
      when Hash
        val.each_with_object({}) do |(k, v), acc|
          unless k.is_a?(String) || k.is_a?(Symbol)
            raise ConfigError, "field #{name.inspect}: nested object keys must be strings, got #{k.class}"
          end
          acc[k.to_s] = sanitize_json_value(name, v)
        end
      else
        raise ConfigError, "field #{name.inspect}: unsupported nested value of type #{val.class}"
      end
    end

    def encode_declared(name, value, kind)
      case kind
      when "Text"
        return value if value.is_a?(String)
      when "Keyword"
        return value if value.is_a?(String)
        return json_encode(name, value) if value.is_a?(Array) || value.is_a?(Hash)
      when "Integer"
        return value.to_s if value.is_a?(Integer)
        if value.is_a?(Float) && value.finite? && value == value.truncate
          return value.to_i.to_s
        end
      when "Float"
        return number_text(name, value) if numeric?(value)
      when "Boolean"
        return "true" if value == true
        return "false" if value == false
      when "Date"
        return date_text(value) if value.is_a?(Time) || value.is_a?(Date)
        return value if value.is_a?(String) && !value.empty?
      when "Vector"
        if value.is_a?(Array) && !value.empty?
          if value.all? { |x| numeric?(x) }
            return vector_text(name, value)
          elsif value.all? { |t| t.is_a?(Array) && !t.empty? && t.all? { |x| numeric?(x) } }
            return "[#{value.map { |t| vector_text(name, t) }.join(',')}]"
          end
        end
      when "GeoPoint"
        return value if value.is_a?(String) && !value.empty?
        if value.is_a?(Hash)
          lat = value.key?("lat") ? value["lat"] : value[:lat]
          lon = value.key?("lon") ? value["lon"] : value[:lon]
          if numeric?(lat) && numeric?(lon)
            return json_encode(name, { "lat" => lat, "lon" => lon })
          end
        elsif value.is_a?(Array) && value.length == 2 && value.all? { |x| numeric?(x) }
          return json_encode(name, value)
        end
      end

      raise ConfigError, "field #{name.inspect} is declared #{kind} but the value is #{value.inspect}"
    end
  end
end
