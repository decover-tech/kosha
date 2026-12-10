# frozen_string_literal: true

require "date"
require "time"
require_relative "errors"

module Kosha
  # Typed builders for native filters and aggregations (clients/SDK.md).
  #
  # Each builder returns a plain native Hash clause with string keys, so built
  # filters and hand-written clauses are interchangeable. Filter values travel
  # as strings on the wire; numbers, booleans, and dates are converted here.
  module F
    VALUE_CLAUSES = %w[term terms range prefix].freeze
    RANGE_BOUNDS = %w[gt gte lt lte].freeze
    METRICS = %w[min max sum avg value_count cardinality].freeze

    module_function

    def eq(field, value)
      { "term" => { check_field(field) => format_value(value) } }
    end

    def any_of(field, values)
      list = values.is_a?(Array) ? values : values.to_a
      raise ConfigError, "any_of needs at least one value" if list.empty?

      { "terms" => { check_field(field) => list.map { |v| format_value(v) } } }
    rescue NoMethodError
      raise ConfigError, "any_of expects an Array of values"
    end

    def range(field, gt: nil, gte: nil, lt: nil, lte: nil)
      bounds = {}
      bounds["gt"] = format_value(gt) unless gt.nil?
      bounds["gte"] = format_value(gte) unless gte.nil?
      bounds["lt"] = format_value(lt) unless lt.nil?
      bounds["lte"] = format_value(lte) unless lte.nil?
      raise ConfigError, "range needs at least one of gt, gte, lt, lte" if bounds.empty?

      { "range" => { check_field(field) => bounds } }
    end

    def prefix(field, value)
      { "prefix" => { check_field(field) => format_value(value) } }
    end

    def exists(field)
      { "exists" => { "field" => check_field(field) } }
    end

    def missing(field)
      self.not(exists(field))
    end

    def all_of(*clauses)
      { "bool" => { "must" => check_clauses(clauses) } }
    end

    def either(*clauses, minimum_should_match: 1)
      { "bool" => { "should" => check_clauses(clauses), "minimum_should_match" => minimum_should_match } }
    end

    def not(*clauses)
      { "bool" => { "must_not" => check_clauses(clauses) } }
    end

    def geo_distance(field, lat, lon, distance)
      check_finite_number("lat", lat)
      check_finite_number("lon", lon)
      raise ConfigError, "distance must be a non-empty string" unless distance.is_a?(String) && !distance.empty?

      { "geo_distance" => { "distance" => distance, check_field(field) => { "lat" => lat, "lon" => lon } } }
    end

    def geo_bounding_box(field, top, left, bottom, right)
      check_finite_number("top", top)
      check_finite_number("left", left)
      check_finite_number("bottom", bottom)
      check_finite_number("right", right)
      {
        "geo_bounding_box" => {
          check_field(field) => {
            "top_left" => { "lat" => top, "lon" => left },
            "bottom_right" => { "lat" => bottom, "lon" => right }
          }
        }
      }
    end

    def geo_polygon(field, points)
      raise ConfigError, "points must be a non-empty Array" unless points.is_a?(Array) && !points.empty?

      { "geo_polygon" => { check_field(field) => { "points" => points } } }
    end

    # Aggregations ----------------------------------------------------------

    def terms(field, size = 10, sub = nil, **sub_aggs)
      if sub_aggs.key?(:size) && !sub_aggs[:size].is_a?(Hash)
        size = sub_aggs.delete(:size)
      end
      build_agg("terms", { "field" => check_field(field), "size" => size }, merge_sub_aggs(sub, sub_aggs))
    end

    def histogram(field, interval, sub = nil, **sub_aggs)
      check_finite_number("interval", interval)
      build_agg("histogram", { "field" => check_field(field), "interval" => interval }, merge_sub_aggs(sub, sub_aggs))
    end

    def date_histogram(field, fixed_interval: nil, calendar_interval: nil, time_zone: nil, sub: nil, **sub_aggs)
      if fixed_interval.nil? == calendar_interval.nil?
        raise ConfigError, "date_histogram needs exactly one of fixed_interval and calendar_interval"
      end

      body = { "field" => check_field(field) }
      body["fixed_interval"] = fixed_interval unless fixed_interval.nil?
      body["calendar_interval"] = calendar_interval unless calendar_interval.nil?
      body["time_zone"] = time_zone unless time_zone.nil?
      build_agg("date_histogram", body, merge_sub_aggs(sub, sub_aggs))
    end

    def metric(kind, field)
      kind_s = kind.to_s
      raise ConfigError, "unknown metric #{kind.inspect}" unless METRICS.include?(kind_s)

      { kind_s => { "field" => check_field(field) } }
    end

    # Converts a hand-written filter (possibly with Symbol keys or non-string
    # scalar values inside term/terms/range/prefix) into wire-ready String form.
    def normalize_filter(clause)
      case clause
      when Array
        clause.map { |c| normalize_filter(c) }
      when Hash
        out = {}
        clause.each do |k, v|
          ks = k.to_s
          if VALUE_CLAUSES.include?(ks) && v.is_a?(Hash)
            out[ks] = v.each_with_object({}) do |(f, x), acc|
              acc[f.to_s] = normalize_clause_value(x)
            end
          else
            out[ks] = normalize_filter(v)
          end
        end
        out
      else
        clause
      end
    end

    def normalize_clause_value(val)
      case val
      when Array
        val.map { |x| format_value(x) }
      when Hash
        val.each_with_object({}) do |(k, x), acc|
          ks = k.to_s
          acc[ks] = RANGE_BOUNDS.include?(ks) ? format_value(x) : x
        end
      else
        format_value(val)
      end
    end

    def format_value(val)
      case val
      when TrueClass
        "true"
      when FalseClass
        "false"
      when Integer
        val.to_s
      when Float
        raise ConfigError, "filter value #{val} is not a finite number" unless val.finite?

        val == val.truncate && val.abs < 1e21 ? val.to_i.to_s : val.to_s
      when String
        val
      when Time
        format_time(val)
      when DateTime
        val.sec_fraction.zero? ? val.iso8601 : val.iso8601(6).sub(/0+(?=[Z+-])/, "")
      when Date
        val.iso8601
      else
        raise ConfigError, "filter value #{val.inspect} must be a String, Numeric, Boolean, Time, or Date"
      end
    end

    def format_time(t)
      t.subsec.zero? ? t.iso8601 : t.iso8601(6).sub(/0+(?=[Z+-])/, "")
    end

    def check_field(name)
      str = name.is_a?(Symbol) ? name.to_s : name
      raise ConfigError, "filter field must be a non-empty string" unless str.is_a?(String) && !str.empty?

      str
    end

    def check_finite_number(name, val)
      unless val.is_a?(Integer) || (val.is_a?(Float) && val.finite?)
        raise ConfigError, "#{name} must be a finite number, got #{val.inspect}"
      end
      val
    end

    def check_clauses(clauses)
      raise ConfigError, "a boolean filter needs at least one clause" if clauses.empty?

      clauses.map do |c|
        unless c.is_a?(Hash) && c.length == 1
          raise ConfigError, "not a filter clause: #{c.inspect}"
        end
        normalize_filter(c)
      end
    end

    def merge_sub_aggs(sub, sub_aggs)
      merged = {}
      if sub
        raise ConfigError, "sub-aggregations must be a Hash" unless sub.is_a?(Hash)

        sub.each { |k, v| merged[k.to_s] = v }
      end
      sub_aggs.each { |k, v| merged[k.to_s] = v }
      merged
    end

    def build_agg(kind, body, sub)
      out = { kind => body }
      out["aggs"] = sub unless sub.empty?
      out
    end
  end
end
