# frozen_string_literal: true

require "json"
require_relative "errors"
require_relative "transport"

module Kosha
  # One failed batch inside a BulkResult.
  BulkFailure = Struct.new(:batch_index, :ids, :error, keyword_init: true)

  # Summary of a bulk upsert/index run.
  BulkResult = Struct.new(:indexed, :batches, :failures, keyword_init: true)

  # Byte-capped, count-capped, bounded-concurrency bulk ingestion with
  # within-batch duplicate-ID coalescing and in-flight ID ordering barriers
  # (clients/SDK.md, cases/bulk.json).
  module Bulk
    # `{"documents":[d1,d2,...]}`: 16 bytes of envelope minus 1 because each
    # document counts its trailing comma (`doc.bytesize + 1`).
    ENVELOPE_BYTES = '{"documents":[]}'.bytesize - 1
    DEFAULT_MAX_DOCS_PER_BATCH = 500
    DEFAULT_MAX_BYTES_PER_BATCH = 8 * 1024 * 1024
    DEFAULT_CONCURRENCY = 2

    BULK_OPTION_KEYS = %i[
      max_docs_per_batch
      max_bytes_per_batch
      concurrency
      on_error
    ].freeze

    ALLOWED_OPTION_KEYS = (BULK_OPTION_KEYS + Transport::CALL_OPTION_KEYS).freeze

    module_function

    def bulk_index(native_ns, documents, **opts)
      opts.each_key do |k|
        unless ALLOWED_OPTION_KEYS.include?(k)
          raise ConfigError, "bulk_index: unsupported option #{k.inspect}"
        end
      end

      max_docs = positive_int("max_docs_per_batch", opts.fetch(:max_docs_per_batch, DEFAULT_MAX_DOCS_PER_BATCH))
      max_bytes = positive_int("max_bytes_per_batch", opts.fetch(:max_bytes_per_batch, DEFAULT_MAX_BYTES_PER_BATCH))
      concurrency = positive_int("concurrency", opts.fetch(:concurrency, DEFAULT_CONCURRENCY))
      on_error = normalize_on_error(opts.fetch(:on_error, :stop))

      call_opts = {}
      Transport::CALL_OPTION_KEYS.each do |k|
        call_opts[k] = opts[k] if opts.key?(k)
      end

      mutex = Mutex.new
      cv = ConditionVariable.new
      active_count = 0
      inflight = {} # flight_id => { doc_id => true }
      stopped = false
      batches_dispatched = 0
      indexed_total = 0
      failures = []
      threads = []

      # Insertion-ordered pending batch: doc_id => { doc:, bytes: }.
      current = {}
      current_bytes = 0

      dispatch = lambda do
        batch = current
        current = {}
        current_bytes = 0
        return if batch.empty?

        batch_index = nil
        ids = nil
        docs = nil

        mutex.synchronize do
          cv.wait(mutex) while active_count >= concurrency
          return if stopped

          batch_index = batches_dispatched
          batches_dispatched += 1
          ids = batch.keys
          docs = batch.values.map { |entry| entry[:doc] }
          active_count += 1
          inflight[batch_index] = ids.each_with_object({}) { |id, h| h[id] = true }
        end

        worker = Thread.new(batch_index, ids, docs) do |b_idx, b_ids, b_docs|
          begin
            res = native_ns.upsert(b_docs, **call_opts)
            count = res.is_a?(Hash) && res["indexed_count"].is_a?(Integer) ? res["indexed_count"] : b_docs.length
            mutex.synchronize { indexed_total += count }
          rescue StandardError => err
            kosha_err = err.is_a?(Error) ? err : Error.new(err.message, status: 0, cause_error: err)
            mutex.synchronize do
              failures << BulkFailure.new(batch_index: b_idx, ids: b_ids, error: kosha_err)
              stopped = true if on_error == :stop
            end
          ensure
            mutex.synchronize do
              active_count -= 1
              inflight.delete(b_idx)
              cv.broadcast
            end
          end
        end
        threads << worker
      end

      iter_err = nil
      begin
        documents.each do |doc|
          break if mutex.synchronize { stopped }

          doc_id = extract_doc_id(doc)
          doc_bytes = JSON.generate(doc).encode(Encoding::UTF_8).bytesize + 1

          existing = current[doc_id]
          if existing && ENVELOPE_BYTES + current_bytes - existing[:bytes] + doc_bytes > max_bytes
            # Replacement no longer fits in the current batch: drop the earlier
            # unsent occurrence (later one wins) and place this one like a new id.
            current.delete(doc_id)
            current_bytes -= existing[:bytes]
          end

          if !current.key?(doc_id)
            if !current.empty? && (current.size >= max_docs || ENVELOPE_BYTES + current_bytes + doc_bytes > max_bytes)
              dispatch.call
            end

            # If this id is currently in flight in an earlier batch, flush the
            # pending batch and wait for all in-flight batches containing this
            # id to finish so the later occurrence always wins.
            has_blocker = mutex.synchronize { inflight.any? { |_, id_set| id_set.key?(doc_id) } }
            if has_blocker
              dispatch.call unless current.empty?
              mutex.synchronize do
                cv.wait(mutex) while inflight.any? { |_, id_set| id_set.key?(doc_id) }
              end
              break if mutex.synchronize { stopped }
            end

            current[doc_id] = { doc: doc, bytes: doc_bytes }
            current_bytes += doc_bytes
          else
            prev = current[doc_id]
            current[doc_id] = { doc: doc, bytes: doc_bytes }
            current_bytes += doc_bytes - prev[:bytes]
          end
        end

        if !mutex.synchronize { stopped } && !current.empty?
          dispatch.call
        end
      rescue StandardError => e
        iter_err = e
      ensure
        threads.each(&:join)
      end

      raise iter_err unless iter_err.nil?

      failures.sort_by!(&:batch_index)
      result = BulkResult.new(indexed: indexed_total, batches: batches_dispatched, failures: failures)
      raise BulkError, result if !failures.empty? && on_error == :stop

      result
    end

    def extract_doc_id(doc)
      unless doc.is_a?(Hash)
        raise ConfigError, "bulk_index: each document must be a Hash, got #{doc.class}"
      end

      id = doc.key?("id") ? doc["id"] : doc[:id]
      unless id.is_a?(String) && !id.empty?
        raise ConfigError, "bulk_index: each wire document must have a non-empty String id, got #{id.inspect}"
      end
      id
    end

    def positive_int(name, val)
      unless val.is_a?(Integer) && val >= 1
        raise ConfigError, "#{name} must be an integer >= 1, got #{val.inspect}"
      end
      val
    end

    def normalize_on_error(val)
      case val
      when :stop, "stop"
        :stop
      when :continue, "continue"
        :continue
      else
        raise ConfigError, "on_error must be :stop or :continue, got #{val.inspect}"
      end
    end
  end
end
