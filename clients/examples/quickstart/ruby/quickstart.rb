# frozen_string_literal: true

# Kosha quickstart: write ordinary documents, then search them.
#
#   gem install kosha-client
#   export KOSHA_HOST=... KOSHA_API_KEY=...
#   ruby quickstart.rb

require "securerandom"
require "kosha"

kosha = Kosha.new # reads KOSHA_HOST and KOSHA_API_KEY
docs = kosha.namespace("quickstart-#{SecureRandom.hex(4)}", types: { status: "keyword" })
docs.create
docs.upsert([
  { id: "1", title: "breach of contract", status: "open", year: 2024 },
  { id: "2", title: "merger antitrust review", status: "closed", year: 2023 }
])

result = docs.search("breach", filter: Kosha::F.eq("status", "open"), limit: 5)
result["hits"].each do |hit|
  puts "#{hit['id']} #{hit['score']&.round(3)} #{hit['document']['title']}"
end

hit_ids = result["hits"].map { |h| h["id"] }
raise "expected hits ['1'], got #{result.inspect}" unless hit_ids == ["1"]

doc2 = docs.get("2")
raise "expected doc 2 year 2023, got #{doc2.inspect}" unless doc2 && doc2["year"] == 2023

puts "count: #{docs.count['count']}"
docs.drop
