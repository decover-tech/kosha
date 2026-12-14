# frozen_string_literal: true

require_relative "kosha/version"
require_relative "kosha/generated"
require_relative "kosha/errors"
require_relative "kosha/retry"
require_relative "kosha/transport"
require_relative "kosha/filters"
require_relative "kosha/documents"
require_relative "kosha/paginate"
require_relative "kosha/bulk"
require_relative "kosha/native"
require_relative "kosha/namespace"
require_relative "kosha/client"

# Official Ruby SDK for Kosha (https://github.com/decover-tech/kosha).
module Kosha
  # Convenience constructor equivalent to `Kosha::Client.new(...)`.
  def self.new(**kwargs)
    Client.new(**kwargs)
  end
end
