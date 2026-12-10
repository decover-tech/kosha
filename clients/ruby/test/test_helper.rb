# frozen_string_literal: true

require "minitest/autorun"
require "date"
require "json"
require "socket"
require "time"
require "kosha"

# Minimal zero-dependency threaded HTTP/1.1 test server built on TCPServer.
class MockHTTPServer
  Request = Struct.new(:method, :path, :headers, :raw_body, :json_body, keyword_init: true)

  attr_reader :port, :requests

  def initialize(handler = nil, &block)
    @handler = handler || block
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.addr[1]
    @requests = []
    @mutex = Mutex.new
    @workers = []
    @closed = false

    @accept_thread = Thread.new do
      loop do
        client = begin
          @server.accept
        rescue IOError, Errno::EBADF
          break
        end
        worker = Thread.new(client) { |sock| handle_client(sock) }
        @mutex.synchronize { @workers << worker }
      end
    end
  end

  def url
    "http://127.0.0.1:#{@port}"
  end

  def recorded_requests
    @mutex.synchronize { @requests.dup }
  end

  def close
    return if @closed

    @closed = true
    begin
      @server.close
    rescue IOError
      nil
    end
    @accept_thread.join(2)
    workers = @mutex.synchronize { @workers.dup }
    workers.each { |t| t.join(2) }
  end

  def self.with_server(handler)
    srv = new(handler)
    yield srv
  ensure
    srv&.close
  end

  private

  def handle_client(sock)
    request_line = sock.gets("\r\n")
    return if request_line.nil?

    method, path, = request_line.strip.split(" ", 3)
    headers = {}
    while (line = sock.gets("\r\n"))
      stripped = line.strip
      break if stripped.empty?

      k, v = stripped.split(":", 2)
      headers[k.downcase] = v.to_s.strip if k
    end

    content_length = headers["content-length"].to_i
    raw_body = content_length > 0 ? sock.read(content_length).to_s : ""
    raw_body = raw_body.dup.force_encoding(Encoding::UTF_8)
    json_body = if !raw_body.empty?
                  begin
                    JSON.parse(raw_body)
                  rescue JSON::ParserError
                    nil
                  end
                end

    req = Request.new(
      method: method,
      path: path,
      headers: headers,
      raw_body: raw_body,
      json_body: json_body
    )
    index = @mutex.synchronize do
      @requests << req
      @requests.length
    end

    resp = @handler.call(req, index)
    return if resp == :close_immediately

    if resp.is_a?(Hash)
      sleep(resp[:delay_s]) if resp[:delay_s]
      return if resp[:close_after_delay]

      status = resp.fetch(:status, 200)
      resp_headers = resp.fetch(:headers, {})
      body = resp.fetch(:body, {})
    else
      status, resp_headers, body = resp
      resp_headers ||= {}
    end

    body_bytes = if body.is_a?(String)
                   body.encode(Encoding::UTF_8)
                 elsif body.nil?
                   "".b
                 else
                   JSON.generate(body).encode(Encoding::UTF_8)
                 end

    hdrs = {
      "Content-Type" => "application/json",
      "Content-Length" => body_bytes.bytesize.to_s,
      "Connection" => "close"
    }.merge(resp_headers)

    header_str = +"HTTP/1.1 #{status} #{reason_phrase(status)}\r\n"
    hdrs.each { |k, v| header_str << "#{k}: #{v}\r\n" }
    header_str << "\r\n"

    sock.write(header_str)
    sock.write(body_bytes) unless body_bytes.empty?
    sock.flush
  rescue IOError, Errno::EPIPE, Errno::ECONNRESET
    nil
  ensure
    begin
      sock.close unless sock.closed?
    rescue IOError
      nil
    end
  end

  def reason_phrase(status)
    {
      200 => "OK",
      201 => "Created",
      204 => "No Content",
      400 => "Bad Request",
      401 => "Unauthorized",
      403 => "Forbidden",
      404 => "Not Found",
      409 => "Conflict",
      413 => "Payload Too Large",
      429 => "Too Many Requests",
      500 => "Internal Server Error",
      502 => "Bad Gateway",
      503 => "Service Unavailable",
      504 => "Gateway Timeout"
    }.fetch(status, "Status")
  end
end
