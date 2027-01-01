require "spec"
require "socket"
require "../src/websocket2"

private alias Protocol = HTTP::WebSocket2::Protocol

class HTTP::WebSocket2::Protocol
  def self.compressor_pool_size
    Deflater.pool_size
  end

  private class Deflater
    def self.pool_size
      @@pool.size
    end
  end
end

# Runs an echo server and yields a raw client socket after the handshake,
# together with the handshake response.
#
# Unless told otherwise the server compresses every message. Pass `nil` as
# *compress_threshold* to use the handler's default.
private def with_echo_server(extensions : String? = nil, compress_threshold : Int32? = 0, max_message_size = 1_048_576, &)
  echo = ->(ws : HTTP::WebSocket2, _context : HTTP::Server::Context) do
    ws.on_message do |message|
      if message == "stream"
        ws.stream(binary: false, frame_size: 8) do |io|
          io << "streamed " << "abc" * 100
        end
      else
        ws.send message
      end
    end
    ws.on_binary { |bytes| ws.send bytes }
    nil
  end
  handler = if compress_threshold
              HTTP::WebSocket2Handler.new(compress_threshold: compress_threshold, max_message_size: max_message_size, &echo)
            else
              HTTP::WebSocket2Handler.new(max_message_size: max_message_size, &echo)
            end
  with_server(handler, extensions) { |socket, response| yield socket, response }
end

# Runs a server and yields a raw client socket after the handshake, together
# with the handshake response.
private def with_server(handler, extensions : String? = nil, subprotocols : String? = nil, &)
  server = HTTP::Server.new([handler])
  address = server.bind_tcp("127.0.0.1", 0)
  spawn { server.listen }

  socket = TCPSocket.new("127.0.0.1", address.port)
  socket.read_timeout = 5.seconds
  begin
    headers = HTTP::Headers{
      "Host"                  => "127.0.0.1",
      "Connection"            => "Upgrade",
      "Upgrade"               => "websocket",
      "Sec-WebSocket-Version" => "13",
      "Sec-WebSocket-Key"     => "dGhlIHNhbXBsZSBub25jZQ==",
    }
    headers["Sec-WebSocket-Extensions"] = extensions if extensions
    headers["Sec-WebSocket-Protocol"] = subprotocols if subprotocols
    HTTP::Request.new("GET", "/", headers).to_io(socket)
    socket.flush
    response = HTTP::Client::Response.from_io(socket, ignore_body: true)
    response.status.should eq(HTTP::Status::SWITCHING_PROTOCOLS)
    yield socket, response
  ensure
    socket.close
    server.close
  end
end

# Yields a client `Protocol` to send with, then expects the server to call
# `on_close` once with *code* and *message*, to deliver no message, and to reply
# with a close frame containing *reply* (`nil` for an empty one).
private def expect_close(code : Int32, message = "", reply : Int32? = code, &)
  closes = Channel({Int32, String}).new(10)
  messages = 0
  handler = HTTP::WebSocket2Handler.new(max_message_size: 1000) do |ws, _|
    ws.on_message { messages += 1 }
    ws.on_close { |close_code, close_message| closes.send({close_code.value, close_message}) }
  end
  with_server(handler, "permessage-deflate") do |socket, _|
    yield Protocol.new(socket, masked: true, sync_close: false)

    first, payload = read_frame(socket)
    first.should eq(0x88)
    (payload.empty? ? nil : close_code(payload)).should eq(reply)
    socket.read_byte.should be_nil

    select
    when close = closes.receive
      close.should eq({code, message})
    when timeout(5.seconds)
      fail "on_close wasn't called"
    end
    select
    when extra = closes.receive
      fail "on_close was called again with #{extra}"
    else
    end
    messages.should eq(0)
  end
end

# Has *count* compressed streams open at the same time.
private def open_streams(count)
  return if count == 0
  Protocol.new(IO::Memory.new, compress: true).stream do |io|
    io << "a"
    open_streams(count - 1)
  end
end

private def client(socket, compress)
  HTTP::WebSocket2.new(Protocol.new(socket, masked: true, compress: compress, compress_threshold: 0))
end

# Reads one unmasked, unfragmented server frame: {first byte, payload}.
private def read_frame(socket) : {UInt8, Bytes}
  first = socket.read_byte.not_nil!
  size = socket.read_byte.not_nil!.to_i
  size = socket.read_bytes(UInt16, IO::ByteFormat::NetworkEndian).to_i if size == 126
  payload = Bytes.new(size)
  socket.read_fully(payload)
  {first, payload}
end

private def close_code(payload : Bytes) : Int32
  IO::ByteFormat::NetworkEndian.decode(UInt16, payload).to_i
end

private def inflate(payload : Bytes) : String
  io = IO::Memory.new(payload.size + 9)
  io.write payload
  io.write Bytes[0x00, 0x00, 0xff, 0xff, 0x01, 0x00, 0x00, 0xff, 0xff]
  String.new(GZ::Deflate.inflate(io.to_slice))
end

private ACCEPTED = "permessage-deflate; server_no_context_takeover; client_no_context_takeover"

describe HTTP::WebSocket2Handler do
  describe "negotiation" do
    it "accepts a permessage-deflate offer" do
      with_echo_server("permessage-deflate") do |_, response|
        response.headers["Sec-WebSocket-Extensions"].should eq(ACCEPTED)
      end
    end

    it "accepts the offer browsers send" do
      with_echo_server("permessage-deflate; client_max_window_bits") do |_, response|
        response.headers["Sec-WebSocket-Extensions"].should eq(ACCEPTED)
      end
    end

    it "accepts an offer among other extensions" do
      with_echo_server("foo, permessage-deflate; server_max_window_bits=10, permessage-deflate; client_no_context_takeover") do |_, response|
        response.headers["Sec-WebSocket-Extensions"].should eq(ACCEPTED)
      end
    end

    it "ignores case and empty parameters in the offer" do
      with_echo_server("Permessage-Deflate; Client_Max_Window_Bits; ") do |_, response|
        response.headers["Sec-WebSocket-Extensions"].should eq(ACCEPTED)
      end
    end

    it "falls back without an offer" do
      with_echo_server do |socket, response|
        response.headers.has_key?("Sec-WebSocket-Extensions").should be_false
        ws = client(socket, compress: false)
        ws.send "hello"
        ws.receive.should eq("hello")
      end
    end

    it "falls back when the offer can't be satisfied" do
      with_echo_server("permessage-deflate; server_max_window_bits=10") do |socket, response|
        response.headers.has_key?("Sec-WebSocket-Extensions").should be_false
        ws = client(socket, compress: false)
        ws.send "hello"
        ws.receive.should eq("hello")
      end
    end
  end

  describe "compressed connection" do
    it "echoes text and binary messages" do
      with_echo_server("permessage-deflate") do |socket, _|
        ws = client(socket, compress: true)
        text = "こんにちは " * 5000
        ws.send text
        ws.receive.should eq(text)

        bytes = Random.new(1).random_bytes(100_000)
        ws.send bytes
        ws.receive.should eq(bytes)
      end
    end

    it "echoes empty messages" do
      with_echo_server("permessage-deflate") do |socket, _|
        ws = client(socket, compress: true)
        ws.send ""
        ws.receive.should eq("")
        ws.send Bytes.empty
        ws.receive.should eq(Bytes.empty)
      end
    end

    it "sends compressed frames with RSV1 and without the sync flush tail" do
      with_echo_server("permessage-deflate") do |socket, _|
        text = "a" * 1000
        client(socket, compress: true).send text

        first, payload = read_frame(socket)
        first.should eq(0xc1) # FIN + RSV1 + TEXT
        payload.size.should be < 50
        payload[-4..].should_not eq(Bytes[0x00, 0x00, 0xff, 0xff])

        inflate(payload).should eq(text)
      end
    end

    it "compresses every message with a fresh context" do
      with_echo_server("permessage-deflate") do |socket, _|
        ws = client(socket, compress: true)
        text = Random.new(2).hex(200)
        ws.send text
        _, first = read_frame(socket)
        ws.send text
        _, second = read_frame(socket)
        second.should eq(first)

        # Also after a streamed message, and after a different one.
        ws.send "stream"
        loop { break if read_frame(socket)[0] == 0x80 }
        ws.send "something else " * 10
        read_frame(socket)
        ws.send text
        _, third = read_frame(socket)
        third.should eq(first)
      end
    end

    it "sends messages below the threshold uncompressed" do
      with_echo_server("permessage-deflate", compress_threshold: 100) do |socket, _|
        ws = client(socket, compress: true)

        ws.send "a" * 99
        first, payload = read_frame(socket)
        first.should eq(0x81) # FIN + TEXT
        String.new(payload).should eq("a" * 99)

        ws.send "a" * 100
        first, payload = read_frame(socket)
        first.should eq(0xc1) # FIN + RSV1 + TEXT
        inflate(payload).should eq("a" * 100)

        ws.send Bytes.new(99)
        first, payload = read_frame(socket)
        first.should eq(0x82) # FIN + BINARY
        payload.should eq(Bytes.new(99))
      end
    end

    it "uses a threshold of 1024 bytes by default" do
      with_echo_server("permessage-deflate", compress_threshold: nil) do |socket, _|
        ws = client(socket, compress: true)

        ws.send "a" * 1023
        first, payload = read_frame(socket)
        first.should eq(0x81) # FIN + TEXT
        String.new(payload).should eq("a" * 1023)

        ws.send "a" * 1024
        first, payload = read_frame(socket)
        first.should eq(0xc1) # FIN + RSV1 + TEXT
        inflate(payload).should eq("a" * 1024)
      end
    end

    it "accepts uncompressed messages" do
      with_echo_server("permessage-deflate") do |socket, _|
        Protocol.new(socket, masked: true).send "plain"
        client(socket, compress: true).receive.should eq("plain")
      end
    end

    it "receives fragmented compressed messages" do
      with_echo_server("permessage-deflate") do |socket, _|
        ws = client(socket, compress: true)
        text = Random.new(3).hex(5000)
        ws.stream(binary: false, frame_size: 100) { |io| io << text }
        ws.receive.should eq(text)
      end
    end

    it "streams fragmented compressed messages" do
      with_echo_server("permessage-deflate") do |socket, _|
        ws = client(socket, compress: true)
        ws.send "stream"

        first, payload = read_frame(socket)
        first.should eq(0x41) # RSV1 + TEXT, not final
        message = IO::Memory.new
        message.write payload
        loop do
          first, payload = read_frame(socket)
          message.write payload
          break if first == 0x80 # FIN + CONTINUATION
          first.should eq(0x00)  # CONTINUATION without RSV1
        end
        inflate(message.to_slice).should eq("streamed " + "abc" * 100)

        ws.send "stream"
        ws.receive.should eq("streamed " + "abc" * 100)
      end
    end

    it "handles pings between compressed messages" do
      with_echo_server("permessage-deflate") do |socket, _|
        ws = client(socket, compress: true)
        pong = nil
        ws.on_pong { |message| pong = message }
        ws.ping "hi"
        ws.send "after ping"
        ws.receive.should eq("after ping")
        pong.should eq("hi")
      end
    end

    it "closes with 1007 on invalid compressed data" do
      with_echo_server("permessage-deflate") do |socket, _|
        Protocol.new(socket, masked: true).send(Bytes[0xff, 0xff, 0xff, 0xff], Protocol::Opcode::TEXT, Protocol::Flags::FINAL | Protocol::Flags::RSV1)
        first, payload = read_frame(socket)
        first.should eq(0x88)
        close_code(payload).should eq(1007)
      end

      # Pooled inflaters recover cleanly after a corrupt stream.
      with_echo_server("permessage-deflate") do |socket, _|
        ws = client(socket, compress: true)
        ws.send("still works " * 200)
        ws.receive.should eq("still works " * 200)
      end
    end

    it "closes with 1002 on RSV1 in a continuation frame" do
      with_echo_server("permessage-deflate") do |socket, _|
        protocol = Protocol.new(socket, masked: true)
        protocol.send("a".to_slice, Protocol::Opcode::TEXT, Protocol::Flags::None)
        protocol.send("b".to_slice, Protocol::Opcode::CONTINUATION, Protocol::Flags::FINAL | Protocol::Flags::RSV1)
        first, payload = read_frame(socket)
        first.should eq(0x88)
        close_code(payload).should eq(1002)
      end
    end
  end

  describe "max_message_size" do
    it "accepts messages up to the limit" do
      with_echo_server("permessage-deflate", max_message_size: 1000) do |socket, _|
        ws = client(socket, compress: true)
        ws.send "a" * 1000
        ws.receive.should eq("a" * 1000)
        ws.send Bytes.new(1000, 1_u8)
        ws.receive.should eq(Bytes.new(1000, 1_u8))
      end
    end

    it "closes with 1009 when a message decompresses beyond the limit" do
      with_echo_server("permessage-deflate", max_message_size: 100_000) do |socket, _|
        # 50 MB of zeros compress to about 50 KB.
        client(socket, compress: true).send Bytes.new(50_000_000)
        first, payload = read_frame(socket)
        first.should eq(0x88)
        close_code(payload).should eq(1009)
      end
    end

    it "closes with 1009 on an uncompressed message beyond the limit" do
      with_echo_server(max_message_size: 1000) do |socket, _|
        client(socket, compress: false).send "a" * 1001
        first, payload = read_frame(socket)
        first.should eq(0x88)
        close_code(payload).should eq(1009)
      end
    end

    it "closes with 1009 when fragments add up beyond the limit" do
      with_echo_server(max_message_size: 1000) do |socket, _|
        protocol = Protocol.new(socket, masked: true)
        protocol.send(Bytes.new(600), Protocol::Opcode::BINARY, Protocol::Flags::None)
        protocol.send(Bytes.new(600), Protocol::Opcode::CONTINUATION, Protocol::Flags::None)
        first, payload = read_frame(socket)
        first.should eq(0x88)
        close_code(payload).should eq(1009)
      end
    end
  end

  describe "invalid offers" do
    [
      "permessage-deflate; client_max_window_bits=7",
      "permessage-deflate; client_max_window_bits=16",
      "permessage-deflate; client_max_window_bits=",
      "permessage-deflate; client_max_window_bits=\"10",
      "permessage-deflate; server_no_context_takeover=1",
      "permessage-deflate; client_no_context_takeover; client_no_context_takeover",
      "permessage-deflate; unknown",
    ].each do |offer|
      it "declines #{offer}" do
        with_echo_server(offer) do |_, response|
          response.headers.has_key?("Sec-WebSocket-Extensions").should be_false
        end
      end
    end

    ["8", "15", "\"10\""].each do |bits|
      it "accepts client_max_window_bits=#{bits}" do
        with_echo_server("permessage-deflate; client_max_window_bits=#{bits}") do |_, response|
          response.headers["Sec-WebSocket-Extensions"].should eq(ACCEPTED)
        end
      end
    end
  end

  describe "subprotocols" do
    it "selects the first supported one" do
      handler = HTTP::WebSocket2Handler.new(["chat", "other"]) { }
      with_server(handler, subprotocols: "foo, chat, other") do |_, response|
        response.headers["Sec-WebSocket-Protocol"].should eq("chat")
      end
    end

    it "sends no header when none is supported" do
      handler = HTTP::WebSocket2Handler.new(["chat"]) { }
      with_server(handler, subprotocols: "foo") do |_, response|
        response.headers.has_key?("Sec-WebSocket-Protocol").should be_false
      end
    end
  end

  describe "closing" do
    it "reports the code and message sent by the client" do
      expect_close(1000, "bye", reply: nil) do |protocol|
        protocol.close(HTTP::WebSocket::CloseCode::NormalClosure, "bye")
      end
    end

    it "handles a close frame in the middle of a fragmented message" do
      expect_close(1000, "bye", reply: nil) do |protocol|
        protocol.send("partial".to_slice, Protocol::Opcode::TEXT, Protocol::Flags::None)
        protocol.close(HTTP::WebSocket::CloseCode::NormalClosure, "bye")
      end
    end

    it "closes with 1002 on a close code out of range" do
      expect_close(1002) do |protocol|
        protocol.send(Bytes[0x13, 0x88], Protocol::Opcode::CLOSE) # 5000
      end
    end

    it "calls on_close with 1009 on a too big message" do
      expect_close(1009, &.send("a" * 1001))
    end

    it "calls on_close with 1007 on invalid compressed data" do
      expect_close(1007) do |protocol|
        protocol.send(Bytes[0xff, 0xff, 0xff, 0xff], Protocol::Opcode::TEXT, Protocol::Flags::FINAL | Protocol::Flags::RSV1)
      end
    end

    it "closes with 1007 on invalid UTF-8 in a text message" do
      expect_close(1007, &.send(Bytes[0xff, 0xfe], Protocol::Opcode::TEXT))
    end
  end

  describe "invalid frames" do
    it "closes with 1002 on a new message inside a fragmented one" do
      expect_close(1002) do |protocol|
        protocol.send("one".to_slice, Protocol::Opcode::TEXT, Protocol::Flags::None)
        protocol.send("two".to_slice, Protocol::Opcode::TEXT)
      end
    end

    it "closes with 1002 on a compressed message inside a fragmented one" do
      expect_close(1002) do |protocol|
        protocol.send("one".to_slice, Protocol::Opcode::TEXT, Protocol::Flags::None)
        protocol.send("two".to_slice, Protocol::Opcode::TEXT, Protocol::Flags::FINAL | Protocol::Flags::RSV1)
      end
    end

    it "closes with 1002 on a continuation frame without a message" do
      expect_close(1002, &.send("a".to_slice, Protocol::Opcode::CONTINUATION))
    end

    it "closes with 1002 on a continuation frame after a complete message" do
      with_echo_server do |socket, _|
        protocol = Protocol.new(socket, masked: true)
        protocol.send "one"
        read_frame(socket).should eq({0x81_u8, "one".to_slice})
        protocol.send("two".to_slice, Protocol::Opcode::CONTINUATION)
        first, payload = read_frame(socket)
        first.should eq(0x88)
        close_code(payload).should eq(1002)
      end
    end

    it "closes with 1002 on a control frame longer than 125 bytes" do
      expect_close(1002, &.ping("a" * 126))
    end

    it "closes with 1002 on a fragmented control frame" do
      expect_close(1002, &.send("a".to_slice, Protocol::Opcode::PING, Protocol::Flags::None))
    end

    it "closes with 1002 on an unknown opcode" do
      with_echo_server do |socket, _|
        socket.write Bytes[0x83, 0x80, 0, 0, 0, 0]
        socket.flush
        first, payload = read_frame(socket)
        first.should eq(0x88)
        close_code(payload).should eq(1002)
      end
    end

    it "accepts a ping of 125 bytes inside a fragmented message" do
      with_echo_server do |socket, _|
        protocol = Protocol.new(socket, masked: true)
        protocol.send("one".to_slice, Protocol::Opcode::TEXT, Protocol::Flags::None)
        protocol.ping "a" * 125
        protocol.send("two".to_slice, Protocol::Opcode::CONTINUATION)
        read_frame(socket).should eq({0x8a_u8, ("a" * 125).to_slice})
        read_frame(socket).should eq({0x81_u8, "onetwo".to_slice})
      end
    end
  end

  describe "#stream" do
    [false, true].each do |compress|
      it "closes with 1011 when the block raises after a frame was sent (compress: #{compress})" do
        io = IO::Memory.new
        ws = HTTP::WebSocket2.new(io, sync_close: false, compress: compress)
        expect_raises(Exception, "boom") do
          ws.stream(frame_size: 100) do |stream|
            stream.write Random.new(1).random_bytes(100_000)
            raise "boom"
          end
        end

        ws.closed?.should be_true
        io.to_slice[-4..].should eq(Bytes[0x88, 0x02, 0x03, 0xf3])
      end

      it "stays open when the block raises before anything was sent (compress: #{compress})" do
        io = IO::Memory.new
        ws = HTTP::WebSocket2.new(io, sync_close: false, compress: compress)
        expect_raises(Exception, "boom") do
          ws.stream do |stream|
            stream << "a"
            raise "boom"
          end
        end

        ws.closed?.should be_false
        ws.send "next"
        io.to_slice.should eq(Bytes[0x81, 0x04] + "next".to_slice)
      end
    end

    it "writes a large slice in small frames" do
      io = IO::Memory.new
      Protocol.new(io).stream(frame_size: 8) { |stream| stream.write Bytes.new(2_000_000) }
      io.size.should eq(2_000_000 // 8 * 10 + 2)
    end

    it "rejects a frame size that isn't positive" do
      expect_raises(ArgumentError) { Protocol.new(IO::Memory.new).stream(frame_size: 0) { } }
    end

    it "keeps a limited number of compressors" do
      open_streams(40)
      Protocol.compressor_pool_size.should eq(16)

      # Pooled compressors still work.
      io = IO::Memory.new
      Protocol.new(io, compress: true, compress_threshold: 0).send "a" * 50
      io.rewind
      inflate(read_frame(io)[1]).should eq("a" * 50)
    end
  end

  it "closes with 1002 on RSV1 when compression wasn't negotiated" do
    with_echo_server do |socket, _|
      Protocol.new(socket, masked: true).send("hello".to_slice, Protocol::Opcode::TEXT, Protocol::Flags::FINAL | Protocol::Flags::RSV1)
      first, payload = read_frame(socket)
      first.should eq(0x88)
      close_code(payload).should eq(1002)
    end
  end
end
