# Modified copy of `http/web_socket.cr` from the Crystal standard library,
# Copyright Manas Technology Solutions, licensed under Apache-2.0 (see LICENSE
# and NOTICE.md). Changes: permessage-deflate, message size limit, stricter
# message validation, no client.

require "http/server"
require "http/web_socket"
require "gz/deflate"

# Server-side copy of `HTTP::WebSocket` with permessage-deflate (RFC 7692)
# support. Compression always runs with `server_no_context_takeover` and
# `client_no_context_takeover`, so every message is (de)compressed on its own.
#
# Use it through `HTTP::WebSocket2Handler`.
class HTTP::WebSocket2
  alias CloseCode = HTTP::WebSocket::CloseCode

  DEFAULT_COMPRESS_THRESHOLD =      1024
  DEFAULT_MAX_MESSAGE_SIZE   = 1_048_576

  getter? closed = false

  # Largest text or binary message accepted, in bytes. The limit applies to
  # the payload as received and, for compressed messages, also to the
  # decompressed size. A larger message closes the connection with
  # `CloseCode::MessageTooBig`.
  property max_message_size : Int32

  # :nodoc:
  def initialize(io : IO, sync_close = true, compress = false, compress_threshold = DEFAULT_COMPRESS_THRESHOLD, max_message_size = DEFAULT_MAX_MESSAGE_SIZE)
    initialize(Protocol.new(io, sync_close: sync_close, compress: compress, compress_threshold: compress_threshold), max_message_size)
  end

  # :nodoc:
  def initialize(@ws : Protocol, @max_message_size : Int32 = DEFAULT_MAX_MESSAGE_SIZE)
    @buffer = Bytes.new(4096)
    @current_message = IO::Memory.new
  end

  # Returns `true` if permessage-deflate was negotiated for this connection.
  def compress? : Bool
    @ws.compress?
  end

  # Called when a PING frame is received.
  def on_ping(&@on_ping : String ->)
  end

  # Called when a PONG frame is received.
  #
  # An unsolicited PONG frame should not be responded to.
  def on_pong(&@on_pong : String ->)
  end

  # Called when a text message is received.
  def on_message(&@on_message : String ->) : Proc(String, Nil)
  end

  # Called when a binary message is received.
  def on_binary(&@on_binary : Bytes ->) : Proc(Bytes, Nil)
  end

  # Called when the connection is closed by the other party, or by this side
  # because of invalid or too big incoming data. In the latter case the code is
  # the one sent to the other party.
  def on_close(&@on_close : CloseCode, String ->) : Proc(CloseCode, String, Nil)
  end

  protected def check_open
    raise_closed if closed?
  end

  protected def raise_closed
    raise IO::Error.new "Closed socket"
  end

  # Sends a message payload (message).
  def send(message) : Nil
    check_open
    @ws.send(message)
  end

  # Sends a PING frame. Received pings will call `#on_ping`.
  #
  # The receiving party must respond with a PONG.
  def ping(message = nil)
    check_open
    @ws.ping(message)
  end

  # Sends a PONG frame, which must be in response to a previously received PING frame from `#on_ping`.
  def pong(message = nil) : Nil
    check_open
    @ws.pong(message)
  end

  # Stream data as one message with automatically fragmentation handling
  # with respect to given `frame_size`.
  # When the io is closed, current data in the buffer is sent in a FIN frame.
  # The io is closed when the block returns.
  # If the block is left early (for example by an exception) after a part of
  # the message was sent, the message can't be completed anymore, so the
  # connection is closed with `CloseCode::InternalServerError`.
  #
  # The method accepts a block with an `io` argument.
  # The io object can call on `IO#write` method.
  # The `write` method accepts `Bytes` (`Slice(UInt8)`) and sends the data in chunks of *frame_size* bytes.
  # For further information, see the `HTTP::WebSocket2::Protocol::StreamIO` class.
  #
  # ```
  # # Open websocket connection
  # ws = HTTP::WebSocket2.new(io)
  #
  # # Open stream
  # ws.stream(false, frame_size: 4) do |io|
  #   io.write "foo".encode("UTF-8") # Nothing is sent, buffer not full
  #   io.write "bar".encode("UTF-8") # Will send a first frame with "foob"
  # end                              # io is closed, a FIN frame with "bar" is sent
  # ```
  def stream(binary = true, frame_size = 1024, &)
    check_open
    @ws.stream(binary: binary, frame_size: frame_size) do |io|
      yield io
    end
  ensure
    abort_connection if @ws.unfinished_message?
  end

  # Sends a close frame, and closes the connection.
  # The close frame may contain a body (message) that indicates the reason for closing.
  def close(code : CloseCode | Int? = nil, message = nil) : Nil
    return if closed?
    @closed = true
    @ws.close(code, message)
  end

  # Receives and returns a single WebSocket message as a `String` for text
  # messages, `Bytes` for binary messages, or raises `IO::Error` if the
  # `WebSocket` has been closed.
  #
  # ```
  # # Open websocket connection
  # ws = HTTP::WebSocket2.new(io)
  #
  # loop do
  #   case msg = ws.receive
  #   in String # text
  #     ws.send "response"
  #     puts msg
  #   in Bytes # binary
  #     ws.send "response".to_slice
  #   end
  # end
  # ```
  def receive : String | Bytes
    receive? || raise_closed
  end

  # Receives and returns a single WebSocket message as a `String` for text
  # messages, `Bytes` for binary messages, or `nil` if the `WebSocket` has been
  # closed.
  #
  # ```
  # # Open websocket connection
  # ws = HTTP::WebSocket2.new(io)
  #
  # loop do
  #   case msg = ws.receive?
  #   in String # text
  #     ws.send "response"
  #     puts msg
  #   in Bytes # binary
  #     ws.send "response".to_slice
  #   in Nil
  #     break
  #   end
  # end
  # ```
  def receive? : String | Bytes | Nil
    loop do
      begin
        info = @ws.receive(@buffer)
      rescue ex : Protocol::Error
        fail ex.code
        return nil
      rescue
        @on_close.try &.call(CloseCode::AbnormalClosure, "")
        @closed = true
        break
      end

      # `Protocol#receive` ensures that control frames are complete and that
      # the frames of a message aren't mixed with those of another one.
      case info.opcode
      in .ping?
        do_ping(String.new(@buffer[0, info.size]))
      in .pong?
        @on_pong.try &.call(String.new(@buffer[0, info.size]))
      in .text?
        return nil unless append_payload(info.size)
        if info.final
          return nil unless bytes = complete_message(info.compressed)
          message = String.new(bytes)
          unless message.valid_encoding?
            fail CloseCode::InvalidFramePayloadData
            return nil
          end
          @on_message.try &.call(message)
          return message
        end
      in .binary?
        return nil unless append_payload(info.size)
        if info.final
          return nil unless slice = complete_message(info.compressed)
          @on_binary.try &.call(slice)
          return slice
        end
      in .close?
        receive_close(@buffer[0, info.size])
        return nil
      in .continuation?
        # Never returned: continuation frames have the opcode of their message.
      end
    end
  end

  # Continuously receives messages and calls previously set callbacks until the websocket is closed.
  # Ping and pong messages are automatically handled.
  #
  # ```
  # # Open websocket connection
  # ws = HTTP::WebSocket2.new(io)
  #
  # # Set callback
  # ws.on_message do |msg|
  #   ws.send "response"
  # end
  #
  # # Start infinite loop
  # ws.run
  # ```
  def run : Nil
    loop do
      break unless receive?
    end
  end

  # Appended to a compressed message before inflating: the sync flush tail
  # the sender removed, followed by an empty final block to end the stream.
  private INFLATE_TAIL = Bytes[0x00, 0x00, 0xff, 0xff, 0x01, 0x00, 0x00, 0xff, 0xff]

  # Appends the received part of a data message to the current message.
  # Closes the connection and returns `false` if the message gets too big.
  private def append_payload(size : Int32) : Bool
    if @current_message.size + size > @max_message_size
      fail CloseCode::MessageTooBig
      return false
    end

    @current_message.write @buffer[0, size]
    true
  end

  # Returns the payload of the completed message and gets ready for the next
  # one. Closes the connection and returns `nil` if the payload can't be
  # decompressed or decompresses to more than `max_message_size`.
  private def complete_message(compressed : Bool) : Bytes?
    payload = compressed ? inflate_message : @current_message.to_slice.clone
    if payload.is_a?(CloseCode)
      fail payload
      return nil
    end

    @current_message.clear
    payload
  end

  private class Inflater
    MAX_POOL_SIZE = 16

    @@pool = [] of GZ::Deflate::Reader
    @@mutex = Mutex.new

    def self.open(data : Bytes, &)
      reader = @@mutex.synchronize { @@pool.pop? } || GZ::Deflate::Reader.new(Bytes.empty)
      reader.reset(data)
      begin
        yield reader
      ensure
        reader.reset(Bytes.empty)
        @@mutex.synchronize do
          @@pool << reader if @@pool.size < MAX_POOL_SIZE
        end
      end
    end
  end

  private def inflate_message : Bytes | CloseCode
    @current_message.write INFLATE_TAIL
    payload = IO::Memory.new
    Inflater.open(@current_message.to_slice) do |reader|
      chunk = uninitialized UInt8[4096]
      while (read = reader.read(chunk.to_slice)) > 0
        return CloseCode::MessageTooBig if payload.size + read > @max_message_size
        payload.write chunk.to_slice[0, read]
      end
    end
    payload.to_slice
  rescue GZ::Error | IO::Error
    CloseCode::InvalidFramePayloadData
  end

  private def receive_close(payload : Bytes) : Nil
    @current_message.clear
    return do_close(CloseCode::NoStatusReceived, "") if payload.size < 2

    code = IO::ByteFormat::NetworkEndian.decode(UInt16, payload).to_i
    # `CloseCode.new` raises on codes above 4999.
    return fail(CloseCode::ProtocolError) if code > 4999

    do_close(CloseCode.new(code), String.new(payload + 2))
  end

  # Closes the connection with *code* because of invalid incoming data.
  private def fail(code : CloseCode) : Nil
    @current_message.clear
    begin
      close code
    rescue IO::Error
      # The other party is already gone.
    end
    @on_close.try &.call(code, "")
  end

  # Closes the connection after an outgoing message was left unfinished.
  private def abort_connection : Nil
    close CloseCode::InternalServerError
  rescue IO::Error
    # The other party is already gone.
  end

  private def do_close(code, message)
    @on_close.try &.call(code, message)
    close
  end

  private def do_ping(message)
    @on_ping.try &.call(message)
    pong(message) unless closed?
  end
end

require "./web_socket2/*"
