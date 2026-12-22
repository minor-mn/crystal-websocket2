# Modified copy of `http/web_socket/protocol.cr` from the Crystal standard library,
# Copyright Manas Technology Solutions, licensed under Apache-2.0 (see LICENSE
# and NOTICE.md). Changes: permessage-deflate, stricter frame validation, no
# client.

require "base64"
require "compress/deflate"
require "random/secure"
{% if flag?(:without_openssl) %}
  require "crystal/digest/sha1"
{% else %}
  require "openssl/sha1"
{% end %}

# :nodoc:
class HTTP::WebSocket2::Protocol
  GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

  @[::Flags]
  enum Flags : UInt8
    FINAL = 0x80
    RSV1  = 0x40
    RSV2  = 0x20
    RSV3  = 0x10
  end

  enum Opcode : UInt8
    CONTINUATION = 0x0
    TEXT         = 0x1
    BINARY       = 0x2
    CLOSE        = 0x8
    PING         = 0x9
    PONG         = 0xA
  end

  MASK_BIT = 128_u8
  VERSION  = "13"

  # Control frames can't carry more payload than this (RFC 6455, section 5.5).
  MAX_CONTROL_PAYLOAD = 125

  # Raised by `#receive` when the peer violates the protocol. The connection
  # must be closed with *code*.
  class Error < Exception
    getter code : CloseCode

    def initialize(message, @code = CloseCode::ProtocolError)
      super(message)
    end
  end

  record PacketInfo,
    opcode : Opcode,
    size : Int32,
    final : Bool,
    # RSV1 of the first frame of the message this packet belongs to.
    compressed : Bool = false

  getter protocol : String?

  # Whether permessage-deflate (with no context takeover in both directions)
  # was negotiated.
  getter? compress : Bool

  # Messages smaller than this many bytes are sent uncompressed.
  # `#stream` always compresses, since the message size isn't known upfront.
  property compress_threshold : Int32

  # Whether part of a fragmented message was sent, but not its final frame.
  getter? unfinished_message = false

  def initialize(@io : IO, masked = false, @sync_close = true, @protocol : String? = nil, @compress : Bool = false, @compress_threshold : Int32 = DEFAULT_COMPRESS_THRESHOLD)
    @header = uninitialized UInt8[2]
    @mask = uninitialized UInt8[4]
    @mask_offset = 0
    @opcode = Opcode::CONTINUATION
    @remaining = 0_u64
    @compressed = false
    @receiving_fragments = false

    # If true, outgoing data is masked and incoming data is unmasked.
    @masked = !!masked
  end

  class StreamIO < IO
    getter? closed = false

    def initialize(@websocket : Protocol, binary, frame_size, @rsv1 : Bool = false)
      raise ArgumentError.new("frame_size must be positive") unless frame_size > 0
      @opcode = binary ? Opcode::BINARY : Opcode::TEXT
      @buffer = Bytes.new(frame_size)
      @pos = 0
    end

    def write(slice : Bytes) : Nil
      check_open

      until slice.empty?
        count = Math.min(@buffer.size - @pos, slice.size)
        (@buffer + @pos).copy_from(slice.to_unsafe, count)
        @pos += count
        slice += count

        send_frame(final: false) if @pos == @buffer.size
      end
    end

    def read(slice : Bytes) : NoReturn
      raise "This IO is write-only"
    end

    private def send_frame(final = false) : Nil
      flags = final ? Flags::FINAL : Flags::None
      flags |= Flags::RSV1 if @rsv1
      @websocket.send(@buffer[0...@pos], @opcode, flags: flags, flush: final)
      @rsv1 = false
      @opcode = Opcode::CONTINUATION
      @pos = 0
    end

    def close
      return if closed?
      @closed = true
      send_frame(final: true)
    end
  end

  # Forwards everything but the last 4 bytes written to it, so that the
  # `00 00 ff ff` tail of a sync flush can be dropped (RFC 7692, section 7.2.1).
  private class TailHoldIO < IO
    def initialize(@io : IO)
      @held = uninitialized UInt8[4]
      @held_size = 0
      @discard = false
    end

    def write(slice : Bytes) : Nil
      return if @discard || slice.empty?

      held = @held.to_slice
      if slice.size >= held.size
        # The new tail comes entirely from *slice*.
        @io.write(held[0, @held_size])
        @io.write(slice[0, slice.size - held.size])
        slice[slice.size - held.size, held.size].copy_to(held)
        @held_size = held.size
      else
        # Make room for *slice* by forwarding the oldest held bytes.
        overflow = @held_size + slice.size - held.size
        if overflow > 0
          @io.write(held[0, overflow])
          held[overflow, @held_size - overflow].move_to(held)
          @held_size -= overflow
        end
        slice.copy_to(held + @held_size)
        @held_size += slice.size
      end
    end

    def read(slice : Bytes) : NoReturn
      raise "This IO is write-only"
    end

    def discard : Nil
      @discard = true
    end
  end

  # Raw DEFLATE compressor writing to its output.
  #
  # Since no context is kept between messages, compressors aren't tied to a
  # connection: they are borrowed from a shared pool for the duration of one
  # message, then reset and returned.
  private class Deflater
    # Compressors kept for reuse. Any above this are freed when released.
    MAX_POOL_SIZE = 16

    @@pool = [] of Deflater
    @@mutex = Mutex.new

    @output : IO?

    # Borrows a compressor that writes to *output*.
    def self.checkout(output : IO) : Deflater
      deflater = @@mutex.synchronize { @@pool.pop? } || new
      deflater.output = output
      deflater
    end

    protected setter output

    # Drops the compression context and returns the compressor to the pool, or
    # frees it if the pool is full.
    def release : Nil
      @output = nil
      ret = LibZ.deflateReset(pointerof(@stream))
      raise Compress::Deflate::Error.new(ret, @stream) unless ret.ok?
      pooled = @@mutex.synchronize do
        @@pool << self if @@pool.size < MAX_POOL_SIZE
      end
      LibZ.deflateEnd(pointerof(@stream)) unless pooled
    end

    def initialize
      @buf = uninitialized UInt8[8192] # output buffer used by zlib
      @stream = LibZ::ZStream.new
      @stream.zalloc = LibZ::AllocFunc.new { |opaque, items, size| GC.malloc(items * size) }
      @stream.zfree = LibZ::FreeFunc.new { |opaque, address| GC.free(address) }
      ret = LibZ.deflateInit2(pointerof(@stream), Compress::Deflate::DEFAULT_COMPRESSION, LibZ::Z_DEFLATED,
        -LibZ::MAX_BITS, LibZ::DEF_MEM_LEVEL, Compress::Deflate::Strategy::DEFAULT.value,
        LibZ.zlibVersion, sizeof(LibZ::ZStream))
      raise Compress::Deflate::Error.new(ret, @stream) unless ret.ok?
    end

    def write(slice : Bytes) : Nil
      return if slice.empty?

      @stream.avail_in = slice.size
      @stream.next_in = slice
      consume_output LibZ::Flush::NO_FLUSH
    end

    # Ends the message: everything written so far is flushed to the output,
    # followed by the `00 00 ff ff` tail.
    def sync_flush : Nil
      @stream.avail_in = 0
      @stream.next_in = Pointer(UInt8).null
      consume_output LibZ::Flush::SYNC_FLUSH
    end

    private def consume_output(flush)
      loop do
        @stream.next_out = @buf.to_unsafe
        @stream.avail_out = @buf.size.to_u32
        LibZ.deflate(pointerof(@stream), flush) # no bad return value
        @output.try &.write(@buf.to_slice[0, @buf.size - @stream.avail_out])
        break if @stream.avail_out != 0
      end
    end
  end

  # The `IO` yielded by `#stream` on a compressed connection. It stops
  # accepting writes once the message is complete, as the compressor it wraps
  # goes back to the pool.
  private class DeflateStreamIO < IO
    def initialize(@deflater : Deflater)
      @closed = false
    end

    def write(slice : Bytes) : Nil
      raise IO::Error.new("Closed stream") if @closed
      @deflater.write(slice)
    end

    def read(slice : Bytes) : NoReturn
      raise "This IO is write-only"
    end

    def close : Nil
      @closed = true
    end
  end

  # Tail of a sync flush, removed from each compressed message.
  DEFLATE_TAIL = Bytes[0x00, 0x00, 0xff, 0xff]

  def send(data : String) : Nil
    send_message(data.to_slice, Opcode::TEXT)
  end

  def send(data : Bytes) : Nil
    send_message(data, Opcode::BINARY)
  end

  private def send_message(data : Bytes, opcode : Opcode) : Nil
    if @compress && data.size >= @compress_threshold
      send(deflate(data), opcode, Flags::FINAL | Flags::RSV1)
    else
      send(data, opcode)
    end
  end

  # Compresses one message with a fresh context (no context takeover).
  private def deflate(data : Bytes) : Bytes
    io = IO::Memory.new
    deflater = Deflater.checkout(io)
    begin
      deflater.write(data)
      deflater.sync_flush
      io.to_slice[0, io.size - DEFLATE_TAIL.size]
    ensure
      deflater.release
    end
  end

  def stream(binary = true, frame_size = 1024, &)
    stream_io = StreamIO.new(self, binary, frame_size, rsv1: @compress)
    if @compress
      tail = TailHoldIO.new(stream_io)
      deflater = Deflater.checkout(tail)
      deflate_io = DeflateStreamIO.new(deflater)
      begin
        yield deflate_io
        deflater.sync_flush
      ensure
        deflate_io.close
        tail.discard
        deflater.release
      end
    else
      yield stream_io
    end
    stream_io.close
  end

  def send(data : Bytes, opcode : Opcode, flags : Flags = Flags::FINAL, flush : Bool = true) : Nil
    @unfinished_message = !flags.final? if opcode.value < Opcode::CLOSE.value
    write_header(data.size, opcode, flags)
    write_payload(data)
    @io.flush if flush
  end

  # Reads (part of) a frame into *buffer*. Raises `Error` if the peer violates
  # the protocol. A control frame is always returned whole if *buffer* holds at
  # least `MAX_CONTROL_PAYLOAD` bytes.
  def receive(buffer : Bytes) : PacketInfo
    if @remaining == 0
      opcode = read_header
    else
      opcode = @opcode
    end

    read = read_payload(buffer)
    @remaining -= read
    PacketInfo.new(opcode, read.to_i, final? && @remaining == 0, @compressed && !control?)
  end

  private def write_header(size, opcode, flags)
    @io.write_byte(flags.value | opcode.value)

    mask = @masked ? MASK_BIT : 0_u8
    if size <= 125
      @io.write_byte(size.to_u8 | mask)
    elsif size <= UInt16::MAX
      @io.write_byte(126_u8 | mask)
      @io.write_bytes(size.to_u16, IO::ByteFormat::NetworkEndian)
    else
      @io.write_byte(127_u8 | mask)
      @io.write_bytes(size.to_u64, IO::ByteFormat::NetworkEndian)
    end
  end

  private def write_payload(data)
    return @io.write(data) unless @masked

    mask_array = uninitialized UInt8[4]
    Random::Secure.random_bytes(mask_array.to_slice)
    @io.write mask_array.to_slice

    write_masked_data(data, mask_array)
  end

  private def write_masked_data(data, mask_array)
    # We are going to write the data, masked, into a temporary buffer.
    masked_data = uninitialized UInt8[IO::DEFAULT_BUFFER_SIZE]

    # We'll do it by chunks of at most IO::DEFAULT_BUFFER_SIZE
    remaining_data = data
    until remaining_data.empty?
      # How much data can we write?
      # Either IO::DEFAULT_BUFFER_SIZE or whatever remains.
      chunk_size = Math.min(remaining_data.size, IO::DEFAULT_BUFFER_SIZE)

      # Mask the data
      chunk = remaining_data[0, chunk_size]
      chunk.each_with_index do |byte, index|
        mask = mask_array[index & 0b11] # x & 0b11 == x % 4
        masked_data[index] = byte ^ mask
      end

      # Write the masked data
      @io.write(masked_data.to_slice[0, chunk_size])

      # Discard the written data
      remaining_data = remaining_data[chunk_size..]
    end
  end

  private def read_header
    # First byte: FIN (1 bit), RSV1,2,3 (3 bits), Opcode (4 bits)
    # Second byte: MASK (1 bit), Payload Length (7 bits)
    @io.read_fully(@header.to_slice)

    opcode = read_opcode
    read_rsv
    size = read_size
    check_control_frame(size) if control?
    @remaining = size

    header_masked = (@header[1] & 0x80_u8) != 0_u8

    if @masked
      if header_masked
        raise Error.new("Protocol error: expected unmasked frame")
      end
    else
      if !header_masked
        raise Error.new("Protocol error: expected masked frame")
      end

      @io.read_fully(@mask.to_slice)
      @mask_offset = 0
    end

    opcode
  end

  private def read_opcode
    raw_opcode = @header[0] & 0x0f_u8

    parsed_opcode = Opcode.from_value?(raw_opcode)
    unless parsed_opcode
      raise Error.new("Invalid packet opcode: #{raw_opcode}")
    end

    return parsed_opcode if control?

    if parsed_opcode.continuation?
      raise Error.new("Protocol error: unexpected continuation frame") unless @receiving_fragments
    else
      raise Error.new("Protocol error: expected continuation frame") if @receiving_fragments
      @opcode = parsed_opcode
    end
    @receiving_fragments = !final?
    @opcode
  end

  private def check_control_frame(size)
    raise Error.new("Protocol error: fragmented control frame") unless final?
    raise Error.new("Protocol error: control frame too long") if size > MAX_CONTROL_PAYLOAD
  end

  # RSV1 marks a compressed message and is only valid on the first frame of
  # a data message when permessage-deflate was negotiated.
  private def read_rsv
    rsv = @header[0] & 0x70_u8
    first_data_frame = !control? && (@header[0] & 0x0f_u8) != Opcode::CONTINUATION.value

    if first_data_frame && @compress
      @compressed = rsv == Flags::RSV1.value
      return if rsv == 0 || @compressed
    else
      @compressed = false if first_data_frame
      return if rsv == 0
    end

    raise Error.new("Protocol error: unexpected RSV bits")
  end

  private def read_size
    size = (@header[1] & 0x7f_u8).to_u64
    case size
    when 126
      size = 0_u64
      2.times { size <<= 8; size += @io.read_byte.not_nil! }
    when 127
      size = 0_u64
      8.times { size <<= 8; size += @io.read_byte.not_nil! }
    else
      # not a special case
    end
    size
  end

  private def read_payload(buffer)
    count = Math.min(@remaining, buffer.size)
    @io.read_fully(buffer[0, count])
    unless @masked
      count.times do |i|
        buffer[i] ^= @mask[@mask_offset & 0b11] # x & 0b11 == x % 4
        @mask_offset += 1
      end
    end
    count
  end

  private def control?
    (@header[0] & 0x08_u8) != 0_u8
  end

  private def final?
    (@header[0] & 0x80_u8) != 0_u8
  end

  def ping(message = nil)
    if message
      send(message.to_slice, Opcode::PING)
    else
      send(Bytes.empty, Opcode::PING)
    end
  end

  def pong(message = nil) : Nil
    if message
      send(message.to_slice, Opcode::PONG)
    else
      send(Bytes.empty, Opcode::PONG)
    end
  end

  def close(code : CloseCode? = nil, message = nil) : Nil
    return if @io.closed?

    if message
      message = message.to_slice
      code ||= CloseCode::NormalClosure

      payload = Bytes.new(2 + message.size)
      IO::ByteFormat::NetworkEndian.encode(code.to_u16, payload)
      message.copy_to(payload + 2)
    else
      if code
        payload = Bytes.new(2)
        IO::ByteFormat::NetworkEndian.encode(code.to_u16, payload)
      else
        payload = Bytes.empty
      end
    end

    send(payload, Opcode::CLOSE)

    @io.close if @sync_close
  end

  def close(code : Int, message : String? = nil) : Nil
    close(CloseCode.new(code), message)
  end

  def self.key_challenge(key : String) : String
    {% if flag?(:without_openssl) %}
      ::Crystal::Digest::SHA1.base64digest(key + GUID)
    {% else %}
      Base64.strict_encode(OpenSSL::SHA1.hash(key + GUID))
    {% end %}
  end
end
