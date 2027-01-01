# websocket2

`HTTP::WebSocket2` is a server-side copy of Crystal's standard `HTTP::WebSocket` with permessage-deflate ([RFC 7692](https://www.rfc-editor.org/rfc/rfc7692)) support.

Compression always runs with `server_no_context_takeover` and `client_no_context_takeover`, so every message is compressed and decompressed on its own.

## Installation

Add the dependency to your `shard.yml` and run `shards install`.

```yaml
dependencies:
  websocket2:
    github: minor-mn/crystal-websocket2
```

## Usage

Use `HTTP::WebSocket2Handler` in place of `HTTP::WebSocketHandler`. The `HTTP::WebSocket2` yielded to the block has the same API as `HTTP::WebSocket`.

```crystal
require "websocket2"

handler = HTTP::WebSocket2Handler.new do |ws, ctx|
  ws.on_message do |message|
    ws.send "echo: #{message}"
  end

  ws.on_binary do |bytes|
    ws.send bytes
  end

  ws.on_close do |code, message|
    puts "closed: #{code}"
  end
end

server = HTTP::Server.new([handler])
server.bind_tcp("127.0.0.1", 8080)
server.listen
```

Compression and decompression are transparent: callbacks and `send` always deal with uncompressed data.

### Compression threshold

Messages smaller than `compress_threshold` bytes are sent uncompressed. The default is `1024`; pass `0` to compress everything.

```crystal
handler = HTTP::WebSocket2Handler.new(compress_threshold: 4096) do |ws, ctx|
  # ...
end
```

`ws.stream` always compresses regardless of the threshold, since the message size isn't known upfront.

If the block given to `ws.stream` is left early (for example by an exception) after part of the message was sent, the connection is closed with 1011, since the message can't be completed anymore.

### Maximum message size

Received text and binary messages are limited to `max_message_size` bytes (default `1_048_576`, 1 MiB). The limit applies to the payload as received and, for compressed messages, also to the decompressed size, so a small compressed message can't expand into an arbitrarily large one. A larger message closes the connection with 1009 (message too big).

```crystal
handler = HTTP::WebSocket2Handler.new(max_message_size: 16 * 1024 * 1024) do |ws, ctx|
  # ...
end
```

### Subprotocols

As with `HTTP::WebSocketHandler`, pass them as the first argument.

```crystal
handler = HTTP::WebSocket2Handler.new(["chat"], compress_threshold: 4096) do |ws, ctx|
  # ...
end
```

### Checking whether compression is enabled

```crystal
handler = HTTP::WebSocket2Handler.new do |ws, ctx|
  puts ws.compress? # true if permessage-deflate was negotiated
end
```

## Extension negotiation

| Client offer | Server response |
| --- | --- |
| Includes `permessage-deflate` | `Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover` |
| Anything else | No extension header; the connection runs as a plain, uncompressed WebSocket |

Offers that include `server_max_window_bits`, unknown or duplicate parameters, or invalid parameter values are not accepted. If no offer is acceptable, the connection falls back to uncompressed. `client_max_window_bits`, which browsers send, is accepted.

## Details

- Compressors for sending are not tied to a connection. They are borrowed from a shared pool for one message, then reset and returned, so the deflate state (about 270 KB each) is only needed for messages being compressed at the same time, not per connection. The pool keeps at most 16 idle compressors.
- Uncompressed messages (without RSV1) are still accepted on a connection with compression enabled.
- The connection is closed with 1007 when received data can't be decompressed or a text message isn't valid UTF-8, and with 1002 on protocol violations: unexpected RSV bits, unknown opcodes, frames of different messages mixed together, fragmented control frames or ones longer than 125 bytes, wrong masking, and close codes above 4999.
- When the server closes the connection because of such data or a too big message, `on_close` is called with the code that was sent.
- There is no client (no equivalent of `HTTP::WebSocket.new(uri)`).

## Development

```bash
crystal spec
```

## License

Apache-2.0, see [LICENSE](LICENSE). Based on `HTTP::WebSocket` from the Crystal standard library, see [NOTICE.md](NOTICE.md).
