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

With `compress_threshold`, messages smaller than that many bytes are sent uncompressed. The default is `0` (compress everything).

```crystal
handler = HTTP::WebSocket2Handler.new(compress_threshold: 1024) do |ws, ctx|
  # ...
end
```

`ws.stream` always compresses regardless of the threshold, since the message size isn't known upfront.

### Subprotocols

As with `HTTP::WebSocketHandler`, pass them as the first argument.

```crystal
handler = HTTP::WebSocket2Handler.new(["chat"], compress_threshold: 1024) do |ws, ctx|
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

Offers that include `server_max_window_bits` or unknown parameters are not accepted. If no offer is acceptable, the connection falls back to uncompressed. `client_max_window_bits`, which browsers send, is accepted.

## Details

- Each connection has one compressor for sending. It is created on the first compressed send and reset after every message, so its zlib state (about 270 KB) is kept for the lifetime of the connection.
- Uncompressed messages (without RSV1) are still accepted on a connection with compression enabled.
- The connection is closed with 1007 when received data can't be decompressed, and with 1002 on unexpected RSV bits.
- There is no client (no equivalent of `HTTP::WebSocket.new(uri)`).

## Development

```bash
crystal spec
```

## License

Apache-2.0 (based on `HTTP::WebSocket` from the Crystal standard library)
