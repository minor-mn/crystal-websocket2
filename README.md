# websocket2

Crystal 標準の `HTTP::WebSocket` に permessage-deflate([RFC 7692](https://www.rfc-editor.org/rfc/rfc7692))を追加した、サーバー側専用の `HTTP::WebSocket2` です。

圧縮は常に `server_no_context_takeover` と `client_no_context_takeover` で動作し、メッセージごとに独立して圧縮・展開します。

## インストール

`shard.yml` に追加して `shards install` を実行します。

```yaml
dependencies:
  websocket2:
    github: <owner>/crystal-websocket2
```

## 使い方

`HTTP::WebSocketHandler` の代わりに `HTTP::WebSocket2Handler` を使います。ブロックに渡る `HTTP::WebSocket2` の API は `HTTP::WebSocket` と同じです。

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

圧縮と展開は自動で行われるので、コールバックや `send` で扱うのは常に非圧縮のデータです。

### 圧縮の閾値

`compress_threshold` を指定すると、そのバイト数未満のメッセージは非圧縮で送信します。デフォルトは `0`(すべて圧縮)です。

```crystal
handler = HTTP::WebSocket2Handler.new(compress_threshold: 1024) do |ws, ctx|
  # ...
end
```

`ws.stream` は事前にサイズが分からないため、閾値に関係なく常に圧縮します。

### サブプロトコル

`HTTP::WebSocketHandler` と同じく、第1引数で指定します。

```crystal
handler = HTTP::WebSocket2Handler.new(["chat"], compress_threshold: 1024) do |ws, ctx|
  # ...
end
```

### 圧縮が有効かどうかの確認

```crystal
handler = HTTP::WebSocket2Handler.new do |ws, ctx|
  puts ws.compress? # permessage-deflate が成立していれば true
end
```

## 拡張の交渉

| クライアントのオファー | サーバーの応答 |
| --- | --- |
| `permessage-deflate` を含む | `Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover` |
| それ以外 | 拡張ヘッダを返さず、非圧縮の WebSocket として動作 |

`server_max_window_bits` や未知のパラメータを含むオファーは受け入れません。受け入れられるオファーが一つもなければ非圧縮にフォールバックします。ブラウザが送る `client_max_window_bits` は受け入れます。

## 動作の詳細

- 送信用の圧縮器は接続ごとに1つ、最初の圧縮送信時に作られ、メッセージごとにリセットして使い回します。zlib の状態(約270KB)を接続が生きている間保持します。
- 圧縮が有効な接続でも、非圧縮のメッセージ(RSV1 なし)は受信できます。
- 展開できないデータを受信すると 1007 で、不正な RSV ビットを受信すると 1002 で接続を閉じます。
- クライアント機能(`HTTP::WebSocket.new(uri)` 相当)はありません。

## 開発

```bash
crystal spec
```

## ライセンス

Apache-2.0(Crystal 標準ライブラリの `HTTP::WebSocket` を元にしています)
