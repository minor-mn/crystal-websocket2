# Modified copy of `http/server/handlers/websocket_handler.cr` from the Crystal standard library,
# Copyright Manas Technology Solutions, licensed under Apache-2.0 (see LICENSE
# and NOTICE.md). Changes: permessage-deflate negotiation.

require "../web_socket2"

# A handler which adds websocket functionality to an `HTTP::Server`, like
# `HTTP::WebSocketHandler`, and enables permessage-deflate when the client
# offers it.
#
# ```
# ws_handler = HTTP::WebSocket2Handler.new do |ws, ctx|
#   ws.on_message { |msg| ws.send msg }
# end
# server = HTTP::Server.new [ws_handler]
# ```
class HTTP::WebSocket2Handler
  include HTTP::Handler

  # The only response ever sent for an accepted permessage-deflate offer.
  EXTENSIONS = "permessage-deflate; server_no_context_takeover; client_no_context_takeover"

  # Messages smaller than *compress_threshold* bytes are sent uncompressed
  # even when permessage-deflate was negotiated.
  #
  # Received messages larger than *max_message_size* bytes, before or after
  # decompression, close the connection with `CloseCode::MessageTooBig`.
  def initialize(@subprotocols : Array(String)? = nil, @compress_threshold : Int32 = WebSocket2::DEFAULT_COMPRESS_THRESHOLD,
                 @max_message_size : Int32 = WebSocket2::DEFAULT_MAX_MESSAGE_SIZE, &@proc : WebSocket2, Server::Context ->)
  end

  def call(context) : Nil
    unless websocket_upgrade_request? context.request
      return call_next context
    end

    response = context.response

    unless context.request.method == "GET"
      response.respond_with_status(:bad_request)
      return
    end

    unless context.request.version == "HTTP/1.1"
      response.respond_with_status(:bad_request)
      return
    end

    unless context.request.headers.has_key?("Host")
      response.respond_with_status(:bad_request)
      return
    end

    version = context.request.headers["Sec-WebSocket-Version"]?
    unless version == WebSocket2::Protocol::VERSION
      response.status = :upgrade_required
      response.headers["Sec-WebSocket-Version"] = WebSocket2::Protocol::VERSION
      return
    end

    key = context.request.headers["Sec-WebSocket-Key"]?

    unless key
      response.respond_with_status(:bad_request)
      return
    end

    accept_code = WebSocket2::Protocol.key_challenge(key)

    response.status = :switching_protocols
    response.headers["Upgrade"] = "websocket"
    response.headers["Connection"] = "Upgrade"
    response.headers["Sec-WebSocket-Accept"] = accept_code
    if protocol = sec_websocket_protocol(context.request)
      response.headers["Sec-WebSocket-Protocol"] = protocol
    end
    compress = permessage_deflate?(context.request)
    response.headers["Sec-WebSocket-Extensions"] = EXTENSIONS if compress
    response.upgrade do |io|
      ws_session = WebSocket2.new(io, sync_close: false, compress: compress, compress_threshold: @compress_threshold, max_message_size: @max_message_size)
      @proc.call(ws_session, context)
      ws_session.run
    end
  end

  private def websocket_upgrade_request?(request)
    return false unless upgrade = request.headers["Upgrade"]?
    return false unless upgrade.compare("websocket", case_insensitive: true) == 0

    request.headers.includes_word?("Connection", "Upgrade")
  end

  # Returns `true` if any offer in `Sec-WebSocket-Extensions` is a
  # permessage-deflate offer that `EXTENSIONS` satisfies.
  private def permessage_deflate?(request) : Bool
    return false unless values = request.headers.get?("Sec-WebSocket-Extensions")

    values.any? do |value|
      value.split(',').any? do |offer|
        params = offer.split(';').map(&.strip.downcase).reject(&.empty?)
        params.shift? == "permessage-deflate" &&
          acceptable_params?(params)
      end
    end
  end

  # Returns `true` if all offer parameters are valid, unique and compatible
  # with `EXTENSIONS`.
  private def acceptable_params?(params : Array(String)) : Bool
    names = params.map do |param|
      name, separator, value = param.partition('=')
      name = name.strip
      value = separator.empty? ? nil : value.strip

      case name
      when "server_no_context_takeover", "client_no_context_takeover"
        return false if value
      when "client_max_window_bits"
        # The value is optional and may be a quoted string.
        return false if value && !value.matches?(/\A(?:(?:[89]|1[0-5])|"(?:[89]|1[0-5])")\z/)
      else
        return false
      end
      name
    end
    names.uniq.size == names.size
  end

  private def sec_websocket_protocol(request)
    return unless requested_protocols = request.headers["Sec-WebSocket-Protocol"]?
    return unless supported_protocols = @subprotocols

    requested_protocols.split(',') do |protocol|
      protocol = protocol.strip
      if supported_protocols.includes? protocol
        return protocol
      end
    end
  end
end
