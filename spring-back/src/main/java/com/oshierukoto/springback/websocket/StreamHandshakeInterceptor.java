package com.oshierukoto.springback.websocket;

import com.oshierukoto.springback.service.StreamRegistry;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Validates stream existence/availability during the HTTP upgrade handshake so
 * invalid publisher/receiver connections fail cleanly with 400 Bad Request.
 * Both facecam and canvas publisher sockets claim their slot atomically so
 * concurrent browser WebSocket upgrades never race.
 */
@Component
public class StreamHandshakeInterceptor implements HandshakeInterceptor {

    public static final String ATTR_STREAM_NAME = "streamName";

    private final StreamRegistry streamRegistry;

    public StreamHandshakeInterceptor(StreamRegistry streamRegistry) {
        this.streamRegistry = streamRegistry;
    }

    @Override
    public boolean beforeHandshake(
            ServerHttpRequest request,
            ServerHttpResponse response,
            WebSocketHandler wsHandler,
            Map<String, Object> attributes
    ) {
        String path = request.getURI().getPath();
        String[] parts = path.split("/");
        // Expected paths:
        // /publisher/{name}         -> ["", "publisher", "{name}"]
        // /publisher/{name}/canvas  -> ["", "publisher", "{name}", "canvas"]
        // /receiver/{name}          -> ["", "receiver", "{name}"]
        if (parts.length < 3) {
            response.setStatusCode(HttpStatus.BAD_REQUEST);
            return false;
        }

        String role = parts[1];
        String name = URLDecoder.decode(parts[2], StandardCharsets.UTF_8);
        if (name.isBlank()) {
            response.setStatusCode(HttpStatus.BAD_REQUEST);
            return false;
        }

        if ("publisher".equals(role) && parts.length == 3) {
            if (streamRegistry.claimFacecam(name).isEmpty()) {
                response.setStatusCode(HttpStatus.BAD_REQUEST);
                return false;
            }
            attributes.put(ATTR_STREAM_NAME, name);
            return true;
        }

        if ("publisher".equals(role) && parts.length == 4 && "canvas".equals(parts[3])) {
            if (streamRegistry.claimCanvas(name).isEmpty()) {
                response.setStatusCode(HttpStatus.BAD_REQUEST);
                return false;
            }
            attributes.put(ATTR_STREAM_NAME, name);
            return true;
        }

        if ("receiver".equals(role) && parts.length == 3) {
            if (streamRegistry.getPublisher(name) == null) {
                response.setStatusCode(HttpStatus.BAD_REQUEST);
                return false;
            }
            attributes.put(ATTR_STREAM_NAME, name);
            return true;
        }

        response.setStatusCode(HttpStatus.BAD_REQUEST);
        return false;
    }

    @Override
    public void afterHandshake(
            ServerHttpRequest request,
            ServerHttpResponse response,
            WebSocketHandler wsHandler,
            Exception exception
    ) {
        if (exception != null) {
            String[] parts = request.getURI().getPath().split("/");
            if (parts.length >= 3 && "publisher".equals(parts[1])) {
                streamRegistry.removePublisher(URLDecoder.decode(parts[2], StandardCharsets.UTF_8));
            }
        }
    }
}
