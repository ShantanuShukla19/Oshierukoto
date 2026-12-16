package com.oshierukoto.springback.websocket;

import com.oshierukoto.springback.model.PublisherSession;
import com.oshierukoto.springback.service.StreamRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.BinaryWebSocketHandler;

/**
 * Registers viewer WebSocket sessions on a live PublisherSession and cleans them
 * up on disconnect.
 */
@Component
public class ReceiverWebSocketHandler extends BinaryWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(ReceiverWebSocketHandler.class);

    private final StreamRegistry streamRegistry;

    public ReceiverWebSocketHandler(StreamRegistry streamRegistry) {
        this.streamRegistry = streamRegistry;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        PublisherSession publisher = streamRegistry.getPublisher(name);
        if (publisher != null) {
            publisher.addSubscriber(session);
            log.info("Viewer {} subscribed to stream {}", session.getId(), name);
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        PublisherSession publisher = streamRegistry.getPublisher(name);
        if (publisher != null) {
            publisher.removeSubscriber(session);
            log.info("Viewer {} unsubscribed from stream {}", session.getId(), name);
        }
    }
}
