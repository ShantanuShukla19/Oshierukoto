package com.oshierukoto.springback.websocket;

import com.oshierukoto.springback.model.PublisherSession;
import com.oshierukoto.springback.service.StreamRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.BinaryWebSocketHandler;

/**
 * Receives MediaRecorder AVC1+AAC binary chunks from the presenter's facecam.
 * The first non-empty packet is preserved as the MP4 initialization segment and
 * prepended to every subsequent chunk.
 */
@Component
public class FacecamPublisherHandler extends BinaryWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(FacecamPublisherHandler.class);

    private final StreamRegistry streamRegistry;

    public FacecamPublisherHandler(StreamRegistry streamRegistry) {
        this.streamRegistry = streamRegistry;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        log.info("Facecam publisher connected: {}", name);
    }

    @Override
    protected void handleBinaryMessage(WebSocketSession session, BinaryMessage message) {
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        PublisherSession publisher = streamRegistry.getPublisher(name);
        if (publisher == null) {
            return;
        }

        byte[] payload = WebSocketPayloads.toByteArray(message);
        if (payload.length == 0) {
            return;
        }

        if (!publisher.hasFacecamInitSegment()) {
            log.info("Stored facecam init segment for stream {} ({}B)", name, payload.length);
            publisher.setFacecamInitSegment(payload);
            return;
        }

        log.info("Received facecam chunk for stream {} ({}B)", name, payload.length);
        publisher.enqueueFacecamChunk(payload);
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        if (name != null) {
            log.info("Facecam publisher disconnected: {} ({})", name, status);
            streamRegistry.removePublisher(name);
        }
    }
}
