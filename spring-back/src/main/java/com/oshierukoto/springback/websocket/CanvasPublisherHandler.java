package com.oshierukoto.springback.websocket;

import com.oshierukoto.springback.model.PublisherSession;
import com.oshierukoto.springback.service.FfmpegMuxerService;
import com.oshierukoto.springback.service.StreamRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.BinaryWebSocketHandler;

/**
 * Receives WebCodecs AV1 whiteboard chunks from the presenter, combines the
 * initial two frames, and remuxes each chunk into fragmented MP4 via FFmpeg.
 */
@Component
public class CanvasPublisherHandler extends BinaryWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(CanvasPublisherHandler.class);
    private static final String ATTR_FIRST_CHUNK = "canvasFirstChunk";
    private static final String ATTR_COUNTER = "canvasCounter";

    private final StreamRegistry streamRegistry;
    private final FfmpegMuxerService ffmpegMuxerService;

    public CanvasPublisherHandler(StreamRegistry streamRegistry, FfmpegMuxerService ffmpegMuxerService) {
        this.streamRegistry = streamRegistry;
        this.ffmpegMuxerService = ffmpegMuxerService;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        session.getAttributes().put(ATTR_COUNTER, 0);
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        log.info("Canvas publisher connected: {}", name);
    }

    @Override
    protected void handleBinaryMessage(WebSocketSession session, BinaryMessage message) {
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        PublisherSession publisher = streamRegistry.getPublisher(name);
        if (publisher == null || publisher.isClosed()) {
            return;
        }

        byte[] payload = WebSocketPayloads.toByteArray(message);
        if (payload.length == 0) {
            return;
        }

        int counter = (int) session.getAttributes().getOrDefault(ATTR_COUNTER, 0);
        if (counter == 0) {
            session.getAttributes().put(ATTR_FIRST_CHUNK, payload);
            session.getAttributes().put(ATTR_COUNTER, 1);
            return;
        }

        byte[] dataToMux = payload;
        if (counter == 1) {
            byte[] first = (byte[]) session.getAttributes().remove(ATTR_FIRST_CHUNK);
            if (first != null) {
                dataToMux = new byte[first.length + payload.length];
                System.arraycopy(first, 0, dataToMux, 0, first.length);
                System.arraycopy(payload, 0, dataToMux, first.length, payload.length);
            }
            session.getAttributes().put(ATTR_COUNTER, 2);
        }

        final byte[] rawChunk = dataToMux;
        final int chunkId = publisher.nextCanvasChunkId();
        log.info("Received canvas chunk {} for stream {} ({}B)", chunkId, name, rawChunk.length);
        publisher.submitCanvasTask(() -> {
            try {
                byte[] fmp4 = ffmpegMuxerService.muxAv1ToFragmentedMp4(name, chunkId, rawChunk);
                log.info("Muxed canvas chunk {} for stream {} ({}B fMP4)", chunkId, name, fmp4.length);
                publisher.enqueueCanvasChunk(chunkId, fmp4);
            } catch (Exception e) {
                log.error("Failed to mux canvas chunk {} for stream {}", chunkId, name, e);
            }
        });
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String name = (String) session.getAttributes().get(StreamHandshakeInterceptor.ATTR_STREAM_NAME);
        if (name != null) {
            log.info("Canvas publisher disconnected: {} ({})", name, status);
            PublisherSession publisher = streamRegistry.getPublisher(name);
            if (publisher != null && !publisher.isFacecamClaimed()) {
                streamRegistry.removePublisher(name);
            }
        }
    }
}
