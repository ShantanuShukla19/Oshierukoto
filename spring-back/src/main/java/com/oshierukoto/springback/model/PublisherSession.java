package com.oshierukoto.springback.model;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Holds state for a single live stream: initialization header, paired facecam/canvas
 * queues, a sequential FFmpeg executor, and active viewer WebSocket subscribers.
 */
public class PublisherSession {

    private static final Logger log = LoggerFactory.getLogger(PublisherSession.class);

    public record MediaPacket(int id, byte[] data) {}

    private static final class Subscriber {
        final WebSocketSession session;
        final Object sendLock = new Object();

        Subscriber(WebSocketSession session) {
            this.session = session;
        }
    }

    private final String name;
    private final Deque<MediaPacket> facecamQueue = new ArrayDeque<>();
    private final Deque<MediaPacket> canvasQueue = new ArrayDeque<>();
    private final AtomicInteger facecamIdSeq = new AtomicInteger(0);
    private final AtomicInteger canvasIdSeq = new AtomicInteger(0);
    private final List<Subscriber> subscribers = new CopyOnWriteArrayList<>();
    private final ExecutorService canvasExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "canvas-mux-" + hashCode());
        t.setDaemon(true);
        return t;
    });
    private final Object queueLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean facecamClaimed = new AtomicBoolean(false);
    private final AtomicBoolean canvasClaimed = new AtomicBoolean(false);

    private volatile byte[] facecamInitSegment;

    public PublisherSession(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }

    public boolean isClosed() {
        return closed.get();
    }

    public boolean claimFacecam() {
        return facecamClaimed.compareAndSet(false, true);
    }

    public boolean claimCanvas() {
        return canvasClaimed.compareAndSet(false, true);
    }

    public boolean isFacecamClaimed() {
        return facecamClaimed.get();
    }

    public boolean hasFacecamInitSegment() {
        return facecamInitSegment != null;
    }

    public void setFacecamInitSegment(byte[] initSegment) {
        this.facecamInitSegment = initSegment;
    }

    public void enqueueFacecamChunk(byte[] chunk) {
        byte[] init = this.facecamInitSegment;
        if (init == null || closed.get()) {
            return;
        }
        byte[] combined = new byte[init.length + chunk.length];
        System.arraycopy(init, 0, combined, 0, init.length);
        System.arraycopy(chunk, 0, combined, init.length, chunk.length);

        synchronized (queueLock) {
            int id = facecamIdSeq.incrementAndGet();
            facecamQueue.addLast(new MediaPacket(id, combined));
            dispatchMatchingPairsLocked();
        }
    }

    public void submitCanvasTask(Runnable task) {
        if (!closed.get()) {
            canvasExecutor.submit(task);
        }
    }

    public int nextCanvasChunkId() {
        return canvasIdSeq.incrementAndGet();
    }

    public void enqueueCanvasChunk(int id, byte[] fmp4Bytes) {
        if (closed.get() || fmp4Bytes == null || fmp4Bytes.length == 0) {
            return;
        }
        synchronized (queueLock) {
            canvasQueue.addLast(new MediaPacket(id, fmp4Bytes));
            dispatchMatchingPairsLocked();
        }
    }

    public void addSubscriber(WebSocketSession session) {
        subscribers.add(new Subscriber(session));
    }

    public void removeSubscriber(WebSocketSession session) {
        subscribers.removeIf(sub -> sub.session.getId().equals(session.getId()));
    }

    private void dispatchMatchingPairsLocked() {
        while (!facecamQueue.isEmpty() && !canvasQueue.isEmpty()) {
            MediaPacket facecam = facecamQueue.peekFirst();
            MediaPacket canvas = canvasQueue.peekFirst();
            if (facecam.id() < canvas.id()) {
                log.warn("Dropping unmatched facecam packet {} (canvas is at {})", facecam.id(), canvas.id());
                facecamQueue.pollFirst();
                continue;
            }
            if (canvas.id() < facecam.id()) {
                log.warn("Dropping unmatched canvas packet {} (facecam is at {})", canvas.id(), facecam.id());
                canvasQueue.pollFirst();
                continue;
            }
            facecamQueue.pollFirst();
            canvasQueue.pollFirst();
            log.info("Dispatching paired chunk {} for stream {} (facecam={}B, canvas={}B, subscribers={})",
                    facecam.id(), name, facecam.data().length, canvas.data().length, subscribers.size());
            broadcastPair(facecam.data(), canvas.data());
        }
    }

    private void broadcastPair(byte[] facecamBytes, byte[] canvasBytes) {
        BinaryMessage facecamMsg = new BinaryMessage(facecamBytes);
        BinaryMessage canvasMsg = new BinaryMessage(canvasBytes);

        for (Subscriber sub : subscribers) {
            if (!sub.session.isOpen()) {
                subscribers.remove(sub);
                continue;
            }
            synchronized (sub.sendLock) {
                try {
                    // Always send [facecam, canvas] back-to-back so mse.js parity stays aligned.
                    sub.session.sendMessage(facecamMsg);
                    sub.session.sendMessage(canvasMsg);
                } catch (IOException | IllegalStateException e) {
                    log.debug("Removing disconnected subscriber {} from stream {}", sub.session.getId(), name);
                    subscribers.remove(sub);
                }
            }
        }
    }

    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        canvasExecutor.shutdownNow();
        for (Subscriber sub : subscribers) {
            try {
                if (sub.session.isOpen()) {
                    sub.session.close(CloseStatus.GOING_AWAY);
                }
            } catch (IOException ignored) {
            }
        }
        subscribers.clear();
        synchronized (queueLock) {
            facecamQueue.clear();
            canvasQueue.clear();
        }
    }
}
