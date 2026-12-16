package com.oshierukoto.springback.service;

import com.oshierukoto.springback.model.PublisherSession;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory registry of active live stream publishers keyed by stream ID.
 */
@Service
public class StreamRegistry {

    private final ConcurrentHashMap<String, PublisherSession> publishers = new ConcurrentHashMap<>();

    public Optional<PublisherSession> claimFacecam(String name) {
        PublisherSession session = publishers.computeIfAbsent(name, PublisherSession::new);
        return session.claimFacecam() ? Optional.of(session) : Optional.empty();
    }

    public Optional<PublisherSession> claimCanvas(String name) {
        PublisherSession session = publishers.computeIfAbsent(name, PublisherSession::new);
        return session.claimCanvas() ? Optional.of(session) : Optional.empty();
    }

    public PublisherSession getPublisher(String name) {
        return publishers.get(name);
    }

    public boolean exists(String name) {
        return publishers.containsKey(name);
    }

    public void removePublisher(String name) {
        PublisherSession removed = publishers.remove(name);
        if (removed != null) {
            removed.close();
        }
    }
}
