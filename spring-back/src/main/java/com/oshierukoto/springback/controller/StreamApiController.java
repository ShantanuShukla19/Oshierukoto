package com.oshierukoto.springback.controller;

import com.oshierukoto.springback.service.StreamRegistry;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * REST endpoints consumed by the React frontend before opening WebSocket streams.
 */
@RestController
@CrossOrigin(origins = "*")
public class StreamApiController {

    private final StreamRegistry streamRegistry;

    public StreamApiController(StreamRegistry streamRegistry) {
        this.streamRegistry = streamRegistry;
    }

    @GetMapping("/ping")
    public Map<String, String> ping() {
        return Map.of("message", "pong");
    }

    @GetMapping("/api/checkpub/{name}")
    public Map<String, String> checkPublisherAvailable(@PathVariable String name) {
        String available = streamRegistry.exists(name) ? "no" : "yes";
        return Map.of("available", available);
    }

    @GetMapping("/api/pubexists/{name}")
    public Map<String, String> publisherExists(@PathVariable String name) {
        String exists = streamRegistry.exists(name) ? "yes" : "no";
        return Map.of("exists", exists);
    }
}
