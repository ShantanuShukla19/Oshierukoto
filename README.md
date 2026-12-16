# Oshierukoto

**Oshierukoto** is a lightweight browser-based live streaming app designed for real-time live sessions. It allows a presenter to stream both a **facecam** and a **whiteboard** feed to multiple viewers using an efficient architecture powered by **WebSockets** and **Spring Boot**.

## Features

- **Dual-stream architecture**: Facecam and whiteboard are streamed in parallel.
- **Low-latency binary protocol**: Efficient media delivery using binary WebSocket payloads.
- **Chunked streaming**: Media is encoded in 3.5-second chunks, keeping latency low and memory usage bounded.
- **Whiteboard capture via WebCodecs + FFmpeg**: Whiteboard drawing activity is captured at 20 FPS on an `OffscreenCanvas`, encoded as AV1, and remuxed into fragmented MP4 (`fMP4`) for synchronized playback via MSE.
- **In-memory session registry**: Manages active publishers and broadcasts paired facecam/whiteboard chunks to viewers without external caches.

## Architecture Overview

### Streaming Model

- **Facecam encoding**: Browser-side `MediaRecorder` generates AVC1 + AAC MP4 chunks (`avc1.42E01E, mp4a.40.2`) every 3.5 seconds.
- **Whiteboard encoding**: `OffscreenCanvas` (`draw.js`) captures 20 FPS `VideoFrame`s encoded into AV1 (`av01.0.05M.08`) via WebCodecs `VideoEncoder`.
- **Backend handling (`spring-back/`)**: Spring Boot (`spring-boot-starter-web` + `spring-boot-starter-websocket`) receives both binary streams, remuxes canvas chunks sequentially with `ffmpeg`, and broadcasts paired `[facecam, canvas]` messages to all subscribed viewer WebSockets.
- **Viewer playback**: Browser-side MSE worker (`mse.js`) feeds the paired chunks into two `MediaSource` `SourceBuffer`s attached to `<video>` elements.

### Frontend Stack

- **Framework**: React + Vite + React Router + Zustand
- **Rendering**: HTML5 `<video>`, `<canvas>`, and `OffscreenCanvas`
- **Control**: Browser Web APIs (`MediaRecorder`, `VideoEncoder`, `WebSocket`, `MediaSource`)

## Requirements

- **Java 21+** (tested with Java 24)
- **Apache Maven 3.9+**
- **FFmpeg** (available on `PATH`)
- **Node.js (for frontend dev)**
- Modern Chromium-based browser with support for `MediaRecorder` (AVC1), WebCodecs (AV1), and `MediaSource` in Workers

## Getting Started

```powershell
# Backend (Spring Boot on port 8081)
cd spring-back
mvn spring-boot:run

# Frontend (Vite on port 5173)
cd frontend
npm install
npm run dev
```
