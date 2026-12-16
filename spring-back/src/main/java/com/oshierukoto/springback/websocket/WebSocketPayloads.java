package com.oshierukoto.springback.websocket;

import org.springframework.web.socket.BinaryMessage;

import java.nio.ByteBuffer;

final class WebSocketPayloads {

    private WebSocketPayloads() {}

    static byte[] toByteArray(BinaryMessage message) {
        ByteBuffer buffer = message.getPayload();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }
}
