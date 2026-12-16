package com.oshierukoto.springback.websocket;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import org.springframework.web.socket.server.standard.ServletServerContainerFactoryBean;

/**
 * Registers raw WebSocket endpoints matching the frontend paths and configures
 * large binary message buffers for 3.5-second video chunks.
 */
@Configuration
@EnableWebSocket
public class WebSocketConfig implements WebSocketConfigurer {

    private static final int MAX_BINARY_BUFFER_BYTES = 10 * 1024 * 1024;
    private static final int MAX_TEXT_BUFFER_BYTES = 64 * 1024;

    private final FacecamPublisherHandler facecamHandler;
    private final CanvasPublisherHandler canvasHandler;
    private final ReceiverWebSocketHandler receiverHandler;
    private final StreamHandshakeInterceptor handshakeInterceptor;

    public WebSocketConfig(
            FacecamPublisherHandler facecamHandler,
            CanvasPublisherHandler canvasHandler,
            ReceiverWebSocketHandler receiverHandler,
            StreamHandshakeInterceptor handshakeInterceptor
    ) {
        this.facecamHandler = facecamHandler;
        this.canvasHandler = canvasHandler;
        this.receiverHandler = receiverHandler;
        this.handshakeInterceptor = handshakeInterceptor;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(facecamHandler, "/publisher/{name}")
                .addInterceptors(handshakeInterceptor)
                .setAllowedOriginPatterns("*");

        registry.addHandler(canvasHandler, "/publisher/{name}/canvas")
                .addInterceptors(handshakeInterceptor)
                .setAllowedOriginPatterns("*");

        registry.addHandler(receiverHandler, "/receiver/{name}")
                .addInterceptors(handshakeInterceptor)
                .setAllowedOriginPatterns("*");
    }

    @Bean
    public ServletServerContainerFactoryBean createWebSocketContainer() {
        ServletServerContainerFactoryBean container = new ServletServerContainerFactoryBean();
        container.setMaxBinaryMessageBufferSize(MAX_BINARY_BUFFER_BYTES);
        container.setMaxTextMessageBufferSize(MAX_TEXT_BUFFER_BYTES);
        return container;
    }
}
