package com.oshierukoto.springback;

import com.oshierukoto.springback.service.FfmpegMuxerService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.BinaryWebSocketHandler;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SpringBackIntegrationTest {

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @MockitoBean
    private FfmpegMuxerService ffmpegMuxerService;

    @Test
    void pingAndStreamLifecycleAndPairedBroadcast() throws Exception {
        @SuppressWarnings("unchecked")
        Map<String, String> ping = restTemplate.getForObject("/ping", Map.class);
        assertThat(ping).containsEntry("message", "pong");

        @SuppressWarnings("unchecked")
        Map<String, String> beforeCheck = restTemplate.getForObject("/api/checkpub/demo", Map.class);
        assertThat(beforeCheck).containsEntry("available", "yes");

        @SuppressWarnings("unchecked")
        Map<String, String> beforeExists = restTemplate.getForObject("/api/pubexists/demo", Map.class);
        assertThat(beforeExists).containsEntry("exists", "no");

        when(ffmpegMuxerService.muxAv1ToFragmentedMp4(eq("demo"), anyInt(), any()))
                .thenReturn("FMP4_CANVAS".getBytes(StandardCharsets.UTF_8));

        StandardWebSocketClient wsClient = new StandardWebSocketClient();
        String baseWs = "ws://localhost:" + port;

        // Connect canvas BEFORE facecam to verify concurrent browser upgrades cannot race.
        WebSocketSession canvasPub = wsClient
                .execute(new BinaryWebSocketHandler() {}, baseWs + "/publisher/demo/canvas")
                .get(5, TimeUnit.SECONDS);
        WebSocketSession facecamPub = wsClient
                .execute(new BinaryWebSocketHandler() {}, baseWs + "/publisher/demo")
                .get(5, TimeUnit.SECONDS);

        @SuppressWarnings("unchecked")
        Map<String, String> duringCheck = restTemplate.getForObject("/api/checkpub/demo", Map.class);
        assertThat(duringCheck).containsEntry("available", "no");

        @SuppressWarnings("unchecked")
        Map<String, String> duringExists = restTemplate.getForObject("/api/pubexists/demo", Map.class);
        assertThat(duringExists).containsEntry("exists", "yes");

        List<String> received = new CopyOnWriteArrayList<>();
        CountDownLatch twoFrames = new CountDownLatch(2);
        WebSocketSession receiver = wsClient.execute(new BinaryWebSocketHandler() {
            @Override
            protected void handleBinaryMessage(WebSocketSession session, BinaryMessage message) {
                ByteBuffer buf = message.getPayload();
                byte[] bytes = new byte[buf.remaining()];
                buf.get(bytes);
                received.add(new String(bytes, StandardCharsets.UTF_8));
                twoFrames.countDown();
            }
        }, baseWs + "/receiver/demo").get(5, TimeUnit.SECONDS);

        // Send init + chunk on facecam, and 2 initial frames on canvas
        facecamPub.sendMessage(new BinaryMessage("INIT_".getBytes(StandardCharsets.UTF_8)));
        facecamPub.sendMessage(new BinaryMessage("CAM1".getBytes(StandardCharsets.UTF_8)));
        canvasPub.sendMessage(new BinaryMessage("CNV0_".getBytes(StandardCharsets.UTF_8)));
        canvasPub.sendMessage(new BinaryMessage("CNV1".getBytes(StandardCharsets.UTF_8)));

        assertThat(twoFrames.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(received).containsExactly("INIT_CAM1", "FMP4_CANVAS");

        receiver.close();
        canvasPub.close();
        facecamPub.close();

        // Wait briefly for disconnect cleanup
        long deadline = System.currentTimeMillis() + 2000;
        String existsAfter = "yes";
        while (System.currentTimeMillis() < deadline) {
            @SuppressWarnings("unchecked")
            Map<String, String> resp = restTemplate.getForObject("/api/pubexists/demo", Map.class);
            existsAfter = resp.get("exists");
            if ("no".equals(existsAfter)) {
                break;
            }
            Thread.sleep(50);
        }
        assertThat(existsAfter).isEqualTo("no");
    }
}
