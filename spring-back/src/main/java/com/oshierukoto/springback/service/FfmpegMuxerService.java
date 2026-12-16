package com.oshierukoto.springback.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * Remuxes raw AV1 canvas chunks into fragmented MP4 (fMP4) via FFmpeg so
 * viewer MediaSource buffers can append them sequentially.
 */
@Service
public class FfmpegMuxerService {

    private static final Logger log = LoggerFactory.getLogger(FfmpegMuxerService.class);

    private final Path assetsDir;

    public FfmpegMuxerService(@Value("${oshierukoto.assets-dir:./assets}") String assetsDir) {
        this.assetsDir = Path.of(assetsDir).toAbsolutePath().normalize();
    }

    public byte[] muxAv1ToFragmentedMp4(String publisherName, int chunkId, byte[] rawAv1) throws IOException {
        Files.createDirectories(assetsDir);
        String safeName = publisherName.replaceAll("[^a-zA-Z0-9_-]", "_");
        Path inputTemp = assetsDir.resolve("canvas_temp_" + safeName + "_" + chunkId);
        Path outputMp4 = assetsDir.resolve("canvas_out_" + safeName + "_" + chunkId + ".mp4");

        try {
            Files.write(inputTemp, rawAv1);
            ProcessBuilder pb = new ProcessBuilder(
                    "ffmpeg",
                    "-y",
                    "-framerate", "20",
                    "-i", inputTemp.toString(),
                    "-c", "copy",
                    "-movflags", "frag_keyframe+empty_moov+default_base_moof",
                    outputMp4.toString()
            );
            pb.redirectErrorStream(true);
            Process process = pb.start();
            String ffmpegOutput = new String(process.getInputStream().readAllBytes());
            boolean finished = process.waitFor(15, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                throw new IOException("FFmpeg timed out for publisher " + publisherName + " chunk " + chunkId);
            }
            if (process.exitValue() != 0) {
                log.warn("FFmpeg exited with code {} for {} chunk {}: {}",
                        process.exitValue(), publisherName, chunkId, ffmpegOutput);
            }
            if (!Files.exists(outputMp4)) {
                return new byte[0];
            }
            return Files.readAllBytes(outputMp4);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while running FFmpeg", e);
        } finally {
            Files.deleteIfExists(inputTemp);
            Files.deleteIfExists(outputMp4);
        }
    }
}
