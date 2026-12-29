package com.logpulse;

import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

/** Streams synthetic logs: a history backfill, steady traffic with a crash loop, then an error burst. */
public final class LogGenerator {
    private static final String[] SERVICES = {"auth-svc", "payment-svc", "order-svc"};
    private static final String[] CRASHES = {
        "NullPointerException at Worker.run(Worker.java:42) ref 0x%x request %s from 10.0.%d.%d",
        "TimeoutException: db pool exhausted after %d ms request %s peer 192.168.%d.%d",
        "OutOfMemoryError: heap at 0x%x trace %s node 172.16.%d.%d",
    };
    static final int ERROR_EVERY = 50;

    private LogGenerator() {
    }

    /** Line {@code i}: an ERROR if {@code error}, otherwise INFO or WARN. */
    static String line(long i, boolean error, long epochMs, Random random) {
        String prefix = Instant.ofEpochMilli(epochMs) + " ";
        int kind = random.nextInt(CRASHES.length);
        if (error) {
            Object first = kind == 1 ? (Object) (1000 + random.nextInt(9000)) : random.nextInt(1 << 30);
            return prefix + "[ERROR] [" + SERVICES[kind] + "] " + String.format(CRASHES[kind], first,
                    new UUID(random.nextLong(), random.nextLong()), random.nextInt(256), random.nextInt(256));
        }
        String level = random.nextInt(10) == 0 ? "[WARN]" : "[INFO]";
        return prefix + level + " [" + SERVICES[kind] + "] handled request " + i + " in "
                + random.nextInt(500) + " ms";
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> f = LogPulseServer.parseFlags(args, List.of("host", "port", "lines", "rate",
                "spike-at", "spike-size", "backfill-seconds", "mode"));
        String mode = f.getOrDefault("mode", "tcp");
        if (!mode.equals("tcp") && !mode.equals("http")) {
            throw new IllegalArgumentException("--mode must be tcp or http");
        }
        String host = f.getOrDefault("host", "127.0.0.1");
        int port = Integer.parseInt(f.getOrDefault("port", mode.equals("tcp") ? "9000" : "8080"));
        int lines = Integer.parseInt(f.getOrDefault("lines", "5000"));
        int rate = Integer.parseInt(f.getOrDefault("rate", "1000"));
        int spikeAt = Integer.parseInt(f.getOrDefault("spike-at", "" + lines / 2));
        int spikeSize = Integer.parseInt(f.getOrDefault("spike-size", "" + Math.max(100, lines / 5)));
        int backfill = Integer.parseInt(f.getOrDefault("backfill-seconds", "60"));
        if (lines <= 0 || rate <= 0 || backfill < 0 || spikeSize < 0) {
            throw new IllegalArgumentException("lines and rate must be positive; others non-negative");
        }

        Random random = new Random();
        StringBuilder batch = new StringBuilder();
        try (Socket socket = mode.equals("tcp") ? new Socket(host, port) : null) {
            // Backdated errors at the live error rate, so the detector has a baseline immediately.
            long now = System.currentTimeMillis();
            long history = (long) backfill * rate / ERROR_EVERY;
            for (long i = 0; i < history; i++) {
                long ts = now - backfill * 1000L + i * backfill * 1000L / history;
                batch.append(line(i, true, ts, random)).append('\n');
            }
            send(socket, host, port, batch);

            long start = System.nanoTime();
            for (int i = 0; i < lines; i++) {
                boolean error = i % ERROR_EVERY == 0 || (i >= spikeAt && i - spikeAt < spikeSize);
                batch.append(line(i, error, System.currentTimeMillis(), random)).append('\n');
                if ((i + 1) % Math.max(1, rate / 20) == 0 || i == lines - 1) {
                    send(socket, host, port, batch);
                    long aheadMs = (start + (i + 1) * 1_000_000_000L / rate - System.nanoTime()) / 1_000_000;
                    if (aheadMs > 0) {
                        Thread.sleep(aheadMs);
                    }
                }
            }
            System.out.println("Sent " + history + " backfill and " + lines + " live lines via " + mode);
        }
    }

    private static void send(Socket socket, String host, int port, StringBuilder batch) throws IOException {
        if (batch.isEmpty()) {
            return;
        }
        byte[] bytes = batch.toString().getBytes(StandardCharsets.UTF_8);
        batch.setLength(0);
        if (socket != null) {
            socket.getOutputStream().write(bytes);
            socket.getOutputStream().flush();
            return;
        }
        HttpURLConnection c = (HttpURLConnection) URI.create("http://" + host + ":" + port + "/ingest")
                .toURL().openConnection();
        c.setRequestMethod("POST");
        c.setDoOutput(true);
        try (OutputStream out = c.getOutputStream()) {
            out.write(bytes);
        }
        if (c.getResponseCode() != 200) {
            throw new IOException("HTTP " + c.getResponseCode());
        }
        c.getInputStream().close();
    }
}
