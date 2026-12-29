package com.logpulse;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.function.BooleanSupplier;

public class Phase3Test {
    public static void main(String[] args) throws Exception {
        boolean enabled = false;
        assert enabled = true;
        if (!enabled) {
            throw new IllegalStateException("Run with -ea, otherwise nothing is checked");
        }
        sinkDrains();
        sinkDrops();
        endpoints();
        futureTimestamps();
        concurrentClients();
        System.out.println("ALL PHASE 3 CHECKS PASSED");
    }

    static Alert alert(int n) {
        return new Alert(n, "NEW_ERROR", "s", "ERROR", 1, 0, 0, 0, "m" + n, "f" + n);
    }

    static void sinkDrains() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        AsyncAlertSink sink = new AsyncAlertSink(new PrintStream(bytes), 1000, 3);
        for (int i = 0; i < 500; i++) {
            sink.accept(alert(i));
        }
        sink.close();
        assert bytes.toString().lines().count() == 500 && sink.droppedAlerts() == 0;
        assert sink.recentAlerts().equals(List.of(alert(497), alert(498), alert(499)));
        sink.accept(alert(500));
        assert sink.droppedAlerts() == 1;
        System.out.println("PASS sink drain-on-close");
    }

    static void sinkDrops() throws InterruptedException {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        OutputStream stuck = new OutputStream() {
            @Override
            public void write(int b) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        AsyncAlertSink sink = new AsyncAlertSink(new PrintStream(stuck), 2, 10);
        sink.accept(alert(0));
        entered.await(); // writer is now blocked, queue is empty
        for (int i = 1; i <= 5; i++) {
            sink.accept(alert(i)); // returns even though the writer is stuck
        }
        assert sink.droppedAlerts() == 3 : sink.droppedAlerts();
        release.countDown();
        sink.close();
        System.out.println("PASS sink non-blocking and drop counter");
    }

    static LogPulseServer server() throws IOException {
        LogPulseServer s = new LogPulseServer(
                new LogPulseServer.Config("127.0.0.1", 0, 0, 10, 30, 3.0, 5, 1000, 0.001, 300_000),
                new AsyncAlertSink(new PrintStream(OutputStream.nullOutputStream())));
        s.start();
        return s;
    }

    static String line(long epochMs, String message) {
        return Instant.ofEpochMilli(epochMs) + " [ERROR] [db] " + message + "\n";
    }

    /** One error in each of the six buckets before {@code now}. */
    static String baseline(long now) {
        StringBuilder b = new StringBuilder();
        for (int i = 6; i >= 1; i--) {
            b.append(line(now - i * 10_000L, "timeout " + i));
        }
        return b.toString();
    }

    static void tcp(LogPulseServer s, String text) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", s.tcpPort())) {
            socket.getOutputStream().write(text.getBytes(StandardCharsets.UTF_8));
        }
    }

    static String http(LogPulseServer s, String method, String path, String body, int status) throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + s.httpPort() + path))
                    .method(method, HttpRequest.BodyPublishers.ofString(body)).build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assert response.statusCode() == status : path + " " + response.statusCode();
            return response.body();
        }
    }

    static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (!condition.getAsBoolean()) {
            assert System.nanoTime() < deadline : "timed out";
            Thread.sleep(10);
        }
    }

    static long stat(LogPulseServer s, String key) {
        return (long) s.stats().get(key);
    }

    static void endpoints() throws Exception {
        try (LogPulseServer s = server()) {
            tcp(s, "2026-01-01T00:00:00Z [INFO] [a] one\r\nplain line");
            await(() -> stat(s, "totalLines") == 2);
            String body = line(System.currentTimeMillis(), "bad 1") + line(System.currentTimeMillis(), "bad 2");
            assert http(s, "POST", "/ingest", body, 200).equals("{\"linesIngested\":2,\"newErrors\":1}");
            assert http(s, "GET", "/stats", "", 200).contains("\"totalLines\":4,");
            String alerts = http(s, "GET", "/alerts", "", 200);
            assert alerts.startsWith("[{") && alerts.contains("NEW_ERROR") : alerts;
            assert http(s, "GET", "/health", "", 200).equals("{\"status\":\"ok\"}");
            http(s, "GET", "/ingest", "", 405);
            http(s, "GET", "/nope", "", 404);
            tcp(s, "x".repeat(LogPulseServer.MAX_LINE_CHARS + 10) + "\nafter\n");
            await(() -> stat(s, "totalLines") == 5 && stat(s, "oversizedLines") == 1);
        }
        System.out.println("PASS TCP and HTTP endpoints");
    }

    static void futureTimestamps() throws Exception {
        try (LogPulseServer s = server()) {
            long now = System.currentTimeMillis();
            tcp(s, line(now + 86_400_000L, "far future") + "+999999999-01-01T00:00:00Z [ERROR] [db] huge\n"
                    + baseline(now) + line(now + 240_000, "slightly ahead"));
            await(() -> stat(s, "totalLines") == 8 && stat(s, "rejectedFutureEvents") == 1);
            tcp(s, line(System.currentTimeMillis(), "burst").repeat(50));
            await(() -> stat(s, "totalSpikes") == 1); // needs the flush timer or a later bucket
        }
        System.out.println("PASS future timestamp rejection and clamping");
    }

    static void concurrentClients() throws Exception {
        try (LogPulseServer s = server()) {
            long now = System.currentTimeMillis();
            tcp(s, baseline(now));
            await(() -> stat(s, "totalLines") == 6);
            String burst = line(now, "crash at 0xabc").repeat(100);
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                threads.add(Thread.ofVirtual().start(() -> {
                    try {
                        tcp(s, burst);
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                }));
            }
            for (Thread t : threads) {
                t.join();
            }
            await(() -> stat(s, "totalLines") == 2006 && stat(s, "totalSpikes") == 1);
            // One NEW_ERROR for the baseline signature, one for the crash, one SPIKE.
            assert stat(s, "totalAlerts") == 3 : s.stats();
        }
        System.out.println("PASS concurrent TCP clients");
    }
}
