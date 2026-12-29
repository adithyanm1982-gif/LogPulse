package com.logpulse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class Phase2Test {
    public static void main(String[] args) throws InterruptedException {
        boolean enabled = false;
        assert enabled = true;
        if (!enabled) {
            throw new IllegalStateException("Run with -ea, otherwise nothing is checked");
        }
        json();
        detector();
        windowEdges();
        validation();
        profiler();
        concurrency();
        System.out.println("ALL PHASE 2 CHECKS PASSED");
    }

    static SlidingWindowDetector newDetector() {
        return new SlidingWindowDetector(10, 10, 3.0, 0.3, 3, 5);
    }

    static LogEvent at(long bucket, String level) {
        return new LogEvent(bucket * 10_000 + 1, level, "svc", "boom", "svc|boom");
    }

    static void json() {
        String json = new Alert(1, "SPIKE", "a\"b", "ERROR", 2, 0, 0, Double.NaN,
                "x\\y\nz\r\t\u0001", null).toJson();
        assert json.contains("\"service\":\"a\\\"b\"") : json;
        assert json.contains("\"message\":\"x\\\\y\\nz\\r\\t\\u0001\"") : json;
        assert json.contains("\"zScore\":null") && json.endsWith("\"fingerprint\":null}") : json;
        System.out.println("PASS json");
    }

    static void detector() {
        SlidingWindowDetector d = newDetector();
        for (int b = 0; b < 10; b++) {
            assert d.record(at(b, "ERROR")).isEmpty();
        }
        assert d.flush().isEmpty();
        for (int i = 0; i < 20; i++) {
            assert d.record(at(10, i % 2 == 0 ? "ERROR" : "CRITICAL")).isEmpty();
        }
        Alert a = d.record(at(11, "ERROR")).orElseThrow();
        assert a.kind().equals("SPIKE") && a.currentCount() == 20 && a.timestampEpochMs() == 100_000;
        assert a.baselineMean() == 1 && a.baselineStdDev() == 0 && a.zScore() == 19;
        assert d.flush().isEmpty() && d.record(at(12, "ERROR")).isEmpty();
        assert d.snapshot().get("totalSpikes").equals(1L);

        SlidingWindowDetector f = newDetector();
        for (int b = 0; b < 4; b++) {
            f.record(at(b, "ERROR"));
        }
        for (int i = 0; i < 20; i++) {
            f.record(at(4, "ERROR"));
        }
        assert f.flush().isPresent() && f.flush().isEmpty();
        assert f.record(at(4, "ERROR")).isEmpty() && f.record(at(5, "ERROR")).isEmpty();
        System.out.println("PASS detector");
    }

    static void windowEdges() {
        SlidingWindowDetector d = newDetector();
        d.record(at(100, "ERROR"));
        for (String level : List.of("DEBUG", "INFO", "WARN")) {
            assert d.record(at(500, level)).isEmpty();
        }
        assert d.snapshot().get("activeBucketCount").equals(1L) : "non-errors moved the window";

        // Late events at the window edge count toward the baseline; older ones do not.
        for (int i = 0; i < 100; i++) {
            d.record(at(89, "ERROR"));
        }
        for (int i = 0; i < 20; i++) {
            d.record(at(101, "ERROR"));
        }
        for (int i = 0; i < 10; i++) {
            d.record(at(91, "ERROR"));
        }
        d.record(at(103, "ERROR"));
        for (int i = 0; i < 40; i++) {
            d.record(at(103, "ERROR"));
        }
        Alert a = d.flush().orElseThrow();
        // Window 93..102 holds the 1 at bucket 100 and the 20 at bucket 101.
        assert a.baselineMean() == 2.1 : a.baselineMean();

        SlidingWindowDetector late = newDetector();
        late.record(at(10, "ERROR"));
        late.record(at(7, "ERROR"));
        for (int i = 0; i < 9; i++) {
            late.record(at(10, "ERROR"));
        }
        assert late.flush().orElseThrow().baselineMean() == 1.0 / 3;

        late.record(at(1_000_000, "ERROR")); // huge gap clears the ring
        assert late.snapshot().get("activeBucketCount").equals(1L);
        System.out.println("PASS window edges");
    }

    static void validation() {
        double[][] bad = {
                {0, 10, 3, 0.3, 3, 5}, {10, 0, 3, 0.3, 3, 5}, {10, 10, 0, 0.3, 3, 5},
                {10, 10, 3, 0, 3, 5}, {10, 10, 3, 1.1, 3, 5}, {10, 10, 3, Double.NaN, 3, 5},
                {10, 10, 3, 0.3, 1, 5}, {10, 10, 3, 0.3, 11, 5}, {10, 10, 3, 0.3, 3, 0},
        };
        for (double[] p : bad) {
            try {
                new SlidingWindowDetector((int) p[0], (int) p[1], p[2], p[3], (int) p[4], p[5]);
                throw new AssertionError("accepted " + java.util.Arrays.toString(p));
            } catch (IllegalArgumentException expected) {
                // expected
            }
        }
        System.out.println("PASS validation");
    }

    static String line(int second, String message) {
        return java.time.Instant.ofEpochSecond(second) + " [ERROR] [db] " + message;
    }

    static void profiler() {
        List<Alert> alerts = new ArrayList<>();
        AlertingProfiler p = new AlertingProfiler(100, 0.001, newDetector(), alerts::add);
        for (int b = 0; b < 5; b++) {
            p.ingest(line(b * 10, "timeout " + b));
        }
        assert alerts.size() == 1 && alerts.get(0).kind().equals("NEW_ERROR") : alerts;
        for (int i = 0; i < 20; i++) {
            p.ingest(line(50, "timeout " + i));
        }
        p.flush();
        p.flush();
        assert alerts.size() == 2 && alerts.get(1).kind().equals("SPIKE") : alerts;

        Map<String, Object> s = p.stats();
        for (String key : List.of("totalLines", "levelCounts", "uniqueErrors", "duplicateErrors",
                "bloomMemoryBytes", "bloomEstimatedCount", "bucketSizeSeconds", "windowBuckets",
                "activeBucketCount", "ewmaMean", "totalSpikes", "totalAlerts")) {
            assert s.containsKey(key) : key;
        }
        assert s.get("totalAlerts").equals(2L) && s.get("totalSpikes").equals(1L);

        AlertingProfiler broken = new AlertingProfiler(10, 0.01, newDetector(), a -> {
            throw new IllegalStateException("expected test failure");
        });
        broken.ingest(line(0, "x"));
        assert broken.stats().get("activeBucketCount").equals(1L);
        System.out.println("PASS alerting profiler");
    }

    static void concurrency() throws InterruptedException {
        List<Alert> alerts = new ArrayList<>();
        AlertingProfiler p = new AlertingProfiler(100, 0.001, newDetector(), alerts::add);
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            threads.add(Thread.ofVirtual().start(() -> {
                for (int j = 0; j < 50; j++) {
                    p.ingest(line(0, "same"));
                }
            }));
        }
        for (Thread t : threads) {
            t.join();
        }
        assert p.stats().get("totalLines").equals(10_000L);
        assert p.stats().get("activeBucketCount").equals(10_000L) && alerts.size() == 1;
        System.out.println("PASS concurrency");
    }
}
