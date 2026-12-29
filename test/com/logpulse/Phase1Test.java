package com.logpulse;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class Phase1Test {
    public static void main(String[] args) {
        boolean enabled = false;
        assert enabled = true;
        if (!enabled) {
            throw new IllegalStateException("Run with -ea, otherwise nothing is checked");
        }
        parsing();
        normalization();
        bloomFilter();
        profiler();
        System.out.println("ALL PHASE 1 CHECKS PASSED");
    }

    static void parsing() {
        LogEvent e = LogParser.parseLine("2026-12-23T10:15:02Z [ERROR] [auth-svc] ValueError: bad token");
        assert e.timestampEpochMs() == Instant.parse("2026-12-23T10:15:02Z").toEpochMilli();
        assert e.level().equals("ERROR") && e.service().equals("auth-svc");
        assert e.message().equals("ValueError: bad token") && e.fingerprint() == null;
        assert LogParser.parseLine("2026-12-23T10:15:02+05:30 [warning] [api] slow").level().equals("WARN");

        for (String raw : List.of("  plain text  ", "2026-99-99T10:15:02Z [ERROR] [a] x",
                "2026-12-23T10:15:02Z [TRACE] [a] x", "")) {
            long before = System.currentTimeMillis();
            LogEvent f = LogParser.parseLine(raw);
            assert f.level().equals("INFO") && f.service().equals("unknown") : raw;
            assert f.message().equals(raw.trim()) : raw;
            assert f.timestampEpochMs() >= before && f.timestampEpochMs() <= System.currentTimeMillis();
        }
        System.out.println("PASS parsing");
    }

    static void normalization() {
        check("at 2026-12-23T10:15:02.123+05:30 end", "at <TS> end");
        check("id 550e8400-e29b-41d4-a716-446655440000.", "id <UUID>.");
        check("peer 192.168.1.10:8080 down.", "peer <IP>:<NUM> down.");
        check("host 10.0.0.1.", "host <IP>.");
        check("segfault at 0x7ffDEAD0", "segfault at <HEX>");
        check("retry 3 of 5, took 1.5 s, code=500.", "retry <NUM> of <NUM>, took <NUM> s, code=<NUM>.");
        check("auth2 v1 sha256", "auth2 v1 sha256");
        System.out.println("PASS normalization");
    }

    static void check(String in, String expected) {
        String actual = LogParser.normalizeMessage(in);
        assert actual.equals(expected) : in + " -> " + actual;
    }

    static void bloomFilter() {
        BloomFilter b = new BloomFilter(1000, 0.01);
        assert b.getMemoryBytes() == 1200 : b.getMemoryBytes(); // m = 9586 bits = 150 longs
        assert b.getEstimatedCount() == 0 && !b.mightContain("a");
        assert b.add("a") && !b.add("a") && b.mightContain("a");
        for (int i = 0; i < 999; i++) {
            b.add("item-" + i);
        }
        for (int i = 0; i < 999; i++) {
            assert b.mightContain("item-" + i) : "false negative " + i;
        }
        assert Math.abs(b.getEstimatedCount() - 1000) < 50 : b.getEstimatedCount();
        int fp = 0;
        for (int i = 0; i < 10_000; i++) {
            if (b.mightContain("absent-" + i)) {
                fp++;
            }
        }
        assert fp < 200 : "false positives: " + fp;

        BloomFilter tiny = new BloomFilter(1, 0.5);
        for (int i = 0; i < 1000; i++) {
            tiny.add("x" + i);
        }
        assert tiny.getEstimatedCount() >= 0 && tiny.getEstimatedCount() < 1000;

        rejects(0, 0.01);
        rejects(-1, 0.01);
        rejects(10, 0);
        rejects(10, 1);
        rejects(10, -0.1);
        rejects(10, Double.NaN);
        rejects(Integer.MAX_VALUE, Double.MIN_VALUE);
        System.out.println("PASS bloom filter (" + fp + "/10000 false positives)");
    }

    static void rejects(int n, double p) {
        try {
            new BloomFilter(n, p);
            throw new AssertionError("accepted n=" + n + " p=" + p);
        } catch (IllegalArgumentException expected) {
            // expected
        }
    }

    static void profiler() {
        List<LogEvent> events = new ArrayList<>();
        List<Boolean> flags = new ArrayList<>();
        LogProfiler p = new LogProfiler(100, 0.001) {
            @Override
            protected void onEvent(LogEvent event, boolean isNewError) {
                events.add(event);
                flags.add(isNewError);
            }
        };
        String ts = "2026-12-23T10:15:02Z ";
        var first = p.ingest(ts + "[ERROR] [db] timeout after 30 s");
        var dup = p.ingest(ts + "[CRITICAL] [db] timeout after 45 s");
        var other = p.ingest(ts + "[ERROR] [api] timeout after 30 s");
        var info = p.ingest(ts + "[INFO] [db] ok");
        p.ingest(ts + "[WARNING] [db] slow");
        p.ingest(ts + "[DEBUG] [db] trace");

        assert first.isNewError() && !dup.isNewError() && other.isNewError() && !info.isNewError();
        assert first.event().fingerprint().equals("db|timeout after <NUM> s");
        assert first.event().fingerprint().equals(dup.event().fingerprint());
        assert dup.level().equals("CRITICAL") && info.event().fingerprint() == null;
        assert events.size() == 6 && events.get(0).equals(first.event());
        assert flags.equals(List.of(true, false, true, false, false, false));

        Map<String, Object> s = p.stats();
        assert s.get("totalLines").equals(6L);
        assert s.get("levelCounts").equals(Map.of("DEBUG", 1L, "INFO", 1L, "WARN", 1L,
                "ERROR", 2L, "CRITICAL", 1L));
        assert s.get("uniqueErrors").equals(2L) && s.get("duplicateErrors").equals(1L);
        assert (long) s.get("bloomMemoryBytes") > 0 && s.get("bloomEstimatedCount").equals(2L);
        System.out.println("PASS profiler");
    }
}
