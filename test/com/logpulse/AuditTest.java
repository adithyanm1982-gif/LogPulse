package com.logpulse;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Regression checks from the audit. Runs every check, then fails if any failed. */
public class AuditTest {
    private static final List<String> failures = new ArrayList<>();

    interface Check {
        void run() throws Exception;
    }

    public static void main(String[] args) {
        boolean enabled = false;
        assert enabled = true;
        if (!enabled) {
            throw new IllegalStateException("Run with -ea, otherwise nothing is checked");
        }
        check("unit-suffixed numbers", AuditTest::units);
        check("unusual line separators and BOM", AuditTest::separators);
        check("malformed and extreme lines", AuditTest::malformed);
        check("one-bit bloom filter", AuditTest::tinyBloom);
        check("flush and rollback", AuditTest::detector);
        check("sink survives a throwing stream", AuditTest::sinkSurvives);
        check("CRLF at the line limit", AuditTest::crlfLimit);
        check("reset, partial HTTP, close", AuditTest::disconnects);
        check("HEAD request", AuditTest::head);
        if (!failures.isEmpty()) {
            throw new AssertionError("Failed: " + failures);
        }
        System.out.println("ALL AUDIT CHECKS PASSED");
    }

    static void check(String name, Check c) {
        try {
            c.run();
            System.out.println("PASS " + name);
        } catch (Exception | AssertionError e) {
            failures.add(name);
            System.out.println("FAIL " + name + ": " + e);
        }
    }

    static void units() {
        String a = LogParser.normalizeMessage("took 30ms, 1.5s, 512MB, 99%");
        assert a.equals("took <NUM>ms, <NUM>s, <NUM>MB, <NUM>%") : a;
        String b = "auth2 v1 sha256 2nd s3 30msx";
        assert LogParser.normalizeMessage(b).equals(b) : LogParser.normalizeMessage(b);
    }

    static void separators() {
        for (String sep : List.of("\u2028", "\u0085", "\r")) {
            LogEvent e = LogParser.parseLine("2026-01-01T00:00:00Z [ERROR] [db] a" + sep + "b");
            assert e.level().equals("ERROR") : "error lost for separator U+" + (int) sep.charAt(0);
        }
        assert LogParser.parseLine("\uFEFF2026-01-01T00:00:00Z [ERROR] [db] x").level().equals("ERROR") : "BOM";
        assert LogParser.parseLine("2026-01-01T00:00:00Z [ERROR] [db] x\r\n").message().equals("x");
    }

    static void malformed() {
        for (String s : List.of("", "[", "[ERROR]", "x [ERROR] [", "+999999999-01-01T00:00:00Z [ERROR] [a] b",
                "-999999999-01-01T00:00:00Z [ERROR] [a] b")) {
            assert LogParser.parseLine(s).level().equals("INFO") : s;
        }
        String huge = "2026-01-01T00:00:00Z [ERROR] [a] " + "9 ".repeat(100_000);
        assert new LogProfiler(1, 0.5).ingest(huge).isNewError();
    }

    static void tinyBloom() {
        BloomFilter f = new BloomFilter(1, 0.999999);
        f.add("a");
        assert f.getEstimatedCount() == 1 : "estimate " + f.getEstimatedCount();
    }

    static void detector() {
        SlidingWindowDetector d = new SlidingWindowDetector(10, 5, 3, 0.3, 2, 5);
        for (long t : new long[] {0, 10_000, 20_000}) {
            d.record(new LogEvent(t, "ERROR", "s", "m", "f"));
        }
        for (int i = 0; i < 9; i++) {
            d.record(new LogEvent(30_000, "ERROR", "s", "m", "f"));
        }
        assert d.flush().isPresent() && d.flush().isEmpty();
        assert d.record(new LogEvent(-1_000_000, "ERROR", "s", "m", "f")).isEmpty();
        assert d.snapshot().get("activeBucketCount").equals(9L);
    }

    static void sinkSurvives() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PrintStream flaky = new PrintStream(bytes) {
            private boolean failed;

            @Override
            public void print(String s) {
                if (!failed) {
                    failed = true;
                    throw new IllegalStateException("expected test failure");
                }
                super.print(s);
            }
        };
        AsyncAlertSink sink = new AsyncAlertSink(flaky);
        Thread.UncaughtExceptionHandler old = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> { });
        try {
            sink.accept(Phase3Test.alert(1));
            sink.accept(Phase3Test.alert(2));
            sink.close();
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(old);
        }
        assert bytes.toString().contains("\"m2\"") : "writer thread died";
    }

    static void crlfLimit() throws Exception {
        try (LogPulseServer s = Phase3Test.server()) {
            Phase3Test.tcp(s, "x".repeat(LogPulseServer.MAX_LINE_CHARS) + "\r\nend\r\n");
            Phase3Test.await(() -> Phase3Test.stat(s, "totalLines") + Phase3Test.stat(s, "oversizedLines") == 2);
            assert Phase3Test.stat(s, "oversizedLines") == 0 : "line at the limit was discarded";
        }
    }

    static void disconnects() throws Exception {
        LogPulseServer s = new LogPulseServer(
                new LogPulseServer.Config("127.0.0.1", 0, 0, 10, 30, 3.0, 5, 1000, 0.001, 300_000),
                new AsyncAlertSink(new PrintStream(OutputStream.nullOutputStream())));
        s.start();
        try (Socket reset = new Socket("127.0.0.1", s.tcpPort())) {
            reset.getOutputStream().write("half a li".getBytes(StandardCharsets.UTF_8));
            reset.setSoLinger(true, 0); // close sends RST
        }
        String head = "POST /ingest HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\n";
        try (Socket partial = new Socket("127.0.0.1", s.httpPort())) {
            partial.getOutputStream().write((head + Instant.now() + " [ERROR] [db] cut")
                    .getBytes(StandardCharsets.UTF_8));
            partial.shutdownOutput();
            partial.getInputStream().readAllBytes();
        }
        Socket idle = new Socket("127.0.0.1", s.tcpPort());
        Socket stalled = new Socket("127.0.0.1", s.httpPort());
        stalled.getOutputStream().write(head.getBytes(StandardCharsets.UTF_8));
        Thread.sleep(300);
        assert Phase3Test.stat(s, "uniqueErrors") == 0 : "truncated HTTP body was ingested";
        Thread closer = Thread.ofPlatform().daemon().start(s::close);
        closer.join(8000);
        assert !closer.isAlive() : "close() hung";
        idle.close();
        stalled.close();
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            assert !t.getName().startsWith("logpulse-") || !t.isAlive() || t.join(java.time.Duration.ofSeconds(2))
                    : "thread left: " + t.getName();
        }
    }

    static void head() throws Exception {
        try (LogPulseServer s = Phase3Test.server(); Socket c = new Socket("127.0.0.1", s.httpPort())) {
            c.setSoTimeout(3000);
            c.getOutputStream().write("HEAD /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
                    .getBytes(StandardCharsets.UTF_8));
            String r = new String(c.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assert r.startsWith("HTTP/1.1 405") : r;
        }
    }
}
