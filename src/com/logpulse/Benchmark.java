package com.logpulse;

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.Map;
import java.util.Random;

/** Single-threaded, in-memory ingestion throughput. Line generation is not timed. */
public final class Benchmark {
    private static final int LINES = 200_000;

    private Benchmark() {
    }

    public static void main(String[] args) {
        Random random = new Random(42);
        String[] input = new String[LINES];
        long base = System.currentTimeMillis() - LINES;
        for (int i = 0; i < LINES; i++) {
            input[i] = LogGenerator.line(i, i % 10 == 0, base + i, random);
        }
        run(input); // JIT warm-up, discarded
        long nanos;
        Map<String, Object> s;
        long dropped;
        try (AsyncAlertSink sink = newSink()) {
            AlertingProfiler profiler = newProfiler(sink);
            long start = System.nanoTime();
            for (String line : input) {
                profiler.ingest(line);
            }
            nanos = System.nanoTime() - start;
            s = profiler.stats();
            dropped = sink.droppedAlerts();
        }
        System.out.printf("Lines ingested:              %,d%n", LINES);
        System.out.printf("Total time:                  %.3f s%n", nanos / 1e9);
        System.out.printf("Throughput:                  %,.0f lines/sec%n", LINES / (nanos / 1e9));
        System.out.println("Unique errors:               " + s.get("uniqueErrors"));
        System.out.println("Duplicate errors suppressed: " + s.get("duplicateErrors"));
        System.out.println("Bloom filter memory:         " + s.get("bloomMemoryBytes") + " bytes");
        System.out.println("Alerts dropped:              " + dropped);
    }

    private static void run(String[] input) {
        try (AsyncAlertSink sink = newSink()) {
            AlertingProfiler profiler = newProfiler(sink);
            for (String line : input) {
                profiler.ingest(line);
            }
        }
    }

    private static AsyncAlertSink newSink() {
        return new AsyncAlertSink(new PrintStream(OutputStream.nullOutputStream()));
    }

    private static AlertingProfiler newProfiler(AsyncAlertSink sink) {
        return new AlertingProfiler(100_000, 0.001,
                new SlidingWindowDetector(10, 30, 3.0, 0.3, 3, 5), sink);
    }
}
