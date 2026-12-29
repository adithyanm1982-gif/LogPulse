package com.logpulse;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Global error-rate spike detector over fixed time buckets. The ring holds the active bucket plus
 * {@code windowBuckets} completed ones. Not thread-safe.
 */
public final class SlidingWindowDetector {
    private static final int MAX_WINDOW = 1_000_000;

    private final int bucketSizeSeconds;
    private final int windowBuckets;
    private final double zThreshold;
    private final double ewmaAlpha;
    private final int minBucketsForAlert;
    private final double minSpikeCount;
    private final long[] counts;

    private boolean started;
    private long firstIndex;
    private long currentIndex;
    private long alertedIndex = Long.MIN_VALUE;
    private LogEvent sample; // latest error in the active bucket
    private double ewmaMean;
    private boolean ewmaSeeded;
    private long totalSpikes;

    public SlidingWindowDetector(int bucketSizeSeconds, int windowBuckets, double zThreshold,
            double ewmaAlpha, int minBucketsForAlert, double minSpikeCount) {
        require(bucketSizeSeconds > 0, "bucketSizeSeconds must be positive");
        require(windowBuckets > 0 && windowBuckets <= MAX_WINDOW, "windowBuckets out of range");
        require(zThreshold > 0 && Double.isFinite(zThreshold), "zThreshold must be positive");
        require(ewmaAlpha > 0 && ewmaAlpha <= 1, "ewmaAlpha must be in (0, 1]");
        require(minBucketsForAlert >= 2 && minBucketsForAlert <= windowBuckets,
                "minBucketsForAlert must be in [2, windowBuckets]");
        require(minSpikeCount > 0 && Double.isFinite(minSpikeCount), "minSpikeCount must be positive");
        this.bucketSizeSeconds = bucketSizeSeconds;
        this.windowBuckets = windowBuckets;
        this.zThreshold = zThreshold;
        this.ewmaAlpha = ewmaAlpha;
        this.minBucketsForAlert = minBucketsForAlert;
        this.minSpikeCount = minSpikeCount;
        this.counts = new long[windowBuckets + 1];
    }

    /** Returns a SPIKE alert if this event's arrival completed a spiking bucket. */
    public Optional<Alert> record(LogEvent event) {
        if (!event.level().equals("ERROR") && !event.level().equals("CRITICAL")) {
            return Optional.empty();
        }
        long index = Math.floorDiv(event.timestampEpochMs(), bucketSizeSeconds * 1000L);
        Optional<Alert> alert = Optional.empty();
        if (!started) {
            started = true;
            firstIndex = currentIndex = index;
        } else if (index > currentIndex) {
            alert = evaluateActive();
            advanceTo(index);
        } else if (index < currentIndex - windowBuckets) {
            return Optional.empty(); // too old
        }
        counts[slot(index)]++;
        firstIndex = Math.min(firstIndex, index);
        if (index == currentIndex) {
            sample = event;
        }
        return alert;
    }

    /** Evaluates the active bucket now, without closing it. */
    public Optional<Alert> flush() {
        return started ? evaluateActive() : Optional.empty();
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("bucketSizeSeconds", bucketSizeSeconds);
        s.put("windowBuckets", windowBuckets);
        s.put("activeBucketCount", started ? counts[slot(currentIndex)] : 0L);
        s.put("ewmaMean", ewmaMean);
        s.put("totalSpikes", totalSpikes);
        return s;
    }

    private void advanceTo(long index) {
        long finished = counts[slot(currentIndex)];
        ewmaMean = ewmaSeeded ? ewmaAlpha * finished + (1 - ewmaAlpha) * ewmaMean : finished;
        ewmaSeeded = true;
        long gap = index - currentIndex - 1; // empty buckets skipped over
        ewmaMean *= Math.pow(1 - ewmaAlpha, gap);
        if (gap >= windowBuckets) {
            Arrays.fill(counts, 0);
        } else {
            for (long i = currentIndex + 1; i <= index; i++) {
                counts[slot(i)] = 0;
            }
        }
        currentIndex = index;
    }

    private Optional<Alert> evaluateActive() {
        long count = counts[slot(currentIndex)];
        int completed = (int) Math.min(currentIndex - firstIndex, windowBuckets);
        if (alertedIndex == currentIndex || completed < minBucketsForAlert || count < minSpikeCount) {
            return Optional.empty();
        }
        double sum = 0;
        for (int i = 1; i <= completed; i++) {
            sum += counts[slot(currentIndex - i)];
        }
        double mean = sum / completed;
        double squares = 0;
        for (int i = 1; i <= completed; i++) {
            double d = counts[slot(currentIndex - i)] - mean;
            squares += d * d;
        }
        double stdDev = Math.sqrt(squares / completed);
        double z = (count - mean) / Math.max(stdDev, 1.0);
        if (z < zThreshold) {
            return Optional.empty();
        }
        alertedIndex = currentIndex;
        totalSpikes++;
        return Optional.of(new Alert(currentIndex * bucketSizeSeconds * 1000L, "SPIKE", sample.service(),
                sample.level(), count, mean, stdDev, z, sample.message(), sample.fingerprint()));
    }

    private int slot(long index) {
        return (int) Math.floorMod(index, (long) counts.length);
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }
}
