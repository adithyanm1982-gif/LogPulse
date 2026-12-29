package com.logpulse;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Counts lines per level and de-duplicates error fingerprints. Not thread-safe. */
public class LogProfiler {
    public record IngestResult(LogEvent event, boolean isNewError, String level) {
    }

    private final BloomFilter seenErrors;
    private final Map<String, Long> levelCounts = new LinkedHashMap<>();
    private long totalLines;
    private long uniqueErrors;
    private long duplicateErrors;

    public LogProfiler(int expectedErrors, double fpRate) {
        this.seenErrors = new BloomFilter(expectedErrors, fpRate);
        for (String level : List.of("DEBUG", "INFO", "WARN", "ERROR", "CRITICAL")) {
            levelCounts.put(level, 0L);
        }
    }

    public IngestResult ingest(String line) {
        LogEvent event = LogParser.parseLine(line);
        totalLines++;
        levelCounts.merge(event.level(), 1L, Long::sum);

        boolean isNewError = false;
        if (event.level().equals("ERROR") || event.level().equals("CRITICAL")) {
            String fingerprint = event.service() + "|" + LogParser.normalizeMessage(event.message());
            event = new LogEvent(event.timestampEpochMs(), event.level(), event.service(),
                    event.message(), fingerprint);
            isNewError = seenErrors.add(fingerprint);
            if (isNewError) {
                uniqueErrors++;
            } else {
                duplicateErrors++;
            }
        }
        onEvent(event, isNewError);
        return new IngestResult(event, isNewError, event.level());
    }

    /** Phase 2 extension point, called once for every ingested line. */
    protected void onEvent(LogEvent event, boolean isNewError) {
    }

    public Map<String, Object> stats() {
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("totalLines", totalLines);
        stats.put("levelCounts", new LinkedHashMap<>(levelCounts));
        stats.put("uniqueErrors", uniqueErrors);
        stats.put("duplicateErrors", duplicateErrors);
        stats.put("bloomMemoryBytes", seenErrors.getMemoryBytes());
        stats.put("bloomEstimatedCount", seenErrors.getEstimatedCount());
        return stats;
    }
}
