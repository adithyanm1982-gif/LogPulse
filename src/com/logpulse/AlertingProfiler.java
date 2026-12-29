package com.logpulse;

import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * LogProfiler that emits NEW_ERROR and SPIKE alerts. Public operations are synchronized.
 * The sink runs under that lock, so it should hand off quickly.
 */
public class AlertingProfiler extends LogProfiler {
    private final SlidingWindowDetector detector;
    private final Consumer<Alert> alertSink;
    private long totalAlerts;

    public AlertingProfiler(int expectedErrors, double fpRate, SlidingWindowDetector detector,
            Consumer<Alert> alertSink) {
        super(expectedErrors, fpRate);
        this.detector = Objects.requireNonNull(detector, "detector");
        this.alertSink = Objects.requireNonNull(alertSink, "alertSink");
    }

    @Override
    public synchronized IngestResult ingest(String line) {
        return super.ingest(line);
    }

    @Override
    protected void onEvent(LogEvent event, boolean isNewError) {
        if (isNewError) {
            emit(new Alert(event.timestampEpochMs(), "NEW_ERROR", event.service(), event.level(),
                    1, 0, 0, 0, event.message(), event.fingerprint()));
        }
        detector.record(event).ifPresent(this::emit);
    }

    public synchronized void flush() {
        detector.flush().ifPresent(this::emit);
    }

    @Override
    public synchronized Map<String, Object> stats() {
        Map<String, Object> stats = super.stats();
        stats.putAll(detector.snapshot());
        stats.put("totalAlerts", totalAlerts);
        return stats;
    }

    private void emit(Alert alert) {
        totalAlerts++;
        try {
            alertSink.accept(alert);
        } catch (RuntimeException e) {
            // A broken sink must not stop ingestion or detection.
            System.err.println("Alert sink failed: " + e);
        }
    }
}
