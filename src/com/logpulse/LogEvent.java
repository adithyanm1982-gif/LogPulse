package com.logpulse;

/** A single parsed log line. {@code fingerprint} is null unless the event was profiled as an error. */
public record LogEvent(long timestampEpochMs, String level, String service, String message, String fingerprint) {
}
