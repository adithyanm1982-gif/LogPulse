package com.logpulse;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Stateless parsing and message normalization. */
public final class LogParser {
    private static final Pattern STRUCTURED = Pattern.compile(
            "^\\s*(\\S+)\\s+\\[(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL)]\\s+\\[([^\\]]+)]\\s*(.*)$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    // Order matters: the specific patterns must run before the generic number pattern.
    private static final Pattern TIMESTAMP = Pattern.compile(
            "\\b\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}:\\d{2}(?:[.,]\\d+)?(?:Z|[+-]\\d{2}:?\\d{2})?");
    private static final Pattern UUID = Pattern.compile(
            "\\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\\b");
    private static final Pattern IPV4 = Pattern.compile(
            "(?<![\\w.])(?:(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)\\.){3}(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)(?!\\w|\\.\\d)");
    private static final Pattern HEX = Pattern.compile("\\b0[xX][0-9a-fA-F]+\\b");
    private static final Pattern NUMBER = Pattern.compile("(?<![\\w.])\\d+(?:\\.\\d+)?(?=(?:ns|us|\u00b5s|ms|s|m|h|d|[KkMGT]i?B|B)?(?!\\w|\\.\\d))");

    private LogParser() {
    }

    public static String normalizeMessage(String text) {
        String s = TIMESTAMP.matcher(text).replaceAll("<TS>");
        s = UUID.matcher(s).replaceAll("<UUID>");
        s = IPV4.matcher(s).replaceAll("<IP>");
        s = HEX.matcher(s).replaceAll("<HEX>");
        return NUMBER.matcher(s).replaceAll("<NUM>");
    }

    public static LogEvent parseLine(String line) {
        if (line.startsWith("\uFEFF")) {
            line = line.substring(1); // UTF-8 byte order mark
        }
        Matcher m = STRUCTURED.matcher(line);
        if (m.matches()) {
            try {
                long ts = Instant.parse(m.group(1)).toEpochMilli();
                String level = m.group(2).toUpperCase(Locale.ROOT);
                if (level.equals("WARNING")) {
                    level = "WARN";
                }
                return new LogEvent(ts, level, m.group(3).trim(), m.group(4).trim(), null);
            } catch (DateTimeParseException | ArithmeticException ignored) {
                // Bad timestamp: treat the whole line as unstructured.
            }
        }
        return new LogEvent(System.currentTimeMillis(), "INFO", "unknown", line.trim(), null);
    }
}
