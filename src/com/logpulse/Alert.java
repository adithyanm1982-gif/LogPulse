package com.logpulse;

/** An anomaly notification. {@code kind} is "NEW_ERROR" or "SPIKE". */
public record Alert(long timestampEpochMs, String kind, String service, String level, double currentCount,
        double baselineMean, double baselineStdDev, double zScore, String message, String fingerprint) {

    public String toJson() {
        return "{\"timestampEpochMs\":" + timestampEpochMs
                + ",\"kind\":" + quote(kind)
                + ",\"service\":" + quote(service)
                + ",\"level\":" + quote(level)
                + ",\"currentCount\":" + number(currentCount)
                + ",\"baselineMean\":" + number(baselineMean)
                + ",\"baselineStdDev\":" + number(baselineStdDev)
                + ",\"zScore\":" + number(zScore)
                + ",\"message\":" + quote(message)
                + ",\"fingerprint\":" + quote(fingerprint) + "}";
    }

    private static String number(double d) {
        return Double.isFinite(d) ? Double.toString(d) : "null";
    }

    private static String quote(String s) {
        if (s == null) {
            return "null";
        }
        StringBuilder out = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }
}
