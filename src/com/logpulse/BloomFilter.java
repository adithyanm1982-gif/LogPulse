package com.logpulse;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** Bloom filter over a long[] bit array using SHA-256 double hashing. Not thread-safe. */
public final class BloomFilter {
    private final long[] words;
    private final long m;
    private final int k;
    private long bitsSet;

    public BloomFilter(int expectedItems, double fpRate) {
        if (expectedItems <= 0) {
            throw new IllegalArgumentException("expectedItems must be positive");
        }
        if (!(fpRate > 0 && fpRate < 1)) { // also rejects NaN
            throw new IllegalArgumentException("fpRate must be in (0, 1)");
        }
        double ln2 = Math.log(2);
        this.m = Math.max(1, (long) Math.ceil(-(expectedItems * Math.log(fpRate)) / (ln2 * ln2)));
        long wordCount = (m + 63) / 64;
        if (wordCount > Integer.MAX_VALUE - 8) {
            throw new IllegalArgumentException("filter too large for these parameters");
        }
        this.k = (int) Math.max(1, Math.round((double) m / expectedItems * ln2));
        this.words = new long[(int) wordCount];
    }

    public boolean add(String item) {
        long[] h = hash(item);
        boolean changed = false;
        for (int i = 0; i < k; i++) {
            long bit = Math.floorMod(h[0] + i * h[1], m);
            int word = (int) (bit >>> 6);
            long mask = 1L << (bit & 63);
            if ((words[word] & mask) == 0) {
                words[word] |= mask;
                bitsSet++;
                changed = true;
            }
        }
        return changed;
    }

    public boolean mightContain(String item) {
        long[] h = hash(item);
        for (int i = 0; i < k; i++) {
            long bit = Math.floorMod(h[0] + i * h[1], m);
            if ((words[(int) (bit >>> 6)] & (1L << (bit & 63))) == 0) {
                return false;
            }
        }
        return true;
    }

    public long getMemoryBytes() {
        return (long) words.length * Long.BYTES;
    }

    public long getEstimatedCount() {
        // A saturated filter would give ln(0), so cap X just below m.
        double x = Math.min(bitsSet, m - 0.5);
        return Math.round(-((double) m / k) * Math.log1p(-x / m));
    }

    private static long[] hash(String item) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(item.getBytes(StandardCharsets.UTF_8));
            ByteBuffer buf = ByteBuffer.wrap(digest);
            return new long[] {buf.getLong(), buf.getLong()};
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
