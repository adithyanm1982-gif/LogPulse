package com.logpulse;

import java.io.PrintStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/** Hands alerts to a single platform writer thread so producers never block on I/O. */
public final class AsyncAlertSink implements Consumer<Alert>, AutoCloseable {
    private final BlockingQueue<Alert> queue;
    private final ArrayDeque<Alert> recent = new ArrayDeque<>();
    private final int recentLimit;
    private final PrintStream out;
    private final LongAdder dropped = new LongAdder();
    private final Thread writer;
    private volatile boolean closed;

    public AsyncAlertSink(PrintStream out) {
        this(out, 4096, 100);
    }

    public AsyncAlertSink(PrintStream out, int capacity, int recentLimit) {
        if (recentLimit <= 0) {
            throw new IllegalArgumentException("recentLimit must be positive");
        }
        this.out = Objects.requireNonNull(out, "out");
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.recentLimit = recentLimit;
        this.writer = Thread.ofPlatform().daemon().name("logpulse-alert-writer").start(this::drain);
    }

    @Override
    public void accept(Alert alert) {
        // The lock covers only memory operations; it keeps accept and close from racing.
        synchronized (recent) {
            recent.addLast(alert);
            if (recent.size() > recentLimit) {
                recent.removeFirst();
            }
            if (closed || !queue.offer(alert)) {
                dropped.increment();
            }
        }
    }

    public List<Alert> recentAlerts() {
        synchronized (recent) {
            return new ArrayList<>(recent);
        }
    }

    public long droppedAlerts() {
        return dropped.sum();
    }

    @Override
    public void close() {
        synchronized (recent) {
            closed = true;
        }
        try {
            writer.join(5000); // bounded, in case the stream itself is stuck
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void drain() {
        try {
            while (!closed || !queue.isEmpty()) {
                Alert alert = queue.poll(50, TimeUnit.MILLISECONDS);
                if (alert != null) {
                    try {
                        out.print(alert.toJson() + "\n");
                        out.flush();
                    } catch (RuntimeException e) {
                        System.err.println("Alert write failed: " + e); // keep the writer alive
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
