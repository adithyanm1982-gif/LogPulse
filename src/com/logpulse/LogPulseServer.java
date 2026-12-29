package com.logpulse;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.Reader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;

/** TCP and HTTP ingestion front end for a shared AlertingProfiler. No authentication or TLS. */
public final class LogPulseServer implements AutoCloseable {
    public static final int MAX_LINE_CHARS = 64 * 1024;

    public record Config(String bind, int tcpPort, int httpPort, int bucketSeconds, int windowBuckets,
            double zThreshold, double minSpike, int expectedErrors, double fpRate, long maxFutureSkewMs) {
        public static Config defaults() {
            return new Config("127.0.0.1", 9000, 8080, 10, 30, 3.0, 5, 100_000, 0.001, 300_000);
        }
    }

    private final Config config;
    private final AsyncAlertSink sink;
    private final AlertingProfiler profiler;
    private final LongAdder rejectedFuture = new LongAdder();
    private final LongAdder oversized = new LongAdder();
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private ExecutorService executor;
    private ScheduledExecutorService scheduler;
    private ServerSocket tcp;
    private HttpServer http;
    private volatile boolean closed;

    public LogPulseServer(Config config, AsyncAlertSink sink) {
        this.config = config;
        this.sink = sink;
        SlidingWindowDetector detector = new SlidingWindowDetector(config.bucketSeconds(),
                config.windowBuckets(), config.zThreshold(), 0.3,
                Math.min(3, config.windowBuckets()), config.minSpike());
        this.profiler = new AlertingProfiler(config.expectedErrors(), config.fpRate(), detector, sink);
    }

    public synchronized void start() throws IOException {
        if (tcp != null || closed) {
            throw new IllegalStateException("server already started or closed");
        }
        try {
            tcp = new ServerSocket();
            tcp.bind(new InetSocketAddress(config.bind(), config.tcpPort()));
            http = HttpServer.create(new InetSocketAddress(config.bind(), config.httpPort()), 0);
        } catch (IOException e) {
            close();
            throw e;
        }
        executor = Executors.newVirtualThreadPerTaskExecutor();
        scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("logpulse-flush").factory());
        http.setExecutor(executor);
        http.createContext("/", this::handle);
        http.start();
        executor.execute(this::acceptLoop);
        scheduler.scheduleAtFixedRate(() -> {
            try {
                profiler.flush();
            } catch (RuntimeException e) {
                System.err.println("flush failed: " + e); // keep the timer alive
            }
        }, 1, 1, TimeUnit.SECONDS);
    }

    public int tcpPort() {
        return tcp.getLocalPort();
    }

    public int httpPort() {
        return http.getAddress().getPort();
    }

    public Map<String, Object> stats() {
        Map<String, Object> stats = profiler.stats();
        stats.put("droppedAlerts", sink.droppedAlerts());
        stats.put("rejectedFutureEvents", rejectedFuture.sum());
        stats.put("oversizedLines", oversized.sum());
        return stats;
    }

    /** Returns null if rejected, otherwise whether the line was a new error. */
    private Boolean ingest(String line) {
        LogEvent parsed = LogParser.parseLine(line);
        long now = System.currentTimeMillis();
        if (parsed.timestampEpochMs() > now + config.maxFutureSkewMs()) {
            rejectedFuture.increment();
            return null;
        }
        // Unstructured lines get "now" from the parser, so only structured lines can be ahead here.
        if (parsed.timestampEpochMs() > now) {
            // Small skew is accepted but clamped, or it would move the window ahead of real time.
            String trimmed = line.stripLeading();
            line = Instant.ofEpochMilli(now) + trimmed.substring(trimmed.indexOf('[') - 1);
        }
        return profiler.ingest(line).isNewError();
    }

    /** Ingests newline-delimited input; returns {linesIngested, newErrors}. Memory use is bounded. */
    private long[] consume(InputStream in) throws IOException {
        Reader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        StringBuilder line = new StringBuilder();
        long[] totals = new long[2];
        boolean skipping = false;
        for (int c = reader.read(); ; c = reader.read()) {
            if (c == '\n' || c == -1) {
                if (!skipping && !line.toString().isBlank()) {
                    Boolean isNew = ingest(line.toString().stripTrailing());
                    if (isNew != null) {
                        totals[0]++;
                        totals[1] += isNew ? 1 : 0;
                    }
                }
                line.setLength(0);
                skipping = false;
                if (c == -1) {
                    return totals;
                }
            } else if (!skipping) {
                line.append((char) c);
                // A trailing CR is part of the line ending, not of the line.
                if (line.length() > MAX_LINE_CHARS + (c == '\r' ? 1 : 0)) {
                    oversized.increment();
                    skipping = true;
                    line.setLength(0);
                }
            }
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket client = tcp.accept();
                clients.add(client);
                if (closed) {
                    client.close();
                }
                executor.execute(() -> {
                    try (client) {
                        consume(client.getInputStream());
                    } catch (IOException e) {
                        // Client reset or server shutdown: drop this connection only.
                    } finally {
                        clients.remove(client);
                    }
                });
            } catch (RejectedExecutionException e) {
                return; // close() shut the executor down after accept(); the socket is already closed
            } catch (IOException e) {
                if (!closed) {
                    System.err.println("accept failed: " + e);
                }
            }
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            String method = switch (path) {
                case "/ingest" -> "POST";
                case "/stats", "/alerts", "/health" -> "GET";
                default -> null;
            };
            if (method == null) {
                respond(exchange, 404, "{\"error\":\"not found\"}");
            } else if (!method.equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", method);
                respond(exchange, 405, "{\"error\":\"method not allowed\"}");
            } else {
                respond(exchange, 200, switch (path) {
                    case "/ingest" -> {
                        long[] t = consume(exchange.getRequestBody());
                        yield "{\"linesIngested\":" + t[0] + ",\"newErrors\":" + t[1] + "}";
                    }
                    case "/stats" -> json(stats());
                    case "/alerts" -> sink.recentAlerts().stream().map(Alert::toJson)
                            .collect(Collectors.joining(",", "[", "]"));
                    default -> "{\"status\":\"ok\"}";
                });
            }
        }
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        boolean head = "HEAD".equals(exchange.getRequestMethod());
        exchange.sendResponseHeaders(status, head ? -1 : bytes.length);
        if (!head) {
            exchange.getResponseBody().write(bytes);
        }
    }

    /** Only for stats: maps with constant keys, holding numbers or nested maps. */
    private static String json(Object value) {
        if (value instanceof Map<?, ?> map) {
            return map.entrySet().stream()
                    .map(e -> "\"" + e.getKey() + "\":" + json(e.getValue()))
                    .collect(Collectors.joining(",", "{", "}"));
        }
        return String.valueOf(value);
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (tcp != null) {
                tcp.close();
            }
        } catch (IOException e) {
            System.err.println("close failed: " + e);
        }
        for (Socket client : clients) {
            try {
                client.close();
            } catch (IOException e) {
                System.err.println("close failed: " + e); // carry on with the rest
            }
        }
        if (http != null) {
            http.stop(0);
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (executor != null) {
            executor.close(); // waits for in-flight handlers
        }
        profiler.flush();
        sink.close();
    }

    /** Parses "--name value" pairs, rejecting anything not listed. */
    static Map<String, String> parseFlags(String[] args, List<String> allowed) {
        Map<String, String> flags = new HashMap<>();
        for (int i = 0; i < args.length; i += 2) {
            if (!args[i].startsWith("--") || !allowed.contains(args[i].substring(2)) || i + 1 >= args.length) {
                throw new IllegalArgumentException("Bad flag: " + args[i] + "; allowed: " + allowed);
            }
            flags.put(args[i].substring(2), args[i + 1]);
        }
        return flags;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> f = new LinkedHashMap<>(parseFlags(args, List.of("bind", "tcp-port", "http-port",
                "bucket-seconds", "window-buckets", "z-threshold", "min-spike", "expected-errors", "fp-rate")));
        Config d = Config.defaults();
        Config config = new Config(f.getOrDefault("bind", d.bind()),
                Integer.parseInt(f.getOrDefault("tcp-port", "" + d.tcpPort())),
                Integer.parseInt(f.getOrDefault("http-port", "" + d.httpPort())),
                Integer.parseInt(f.getOrDefault("bucket-seconds", "" + d.bucketSeconds())),
                Integer.parseInt(f.getOrDefault("window-buckets", "" + d.windowBuckets())),
                Double.parseDouble(f.getOrDefault("z-threshold", "" + d.zThreshold())),
                Double.parseDouble(f.getOrDefault("min-spike", "" + d.minSpike())),
                Integer.parseInt(f.getOrDefault("expected-errors", "" + d.expectedErrors())),
                Double.parseDouble(f.getOrDefault("fp-rate", "" + d.fpRate())),
                d.maxFutureSkewMs());
        LogPulseServer server = new LogPulseServer(config, new AsyncAlertSink(
                // System.out follows the locale and would turn non-ASCII into "?" under LANG=C.
                new PrintStream(new FileOutputStream(FileDescriptor.out), false, StandardCharsets.UTF_8)));
        server.start();
        CountDownLatch stop = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.close();
            stop.countDown();
        }));
        System.err.println("LogPulse listening: tcp=" + server.tcpPort() + " http=" + server.httpPort());
        stop.await();
    }
}
