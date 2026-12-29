# LogPulse

Real-time log anomaly and pattern profiler in Java 21+, using only the JDK.

It normalizes error messages (timestamps, UUIDs, IPs, addresses, numbers), de-duplicates them with a
Bloom filter, and flags error-rate spikes with a sliding-window z-score.

## Architecture

    TCP :9000 ─┐                       ┌─ LogParser ─ BloomFilter        → NEW_ERROR
               ├─ virtual threads ─ AlertingProfiler ─ SlidingWindowDetector → SPIKE
    HTTP :8080 ┘                       └─ AsyncAlertSink (queue + writer thread) → stdout, /alerts

A one-second timer flushes the detector so a spike is reported without waiting for another error.

## Build and test

    javac -Xlint:all -d out src/com/logpulse/*.java test/com/logpulse/*.java
    java -ea -cp out com.logpulse.Phase1Test
    java -ea -cp out com.logpulse.Phase2Test
    java -ea -cp out com.logpulse.Phase3Test

## Run

    java -cp out com.logpulse.LogPulseServer          # alerts go to stdout as JSON lines
    java -cp out com.logpulse.LogGenerator            # in a second terminal
    java -cp out com.logpulse.Benchmark

### Server flags

| Flag | Default |
|---|---|
| `--bind` | 127.0.0.1 |
| `--tcp-port` / `--http-port` | 9000 / 8080 |
| `--bucket-seconds` / `--window-buckets` | 10 / 30 |
| `--z-threshold` / `--min-spike` | 3.0 / 5 |
| `--expected-errors` / `--fp-rate` | 100000 / 0.001 |

### Generator flags

| Flag | Default |
|---|---|
| `--host` / `--port` | 127.0.0.1 / 9000 (8080 for HTTP) |
| `--mode` | tcp (or http) |
| `--lines` / `--rate` | 5000 / 1000 per second |
| `--spike-at` / `--spike-size` | lines/2, max(100, lines/5) |
| `--backfill-seconds` | 60 (backdated errors that give the detector a baseline) |

## HTTP endpoints

| Endpoint | Returns |
|---|---|
| `POST /ingest` | newline-delimited lines in; `{"linesIngested":n,"newErrors":m}` |
| `GET /stats` | counters, Bloom filter and detector state |
| `GET /alerts` | the last 100 alerts |
| `GET /health` | `{"status":"ok"}` |

## Sample output (`/stats` after one generator run, abridged)

    {"totalLines":6200,"uniqueErrors":3,"duplicateErrors":2277,"bloomMemoryBytes":179720,
     "totalSpikes":1,"totalAlerts":4,"droppedAlerts":0,"rejectedFutureEvents":0}

## Behavior and limits

- No authentication or TLS. It listens on loopback unless you change `--bind`.
- Timestamps more than 5 minutes ahead are rejected; smaller skews are clamped to the server clock.
- Lines over 64 Ki characters are discarded and counted.
- The detector is global, needs 3 completed buckets after the first error, and can miss a burst
  that is split across two buckets.
- State is in memory only. The Bloom filter never expires entries.
