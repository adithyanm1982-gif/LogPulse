<div align="center">

# 🚨 LogPulse

**A Real-Time Log Anomaly & Pattern Profiler Built in Pure Java 21**

[![Java](https://img.shields.io/badge/Java-21%2B-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white)](https://openjdk.org/)
[![Dependencies](https://img.shields.io/badge/Dependencies-Zero%20(Pure%20JDK)-2EA44F?style=for-the-badge)](https://docs.oracle.com/en/java/javase/21/)
[![Concurrency](https://img.shields.io/badge/Concurrency-Virtual%20Threads-007396?style=for-the-badge)](https://openjdk.org/jeps/444)
[![Tests](https://img.shields.io/badge/Tests-4%2F4%20Suites%20Passing-success?style=for-the-badge)](#testing--verification)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=for-the-badge)](#license)

*Streaming TCP & HTTP Ingestion • Bloom Filter Deduplication • Sliding-Window Z-Score Spike Detection • Non-Blocking Async Alerting*

</div>

---

## 📖 Overview

**LogPulse** is a lightweight, zero-dependency real-time log monitoring and anomaly detection engine written in **Java 21**. Modern applications emit thousands of log lines per second—storing and scanning every line on disk to spot incidents is slow and expensive. LogPulse acts as a **live smoke alarm for software**, analyzing continuous log streams directly in memory using probabilistic data structures and rolling statistical algorithms.

With zero external libraries or frameworks, LogPulse delivers:
- **High-Throughput Streaming Ingestion** over both **TCP** (newline-delimited streams) and **HTTP** (`POST /ingest`) powered by Java 21 Virtual Threads.
- **Log Normalization & Fingerprinting** that strips dynamic noise (timestamps, UUIDs, IPv4 addresses, hex pointers, durations/unit-suffixed values, and standalone numbers) so identical failures collapse into a single signature.
- **Compact Bloom Filter Deduplication** backed by a `long[]` bit array and SHA-256 double hashing, flagging brand-new errors once while suppressing thousands of repetitive crash-loop alerts.
- **Sliding-Window Spike Detection** using a fixed-size ring buffer of time buckets and rolling **Z-score** statistics (plus EWMA tracking) to detect abnormal error bursts automatically without hardcoded static thresholds.
- **Non-Blocking Async Alert Sink** decoupled via a bounded `ArrayBlockingQueue` and a dedicated daemon writer thread so slow console/file I/O never stalls log ingestion.

---

## 🎯 Real-World Applications & Use Cases

LogPulse is built for engineering scenarios where immediate incident visibility and low operational overhead matter:

### 1. 🌐 Production Release & Regression Monitoring
* **The Problem:** After deploying a new build, subtle exceptions can begin firing across microservices before health checks turn red or users start filing support tickets.
* **How LogPulse Helps:** Instantly detects and alerts on **brand-new error fingerprints** (`NEW_ERROR`) the moment they appear for the first time, isolating regressions seconds after rollout.

### 2. 🛒 E-Commerce & Payment Service Protection
* **The Problem:** During flash sales or high-traffic peaks, a sudden wave of gateway timeouts or database connection errors needs immediate escalation before revenue is lost.
* **How LogPulse Helps:** Dynamically tracks the rolling error baseline and triggers a `SPIKE` alert whenever error volume jumps **$\ge 3\sigma$** above recent traffic—adapting automatically to day vs. night volume fluctuations.

### 3. 🔕 Alert Fatigue Prevention (Crash-Loop Suppression)
* **The Problem:** When a service enters a retry loop, it can emit the exact same 40-line stack trace **10,000 times per minute**, flooding Slack/email channels and drowning out other real issues.
* **How LogPulse Helps:** Normalizes dynamic values (`10.0.0.5` vs `10.0.0.9`, `30ms` vs `120ms`, UUIDs, timestamps) and tracks seen fingerprints in a memory-efficient **Bloom filter**, collapsing 10,000 identical errors into **1 alert + accurate duplicate counts**.

### 4. 🔐 Security & Brute-Force Anomaly Signals
* **The Problem:** Credential-stuffing or automated login attacks generate sudden surges in authentication failures.
* **How LogPulse Helps:** When failed logins are emitted as `ERROR` logs, LogPulse's sliding-window detector flags the abnormal burst in real time.

### 5. 🏫 Campus Portals, APIs & Edge/IoT Fleets
* **The Problem:** University portals on exam-registration/results day, internal tools, and IoT fleets often run on modest hardware where deploying heavy stacks like Splunk, Datadog, or ELK is overkill.
* **How LogPulse Helps:** Ships as pure JDK 21 bytecode with **zero external dependencies**, running smoothly anywhere a JVM is installed.

---

## 🏗️ System Architecture

```text
┌────────────────────────────────────────────────────────────────────────┐
│                       Log Producers / Applications                     │
│        TCP Streaming (:9000)          │       HTTP POST /ingest (:8080)│
└──────────────────┬────────────────────┴──────────────────┬─────────────┘
                   │        Java 21 Virtual Threads        │
                   ▼                                       ▼
┌────────────────────────────────────────────────────────────────────────┐
│                      LogPulseServer & Clock Guard                      │
│   Line Length Cap (64 KiB)  │  Future Timestamp Clamp/Reject (5 min)   │
└───────────────────────────────────┬────────────────────────────────────┘
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│                     AlertingProfiler (Synchronized)                    │
│  ┌──────────────────────┐   ┌──────────────────┐   ┌────────────────┐  │
│  │      LogParser       │ → │   BloomFilter    │ → │ SlidingWindow  │  │
│  │ Normalize & Extract  │   │  long[] + SHA256 │   │ Ring Buffer +  │  │
│  │  service|fingerprint │   │  Deduplication   │   │ Z-Score / EWMA │  │
│  └──────────────────────┘   └──────────────────┘   └───────┬────────┘  │
└────────────────────────────────────────────────────────────┼───────────┘
                                                             │ queue.offer()
                                                             ▼
┌────────────────────────────────────────────────────────────────────────┐
│                    AsyncAlertSink (Daemon Thread)                      │
│    Bounded ArrayBlockingQueue  │  JSON Lines Output  │  Recent Ring    │
│    Exposed via GET /alerts     │  Drop Counter       │  GET /stats     │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 🧠 Core Engineering Concepts & Skills Demonstrated

| Domain | Technical Implementation |
| :--- | :--- |
| **Probabilistic Data Structures** | Custom `BloomFilter` backed by `long[]` bit arrays, optimal bit/hash sizing ($m, k$), and SHA-256 double hashing with saturation-safe cardinality estimation |
| **Streaming Statistics** | Fixed-size ring-buffer `SlidingWindowDetector` with rolling mean, standard deviation, Z-score anomaly thresholding, EWMA reporting, and out-of-order event handling |
| **Concurrent Systems (Java 21)** | Virtual-thread-per-connection TCP/HTTP listeners (`Executors.newVirtualThreadPerTaskExecutor()`), scheduled `flush()` ticks, and lock-decoupled `ArrayBlockingQueue` alert draining |
| **Defensive Parsing & Hardening** | Regex normalization for timestamps, UUIDs, IPs, hex pointers, and unit-suffixed numbers; UTF-8 BOM handling; `DOTALL` matching; 64 KiB line caps; future-clock skew protection |
| **Zero-Dependency Engineering** | Pure JDK 21 standard library—no Maven, Gradle, Jackson, JUnit, or external runtime dependencies |

---

## 🚀 Quickstart

### Prerequisites
- **Java Development Kit (JDK) 21 or newer** (`java -version` / `javac -version`).

### 1. Compile Everything
```bash
javac -Xlint:all -d out src/com/logpulse/*.java test/com/logpulse/*.java
```

### 2. Start the LogPulse Server
```bash
java -cp out com.logpulse.LogPulseServer
```
By default, the server binds to `127.0.0.1` with TCP ingestion on port **`9000`** and the HTTP API on port **`8080`**.

**CLI Configuration Flags:**

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--bind` | `127.0.0.1` | Bind interface address |
| `--tcp-port` | `9000` | TCP streaming ingestion port |
| `--http-port` | `8080` | HTTP API port |
| `--bucket-seconds` | `10` | Width of each sliding-window time bucket |
| `--window-buckets` | `30` | Number of buckets retained in the moving window |
| `--z-threshold` | `3.0` | Standard-deviation threshold required to trigger a `SPIKE` alert |
| `--min-spike` | `5` | Minimum error count in a bucket before a spike alert can fire |
| `--expected-errors` | `100000` | Expected unique error capacity for Bloom filter sizing |
| `--fp-rate` | `0.001` | Target Bloom filter false-positive rate (0.1%) |

### 3. Stream Synthetic Logs (Demo)
In a second terminal, run the built-in `LogGenerator` to simulate steady baseline traffic, repeating crash-loop errors, and a sudden error spike:

```bash
java -cp out com.logpulse.LogGenerator --host 127.0.0.1 --port 9000 --lines 5000 --rate 1000
```

---

## 🌐 HTTP API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Returns `{"status":"ok"}` for liveness checks |
| `POST` | `/ingest` | Accepts newline-delimited log lines in the request body; returns ingestion summary JSON |
| `GET` | `/stats` | Returns total lines, level counts, unique/duplicate errors, Bloom memory, dropped alerts, rejected future events, and detector snapshot |
| `GET` | `/alerts` | Returns a JSON array of the most recent `NEW_ERROR` and `SPIKE` alerts |

---

## 🧪 Testing & Verification

All four standalone, assert-based test suites run with `-ea` (assertions enabled) and **zero JUnit dependencies**:

```bash
java -ea -cp out com.logpulse.Phase1Test
java -ea -cp out com.logpulse.Phase2Test
java -ea -cp out com.logpulse.Phase3Test
java -ea -cp out com.logpulse.AuditTest
```

| Test Suite | Coverage Highlights | Result |
| :--- | :--- | :---: |
| **`Phase1Test`** | Structured/fallback log parsing, normalization regexes, Bloom filter math & FP rate, `LogProfiler` deduplication & hooks | **PASS** |
| **`Phase2Test`** | JSON escaping, sliding-window edge cases, Z-score spike detection, warm-up rules, 200-virtual-thread concurrency check | **PASS** |
| **`Phase3Test`** | `AsyncAlertSink` draining & drop counters, TCP/HTTP endpoints, future-timestamp rejection, 20 concurrent streaming clients | **PASS** |
| **`AuditTest`** | Unit-suffixed numbers (`30ms`, `512MB`), UTF-8 BOM, CRLF 64 KiB boundary lines, `HEAD` requests, single-bit Bloom saturation, sink fault resilience | **PASS** |

---

## ⚡ Performance Benchmark

Run the built-in in-memory throughput benchmark:

```bash
java -cp out com.logpulse.Benchmark
```

*Sample audited benchmark output (200,000 log lines, single-threaded in-memory ingestion, zero network overhead):*

```text
Lines ingested:              200,000
Total time:                  0.852 s
Throughput:                  234,618 lines/sec
Unique errors:               3
Duplicate errors suppressed: 19997
Bloom filter memory:         179720 bytes
Alerts dropped:              0
```

---

## ⚠️ Known Limitations

- **Learning / Small-Scale Scope:** Designed for learning, prototyping, and lightweight internal monitoring—it does not include authentication, TLS encryption, or persistent on-disk storage across restarts.
- **Bucket Boundary Splits:** A sudden error burst split evenly across two consecutive time buckets may be missed or trigger two separate alerts.
- **Clock Rollback & Warm-Up:** No spike alerts fire before a baseline window is established; significant backward jumps in the server clock can stall spike detection until time catches up.
- **Java 21 Lock Pinning:** While `AsyncAlertSink` keeps I/O outside the lock, virtual threads contending on `synchronized` can still pin carrier threads on JDK 21.

---

## 👨‍💻 Developer

**ADITHYA NM**  
Software Developer  
GitHub: [@adithyanm1982-gif](https://github.com/adithyanm1982-gif)

---

## 📄 License

This project is licensed under the **MIT License**.

```text
MIT License

Copyright (c) 2026 ADITHYA NM

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

---

<div align="center">
  <sub>Built with pure Java 21 • Engineered for real-time observability and zero-dependency portability</sub>
</div>
