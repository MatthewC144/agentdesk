# Compare write targets and monitoring overhead

Use the packaged JAR, Python 3.10+, a Java 21+ runtime, and local Docker with the `postgres:16-alpine` image already present. Run from the project root on an idle machine. Choose an unused output path.

```sh
python3 -Bu tools/matrix.py > matrix-local.jsonl
grep '"test":"summary"' matrix-local.jsonl
tail -1 matrix-local.jsonl
```

Check for exit status zero and a final `complete` record. A `trial` records HTTP outcomes before verification. Use results only when a matching `verified` record follows every trial. The full matrix includes 42 trials and 7 summaries. Each group runs once to warm up and five times for measurement. The script reverses group order each cycle and leaves cycle 0 out of the summaries.

## What changes

Each trial sends 300 single-event POST requests to fresh runs. Each writer waits for a response before sending the next event. The hot workload shares one run among four writers with one task each. Each task gets a start, 73 usage records of one token each, and a success. The wide workload uses 100 writers, each with its own run, a start, one token and a success.

| Group | Workload | Write targets | Extra work |
| --- | --- | --- | --- |
| `hot1` | Hot | A | None |
| `hot2` | Hot | A and B | None |
| `wide1` | Wide | A | None |
| `wide2` | Wide | A and B | None |
| `scrape` | Hot | A | GET `/actuator/prometheus` under load |
| `auditOff` | Hot | C | Background scanner disabled |
| `auditOn` | Hot | D | Background scanner enabled at 100 ms |

A and B stay up throughout the first phase. Writers use a fixed target, alternating by writer index when both receive traffic. Each JVM has a ten-connection pool. Both JVMs share a disposable PostgreSQL database. The second phase starts new JVMs C and D, each with its own disposable PostgreSQL database. The two databases have separate storage and lock tables. All processes share the host. The background worker on D can use host resources during a control trial on C.

Compare `hot2` with `hot1`, and `wide2` with `wide1`. Compare `scrape` with `hot1` for the cost of fetching metrics. Both paths collect metrics. The scraper waits 10 ms after synchronization and 100 ms after each response. The script counts successful scrapes with JVM samples that start and end within the write window. Compare `auditOn` with `auditOff` for the scanner. The `checks` delta comes from `/ops/audit` just before and after each write phase. It can include checks of earlier runs.

## What the results establish

The clients establish connections and declare runs before the barrier. The measured interval spans the first writer start through the last response. It includes HTTP transfer, client scheduling and response decoding. Run setup, queries for audit counts, and post-run checks fall outside the throughput interval. `clientCpuSeconds` samples the Python process around worker submission and collection.

- `eps` divides accepted writes by elapsed seconds. The script sends each event once. It counts HTTP rejections and transport failures separately from successful responses in `statuses` and records failed requests in `rejects`.
- `rawMs` holds successful POST latencies in writer order. Per-trial p50, p95 and p99 use nearest ranks. Each summary shows the median, minimum and maximum across five trials for each metric.
- Verification compares each accepted event and its returned cursor with the full SSE stream. It checks the snapshot, token sum and deep journal verification for every run. The matrix stops on a failed write, mismatch, missing scrape or missing audit activity.

Treat overlap in trial ranges as inconclusive. A p95 increase above 10% or ambiguous evidence warrants leaving automatic scans disabled. These short loopback trials share CPU resources and run PostgreSQL on memory-backed storage. They do not establish sustained throughput, disk durability, production limits or the cost of collecting metrics with instrumentation disabled.
