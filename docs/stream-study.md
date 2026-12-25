# When does a shared reader help?

AgentDesk 0.5.0 keeps the original polling default. For a group watching one run, both notification transports reached all three median targets. For readers watching separate runs, both missed the idle-read target. The PostgreSQL and Redis delivery ranges overlap for the shared run. There is no measured need to require Redis on every installation. Select `pg` for low-latency viewing on a trusted local deployment with room for two extra PostgreSQL connections per JVM. Select `redis` to test a separate broker and failure boundary. See [mode configuration and costs](notifications.md).

## Results

Each cell with a range gives the median and minimum–maximum of five trial statistics. A frame latency includes the HTTP append starting just before the client sends the POST and ends when another Python thread on the same clock reads the matching SSE data line. Host-local HTTP response latency measures a separate interval. Neither metric times browser rendering.

| Readers / runs | Mode | Frame p95 ms | Frame p99 ms | POST p95 ms | Idle empty reads/s | Idle reduction | Page queries / trial | Targets |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 / 1 | poll | 245.14 (239.16–256.10) | 264.45 (260.16–266.76) | 10.74 (9.62–12.20) | 3.75 | 0.00% | 16 | Missed |
| 1 / 1 | shared | 251.75 (250.10–262.01) | 263.39 (258.43–266.77) | 10.33 (6.31–13.47) | 3.75 | -0.07% | 15 | Missed |
| 1 / 1 | pg | 12.22 (10.95–13.01) | 14.17 (13.43–17.66) | 9.76 (8.54–10.89) | 0.94 | 75.01% | 67 | Missed |
| 1 / 1 | redis | 9.43 (7.49–15.18) | 14.81 (8.45–23.80) | 8.60 (6.43–12.81) | 0.94 | 74.98% | 67 | Missed |
| 32 / 1 | poll | 256.25 (249.36–277.95) | 273.12 (264.75–472.93) | 11.08 (8.42–15.55) | 119.98 | 0.00% | 512 | Missed |
| 32 / 1 | shared | 249.97 (243.69–260.69) | 270.35 (266.80–275.36) | 11.15 (8.86–12.36) | 3.75 | 96.87% | 15 | Missed |
| 32 / 1 | pg | 14.32 (11.97–16.08) | 17.61 (13.01–20.06) | 10.72 (8.62–11.26) | 0.94 | 99.22% | 67 | Met |
| 32 / 1 | redis | 10.86 (9.22–21.70) | 13.14 (11.84–41.39) | 8.33 (7.74–10.70) | 0.94 | 99.22% | 67 | Met |
| 32 / 32 | poll | 253.24 (243.79–264.63) | 271.21 (256.04–279.54) | 10.64 (9.05–11.93) | 120.06 | 0.00% | 512 | Missed |
| 32 / 32 | shared | 250.02 (238.92–255.88) | 265.31 (257.07–270.62) | 9.70 (9.30–14.46) | 120.07 | -0.01% | 480 | Missed |
| 32 / 32 | pg | 13.14 (9.62–15.54) | 23.22 (11.27–63.83) | 10.63 (7.46–12.68) | 30.01 | 75.00% | 160 | Missed |
| 32 / 32 | redis | 9.39 (7.05–10.59) | 14.84 (11.25–30.84) | 8.63 (6.26–9.63) | 30.01 | 75.01% | 160 | Missed |

The preselected gates for each shape were at most 100 ms frame p95, 80% fewer empty stream-page reads per idle second and no more than 10% higher POST p95 against `poll`. Every frame had to match in order and contents. Across the 60 measured trials, the test submitted 3,840 two-event POSTs and verified 87,040 subscriber frames with zero observed errors. Subscribers of the same run each receive a copy. Counts exclude warmup and do not imply a delivery guarantee.

- At 32 readers on one run, sharing alone reduced idle SQL by 96.87%. A 250 ms timer still dominated tail latency. A shared cache holds up to eight pages for readers on matching cursors and is retired after the last subscriber leaves.
- For independent runs the one-second fallback timer explains the roughly 75% idle reduction compared with 250 ms polling. Reaching 80% by stretching the timer would also lengthen the lost-notification window. We kept the one-second interval. Counts exclude initial journal checks, PG publication SQL, metadata and non-stream traffic.
- Waking readers after commits can increase page reads under bursts. A single reader issued a median 67 page queries in either notification mode versus 16 with polling. The idle figure alone hides this cost. The modes share the same Hikari cap of ten. PG adds dedicated subscriber and publisher connections. No trial sampled waiting connections at the single post-burst observation. It cannot rule out a transient wait.
- Neither transport sends event bodies. Both enqueue the run ID after successful commit on the writer JVM and wake waiting lanes on the reader JVM. This controls for publication timing and isolates the business transaction from a blocked publisher. It leaves a commit-to-publish gap. Publishing PG NOTIFY inside the business transaction was considered but not measured. A full notification queue can fail that commit. See [PostgreSQL 16](https://www.postgresql.org/docs/16/sql-notify.html) and [Redis delivery semantics](https://redis.io/docs/latest/develop/pubsub/).

## Method and limits

One 10-core Mac, OpenJDK 25.0.1 targeting Java 21, PostgreSQL 16.16 on Docker tmpfs, Redis 7.4.9 on loopback with persistence disabled. Eight JVMs remained resident, one writer and one reader per mode. One pair was loaded at a time. Each shape had a warmup cycle and five rotations of the starting mode. Each four-second stream included a 2.12 s idle observation and eight bursts of eight sequential two-event writes with 45 ms between bursts. New run IDs isolated each case. The spread scenario assigns batches round-robin. Short windows quantize counts and each POST waits for its response. This is a controlled comparison under light, local bursts, not a capacity test. Kernel buffering and client scheduling affect the measurements. Resource snapshots include the receiving JVM's CPU time, sampled memory and active pool gauge before and near the end of writes. They exclude the writer and brokers, so total CPU or memory savings remain unknown. A few local unit tests shared the host. The performance JAR and the shipped JAR differ only in [static web resources](../evidence/r4/jars.json).

The raw records retain all per-POST durations but only aggregate percentiles and the maximum for frame delivery. They support recomputing the cross-trial medians, not the original frame-level distribution.

An initial harness attempt stopped before the first sample when a keep-alive connection expired during JVM startup. The recorded run opens fresh connections for each trial, then warms the writer before timing. [Time series](../evidence/r4/notification.jsonl) · [Summary](../evidence/r4/summary.jsonl) · [Driver](../tools/notification_bench.py).

## Failure cases

The [fault drill](../tools/notification_faults.py) resumes from cursor 5, with no later wakeup allowed to rescue a missing final batch. A separate silent writer commits without publishing and is killed after HTTP acknowledgment. This models the lost hint deterministically. It does not time a kill inside the narrow publication gap. PostgreSQL and Redis readers recovered cursors 6–8 within 1,010 ms in their individual trials. With Redis actually stopped the write also succeeded and a reader caught up in 1,009 ms. All cases checked the 2.5 s safety bound, exact redelivery from cursor 5, unchanged duplicate retry and a complete reread. The test also terminates PG listener sessions, restarts Redis and verifies new hints. A client delaying its own reads by 1.4 s and a concurrent fast client each received 192 frames. A separate Java test blocks a socket write. Neither study establishes behavior at sustained saturation. [Fault results](../evidence/r4/notification-faults.jsonl).

## Reproduce

Run in the project root on a trusted machine with local Docker, the packaged JAR, Python 3.10+ and enough memory for eight JVMs. The scripts create and remove disposable containers and launch child JVMs on random loopback ports. Use a new output directory.

~~~sh
dest=$(mktemp -d)
python3 -Bu tools/notification_bench.py > "$dest/trials.jsonl"
python3 -B tools/notification_bench.py --summary "$dest/trials.jsonl"
python3 -Bu tools/notification_faults.py
~~~
