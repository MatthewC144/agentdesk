# Live stream modes

Use `AD_STREAM_MODE` when starting each AgentDesk JVM. The default stays `poll`. PostgreSQL holds the journal in all four modes. Clients keep the same URL, SSE frame format and resume cursor.

| Mode | How a caught-up subscriber checks for changes | Extra resources per JVM |
| --- | --- | --- |
| `poll` | Each subscriber polls after 250 ms | None |
| `shared` | Readers of one run share page reads with a 250 ms timer | In-memory pages |
| `pg` | A PostgreSQL notification wakes readers of one run. They also check every second | Shared pages, dedicated LISTEN and publisher connections outside Hikari |
| `redis` | A Redis Pub/Sub message wakes readers of one run. They also check every second | Shared pages, dedicated subscription and publisher clients, a local Redis server |

Use the same notification mode on writers and followers to get prompt cross-process wakeups. All JVMs must use the same PostgreSQL database. Mixed modes can still catch up through the journal. To revert, restart with `AD_STREAM_MODE=poll`. Switching modes requires no data migration.

## Try it on a trusted development host

After the [normal setup](../README.md), start one JVM per terminal from the same checkout. This example lets the default launcher manage one shared database.

```sh
AD_PORT=8717 AD_STREAM_MODE=pg ./agentdesk start
```

```sh
AD_PORT=8718 AD_STREAM_MODE=pg ./agentdesk start
```

Check each process with `curl -fsS http://127.0.0.1:8718/stream-stats` and the corresponding URL on port 8717. Send writes to 8717 and follow the same run on 8718. For Redis, start an isolated instance on loopback, for example with the following foreground command in another terminal.

```sh
docker run --rm -p 127.0.0.1:56379:6379 redis:7-alpine redis-server --save "" --appendonly no
```

Use `AD_STREAM_MODE=redis AD_REDIS_PORT=56379` on both JVMs in place of `AD_STREAM_MODE=pg`. The Redis client always uses 127.0.0.1 and defaults to port 6379. It assumes unauthenticated local access. Both transports use the channel `agentdesk_events` and disclose run IDs to other channel listeners. Keep the database and Redis isolated from untrusted clients. Extra publishers can induce unnecessary reads. Stop the JVMs and foreground Redis container with Ctrl-C when finished.

## Delivery and failure behavior

1. A write that adds events registers one after-commit callback per batch. A rollback, exact duplicate or replay schedules no delivery. The callback offers a run ID to a 256-entry queue without waiting for capacity. A separate thread publishes it to Redis or runs `pg_notify` on its own PostgreSQL connection. A crash between commit and publication can lose the hint. No background worker retries an individual failed publish.
2. A listener advances the local run's change counter and wakes all its readers. A hint never supplies an event, advances a cursor or creates state for an unobserved run. Readers remember the counter before SQL so a concurrent hint can invalidate an empty result even before a reader starts waiting. Duplicate or delayed hints may produce extra reads. The listener and publisher retry after detected connection failures with a 500 ms pause. A silent connection failure can take longer to detect.
3. For live streams in the three shared modes, one page query at a time runs per local run. The cache holds up to eight pages of at most 64 rows keyed by the reader's starting cursor. A later reader can drain a cached nonempty prefix, then fetch the rest. A verified head ahead of the cursor bypasses an empty cached page. After eviction a slow reader resumes from its own cursor using SQL. The last reader releases the cache.
4. Each connection still verifies the full starting history and checks every emitted cursor for continuity. A zero-second request independently drains only the verified prefix. Live followers send an initial heartbeat and subsequent comments roughly every five seconds. No cache lock or database connection is held during socket writes. A blocked socket can still occupy one of the 32 slots. Additional requests receive HTTP 429.
5. If notifications stop, the one-second timer still triggers journal checks while the stream is live. Database contention, scheduling, slow sockets and the request deadline affect delivery. On EOF or disconnect, reconnect using `Last-Event-ID` with the last successfully processed cursor. Consumers should tolerate redelivery. Loss of PostgreSQL itself can interrupt streams and writes.

## Reading the counters

`GET /stream-stats` reports process-local values. Compare deltas over the same time window.

| Field | Meaning |
| --- | --- |
| `mode`, `ready` | Selected mode and whether the listener has subscribed. Always ready in poll and shared. Readiness does not test end-to-end delivery. |
| `queries`, `empty` | Stream page SQL attempts and successful zero-row results. Includes zero-second requests. Excludes cache hits, initial verification, notification SQL and other database work. |
| `published`, `received` | Completed publishes and observed hints, including the process's own and hints for inactive runs. They count batches, independently of frame count. |
| `failures`, `dropped` | Listener or publisher errors and queue overflow respectively. Neither counts every lost hint. |
| `active`, `trackedRuns` | Occupied SSE slots and distinct runs with local shared readers. |

To isolate the cost of sharing, compare `poll` with `shared` at the same interval. To compare transports, use `pg` and `redis` with identical writer, listener and subscriber placement. In steady idle periods a one-second timer alone cuts the nominal frequency from four checks per second to one. Multiple followers at the same cursor can share that remaining query. Include the two extra PostgreSQL connections in capacity planning for `pg` because the Hikari gauges exclude them.

See [stream implementation](../src/main/java/dev/agentdesk/EventStream.java), [page sharing](../src/main/java/dev/agentdesk/StreamPages.java), [hint delivery](../src/main/java/dev/agentdesk/StreamHints.java) and [two-JVM benchmark](../tools/notification_bench.py).
