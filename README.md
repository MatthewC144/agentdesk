# AgentDesk

A local console for tracing retries, checking reported token usage, and finding events lost during database recovery.

[![Verify AgentDesk](https://github.com/MatthewC144/agentdesk/actions/workflows/verify.yml/badge.svg)](https://github.com/MatthewC144/agentdesk/actions/workflows/verify.yml) · [Console tour](docs/console.md) · [System architecture](#system-architecture) · [Quick start](#quick-start) · [API](#api-contract) · [Recovery](docs/restore.md)

![The console shows each attempt, including a failed retrieval followed by a successful retry](evidence/ui/overview-1360.png)

## Inspect a successful run with a failed attempt

Download the repository and open [AgentDesk Preview](evidence/AgentDesk-Preview.html) in a browser. The file includes five synthetic examples and runs offline. In **research-pipeline-07**, all five tasks succeeded on their latest attempt. Select **1 earlier failure**, then **Inspect events**. Cursor 4 records unknown usage before the failure at cursor 5. The 2,848 observed tokens are a lower bound.

| Question | What to check | What the check can miss |
| --- | --- | --- |
| Did a task succeed? | Outcome of its highest numbered attempt | A failed earlier attempt |
| Did all expected spans arrive? | Compare the mapped plan with the observed journal | Work left out of the plan |
| Did a restore lose acknowledged events? | Compare the restored journal with independently sealed receipts | Runs or events outside the seal |

[![Failed attempt with event details](evidence/ui/failure.png)](docs/console.md)

## System architecture

Native producers post events directly. The Python adapter can persist SDK callbacks while the service is offline. Both paths converge on the same per-run transaction.

```mermaid
flowchart TB
  SDK["SDK span callbacks"] --> MAP["Map spans to tasks and attempts"]
  MAP --> SQL["SQLite outbox"]
  SQL --> SEND["Retry frozen batches"]
  SEND --> API["Spring Boot REST API"]
  HTTP["Native producers"] --> API
  API --> GATE["Per-run admission in each JVM"]
  subgraph TX["PostgreSQL transaction"]
    LOCK["Lock run row"] --> DEDUP["Check IDs and sequence positions"]
    DEDUP --> LOG["Append journal entries in cursor order"]
    LOG --> SNAP["Update snapshot and checkpoint"]
  end
  GATE --> LOCK
  SNAP -->|Commit| ACK["HTTP acknowledgment"]
  ACK -->|SDK sender| RC["Local delivery receipts"]
  RC --> SEAL["Independent seal and pinned digest"]
  LOG --> STREAM["Verified journal pages"]
  HINT["Optional PostgreSQL or Redis wakeups"] -.-> STREAM
  STREAM -->|SSE| UI["Read-only console"]
  SNAP -->|GET run| UI
  LOG --> CHECK["Replay and compare a restored copy"]
  SEAL --> CHECK
```

The run cursor records commit order. A task's sequence numbers record producer order. A late failure can therefore add usage to the journal without changing the outcome of a newer attempt. See the [transaction and failure boundaries](docs/architecture.md) and [reducer](src/main/java/dev/agentdesk/RunLog.java).

### What happens when a response is lost?

```mermaid
sequenceDiagram
  participant Q as SQLite sender
  participant A as Run API
  participant P as PostgreSQL
  participant C as Console
  Q->>A: Submit a frozen batch
  A->>P: Lock run, append events and update snapshot
  P-->>A: Commit cursor 8
  A--xQ: Response lost
  Q->>A: Retry the same event IDs and payloads
  A->>P: Check existing records
  P-->>A: Exact duplicates, cursor still 8
  A-->>Q: Success
  Q->>Q: Record receipts and clear pending batch
  C->>A: Resume after cursor 5
  A-->>C: Stream events 6 through 8
```

If an ID returns with different content, the service rejects the entire batch. The [delivery guide](docs/outbox.md) explains quarantine, retry limits, and queue upgrades.

### Runtime components

| Component | Implementation | Responsibility |
| --- | --- | --- |
| Journal | Java 21, Spring Boot, PostgreSQL 16, Flyway | Serialize writes, maintain the snapshot, and verify replay |
| Capture | Python, SQLite, optional Agents SDK | Normalize spans and retry delivery |
| Console | Browser JavaScript, HTTP, server-sent events (SSE) | Inspect attempts, filter events, and resume a stream |
| Diagnostics | Micrometer, optional Prometheus and Grafana | Track database connections, admission failures, and live readers |

AgentDesk observes events on a trusted host. It cannot dispatch tasks, rerun tools, or reconstruct provider billing.

## See it fail, then recover

Start `./agentdesk start` on a trusted local machine. In another terminal run `./agentdesk walkthrough` and open the printed link. At cursor 5 the first generation failed. Its history has no gaps, but only two of three mapped spans have finished. After eight seconds the retry arrives. The latest result becomes success and the counter reaches 3/3. The 42 observed tokens still exclude unreported usage. The duplicate leaves cursor 8 unchanged. Set `--pause 30` for a slower inspection.

For a different fault, run `python3 -Bu tools/restore_check.py` from the project root with the JAR built. An isolated six-event backup passes internal replay. A separately pinned receipt finds **two confirmed events missing**. The drill reimports trusted receipts twice, verifies eight unique events and checks a read-only clone. It uses disposable databases, synthetic data and no model provider. [Recovery evidence](evidence/r4/restore.jsonl) · [Operator guide](docs/restore.md)

![Comparison of the restored journal and the independent receipts](evidence/ui/recovery.png)

## Streaming measurements

For 32 readers watching one run, the median of five frame-latency p95 values fell from 256.25 ms with polling to 14.32 ms with PostgreSQL notifications. The same trial measured 10.86 ms with Redis. The ranges overlapped. With readers spread across 32 runs, both notification modes missed the 80% idle-read reduction target. Polling remains the default.

See the [four-mode comparison](docs/stream-study.md), [configuration](docs/notifications.md), and [version 0.5 findings](docs/r4.md). These local trials measure receipt at an SSE client, before browser rendering.

## Quick start

Open [the recorded walkthrough](evidence/index.html) locally in a browser for the native event example. For a live run use Bash, Java 21+, OpenSSL, Docker Compose v2 with a local Unix socket and Python 3.10+. A source build requires a JDK and Maven 3.9.x. The first startup may pull postgres:16-alpine. Keep the generated .agentdesk/db.key private and with the original database volume. The service has no public authentication.

In terminal A, build the project and start the launcher. It creates the local database and runs the JVM in the foreground.

~~~sh
git clone https://github.com/MatthewC144/agentdesk.git
cd agentdesk
./agentdesk build
./agentdesk start
~~~

In terminal B, use the same directory.

~~~sh
curl -fsS http://127.0.0.1:8717/health
./agentdesk demo
./agentdesk check
python3 tools/sdk_import.py examples/retry.jsonl --plan examples/retry-plan.json --run review
./agentdesk verify review
python3 tools/sdk_check.py
curl -fsS http://127.0.0.1:8717/metrics
~~~

The demo ends at cursor 12 and 69 tokens. The SDK example is a separate run. It ends at cursor 8 with 42 observed tokens and unknown usage on the first attempt. To follow the native demo after receipt 5, use `./agentdesk follow RUN_ID 5` with its printed ID. Stop Java with Ctrl+C, then run `./agentdesk stop`. The named PostgreSQL volume persists. Use a unique COMPOSE_PROJECT_NAME for each copy and choose free AD_PORT and AD_DB_PORT values in both terminals. Defaults are 8717 and 55462. The Compose project stays agentdesk-v4 because the PostgreSQL schema is unchanged from 0.4. Keep the original database key. Back up existing SQLite queues before writing with 0.5, which upgrades their schema. See the [upgrade guide](docs/outbox.md).

## API contract

| Route | Behavior |
| --- | --- |
| PUT /runs/{id} | Create a fixed task tree. Repeating the same plan returns its snapshot. The SDK supplies an optional lowercase SHA-256 sourceDigest. |
| POST /runs/{id}/events | Submit 1–128 records as a JSON array. Reusing an event ID with the same payload leaves the journal unchanged. A conflict rejects the whole batch. |
| GET /stream-stats | Inspect local transport, hint and page counters. |
| GET /runs/{id}/plan | Read the declared task tree and optional SDK source digest. |
| GET /runs/{id} | Read current state, cursor, history gaps, observed tokens, hasUnknownUsage and minimumEventsToComplete. |
| GET /runs/{id}/stream | SSE type agent. The Last-Event-ID header is exclusive. Query seconds=0 for a frozen prefix or 1–30 for a live window, default 15. |
| GET /runs/{id}/verify | Validate all journal links and compare the entire projection under one consistent read. Check the valid flag, even on HTTP 200. |
| POST /runs/{id}/replay | Reconstruct the snapshot and checkpoint from events. Never runs tools or models. |

Try a terminal before its START. The first POST yields a result with a gap. After the second POST the history is complete. Repeating both leaves the cursor at two.

~~~sh
base=http://127.0.0.1:8717/runs/example
curl -fsS -X PUT "$base" -H 'Content-Type: application/json' -d '{"tasks":[{"taskId":"lead"}]}'
curl -fsS "$base/events" -H 'Content-Type: application/json' -d '[{"eventId":"end","taskId":"lead","attempt":1,"seq":2,"kind":"SUCCEEDED"}]'
curl -fsS "$base/events" -H 'Content-Type: application/json' -d '[{"eventId":"begin","taskId":"lead","attempt":1,"seq":1,"kind":"START"}]'
curl -fsS "$base/stream?seconds=0" -H 'Last-Event-ID: 1'
curl -fsS -X POST "$base/replay"
~~~

IDs match `[A-Za-z0-9_-]{1,64}`. One root, 32 tasks maximum, 16 attempts per task, 256 positions per attempt, 4,096 events per run. PUT and append accept up to 64 KiB. START uses position 1. USAGE is a positive delta up to 1 billion at positions 2–255. USAGE_UNKNOWN and USAGE_ZERO are explicit receipts at 2. SUCCEEDED or FAILED closes an attempt at 2–256. All kinds except USAGE carry zero tokens. Native senders may omit usage. A false unknown flag alone does not establish complete billing.

## Investigate an outage

[Capture SDK callbacks offline](docs/outbox.md), start the service and use `./agentdesk outbox worker` with the default queue. Keep one sender per file. Check `./agentdesk outbox stats` and `./agentdesk outbox inspect` before retrying quarantined batches. The synthetic capture requires the optional Python package `openai-agents==0.27.0`. The service and replay need no model key.

Run `./agentdesk verify review` for a read-only check. A failed check exits nonzero. When the journal is intact and only the projection is damaged, preserve the evidence, replay, then verify again. If the journal is invalid, stop writes and restore a trusted backup. Normal reads cannot detect all edits in the middle of a journal. See [integrity and recovery](docs/integrity.md).

## Reproduce the tests

Use local Docker, a free pair of ports and a new results directory. The pair script stops its PostgreSQL container on exit and retains its test volume. The cluster and recovery drills use disposable databases.

~~~sh
./agentdesk build
python3 -B tools/test_outbox.py -v
AD_QUICK=1 tools/pair.sh /tmp/agentdesk-comparison-$$
AD_INCREMENTAL=false python3 tools/recovery.py
AD_INCREMENTAL=true python3 tools/recovery.py
python3 tools/cluster_check.py
python3 tools/audit_check.py
python3 tools/restore_check.py
python3 tools/matrix.py
~~~

Version 0.5 measurements live in [evidence/r4](evidence/r4). The original files directly under evidence document previous versions. The [delivery drills](docs/delivery-tests.md) run inside the pair script. The [matrix](evidence/matrix.jsonl) alternates write targets on one host. The observed throughput ranges overlap. See the [0.4 engineering report](docs/review.md) for limits and raw results.

## Project guide

| Task | Start here |
| --- | --- |
| Trace a request | [HTTP controller](src/main/java/dev/agentdesk/RunController.java) · [Transaction service](src/main/java/dev/agentdesk/RunService.java) · [Journal](src/main/java/dev/agentdesk/Journal.java) |
| Import a trace | [SDK mapping](docs/sdk.md) · [Example plan](examples/retry-plan.json) · [Delivery drills](docs/delivery-tests.md) |
| Monitor the service | [Metrics and dashboards](docs/monitoring.md) · [Background scans](docs/audit.md) · [Failure cases](docs/failures.md) |
| Reproduce measurements | [Write matrix](docs/matrix.md) · [Recovery criteria](docs/plan.md) · [CI workflow](.github/workflows/verify.yml) |

## Design references

[EchoFrame's RunEventStore](https://github.com/Hanaroku152/EchoFrame/blob/7270b5a20af748a6041a445d608b603f27a7551d/agent/src/main/java/com/tianmu/agent/runtime/events/RunEventStore.java) inspired the per-run cursor boundary. AgentDesk has an independent event schema and transaction implementation. [Agents SDK tracing](https://openai.github.io/openai-agents-python/tracing/) provides the span format. Only identifiers, state and counts cross the adapter into the journal. Real span exports can contain sensitive data. Keep them out of this repository.

## Verify the source snapshot

The files under `evidence/` record earlier runs. The current [source manifest](evidence/source.sha256) includes the original packaged JAR. Maven embeds build metadata, so a local rebuild can have a different digest. Check the source entries from the repository root with the following command.

~~~sh
grep -v '  target/' evidence/source.sha256 | shasum -a 256 -c -
~~~
