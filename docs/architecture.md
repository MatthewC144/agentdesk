# Fault boundaries and operational decisions

AgentDesk runs on one trusted host. An operator provides a logical task tree and stable event IDs. The system can tell the operator which attempt won, which receipts are missing, and which reported usage is unknown. It cannot infer an absent declaration, a future attempt, real provider billing, or the outcome of an unobserved external action.

~~~text
dispatch plan + SDK mapping                  native workers
             |                                    |
    normalize + SQLite queue -----------------------+
                              |
                  per-run admission in JVM
                              |
      PostgreSQL transaction / SELECT FOR UPDATE
      |       validate against log or checkpoint
      |       allocate contiguous cursors
      |       insert new records + replace projection
      v
    commit ------> stored snapshot (GET)
      |
      +----------> immutable journal (SSE, replay)
~~~

## Write path

1. Validate the payload and IDs. Use a single rooted tree of 1–32 tasks. The SDK importer pins the canonical mapping and trace digest on PUT. Each SDK import batch contains up to 128 normalized events. A rejected POST can leave a declared, empty run because declaration and append are separate transactions.
2. Hold a per-run permit **before** entering the transactional Spring service. Four writers for one run may contend in PostgreSQL. Another 24 may wait in the process for up to 180 ms. The 29th request to the same occupied lane is refused immediately. Reference counting releases inactive lanes. These initial settings leave six of ten database connections available to other work under a single hot key. Three simultaneous hot keys can still exhaust the pool. The limit is process-local and offers no cross-host fairness. Keep the database lock even when admission is enabled.
3. In one transaction set a 350 ms lock timeout and lock the run row. Writers for one run serialize. PostgreSQL enforces uniqueness of cursor, event ID, and task/attempt/sequence position within the run. Exact duplicates consume no cursor. A batch that contains an ID conflict or two claims on one position fails in full. New attempt numbers may reopen an otherwise complete history.
4. By default, load the saved attempt bitsets, terminal results, usage sums and unknown flag. Query the journal for incoming IDs, then check prior sequence positions in the bitsets. The reducer also tracks new IDs within this request. A deliberately absent checkpoint triggers a full rebuild. Unexpected deletion fails the projection digest check. In the alternative path the same reducer reads every event in cursor order. A changed full write clears the checkpoint so the next incremental writer cannot restore stale state. Both replace the snapshot in the event transaction. A user-requested replay always ignores the cached projection.
5. A checkpoint trades extra JSON storage and write amplification for fewer historical rows materialized. It still scans the saved attempts and constructs a full response. Large gaps can inflate responses. A fast read checks the projection, manifest, watermark and tail. A middle edit may evade it. Use the read-only deep check before relying on a complete history. A manual replay checks every link before changing state. See [integrity](integrity.md) for the repair decision.
6. Live SDK handlers commit locally first. A single sender per file submits each frozen batch until acknowledgment, quarantine or retry exhaustion. A crash after the HTTP commit can cause redelivery. The server deduplicates on stable IDs. Offline imports and native HTTP callers manage their own retries. See the [outbox](outbox.md).

## Reading, failure and recovery

The per-run cursor orders committed events. The producer's sequence orders one attempt. The highest attempt determines status. The snapshot is complete only through its current cursor. See [RunLog](../src/main/java/dev/agentdesk/RunLog.java). A task with a complete failed attempt still has complete history. An SDK plan can also include future attempts, so the diagnostic report lists every expected slot separately.

| Signal | Meaning and operator action |
| --- | --- |
| HTTP 400 / 413 | Fix the body, event type, ID or size. |
| 404 | Establish the correct run ID and plan before posting. |
| 409 | Inspect the specific conflict. Never recycle IDs for changed evidence. Corrected usage goes in a new run. |
| 429 | SSE slots are full. Reconnect with jitter and the last successfully processed event ID. |
| 503 and Retry-After | Queue or lock wait bound reached. Honor the delay, use bounded exponential backoff with jitter and reuse identical IDs. Check GET /metrics. |
| Timeout, EOF, 5xx | Outcome may be unknown. Verify the journal and retry identical event bytes within a deadline. Never re-execute an external tool to recreate a receipt. |
| capacityExceeded | Even filling every gap would exceed 4,096. Preserve existing evidence and split the upstream workload into smaller declared runs. Another ID alone cannot shrink the history. |

Before streaming, the service verifies the whole journal in a consistent read. Invalid events block streaming. A damaged projection alone does not prevent reading a valid journal. This adds work per connection proportional to the run size. A zero-second SSE request drains a frozen prefix in pages of 64. By default, live requests poll every 250 ms when caught up, flush heartbeat comments and release permits on termination. Page reads release JDBC connections before socket writes. Consumers persist the cursor only after successful processing. Slow subscribers may occupy one of 32 slots until a failed write is detected. The follow command makes one bounded request. Optional [shared reads and cross-JVM notifications](notifications.md) use the same journal. Page reads occur after the initial verification transaction. A concurrent out-of-band edit during streaming can escape detection. Pause writes and rerun verification on an isolated copy before trusting a restore.

## Deployment controls

Use a fresh PostgreSQL 16 volume for 0.5.0. The launcher uses the Compose project agentdesk-v4, a local credential and loopback ports. Give each copy a unique Compose project name, ports and private key. Flyway manages versioned schemas. See [isolated migration and recovery](restore.md). Keep the earlier volume with its original key and executable. Before relying on retention, back up the database and local sender file consistently and rehearse restoration in a separate installation. No automated backup or expiration is included.

Set AD_INCREMENTAL=false and restart to return to full writes within 0.5. For a suspect projection, repair with replay before accepting new traffic. Set AD_WRITE_GUARD=false only for a controlled admission comparison. GET /metrics gives process-local cumulative admission counts, rejections and SQL lock timeouts plus active run lanes. Admission counts include calls that can subsequently fail or be deduplicated. Compare deltas over time. GET /health checks database reachability. Neither provides a readiness guarantee under arbitrary load.

Use local test data. Store no sensitive prompts, production exports, credentials or customer identifiers in this repository. Public service requires authentication, per-run authorization, transport security, request quotas, retention rules, verified backup/restore and migrations, protected metrics, slow-reader controls, an incident owner, sustained load targets and failover tests. None of those guarantees follows from the local benchmark.
