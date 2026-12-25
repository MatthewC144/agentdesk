# Check completed and active runs in the background

Use the audit worker to find historical event edits that a fast read can miss. It performs the same full check as [GET /runs/{id}/verify](integrity.md). It never repairs the journal, projection or checkpoint. A successful check covers one database snapshot. A rollback to an older internally consistent database can still pass. Use independent delivery receipts after a restore.

## Start and stop

The worker defaults to off. To opt in for one JVM, launch it from the project root.

```sh
AD_AUDIT=true AD_AUDIT_MS=5000 ./agentdesk start
```

Use a second shell to inspect the worker. Replace the default port if needed.

```sh
curl -fsS http://127.0.0.1:8717/ops/audit
curl -fsS http://127.0.0.1:8717/actuator/prometheus | grep agentdesk_audit_checks
```

To disable the worker, stop the Java process and restart it without `AD_AUDIT=true`. Other JVMs retain their own settings. Audit results remain in PostgreSQL.

## Interpret the results

| Field | Scope and meaning |
| --- | --- |
| `enabled`, `intervalMs` | JVM configuration. The delay defaults to 5,000 ms and must be at least 50 ms. |
| `checked` | Completed checks on this JVM since startup, including repeated and invalid checks. |
| `invalid` | Subset of checks that found an inconsistency. |
| `errors` | Attempts that failed before returning a verdict. Check logs and database availability. |
| `latest` | Ten most recent run results shared across the database. Each run retains its last outcome, checked cursor and completion timestamp. |

The Prometheus counter `agentdesk_audit_checks_total` uses only the `outcome` label with values `valid`, `invalid` or `error`. A series appears after its first observation. Counters reset on JVM restart. Compare deltas and watch for a lack of progress. An empty recent list or zero invalid checks cannot establish full coverage.

For a complete inventory, query the database with read-only access.

```sql
SELECT coalesce(a.status, 'UNCHECKED') AS result, count(*)
FROM ad_run r LEFT JOIN ad_audit a USING (run_id)
GROUP BY 1;
SELECT run_id, status, checked_cursor, checked_at
FROM ad_audit WHERE status IN ('INVALID', 'ERROR')
ORDER BY checked_at DESC;
```

For `INVALID`, stop writes to the affected run, preserve evidence and use `./agentdesk verify RUN_ID` to distinguish journal damage from projection damage. Follow the [recovery instructions](integrity.md). For `ERROR`, check the service log and retry the read-only verification. An error may leave the prior result visible if PostgreSQL cannot record the failure.

## Scheduling and limits

Flyway V2 seeds one row in `ad_audit` for each existing run. An insert trigger schedules new declarations in the same transaction. This costs one extra row and index maintenance per run even when the worker is off. Appends do not update the queue.

Each enabled JVM selects at most one due row per tick, oldest deadline first. PostgreSQL locks the scheduling row with `FOR UPDATE SKIP LOCKED`. A peer skips the in-flight row. Verification reads the ledger under Repeatable Read, without taking a write lock on the run. The worker saves the outcome and moves the deadline forward in the same transaction. A crash releases the claim when PostgreSQL rolls back the connection. If verification throws, a separate error update checks the generation number to avoid replacing a newer result.

The delay applies after each tick. A check reads up to 4,096 events for a valid run. It shares the application pool and sets a five-second transaction timeout. Connection acquisition, CPU work and shutdown can add time. A single worker that checks 100 runs with a five-second delay needs at least 500 seconds per steady-state sweep. Avoid promising a detection deadline under sustained backlog. Slow the worker if request latency rises.

## Reproduce a stalled worker and a damaged run

Run `python3 -B tools/audit_check.py` from the project root with the 0.5.0 JAR built. The script requires local Docker and creates a disposable PostgreSQL 16 database. It edits a middle usage value from 42 to 49, checks the disabled state and starts two workers. A database trigger pauses the first worker while the other verifies a healthy run. The test kills the stalled JVM, checks that the survivor detects the edit and restarts the first JVM. It compares every event and run row before and after scanning. No production endpoint is involved.
