# Run the recovery drills

Use a local Docker context with a Unix socket, Python 3.10 or later, and the project's Java and Maven toolchain. Run both modes from the project root.

```sh
./agentdesk build
AD_INCREMENTAL=false python3 -Bu tools/recovery.py
AD_INCREMENTAL=true python3 -Bu tools/recovery.py
```

Each invocation starts a child JVM and a disposable PostgreSQL 16 container. The database uses memory-backed storage and a random password. Both ports bind to loopback. The JVM reads the packaged configuration and connects to the new container. The script ignores existing database credentials and checks the stored checkpoint against the selected mode.

Expect five `PASS` lines and one `LOCK` record. Keep the entire output and the exit status. A missing result or a nonzero exit leaves that mode unverified.

## Check the recovery results

1. After the JVM commits six events, the client reads two SSE frames. The script kills the JVM, restarts it, compares the snapshot, resends the batch, and resumes at cursor 3. Check `restartToGetMs` for elapsed time through the first correct GET.
2. The script replaces both snapshot and checkpoint with empty objects. Replay must restore all six events and 113 tokens. Check `injectToGetMs` for elapsed time from the SQL edit through replay and GET.
3. A PostgreSQL trigger sees three journal rows before the snapshot update. It advances a sequence and raises an exception. The sequence survives rollback and proves the trigger fired. After HTTP 500, only the first event may remain. The snapshot and checkpoint must match their earlier values. After the trigger drops, retrying the last two events must complete the run.
4. A loopback proxy reads HTTP 200 and verifies the commit through SQL, GET, and SSE. It closes the connection without sending the client any response bytes. Resending the original bytes must return the same snapshot. Changing the usage value for the same event ID must return 409.
5. A separate PostgreSQL session locks run A. Ten clients submit identical writes. Read the JSON after `LOCK` to check the peak number of simultaneous lock waiters in `pg_stat_activity`. With the default per-run guard, four enter PostgreSQL and six are rejected before acquiring a connection. Use AD_WRITE_GUARD=false to repeat with all ten waiting in PostgreSQL. The GUARD row checks actual lock and admission counters. Each POST must return 503 with a positive `Retry-After` before the three-second pool timeout. Run B and health must return 200 while A stays locked. The first write after release must succeed, and a repeat must leave the state unchanged.

For the last three drills, check the final journal for three distinct events and 42 tokens. The script compares every SSE cursor and payload with the submitted events. It checks the GET snapshot against the expected cursor, token sum, and write response.

## Interpret the timings

Use `retryMs` for the successful retry through receipt of its response. For response loss, timing starts at the client disconnect. For lock contention, the script retries immediately after releasing the lock to measure recovery. In a client, honor `Retry-After` and keep the same IDs. Stop on a 409.

Use `totalMs` for the full check from the failed POST, client disconnect, or lock release, respectively. It includes verification and Docker command overhead. The `LOCK` record reports individual HTTP durations in milliseconds, including connection setup. The 350 ms database setting limits each lock wait. Scheduling and connection acquisition add time to HTTP requests.

Keep these fault samples separate from normal traffic measurements. This drill leaves PostgreSQL running during the JVM restart. It does not test database failover or loss of storage.
