# Recover SDK callbacks after an outage

Use a local filesystem on macOS or Linux with Python 3.10 or later. The capture demo uses `openai-agents==0.27.0` and synthetic spans. It needs no API key or model. The sender and unit tests use the Python standard library.

## Capture while AgentDesk is down

Run these commands from the project root. Use a fresh queue for this exercise. Before upgrading a version 0.4 queue, stop all producers and senders and back up the queue. The first write opens a transaction to upgrade schema 4 to 5. Existing receipts stay intact and existing runs have unverified capture. Keep older senders away from an upgraded file. Preserve pre-0.4 files with their original senders because they lack receipt history.

```sh
db=.agentdesk/outbox/queue.sqlite3
python3 -B tools/live_trace.py --db "$db" --run offline-demo
python3 -B tools/outbox.py --db "$db" capture offline-demo
python3 -B tools/outbox.py --db "$db" capacity
python3 -B tools/outbox.py --db "$db" stats
python3 -B tools/outbox.py --db "$db" metrics
python3 -B tools/outbox.py --db "$db" inspect
```

Use a fresh run ID for each managed capture. Before tracing, the demo registers the expected callbacks from the [frozen plan](sdk.md) and commits an `OPEN` marker. Each span start or end synchronously commits one SQLite batch. Trace start and end check the trace ID. After the trace returns, the demo compares the exact groups of event IDs in committed receipts with those expected from the plan. Repeated start IDs must have consistent hashes.

Expect `CLOSED`, six accepted callbacks, 11 references and eight unique events. The six batches are still pending delivery. Confirm delivery separately with `stats`. The SDK demo uses a fixed synthetic plan. Ordinary `enqueue` callers and inferred exports report `UNVERIFIED`.

### Stop on incomplete capture

If the capture command fails, stop the producer and preserve the source and queue. The `capture` command exits 1 on `OPEN`. An interrupted process can leave the run open even if all six batches committed. With room for only nine references, the first five callbacks fit and the final lead end fails. A successful drain can leave zero pending and zero dead while capture still reports five of six callbacks and seven unique events. Sealing that queue fails.

Preserve the original evidence. Recover from a retained source using a fresh queue and run ID. Never execute real tools again to regenerate missing spans. If the source is unavailable, keep the capture classified as incomplete. There is no manual override to certify it.

`capacity` shows remaining batches, run slots and references plus counts of open, closed and unverified runs. Check that at least six batches, one run and 11 references remain before this demo. Concurrent writers can use that space before capture finishes. The inspection commands read existing files only. A missing path returns an error without creating a new database.

Use opaque IDs. SQLite stores task identifiers and parents, the source digest, normalized event fields, and delivery metadata. It excludes raw spans, prompts, responses, credentials, and error bodies. The data is unencrypted. Keep it in a private directory outside source control and release archives. The tool creates the immediate directory with mode 0700 and the database and lock with mode 0600. It refuses shared files and directories.

## Resume delivery

Start AgentDesk. Run one sender per database. The worker waits for the next retry and checks for new arrivals at least every two seconds when idle. Press Ctrl+C to finish the current batch and exit.

```sh
python3 -B tools/outbox.py --db "$db" worker
```

For a single pass, stop the worker and use `drain`. Set `--port` or `AD_PORT` to change the loopback port. One pass tries up to 1,000 due batches by default. It exits with status 1 if any pending or dead batches remain.

```sh
python3 -B tools/outbox.py --db "$db" --limit 1000 drain
curl -fsS "http://127.0.0.1:${AD_PORT:-8717}/runs/offline-demo"
```

Check for cursor 8, 42 observed tokens, and `hasUnknownUsage=true`. End callbacks repeat the start event. Stable IDs let the server count each event once. To capture and drain in one command, add `--drain` to the capture command. Without `--db`, the demo captures and drains the default file shown above. Both modes that send process all due runs in that queue up to the pass limit.

Each attempt commits its attempt number, sends the same declaration by PUT, then sends the stored batch by POST. Both responses must return 200 with the expected run ID and a valid cursor. The sender then records the acknowledgment time and deletes the pending payload in one SQLite transaction. The ledger retains batch numbers, event IDs, and SHA-256 hashes of the normalized events. A lost acknowledgment or a crash before deletion can repeat delivery. The server deduplicates normalized events. External tool execution has no exactly-once guarantee.

The sender holds an exclusive OS lock on the adjacent `.lock` file. A second sender fails immediately. Producers can commit while the sender waits for HTTP. A process exit releases the lock, including after a crash. Leave the lock file in place. Keep one stable path and one trusted AgentDesk destination per database.

## Resolve pending and dead batches

Run `inspect` to see the batch ID, run, attempt count, next due time in Unix seconds, dead flag, and last error. A batch marked `unconfirmed` may already have reached AgentDesk.

- For transport errors, invalid acknowledgments, HTTP 408, 429, or 5xx, leave the worker running. The first retry waits 1 to 2 seconds. The range doubles until it reaches 30 to 60 seconds. A longer valid `Retry-After` in seconds or HTTP date takes precedence for that batch. Other batches can arrive first.
- After eight attempts the sender retains the batch as dead. If the last attempt crashed, the next sender marks it dead. Other HTTP errors, including 409, go directly to dead. Inspect the server journal and original mapping before retrying. For changed usage or a changed plan, preserve the original and import the correction under a fresh run ID.
- After fixing a recoverable cause, replace `17` below with the dead batch ID. Requeue resets its attempt budget and makes it due immediately. It preserves the stored payload and event IDs.

```sh
python3 -B tools/outbox.py --db "$db" requeue 17
python3 -B tools/outbox.py --db "$db" inspect
```

Use `metrics` to inspect pending and dead batch counts, retries in progress, and the age of the oldest pending batch in seconds. Age uses the local wall clock. A dead batch may already exist on the server. A crash after the final successful HTTP reply but before committing the local acknowledgment can leave this batch marked `unconfirmed`.

The default queue holds 10,000 batches including dead letters. Frozen declarations remain after acknowledgment, with a separate limit of 10,000 runs per file. The receipt ledger holds up to 128,000 event references across pending, dead, and confirmed batches. A repeated event consumes another reference. Rotate only between runs so each ledger covers complete runs. These limits count records, not disk bytes. At capacity, on disk errors, or on a mapping change, capture raises an error. Preserve the source and retry after resolving the cause. Drain outstanding batches before rotating to a new file. Keep the old queue for unresolved conflicts. The server still checks the declaration for each run.

## Reconcile a restored database

1. Stop producers. Drain the queue and stop the sender. Resolve outstanding batches and verify that every managed capture is closed before sealing a target for recovery. Keep other writers away from these runs.
2. Freeze the evidence before a failure or planned restore. Use a new output name for each seal.

```sh
seal=.agentdesk/outbox/offline-demo.json
python3 -B tools/reconcile.py seal --db "$db" --output "$seal"
```

3. Record the printed SHA-256 digest in a trusted location independent of SQLite and PostgreSQL. Record which runs and recovery point it covers. Save the seal separately from the database. A stale database and an equally stale seal can agree. Never derive the expected digest from recovered files.
4. Restore PostgreSQL in isolation. Keep writes paused. Set `PIN` to the digest from step 3. Set `AD_PORT` to the restored service's loopback port.

```sh
python3 -B tools/reconcile.py compare --seal "$seal" --sha256 "${PIN:?Missing trusted digest}" --port "${AD_PORT:?Missing restore port}"
```

5. Require exit code 0 and `valid=true`. Read `confirmedMissingCount` for the number of confirmed events missing from the restore. A null count means the result is inconclusive. Stop if the seal is untrusted, the service cannot verify a run, or any batch lacks confirmation. A sealed pending or dead batch remains unconfirmed even if its events appear in the restore.
6. Check `missingRuns`, `missing`, `unexpected`, and `conflicts`. The comparison uses each run's plan and all event IDs and normalized contents. It collapses duplicate confirmations. Unknown token usage remains distinct from zero usage. A missing run counts every confirmed event in that run as missing.
7. If a trusted source retains missing events, replay the original receipts with the same mapping and event IDs. Never repeat external tool calls to recover receipts. Preserve conflicting records for investigation. Keep writes paused if source data is unavailable. Repeat the check against the same trusted target after repair.
8. After every restore, reset SSE consumers to cursor zero and deduplicate by run and event ID. Recovered events may have a different order.

A version 2 seal records the expected callback groups for each closed managed run. Comparison rechecks those groups and lists the runs in `closedCaptures`. Version 1 seals remain readable with no closed capture evidence. In both versions `scope=confirmedEvents` limits the comparison to recorded confirmations. An empty `closedCaptures` list gives no assurance about source coverage.

A seal covers the runs in one ledger through its last recorded batch. Only a complete, trusted queue at the time of sealing can establish that boundary. Other runs, subsequent writes, omissions before capture, and data lost before sealing remain outside the check. A digest cannot reconstruct an event. The tool checks evidence and returns a decision. It does not control traffic or stop writes.

## Check recovery

Run `python3 -B tools/test_outbox.py -v` without network access. With the optional SDK installed, run `python3 -B tools/test_capture.py -v` for the nine-reference failure, interrupted closure, duplicate callback substitution, complete capture and local Runner checks. Run `python3 -B tools/delivery_check.py` against a disposable local AgentDesk instance for process kills, lost responses, and journal checks.
