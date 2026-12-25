# Run integrity and recovery

AgentDesk 0.5 uses Flyway with PostgreSQL 16. Start with a fresh volume or rehearse an [isolated restore](restore.md). Keep the old volume with its matching application.

## What a successful request establishes

A snapshot describes the tasks, gaps, and observed usage for a run. A checkpoint lets the incremental writer resume that calculation. Together they form the projection. The immutable plan and ordered events are the inputs to a rebuild.

| Request | Checks |
| --- | --- |
| `GET /runs/{id}`, repeated `PUT` | Plan and projection digests, snapshot cursor, committed cursor, and final event digest. An empty run must have the initial journal digest. |
| `POST /runs/{id}/events` | Same checks, plus agreement between the stored snapshot and the state used for the append. An incremental writer with a checkpoint reads the tail and looks up incoming event IDs. A full writer or a writer without a checkpoint validates the entire journal before rebuilding. |
| `GET /runs/{id}/verify` | Read-only check of the entire journal and a comparison of the rebuilt projection with stored values. |
| `POST /runs/{id}/replay` | Validates the plan, committed cursor, continuity, and entire chain before rebuilding. Replaces the projection and its digest. Preserves the events and committed head. |
| `GET /runs/{id}/stream` | SSE checks the full journal once when the connection opens. It checks for cursor gaps during delivery. |

The fast checks can miss an edit or deletion in the middle of the journal. An incremental append can extend such a journal. The original digest links remain in place, so a later deep check still detects the damage. An open SSE connection does not recheck the digest of each event. An edit after the initial check can go undetected until the next deep check.

## Verification response

An existing run returns HTTP 200 with a report, even when a check fails. A missing run returns 404. The report identifies the run in `runId`.

| Field | Meaning |
| --- | --- |
| `committedCursor` | Watermark stored on the run row independently of the projection. |
| `tailCursor`, `eventCount` | Greatest event cursor, or zero for an empty run, and the number of event rows. |
| `manifestValid` | The plan, including any source digest, matches its stored digest. |
| `watermarkValid` | The greatest cursor matches the committed cursor. A missing last row fails this check. |
| `cursorsContinuous` | Every cursor through the observed tail exists. The schema requires unique positive cursors, so the count must equal the tail. |
| `journalValid` | The plan, watermark, continuity, and every journal link verify, and the events can be replayed. |
| `projectionValid` | The snapshot and checkpoint, including whether the checkpoint is SQL NULL, match their stored digest. |
| `replayMatches` | A valid journal produces the stored snapshot and any present checkpoint. Full mode allows a missing checkpoint, so this comparison alone cannot detect checkpoint removal. |
| `valid` | Both `projectionValid` and `replayMatches` are true. |

## Failure handling

An integrity failure on a normal read or write returns HTTP 500 with a Problem Detail response. The `detail` field names the failed check. Lock timeouts still return HTTP 503 with `Retry-After`.

| Detail | Recovery |
| --- | --- |
| `PROJECTION_CORRUPT` | If verification reports `journalValid: true`, a manual replay can rebuild the projection. A subsequent verification should report `valid: true`. |
| `MANIFEST_CORRUPT`, `WATERMARK_MISMATCH`, `JOURNAL_GAP`, `JOURNAL_CORRUPT` | Replay refuses to replace the projection. Stop writes to the affected run, preserve the damaged data, and recover from a trusted backup. |

## Storage and concurrency

Each writer locks the run row with `SELECT FOR UPDATE` before reading the journal in a separate statement. Under PostgreSQL Read Committed, a writer that waited for the lock then reads the preceding writer's committed events. The same transaction commits new events, the watermark, the chain head, and the projection. GET and verification use read-only Repeatable Read transactions.

PostgreSQL hashes the UTF-8 text of versioned JSONB arrays with SHA-256. The plan and projection use separate arrays that include the run ID. The projection also includes a SQL NULL flag to distinguish an absent checkpoint from JSON `null`. Incremental replay stores a checkpoint. Full replay clears it.

The initial journal digest is the lowercase hexadecimal SHA-256 of `journal-v1|<runId>`. Each event stores the previous digest. Each new digest hashes the following UTF-8 fields in order, joined with a single `|` and no trailing newline.

```text
event-v1|runId|previousDigest|cursor|eventId|taskId|attempt|seq|kind|tokens
```

The integers use decimal notation. IDs and event kinds exclude the separator. The run row stores the final digest. These checks detect accidental changes. Anyone who controls the database can replace both the data and digests, or roll back the entire database to an older consistent state.
