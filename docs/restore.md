# Validate a recovery point before reopening writes

A valid journal can still be stale. Keep a separate trusted target for the exact frozen SDK ledger. The target describes one queue and every run represented in that queue. It cannot account for other SDK queues, native runs, events never captured or confirmations after the cutoff.

## Prepare trusted evidence

Use only your own trusted PostgreSQL 16 dumps. A database dump can contain executable SQL. A digest checks identity only if the expected digest was obtained independently and is protected from rollback. Use a private directory outside the source tree. Run from the project root on the same trusted Mac or Linux host with local Docker, Java 21+ and Python 3.10+. Ensure space for an extra database in Docker memory. Never use the disposable copy for persistent storage.

1. Stop producers and other writers. Let the single sender drain and inspect dead or pending batches. Stop the sender. Preserve the SQLite queue with its original permissions. Keep it frozen until the seal is recorded.
2. Stop the application and audit workers. Keep the Compose database running. If necessary, use `./agentdesk db` on the correct project and existing volume. Preserve the original local key. Never point the upgraded server at an unversioned database.
3. Seal the queue and take a logical database backup. The backup command targets the running db container of this Compose project. Store the printed pins in a separate trusted register identified by queue, scope and time. Do not calculate an expected pin from the candidate files during recovery.

~~~sh
umask 077
folder=$(mktemp -d)
./agentdesk reconcile seal --db .agentdesk/outbox/queue.sqlite3 --output "$folder/seal.json"
./agentdesk vault backup --output "$folder/agentdesk.dump"
~~~

Move both files into protected storage. Keep more than one recovery point. A failed or partial export is unusable. Use fresh paths on retry. Neither command stops external writers.

## Rehearse a restore

Select the backup pin for the copy you plan to restore and the seal pin for the **desired recovery target**. Only a pin recorded after the last expected acknowledgment can detect that acknowledgment's absence.

~~~sh
./agentdesk vault inspect --backup "$folder/agentdesk.dump" \
  --backup-sha256 "${BACKUP_PIN:?Supply trusted dump pin}" \
  --seal "$folder/seal.json" --sha256 "${TARGET_PIN:?Supply independent target pin}"
~~~

The command checks the dump digest before import. It restores into a new memory-backed PostgreSQL container in one transaction, runs a loopback JVM with a SELECT-only login, checks every restored journal and compares the selected SDK evidence. It stops the clone on exit. A nonzero exit or missing report blocks acceptance. A zero exit covers only the sealed SDK runs and the internal consistency of the other journals present. A whole missing native run is outside this proof.

| Observation | Operator action |
| --- | --- |
| Untrusted, omitted or incomplete evidence | Hold writes. Retrieve the target record. A null loss count means unknown. |
| Confirmed events missing | Recover the original normalized events from a trusted source. Use the original IDs, mapping and payload. Never rerun external tools. |
| Conflict, unexpected event, damaged journal or failed migration | Preserve both versions. Inspect the source history or select a different backup. Do not overwrite events. |
| Unconfirmed delivery | Inspect the dead letter and compare the source to the server. Resolve with the original IDs before sealing a new target. |
| Complete match | Reset consumers to cursor zero and deduplicate by run and event ID. A repaired journal may have a different order. Separately decide whether to promote a durable copy. |

The CLI has no authority to promote a database, change routing or resume producers. Test repairs on a separate isolated writable copy. Repeat the read-only check against a new backup after a repair. Hashes alone cannot replace lost payloads.

## Migrate an isolated 0.3 copy

Use `--from-v03` on the inspect command for a trusted, unversioned 0.3 dump. Flyway V1 describes that schema. V2 adds a scheduling table, fills existing run IDs and schedules new runs with a trigger. A fresh 0.5 volume runs both migrations. Normal startup refuses a nonempty unversioned schema.

The rehearsal compares schema-only dumps with a reference database on the same PostgreSQL image. It refuses schema drift, verifies each journal before migration, explicitly baselines only the isolated clone at V1, runs V2 and verifies again. Retain the old JAR, volume, queue and key for rollback. An old queue cannot retroactively supply ACK history. Without separate evidence, a migration alone cannot prove that every event survived. Use a new 0.5 queue.

## Reproduce the counterexamples

~~~sh
python3 -Bu tools/restore_check.py
python3 -Bu tools/legacy_check.py /path/to/trusted/agentdesk-0.3.0.jar
~~~

The second command is optional. It uses a real older server with a new external receipt witness. The first command uses independent expected event fixtures and forces an older valid backup, omitted run, wrong seal, conflicting event, pending batch, reordered replay and unknown legacy schema. See the [drill records](../evidence/restore.jsonl).
