# Recovery acceptance criteria

The 0.4 reliability study uses a dedicated PostgreSQL volume, two local JVMs, and synthetic records. Inject faults only into disposable copies.

1. Persist normalized digests and acknowledgments in SQLite. Confirm each batch and remove it from the outbox in one transaction. Reject ambiguous delivery, missing receipt ranges, and conflicting payloads. A reported unknown token count is valid.
2. Stop writes and seal the complete run list and cutoff. Pin the seal digest outside the ledger. Reject missing runs and outdated seals. A digest alone cannot reconstruct an event.
3. Restore an isolated backup with six of eight acknowledged events. Require external reconciliation to catch the two missing records even if internal replay succeeds. Reimport the originals twice. Recheck the event set and restart consumers from cursor zero.
4. Track JVM, stream, and database metrics. Coordinate background scans in PostgreSQL. Keep scans read-only and disabled by default if p95 regresses over 10% or the evidence is inconclusive.
5. Compare hot and distributed writes, monitoring cost, and a sustained run. Verify consistency before interpreting throughput. Preserve the old volume for migration rollback.

See [restore instructions](restore.md), [audit behavior](audit.md), and [measured results](review.md).
