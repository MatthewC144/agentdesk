package dev.agentdesk;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@EnableScheduling
class IntegrityAudit {
    private static final Logger log = LoggerFactory.getLogger(IntegrityAudit.class);
    private final JdbcTemplate db;
    private final RunService runs;
    private final TransactionTemplate tx;
    private final ObjectProvider<MeterRegistry> meters;
    private final boolean enabled;
    private final int intervalMs;
    private final LongAdder checked = new LongAdder();
    private final LongAdder invalid = new LongAdder();
    private final LongAdder errors = new LongAdder();

    record Job(String runId, long generation) {}
    record Result(String runId, String status, Integer cursor, String checkedAt) {}
    record Status(boolean enabled, int intervalMs, long checked, long invalid, long errors, List<Result> latest) {}

    IntegrityAudit(JdbcTemplate db, RunService runs, PlatformTransactionManager transactions,
                   ObjectProvider<MeterRegistry> meters, @Value("${AD_AUDIT:false}") boolean enabled,
                   @Value("${AD_AUDIT_MS:5000}") int intervalMs) {
        if (intervalMs < 50) throw new IllegalArgumentException("AD_AUDIT_MS must be at least 50");
        this.db = db;
        this.runs = runs;
        this.tx = new TransactionTemplate(transactions);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.tx.setTimeout(5);
        this.meters = meters;
        this.enabled = enabled;
        this.intervalMs = intervalMs;
    }

    @Scheduled(fixedDelayString = "${AD_AUDIT_MS:5000}")
    void tick() {
        if (!enabled) return;
        AtomicReference<Job> claimed = new AtomicReference<>();
        Boolean valid;
        try {
            valid = tx.execute(ignored -> {
                List<Job> jobs = db.query("""
                        SELECT run_id, generation FROM ad_audit WHERE due_at <= now()
                        ORDER BY due_at, run_id LIMIT 1 FOR UPDATE SKIP LOCKED
                        """, (rs, i) -> new Job(rs.getString(1), rs.getLong(2)));
                if (jobs.isEmpty()) return null;
                Job job = jobs.getFirst();
                claimed.set(job);
                var report = runs.verify(job.runId());
                finish(job, report.valid() ? "VALID" : "INVALID", report.committedCursor());
                return report.valid();
            });
        } catch (RuntimeException failure) {
            errors.increment();
            count("error");
            log.warn("Audit failed ({})", failure.getClass().getSimpleName());
            Job job = claimed.get();
            if (job != null) {
                // The first transaction rolled back. Never overwrite a peer's newer result.
                try {
                    tx.executeWithoutResult(ignored -> finish(job, "ERROR", null));
                } catch (RuntimeException retry) {
                    log.warn("Audit error could not be recorded ({})", retry.getClass().getSimpleName());
                }
            }
            return;
        }
        if (valid == null) return;
        checked.increment();
        if (!valid) invalid.increment();
        count(valid ? "valid" : "invalid");
    }

    private void finish(Job job, String status, Integer cursor) {
        db.update("""
                UPDATE ad_audit SET checked_at = clock_timestamp(), status = ?, checked_cursor = ?,
                    generation = generation + 1, due_at = clock_timestamp() + ? * interval '1 millisecond'
                WHERE run_id = ? AND generation = ?
                """, status, cursor, intervalMs, job.runId(), job.generation());
    }

    private void count(String outcome) {
        meters.ifAvailable(m -> m.counter("agentdesk.audit.checks", "outcome", outcome).increment());
    }

    @GetMapping("/ops/audit")
    Status status() {
        var rows = db.query("""
                SELECT run_id, status, checked_cursor, checked_at FROM ad_audit
                WHERE checked_at IS NOT NULL ORDER BY checked_at DESC, run_id LIMIT 10
                """, (rs, i) -> new Result(rs.getString(1), rs.getString(2),
                        rs.getObject(3, Integer.class), rs.getTimestamp(4).toInstant().toString()));
        return new Status(enabled, intervalMs, checked.sum(), invalid.sum(), errors.sum(), rows);
    }
}
