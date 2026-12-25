package dev.agentdesk;

import dev.agentdesk.Journal.*;
import dev.agentdesk.RunLog.*;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@Service
public class RunService {
    private final JdbcTemplate db;
    private final ObjectMapper json;
    private final boolean incremental;
    private final StreamHints hints;

    RunService(JdbcTemplate db, ObjectMapper json, @Value("${agentdesk.incremental}") boolean incremental, StreamHints hints) {
        this.hints = hints;
        this.db = db;
        this.json = json;
        this.incremental = incremental;
    }

    @Transactional
    public Snapshot create(String id, Plan plan) {
        Snapshot empty = new RunLog(id, plan).snapshot();
        limitLockWait();
        int inserted = db.update("""
                INSERT INTO ad_run(run_id, tasks, snapshot, committed_cursor,
                                   manifest_digest, projection_digest, journal_digest)
                SELECT id, plan, state, 0, ad_manifest(id, plan), ad_projection(id, state, NULL), ?
                FROM (VALUES (?::text, ?::jsonb, ?::jsonb)) AS input(id, plan, state)
                ON CONFLICT (run_id) DO NOTHING
                """, Journal.seed(id), id, json.writeValueAsString(plan), json.writeValueAsString(empty));
        if (inserted == 1) return empty;
        StoredRun run = load(id, true);
        Snapshot state = checkedSnapshot(run);
        if (!plan.equals(json.readValue(run.tasks(), Plan.class))) throw new Conflict("Run plan is immutable");
        return state;
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Snapshot get(String id) {
        RunLog.checkId(id);
        return checkedSnapshot(load(id, false));
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Plan plan(String id) {
        RunLog.checkId(id);
        StoredRun run = load(id, false);
        run.requireManifest();
        return json.readValue(run.tasks(), Plan.class);
    }

    private void limitLockWait() {
        db.execute("SET LOCAL lock_timeout = '350ms'");
    }

    private record StoredRun(Head head, String tasks, String snapshot, String checkpoint,
                             boolean manifestValid, boolean projectionValid) {
        void requireManifest() {
            if (!manifestValid) throw new Corruption("MANIFEST_CORRUPT");
        }
    }

    private StoredRun load(String id, boolean lock) {
        String sql = """
                SELECT tasks, snapshot, checkpoint, committed_cursor, journal_digest,
                       manifest_digest = ad_manifest(run_id, tasks) AS manifest_valid,
                       projection_digest = ad_projection(run_id, snapshot, checkpoint) AS projection_valid
                FROM ad_run WHERE run_id = ?
                """;
        var rows = db.query(sql + (lock ? " FOR UPDATE" : ""), (rs, i) -> new StoredRun(
                new Head(id, rs.getInt("committed_cursor"), rs.getString("journal_digest")),
                rs.getString("tasks"), rs.getString("snapshot"), rs.getString("checkpoint"),
                rs.getBoolean("manifest_valid"), rs.getBoolean("projection_valid")), id);
        if (rows.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown run");
        return rows.getFirst();
    }

    private Snapshot checkedSnapshot(StoredRun run) {
        run.requireManifest();
        run.head().checkTail(entries(run.head().id(), true));
        if (!run.projectionValid()) throw new Corruption("PROJECTION_CORRUPT");
        Snapshot state = json.readValue(run.snapshot(), Snapshot.class);
        if (state.cursor() != run.head().cursor()) throw new Corruption("PROJECTION_CORRUPT");
        return state;
    }

    @Transactional
    public Snapshot append(String id, List<Event> batch) {
        if (batch.isEmpty() || batch.size() > 128) throw new Invalid("Expected 1 to 128 events");
        return write(id, batch);
    }

    @Transactional
    public Snapshot replay(String id) {
        return write(id, List.of());
    }

    private static Event event(ResultSet rs) throws SQLException {
        return new Event(rs.getString("event_id"), rs.getString("task_id"),
                rs.getInt("attempt"), rs.getInt("seq"), Kind.valueOf(rs.getString("kind")),
                rs.getLong("tokens"));
    }

    private List<Entry> entries(String id, boolean tailOnly) {
        String sql = """
                SELECT cursor, event_id, task_id, attempt, seq, kind, tokens, previous_digest
                FROM ad_event WHERE run_id = ? ORDER BY cursor
                """;
        return db.query(sql + (tailOnly ? " DESC LIMIT 1" : ""),
                (rs, i) -> new Entry(rs.getInt("cursor"), event(rs), rs.getString("previous_digest")), id);
    }

    private RunLog rebuild(StoredRun run, List<Entry> rows) {
        run.requireManifest();
        run.head().checkHistory(rows);
        RunLog log = new RunLog(run.head().id(), json.readValue(run.tasks(), Plan.class));
        for (Entry row : rows) log.add(row.event());
        return log;
    }

    record Verification(String runId, int committedCursor, int tailCursor, int eventCount,
                        boolean manifestValid, boolean watermarkValid, boolean cursorsContinuous,
                        boolean journalValid, boolean projectionValid, boolean replayMatches, boolean valid) {}

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Verification verify(String id) {
        RunLog.checkId(id);
        StoredRun run = load(id, false);
        List<Entry> rows = entries(id, false);
        int tail = Journal.tailCursor(rows);
        int committed = run.head().cursor();
        boolean validJournal;
        boolean matches;
        try {
            RunLog rebuilt = rebuild(run, rows);
            validJournal = true;
            matches = Boolean.TRUE.equals(db.queryForObject("""
                    SELECT snapshot = ?::jsonb AND (checkpoint IS NULL OR checkpoint = ?::jsonb)
                    FROM ad_run WHERE run_id = ?
                    """, Boolean.class, json.writeValueAsString(rebuilt.snapshot()),
                    json.writeValueAsString(rebuilt.checkpoint()), id));
        } catch (Corruption error) {
            validJournal = false;
            matches = false;
        }
        return new Verification(id, committed, tail, rows.size(), run.manifestValid(), committed == tail,
                tail == rows.size(), validJournal, run.projectionValid(), matches, matches && run.projectionValid());
    }

    private RunLog restore(String id, StoredRun run, List<Event> batch) {
        String params = String.join(",", Collections.nCopies(batch.size(), "?"));
        var args = new ArrayList<String>();
        args.add(id);
        for (Event e : batch) args.add(e.eventId());
        var matches = db.query("""
                SELECT event_id, task_id, attempt, seq, kind, tokens FROM ad_event
                WHERE run_id = ? AND event_id IN (%s)
                """.formatted(params), (rs, i) -> event(rs), args.toArray());
        return RunLog.restore(id, json.readValue(run.tasks(), Plan.class),
                json.readValue(run.checkpoint(), Checkpoint.class), matches);
    }

    private Snapshot write(String id, List<Event> batch) {
        RunLog.checkId(id);
        limitLockWait();
        StoredRun run = load(id, true);
        boolean replay = batch.isEmpty();
        Snapshot current = replay ? null : checkedSnapshot(run);
        RunLog log = incremental && !replay && run.checkpoint() != null
                ? restore(id, run, batch) : rebuild(run, entries(id, false));
        if (!replay && !log.snapshot().equals(current)) throw new Corruption("PROJECTION_CORRUPT");

        List<Event> fresh = batch.stream().filter(log::add).toList();
        if (!replay && fresh.isEmpty()) return current;
        int cursor = run.head().cursor();
        String digest = run.head().digest();
        if (!fresh.isEmpty()) {
            var rows = new ArrayList<Object[]>();
            for (Event e : fresh) {
                rows.add(new Object[]{id, ++cursor, e.eventId(), e.taskId(), e.attempt(), e.seq(),
                        e.kind().name(), e.tokens(), digest});
                digest = new Entry(cursor, e, digest).digest(id);
            }
            db.batchUpdate("""
                    INSERT INTO ad_event(run_id, cursor, event_id, task_id, attempt, seq, kind, tokens, previous_digest)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, rows);
        }
        Snapshot state = log.snapshot();
        String checkpoint = incremental ? json.writeValueAsString(log.checkpoint()) : null;
        db.update("""
                UPDATE ad_run SET snapshot = p.state, checkpoint = p.saved,
                    projection_digest = ad_projection(run_id, p.state, p.saved),
                    committed_cursor = ?, journal_digest = ?
                FROM (VALUES (?::jsonb, ?::jsonb)) AS p(state, saved)
                WHERE run_id = ?
                """, cursor, digest, json.writeValueAsString(state), checkpoint, id);
        if (!fresh.isEmpty()) hints.afterCommit(id);
        return state;
    }
}
