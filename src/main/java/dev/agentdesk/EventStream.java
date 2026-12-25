package dev.agentdesk;

import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;
import dev.agentdesk.StreamPages.*;
import dev.agentdesk.StreamHints.Mode;

@RestController
final class EventStream {
    private final JdbcTemplate db;
    private final RunService runs;
    private final StreamHints hints;
    private final StreamPages pages;
    private final LongAdder queries = new LongAdder();
    private final LongAdder empty = new LongAdder();
    private final Semaphore capacity = new Semaphore(32);

    private final io.micrometer.core.instrument.Counter framesSent;

    int active() {
        return 32 - capacity.availablePermits();
    }

    EventStream(JdbcTemplate db, RunService runs, io.micrometer.core.instrument.MeterRegistry meters,
                StreamHints hints, StreamPages pages) {
        this.hints = hints;
        this.pages = pages;
        framesSent = meters.counter("agentdesk.sse.frames");
        this.runs = runs;
        this.db = db;
    }

    record Stats(Mode mode, long queries, long empty, boolean ready, long received, long published,
                 long failures, long dropped, int active, int trackedRuns) {}

    @GetMapping("/stream-stats")
    Stats stats() {
        return new Stats(hints.mode, queries.sum(), empty.sum(), hints.ready, hints.received.sum(),
                hints.published.sum(), hints.failures.sum(), hints.dropped.sum(), active(), pages.size());
    }

    private List<Frame> query(String id, int after, int upper) {
        queries.increment();
        var frames = db.query("""
                SELECT cursor, json_build_object(
                    'eventId',event_id,'taskId',task_id,'attempt',attempt,
                    'seq',seq,'kind',kind,'tokens',tokens)::text
                FROM ad_event WHERE run_id=? AND cursor>? AND cursor<=?
                ORDER BY cursor LIMIT 64
                """, (rs,i) -> new Frame(rs.getInt(1),rs.getString(2)), id, after, upper);
        if (frames.isEmpty()) empty.increment();
        return frames;
    }

    @GetMapping(value="/runs/{id}/stream", produces="text/event-stream")
    void follow(@PathVariable String id,
                @RequestHeader(name="Last-Event-ID", defaultValue="0") int after,
                @RequestParam(defaultValue="15") int seconds,
                HttpServletResponse response) throws IOException, InterruptedException {
        if (!id.matches("[A-Za-z0-9_-]{1,64}")) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        if (seconds < 0 || seconds > 30 || after < 0)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        if (!capacity.tryAcquire()) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
        Lane lane = null;
        try {
            // Verify the starting prefix once. Polling still reads only new rows.
            var verified = runs.verify(id);
            if (!verified.journalValid()) {
                throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Journal integrity failure");
            }
            int head = verified.committedCursor();
            if (after > head) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
            if (seconds > 0 && hints.mode != Mode.poll) lane = pages.join(id);
            response.setContentType("text/event-stream;charset=UTF-8");
            response.setHeader("Cache-Control", "no-store");
            response.setHeader("X-Accel-Buffering","no");
            var out = response.getOutputStream();
            long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
            long heartbeat = System.nanoTime();
            while (true) {
                // Drain the committed prefix even for a zero-second catch-up request.
                int upper = seconds == 0 ? head : Integer.MAX_VALUE;
                Page page;
                if (lane == null) {
                    page = new Page(query(id, after, upper), 0, 0);
                } else {
                    int cursor = after;
                    page = lane.read(cursor, head, hints.mode == Mode.shared ? 250 : 1000,
                            () -> query(id, cursor, upper));
                }
                var frames = page.frames();
                if (frames.isEmpty() && after < head) throw new IOException("Committed prefix unavailable");
                for (var frame : frames) {
                    if (frame.cursor() != after + 1) throw new IOException("Noncontiguous event stream");
                    out.print("id: " + frame.cursor() + "\nevent: agent\ndata: " + frame.data() + "\n\n");
                    after = frame.cursor();
                }
                if (System.nanoTime() >= heartbeat && seconds > 0) {
                    out.print(": heartbeat\n\n");
                    heartbeat = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                }
                out.flush();
                framesSent.increment(frames.size());
                if (after >= head && System.nanoTime() >= deadline) return;
                if (frames.size() < StreamPages.PAGE_SIZE && after >= head) {
                    if (lane == null) Thread.sleep(250);
                    else lane.await(page, Math.min(deadline, heartbeat));
                }
            }
        } finally {
            if (lane != null) pages.leave(id);
            capacity.release();
        }
    }
}
