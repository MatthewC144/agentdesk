package dev.agentdesk;

import dev.agentdesk.StreamHints.Mode;
import dev.agentdesk.StreamPages.Frame;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.ServletOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.springframework.mock.web.DelegatingServletOutputStream;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;

class EventStreamTest {
    // SQL is exercised by the two-JVM checks. Here supply already mapped pages,
    // including a row committed after the initial verification snapshot.
    private EventStream stream(Mode mode, boolean gap) {
        var db = new JdbcTemplate() {
            @Override @SuppressWarnings("unchecked")
            public <T> List<T> query(String sql, RowMapper<T> mapper, Object... args) {
                int after = (int) args[1];
                int last = Math.min(140, (int) args[2]);
                return (List<T>) IntStream.rangeClosed(after + 1, last)
                        .filter(i -> !gap || i != 65).limit(64).mapToObj(i -> new Frame(i, "{}")).toList();
            }
        };
        var pages = new StreamPages();
        var hints = new StreamHints(pages, null, mode, 6379);
        var runs = new RunService(db, null, true, hints) {
            @Override public Verification verify(String id) {
                return new Verification(id, 139, 139, 139, true, true, true, true, true, true, true);
            }
        };
        return new EventStream(db, runs, new SimpleMeterRegistry(), hints, pages);
    }

    @Test
    void zeroSecondResumeIsPagedAndFrozenAtVerificationInEveryMode() throws Exception {
        for (var mode : Mode.values()) {
            var stream = stream(mode, false);
            var output = new MockHttpServletResponse();
            stream.follow("r", 7, 0, output);
            var body = output.getContentAsString();
            assertEquals(IntStream.rangeClosed(8, 139).mapToObj(i -> "id: " + i).toList(),
                    body.lines().filter(line -> line.startsWith("id: ")).toList());
            assertFalse(body.contains("heartbeat"));
            assertEquals(3, stream.stats().queries());
            assertEquals(0, stream.stats().empty());
            assertEquals(0, stream.stats().active());
        }
    }

    @Test
    void gapAbortsBeforeLaterFramesAndReleasesTheRunAndSlot() throws Exception {
        var stream = stream(Mode.shared, true);
        var output = new MockHttpServletResponse();
        assertThrows(IOException.class, () -> stream.follow("r", 0, 15, output));
        var body = output.getContentAsString();
        assertTrue(body.contains("id: 64\n"));
        assertTrue(body.contains(": heartbeat\n"));
        assertFalse(body.contains("id: 66\n"));
        assertEquals(2, stream.stats().queries());
        assertEquals(0, stream.stats().trackedRuns());
        assertEquals(0, stream.stats().active());
    }

    @Test
    void blockedSocketCannotDelayAnotherFollowerOrPreventCleanup() throws Exception {
        var stream = stream(Mode.redis, true);
        var writing = new CountDownLatch(1);
        var unblock = new CountDownLatch(1);
        var slow = new MockHttpServletResponse() {
            @Override public ServletOutputStream getOutputStream() {
                return new DelegatingServletOutputStream(new OutputStream() {
                    @Override public void write(int b) throws IOException {
                        writing.countDown();
                        try {
                            unblock.await();
                        } catch (InterruptedException e) {
                            throw new IOException(e);
                        }
                        throw new IOException("disconnected");
                    }
                });
            }
        };
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var waiting = pool.submit(() -> assertThrows(IOException.class, () -> stream.follow("r", 0, 15, slow)));
            try {
                assertTrue(writing.await(2, TimeUnit.SECONDS));
                var fast = new MockHttpServletResponse();
                var other = pool.submit(() -> assertThrows(IOException.class,
                        () -> stream.follow("r", 0, 15, fast)));
                assertEquals("Noncontiguous event stream", other.get(2, TimeUnit.SECONDS).getMessage());
                assertTrue(fast.getContentAsString().contains("id: 64\n"));
                assertEquals(2, stream.stats().queries());
                assertEquals(1, stream.stats().active());
                assertEquals(1, stream.stats().trackedRuns());
            } finally {
                unblock.countDown();
            }
            assertEquals("disconnected", waiting.get(2, TimeUnit.SECONDS).getMessage());
        }
        assertEquals(0, stream.stats().active());
        assertEquals(0, stream.stats().trackedRuns());
    }

    @Test
    void invalidResumeCannotAllocateLaneOrReadAnyPages() {
        var stream = stream(Mode.pg, false);
        var ex = assertThrows(ResponseStatusException.class,
                () -> stream.follow("r", 140, 15, new MockHttpServletResponse()));
        assertEquals(400, ex.getStatusCode().value());
        assertEquals(0, stream.stats().queries());
        assertEquals(0, stream.stats().trackedRuns());
        assertEquals(0, stream.stats().active());
    }
}
