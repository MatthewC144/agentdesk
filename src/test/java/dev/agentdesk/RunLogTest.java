package dev.agentdesk;

import dev.agentdesk.RunLog.*;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import static dev.agentdesk.RunLog.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

class RunLogTest {
    private final Task root = new Task("main", null);
    private final Task child = new Task("tool", "main");
    private final Plan plan = new Plan(List.of(root));
    private final RunLog log = new RunLog("r", plan);

    private Event event(String id, int attempt, int seq, Kind kind) {
        return new Event(id, "main", attempt, seq, kind, kind == USAGE ? 1_000_000_000L : 0);
    }

    @Test
    void planIsAnUnorderedSingleTree() {
        assertEquals(new Plan(List.of(root, child)), new Plan(List.of(child, root)));
        assertThrows(Invalid.class, () -> new Plan(List.of()));
        assertThrows(Invalid.class, () -> new Plan(List.of(root, root)));
        assertThrows(Invalid.class, () -> new Plan(List.of(root, new Task("x", null))));
        assertThrows(Invalid.class, () -> new Plan(List.of(root, new Task("x", "missing"))));
        assertThrows(Invalid.class, () -> new Plan(List.of(root, new Task("x", "y"), new Task("y", "x"))));
        assertThrows(Invalid.class, () -> new Task("x.y", null));
    }

    @Test
    void latestOutcomeDoesNotConcealMissingAttemptsOrDeclaredTasks() {
        var run = new RunLog("r", new Plan(List.of(child, root)));
        run.add(event("end", 2, 3, SUCCEEDED));
        var snapshot = run.snapshot();
        assertFalse(snapshot.complete());
        assertEquals(new TaskState("main", null, 2, Status.SUCCEEDED, false, 0,
                List.of(new Gap(1, List.of(1), true), new Gap(2, List.of(1, 2), false))),
                snapshot.tasks().getFirst());
        assertEquals(Status.UNSEEN, snapshot.tasks().getLast().status());
        run.add(event("start", 2, 1, START));
        run.add(event("usage", 2, 2, USAGE));
        run.add(event("retry", 1, 2, FAILED));
        run.add(event("first", 1, 1, START));
        assertTrue(run.snapshot().tasks().getFirst().complete());
        assertFalse(run.snapshot().complete());
        run.add(new Event("c1", "tool", 1, 1, START, 0));
        run.add(new Event("c2", "tool", 1, 2, FAILED, 0));
        assertTrue(run.snapshot().complete());
        assertEquals(Status.SUCCEEDED, run.snapshot().tasks().getFirst().status());
    }

    @Test
    void aNewAttemptCanReopenACompletedTask() {
        log.add(event("a", 1, 1, START));
        log.add(event("b", 1, 2, FAILED));
        assertTrue(log.snapshot().complete());
        log.add(event("c", 2, 2, USAGE));
        assertFalse(log.snapshot().complete());
        assertEquals(Status.UNKNOWN, log.snapshot().tasks().getFirst().status());
        log.add(event("d", 2, 1, START));
        assertEquals(Status.RUNNING, log.snapshot().tasks().getFirst().status());
        assertEquals(List.of(new Gap(2, List.of(), true)), log.snapshot().tasks().getFirst().gaps());
    }

    @Test
    void deliveryOrderAndDuplicatesPreserveLongTotalsAcrossRetries() {
        var events = new ArrayList<>(List.of(
                event("a", 1, 1, START), event("b", 1, 2, USAGE), event("c", 1, 3, FAILED),
                event("d", 2, 1, START), event("e", 2, 2, USAGE), event("f", 2, 3, USAGE),
                event("g", 2, 4, SUCCEEDED)));
        var expected = new Snapshot("r", 7, true, 3_000_000_000L, false, 7, false, List.of(
                new TaskState("main", null, 2, Status.SUCCEEDED, true, 3_000_000_000L, List.of())));
        var random = new Random(42);
        for (int i = 0; i < 100; i++) {
            Collections.shuffle(events, random);
            RunLog run = new RunLog("r", plan);
            for (Event e : events) {
                assertTrue(run.add(e));
                assertFalse(run.add(e));
            }
            assertEquals(expected, run.snapshot());
        }
    }

    @Test
    void rejectsConflictingIdsSlotsAndTerminalBoundsInEitherOrder() {
        log.add(event("id", 1, 3, USAGE));
        assertThrows(Conflict.class, () -> log.add(event("id", 1, 4, USAGE)));
        assertThrows(Conflict.class, () -> log.add(event("alias", 1, 3, USAGE)));
        assertThrows(Conflict.class, () -> log.add(event("early", 1, 2, FAILED)));
        log.add(event("end", 1, 5, FAILED));
        assertThrows(Conflict.class, () -> log.add(event("other", 1, 4, SUCCEEDED)));
        assertThrows(Conflict.class, () -> log.add(event("late", 1, 6, USAGE)));
        assertEquals(2, log.snapshot().cursor());
    }

    @Test
    void rejectsInvalidSequenceAndTokenValues() {
        assertThrows(Invalid.class, () -> event("a", 17, 1, START));
        assertThrows(Invalid.class, () -> event("a", 1, 2, START));
        assertThrows(Invalid.class, () -> event("a", 1, 1, FAILED));
        assertThrows(Invalid.class, () -> event("a", 1, 256, USAGE));
        assertThrows(Invalid.class, () -> new Event("a", "main", 1, 2, SUCCEEDED, 1));
        assertThrows(Invalid.class, () -> new Event("a", "main", 1, 2, USAGE, 0));
        assertThrows(Invalid.class, () -> new Event("a", "main", 1, 2, USAGE, 1_000_000_001L));
        assertThrows(Invalid.class, () -> log.add(new Event("a", "unknown", 1, 1, START, 0)));
    }

    @Test
    void unknownOnALateFailedAttemptPreservesTheKnownRetryTotal() {
        log.add(event("s2", 2, 1, START));
        log.add(new Event("u2", "main", 2, 2, USAGE, 42));
        log.add(event("e2", 2, 3, SUCCEEDED));
        assertFalse(log.snapshot().hasUnknownUsage());
        assertEquals(5, log.snapshot().minimumEventsToComplete());
        log.add(event("e1", 1, 3, FAILED));
        log.add(event("s1", 1, 1, START));
        var missing = event("u1", 1, 2, USAGE_UNKNOWN);
        assertTrue(log.add(missing));
        assertFalse(log.add(missing));
        Snapshot result = log.snapshot();
        assertTrue(result.complete());
        assertTrue(result.hasUnknownUsage());
        assertEquals(Status.SUCCEEDED, result.tasks().getFirst().status());
        assertEquals(42, result.observedTokens());
        assertThrows(Conflict.class, () -> log.add(new Event("u1", "main", 1, 2, USAGE, 7)));
        assertThrows(Conflict.class, () -> log.add(event("replacement", 1, 2, USAGE_ZERO)));
        assertEquals(result, log.snapshot());
    }

    @Test
    void zeroAndUnknownRequireTheReservedSlotAndZeroTokens() {
        for (Kind kind : List.of(USAGE_ZERO, USAGE_UNKNOWN)) {
            assertThrows(Invalid.class, () -> event("bad", 1, 3, kind));
            assertThrows(Invalid.class, () -> new Event("bad", "main", 1, 2, kind, 1));
            assertThrows(Invalid.class, () -> new Event("bad", "main", 1, 2, kind, -1));
        }
        log.add(event("zero", 1, 2, USAGE_ZERO));
        assertFalse(log.snapshot().hasUnknownUsage());
        assertEquals(0, log.snapshot().observedTokens());
        assertEquals(3, log.snapshot().minimumEventsToComplete());
    }

    @Test
    void sparseTerminalsCanExhaustCapacityBeforeTheLogIsFull() {
        var withChild = new RunLog("r", new Plan(List.of(root, child)));
        for (int attempt = 1; attempt <= 16; attempt++) {
            Event terminal = event("end" + attempt, attempt, 256, SUCCEEDED);
            log.add(terminal);
            withChild.add(terminal);
        }
        assertEquals(4096, log.snapshot().minimumEventsToComplete());
        assertFalse(log.snapshot().capacityExceeded());
        assertEquals(16, withChild.snapshot().cursor());
        assertEquals(4098, withChild.snapshot().minimumEventsToComplete());
        assertTrue(withChild.snapshot().capacityExceeded());
        withChild.add(event("late", 1, 1, START));
        assertEquals(4098, withChild.snapshot().minimumEventsToComplete());
    }

    @Test
    void restoredAttemptsAndFullHistoryAgreeOnEveryShuffledPrefix() {
        var mapper = new ObjectMapper();
        var events = new ArrayList<>(List.of(
                event("a", 1, 1, START), event("b", 1, 2, USAGE_UNKNOWN), event("c", 1, 3, FAILED),
                event("d", 2, 1, START), event("e", 2, 2, USAGE_ZERO), event("f", 2, 256, SUCCEEDED),
                event("g", 2, 129, USAGE), event("h", 2, 255, USAGE)));
        var random = new Random(7);
        for (int round = 0; round < 20; round++) {
            Collections.shuffle(events, random);
            RunLog replay = new RunLog("r", plan);
            RunLog incremental = new RunLog("r", plan);
            for (Event e : events) {
                var saved = mapper.readValue(mapper.writeValueAsString(incremental.checkpoint()), Checkpoint.class);
                incremental = RunLog.restore("r", plan, saved, List.of());
                replay.add(e);
                assertTrue(incremental.add(e));
                assertFalse(incremental.add(e));
                assertEquals(replay.snapshot(), incremental.snapshot());
            }
            Event retry = event("g", 2, 129, USAGE);
            var restored = RunLog.restore("r", plan, incremental.checkpoint(), List.of(retry));
            assertFalse(restored.add(retry));
            assertThrows(Conflict.class, () -> restored.add(event("g", 2, 128, USAGE)));
            assertThrows(Conflict.class, () -> restored.add(event("alias", 2, 255, USAGE)));
            assertThrows(Conflict.class, () -> restored.add(event("late", 1, 4, USAGE)));
            assertEquals(replay.snapshot(), restored.snapshot());
        }
    }

    @Test
    void duplicateRemainsIdempotentAtCapacity() {
        RunLog run = new RunLog("r", new Plan(List.of(root, child)));
        for (int a = 1; a <= 16; a++) {
            for (int seq = 1; seq <= 256; seq++) {
                Kind kind = seq == 1 ? START : seq == 256 ? SUCCEEDED : USAGE;
                run.add(event(a + "_" + seq, a, seq, kind));
            }
        }
        assertFalse(run.add(event("16_256", 16, 256, SUCCEEDED)));
        assertThrows(Conflict.class, () -> run.add(new Event("extra", "tool", 1, 1, START, 0)));
        assertEquals(4096, run.snapshot().cursor());
        assertEquals(4_064_000_000_000L, run.snapshot().observedTokens());
    }
}
