package dev.agentdesk;

import dev.agentdesk.StreamPages.Frame;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionSynchronizationUtils;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(5)
class StreamPagesTest {
    @Test
    void concurrentTailReadersShareOneQueryAndReleaseTheLastReference() throws Exception {
        var pages = new StreamPages();
        var lane = pages.join("r");
        var reads = new AtomicInteger();
        var start = new CountDownLatch(1);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var followers = java.util.stream.IntStream.range(0, 31).mapToObj(i -> threads.submit(() -> {
                var joined = pages.join("r");
                try {
                    start.await();
                    return joined.read(4, 4, 30_000, () -> {
                        reads.incrementAndGet();
                        return List.of();
                    });
                } finally {
                    pages.leave("r");
                }
            })).toList();
            start.countDown();
            for (var reader : followers) assertTrue(reader.get().frames().isEmpty());
        }
        assertEquals(1, reads.get());
        assertEquals(1, pages.size());
        assertSame(lane, pages.join("r"));
        pages.leave("r");
        pages.leave("r");
        pages.signal("r");
        assertEquals(0, pages.size());
    }

    @Test
    void hintDuringQueryInvalidatesEmptyResultAndPreventsLostWakeup() throws Exception {
        var pages = new StreamPages();
        var lane = pages.join("r");
        var page = lane.read(0, 0, 30_000, () -> {
            pages.signal("r");
            return List.of();
        });
        lane.await(page, System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
        var fresh = lane.read(0, 0, 30_000, () -> List.of(new Frame(1, "{}")));
        assertEquals(1, fresh.frames().getFirst().cursor());
    }

    @Test
    void onlyAnUnexpiredEmptyPageMayHideUnverifiedNewRows() throws Exception {
        var pages = new StreamPages();
        var lane = pages.join("r");
        var page = lane.read(0, 0, 30_000, List::of);
        pages.signal("other");
        assertSame(page, lane.read(0, 0, 30_000, () -> fail("unexpected query")));
        assertFalse(lane.read(0, 1, 30_000, () -> List.of(new Frame(1, "{}"))).frames().isEmpty());
        lane.read(1, 1, 0, List::of);
        assertFalse(lane.read(1, 1, 0, () -> List.of(new Frame(2, "{}"))).frames().isEmpty());
    }

    @Test
    void slowReaderRetainsItsPageAndRefetchesEvictedCursors() throws Exception {
        var lane = new StreamPages().join("r");
        var held = lane.read(0, 1, 1000, () -> List.of(new Frame(1, "{}")));
        for (int i = 1; i <= 9; i++) {
            int next = i + 1;
            lane.read(i, next, 1000, () -> List.of(new Frame(next, "{}")));
        }
        assertEquals(List.of(new Frame(1, "{}")), held.frames());
        var reads = new AtomicInteger();
        var next = lane.read(1, 10, 1000, () -> {
            reads.incrementAndGet();
            return List.of(new Frame(2, "{}"));
        });
        assertEquals(1, reads.get());
        assertEquals(2, next.frames().getFirst().cursor());
    }

    @Test
    void rollbackEnqueuesNothingAndAnAbsentPublisherCannotBlockCommit() {
        for (var mode : List.of(StreamHints.Mode.pg, StreamHints.Mode.redis)) {
            var hints = new StreamHints(new StreamPages(), null, mode, 6379);
            TransactionSynchronizationManager.initSynchronization();
            try {
                hints.afterCommit("rolled-back");
                TransactionSynchronizationUtils.triggerAfterCompletion(
                        org.springframework.transaction.support.TransactionSynchronization.STATUS_ROLLED_BACK);
            } finally {
                TransactionSynchronizationManager.clearSynchronization();
            }
            TransactionSynchronizationManager.initSynchronization();
            try {
                for (int i = 0; i < 257; i++) hints.afterCommit("committed");
                assertEquals(0, hints.dropped.sum());
                TransactionSynchronizationUtils.triggerAfterCommit();
                assertEquals(1, hints.dropped.sum());
            } finally {
                TransactionSynchronizationManager.clearSynchronization();
            }
        }
    }
}
