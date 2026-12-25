package dev.agentdesk;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;

@Component
final class StreamPages {
    static final int PAGE_SIZE = 64;
    record Frame(int cursor, String data) {}
    record Page(List<Frame> frames, long generation, long expires) {}

    private final ConcurrentHashMap<String, Lane> lanes = new ConcurrentHashMap<>();

    Lane join(String id) {
        return lanes.compute(id, (key, current) -> {
            var lane = current == null ? new Lane() : current;
            lane.readers++;
            return lane;
        });
    }

    void leave(String id) {
        lanes.computeIfPresent(id, (key, lane) -> --lane.readers == 0 ? null : lane);
    }

    int size() { return lanes.size(); }

    void signal(String id) {
        var lane = lanes.get(id);
        if (lane != null) lane.signal();
    }

    static final class Lane {
        private int readers;
        private final ReentrantLock loading = new ReentrantLock();
        private final LinkedHashMap<Integer, Page> pages = new LinkedHashMap<>();
        private final ReentrantLock changes = new ReentrantLock();
        private final java.util.concurrent.locks.Condition changed = changes.newCondition();
        private volatile long generation;

        // Serialize page fetches per run only. Neither SQL nor a slow socket blocks wakeups.
        Page read(int after, int head, int intervalMs, Supplier<List<Frame>> fetch) throws InterruptedException {
            loading.lockInterruptibly();
            try {
                var hit = pages.get(after);
                long observed = generation;
                long now = System.nanoTime();
                // Nonempty journal prefixes are immutable. Empty results need an expiry,
                // and must never hide the prefix already verified by a new subscriber.
                if (hit != null && (!hit.frames().isEmpty() ||
                        (head <= after && observed == hit.generation() && now < hit.expires()))) return hit;
                var page = new Page(List.copyOf(fetch.get()), observed, now + TimeUnit.MILLISECONDS.toNanos(intervalMs));
                pages.put(after, page);
                if (pages.size() > 8) pages.pollFirstEntry();
                return page;
            } finally {
                loading.unlock();
            }
        }

        void signal() {
            changes.lock();
            try {
                generation++;
                changed.signalAll();
            } finally {
                changes.unlock();
            }
        }

        void await(Page page, long deadline) throws InterruptedException {
            changes.lockInterruptibly();
            try {
                while (generation == page.generation()) {
                    long remaining = Math.min(deadline, page.expires()) - System.nanoTime();
                    if (remaining <= 0) return;
                    changed.awaitNanos(remaining);
                }
            } finally {
                changes.unlock();
            }
        }
    }
}
