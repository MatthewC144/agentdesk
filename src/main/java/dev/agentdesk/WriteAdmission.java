package dev.agentdesk;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
final class WriteAdmission {
    static final class Busy extends RuntimeException {}

    private static final class Lane {
        final Semaphore permits = new Semaphore(4, true);
        int references;
    }

    private final ConcurrentHashMap<String,Lane> lanes = new ConcurrentHashMap<>();
    private final boolean enabled;
    private final LongAdder admitted = new LongAdder();
    private final LongAdder rejected = new LongAdder();
    private final LongAdder lockTimeouts = new LongAdder();

    WriteAdmission(@Value("${AD_WRITE_GUARD:true}") boolean enabled) {
        this.enabled = enabled;
    }

    record Metrics(boolean writeGuard, int trackedRuns, long admittedWrites,
                   long admissionRejections, long lockTimeouts) {}

    Metrics metrics() {
        return new Metrics(enabled, lanes.size(), admitted.sum(), rejected.sum(), lockTimeouts.sum());
    }

    void recordTimeout() {
        lockTimeouts.increment();
    }

    private Busy busy() {
        rejected.increment();
        return new Busy();
    }

    <T> T withPermit(String id, Supplier<T> transaction) {
        RunLog.checkId(id);
        if (!enabled) {
            admitted.increment();
            return transaction.get();
        }
        // Register waiters before borrowing JDBC connections. Refcounts change only under compute.
        Lane lane = lanes.compute(id, (key, existing) -> {
            Lane current = existing == null ? new Lane() : existing;
            if (current.references >= 28) throw busy();
            current.references++;
            return current;
        });
        boolean acquired = false;
        try {
            acquired = lane.permits.tryAcquire(180, TimeUnit.MILLISECONDS);
            if (!acquired) throw busy();
            admitted.increment();
            return transaction.get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw busy();
        } finally {
            if (acquired) lane.permits.release();
            lanes.compute(id, (key, current) -> --current.references == 0 ? null : current);
        }
    }
}
