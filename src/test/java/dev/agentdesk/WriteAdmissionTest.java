package dev.agentdesk;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WriteAdmissionTest {
    @Test
    void nestedCallsConsumeOnlyTheirOwnRunAndReleaseAfterException() {
        var gate = new WriteAdmission(true);
        assertThrows(IllegalStateException.class, () ->
            gate.withPermit("a", () -> gate.withPermit("a", () ->
                gate.withPermit("a", () -> gate.withPermit("a", () -> {
                    assertThrows(WriteAdmission.Busy.class, () -> gate.withPermit("a", () -> 0));
                    assertEquals("independent", gate.withPermit("b", () -> "independent"));
                    throw new IllegalStateException("simulated rollback");
                })))));
        assertEquals(new WriteAdmission.Metrics(true, 0, 5, 1, 0), gate.metrics());
        assertTrue(gate.withPermit("a", () -> true));
    }

    @Test
    void interruptedWaiterCannotLeakALane() {
        var gate = new WriteAdmission(true);
        Thread.currentThread().interrupt();
        try {
            assertThrows(WriteAdmission.Busy.class, () -> gate.withPermit("interrupted", () -> 1));
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(0, gate.metrics().trackedRuns());
        } finally {
            Thread.interrupted();
        }
    }
}
