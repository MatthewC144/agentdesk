package dev.agentdesk;

import dev.agentdesk.Journal.*;
import dev.agentdesk.RunLog.Event;
import java.util.List;
import org.junit.jupiter.api.Test;

import static dev.agentdesk.RunLog.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

class JournalTest {
    private final Entry start = new Entry(1, new Event("start", "main", 1, 1, START, 0),
            "083d4ce692ede3099951fcf2b8d91337fa3079bf960d7daee2a09b8d4914f821");
    private final Entry usage = new Entry(2, new Event("usage", "main", 1, 2, USAGE, 42),
            "6982a2711ec7d92baee2e12d81723146c47d87d4a34aca6a57f1e7fb6297a95b");
    private final Entry end = new Entry(3, new Event("end", "main", 1, 3, SUCCEEDED, 0),
            "4e5e2d1963fb3eb1bd10cf274f65aa8b7c7edf1a71f402ca10965aa153c86cb8");
    private final Head head = new Head("demo", 3,
            "7a8b72d32ed1cd049c53ac1d72215fd21635ace31e555b7c2dd4fa6586a34733");

    @Test
    void persistedChainVerifiesFromTheBeginningAndFromTheTail() {
        new Head("demo", 0, start.previousDigest()).checkHistory(List.of());
        head.checkHistory(List.of(start, usage, end));
        head.checkTail(List.of(end));
        assertThrows(Corruption.class, () -> new Head("other", 3, head.digest()).checkTail(List.of(end)));
    }

    @Test
    void aValidTailCannotProveEarlierUsageOrIdentity() {
        head.checkTail(List.of(end));
        for (Event edited : List.of(new Event("usage", "main", 1, 2, USAGE, 43),
                                    new Event("replacement", "main", 1, 2, USAGE, 42))) {
            var changed = new Entry(2, edited, usage.previousDigest());
            assertEquals("JOURNAL_CORRUPT", assertThrows(Corruption.class,
                    () -> head.checkHistory(List.of(start, changed, end))).getMessage());
        }
        var changedTail = new Entry(3, new Event("end", "main", 1, 3, FAILED, 0), end.previousDigest());
        assertThrows(Corruption.class, () -> head.checkTail(List.of(changedTail)));
        assertThrows(Corruption.class, () -> head.checkHistory(List.of(start, usage, changedTail)));
    }

    @Test
    void truncatedHistoryAndInternalGapsHaveDistinctDiagnostics() {
        assertEquals("WATERMARK_MISMATCH", assertThrows(Corruption.class,
                () -> head.checkTail(List.of(usage))).getMessage());
        assertEquals("WATERMARK_MISMATCH", assertThrows(Corruption.class,
                () -> head.checkHistory(List.of(start, usage))).getMessage());
        assertEquals("JOURNAL_GAP", assertThrows(Corruption.class,
                () -> head.checkHistory(List.of(start, end))).getMessage());
    }
}
