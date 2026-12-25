package dev.agentdesk;

import dev.agentdesk.RunLog.Event;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

final class Journal {
    static final class Corruption extends RuntimeException {
        Corruption(String code) { super(code); }
    }

    record Entry(int cursor, Event event, String previousDigest) {
        String digest(String id) {
            return hash("event-v1|" + id + "|" + previousDigest + "|" + cursor + "|" + event.eventId()
                    + "|" + event.taskId() + "|" + event.attempt() + "|" + event.seq()
                    + "|" + event.kind().name() + "|" + event.tokens());
        }
    }

    static String seed(String id) {
        return hash("journal-v1|" + id);
    }

    private static String hash(String value) {
        try {
            byte[] bytes = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    record Head(String id, int cursor, String digest) {
        void checkTail(List<Entry> tail) {
            if (cursor != tailCursor(tail)) throw new Corruption("WATERMARK_MISMATCH");
            String actual = tail.isEmpty() ? seed(id) : tail.getLast().digest(id);
            if (!digest.equals(actual)) throw new Corruption("JOURNAL_CORRUPT");
        }

        void checkHistory(List<Entry> rows) {
            if (cursor != tailCursor(rows)) throw new Corruption("WATERMARK_MISMATCH");
            if (cursor != rows.size()) throw new Corruption("JOURNAL_GAP");
            String previous = seed(id);
            for (Entry entry : rows) {
                if (!entry.previousDigest().equals(previous)) throw new Corruption("JOURNAL_CORRUPT");
                previous = entry.digest(id);
            }
            if (!digest.equals(previous)) throw new Corruption("JOURNAL_CORRUPT");
        }
    }

    static int tailCursor(List<Entry> rows) {
        return rows.isEmpty() ? 0 : rows.getLast().cursor();
    }
}
