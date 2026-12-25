package dev.agentdesk;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

final class RunLog {
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final int MAX_EVENTS = 4096;

    static final class Invalid extends RuntimeException {
        Invalid(String message) { super(message); }
    }

    static final class Conflict extends RuntimeException {
        Conflict(String message) { super(message); }
    }

    static void checkId(String id) {
        if (id == null || !ID.matcher(id).matches()) {
            throw new Invalid("IDs must match " + ID);
        }
    }

    record Task(String taskId, String parentId) {
        Task {
            checkId(taskId);
            if (parentId != null) checkId(parentId);
        }
    }

    record Plan(List<Task> tasks, String sourceDigest) {
        Plan(List<Task> tasks) {
            this(tasks, null);
        }

        Plan {
            if (sourceDigest != null && !sourceDigest.matches("[0-9a-f]{64}")) {
                throw new Invalid("Expected lowercase SHA-256 digest");
            }
            if (tasks.isEmpty() || tasks.size() > 32) throw new Invalid("Expected 1 to 32 tasks");
            var parents = new HashMap<String, String>();
            int roots = 0;
            for (Task task : tasks) {
                if (parents.containsKey(task.taskId())) throw new Invalid("Duplicate task");
                parents.put(task.taskId(), task.parentId());
                if (task.parentId() == null) roots++;
            }
            if (roots != 1) throw new Invalid("Expected exactly one root");
            for (String id : parents.keySet()) {
                var path = new HashSet<String>();
                while (id != null) {
                    if (!parents.containsKey(id)) throw new Invalid("Unknown parent");
                    if (!path.add(id)) throw new Invalid("Cycle in task tree");
                    id = parents.get(id);
                }
            }
            tasks = tasks.stream().sorted(Comparator.comparing(Task::taskId)).toList();
        }
    }

    enum Kind { START, USAGE, USAGE_ZERO, USAGE_UNKNOWN, SUCCEEDED, FAILED }
    enum Status { UNSEEN, UNKNOWN, RUNNING, SUCCEEDED, FAILED }

    record Event(String eventId, String taskId, int attempt, int seq, Kind kind, long tokens) {
        Event {
            checkId(eventId);
            checkId(taskId);
            if (attempt < 1 || attempt > 16 || seq < 1 || seq > 256) {
                throw new Invalid("Attempt or sequence out of range");
            }
            boolean valid = switch (kind) {
                case START -> seq == 1 && tokens == 0;
                case USAGE -> seq > 1 && seq < 256 && tokens > 0 && tokens <= 1_000_000_000;
                case USAGE_ZERO, USAGE_UNKNOWN -> seq == 2 && tokens == 0;
                case SUCCEEDED, FAILED -> seq > 1 && tokens == 0;
            };
            if (!valid) throw new Invalid("Invalid sequence or token count for " + kind);
        }
    }

    record Snapshot(String runId, int cursor, boolean complete, long observedTokens, boolean hasUnknownUsage,
                    int minimumEventsToComplete, boolean capacityExceeded, List<TaskState> tasks) {}
    record TaskState(String taskId, String parentId, int latestAttempt, Status status,
                     boolean complete, long observedTokens, List<Gap> gaps) {}
    record Gap(int attempt, List<Integer> missingSeq, boolean missingTerminal) {
        int requiredEvents() {
            return missingSeq.size() + (missingTerminal ? 1 : 0);
        }
    }

    record Checkpoint(List<SavedAttempt> attempts, boolean hasUnknownUsage) {}
    record SavedAttempt(String taskId, int attempt, byte[] occupied, long tokens, Status terminal) {}

    private static final class Attempt {
        final BitSet seen = new BitSet();
        long tokens;
        Status terminal;

        void add(Event event) {
            int seq = event.seq();
            if (seen.get(seq)) throw new Conflict("Sequence slot is immutable");
            if (terminal != null && seq >= seen.length()) throw new Conflict("Event after terminal");
            if (event.kind() == Kind.SUCCEEDED || event.kind() == Kind.FAILED) {
                if (seq < seen.length()) throw new Conflict("Terminal before existing event");
                terminal = event.kind() == Kind.SUCCEEDED ? Status.SUCCEEDED : Status.FAILED;
            }
            seen.set(seq);
            tokens += event.tokens();
        }

        Status status() {
            if (terminal != null) return terminal;
            return seen.get(1) ? Status.RUNNING : Status.UNKNOWN;
        }

        List<Integer> missing() {
            int high = Math.max(1, seen.length() - 1);
            return IntStream.rangeClosed(1, high).filter(i -> !seen.get(i)).boxed().toList();
        }
    }

    private final String runId;
    private final Plan plan;
    private int cursor;
    private boolean hasUnknownUsage;
    private final Map<String, Event> byId = new HashMap<>();
    private final Map<String, TreeMap<Integer, Attempt>> histories = new TreeMap<>();

    RunLog(String runId, Plan plan) {
        checkId(runId);
        this.runId = runId;
        this.plan = plan;
        for (Task task : plan.tasks()) histories.put(task.taskId(), new TreeMap<>());
    }

    Checkpoint checkpoint() {
        var saved = new ArrayList<SavedAttempt>();
        histories.forEach((taskId, attempts) -> attempts.forEach((number, attempt) ->
                saved.add(new SavedAttempt(taskId, number, attempt.seen.toByteArray(),
                        attempt.tokens, attempt.terminal))));
        return new Checkpoint(saved, hasUnknownUsage);
    }

    // The ID index is scoped to this batch. Occupied slots cover the entire committed prefix.
    static RunLog restore(String id, Plan plan, Checkpoint checkpoint, List<Event> matchingIds) {
        var log = new RunLog(id, plan);
        log.hasUnknownUsage = checkpoint.hasUnknownUsage();
        for (SavedAttempt saved : checkpoint.attempts()) {
            var attempt = new Attempt();
            attempt.seen.or(BitSet.valueOf(saved.occupied()));
            attempt.tokens = saved.tokens();
            attempt.terminal = saved.terminal();
            log.cursor += attempt.seen.cardinality();
            log.histories.get(saved.taskId()).put(saved.attempt(), attempt);
        }
        for (Event prior : matchingIds) log.byId.put(prior.eventId(), prior);
        return log;
    }

    boolean add(Event event) {
        Event prior = byId.get(event.eventId());
        if (event.equals(prior)) return false;
        if (prior != null) throw new Conflict("Event ID already has different content");
        var attempts = histories.get(event.taskId());
        if (attempts == null) throw new Invalid("Undeclared task");
        if (cursor == MAX_EVENTS) throw new Conflict("Run event limit reached");
        attempts.computeIfAbsent(event.attempt(), key -> new Attempt()).add(event);
        byId.put(event.eventId(), event);
        cursor++;
        if (event.kind() == Kind.USAGE_UNKNOWN) hasUnknownUsage = true;
        return true;
    }

    Snapshot snapshot() {
        var tasks = plan.tasks().stream().map(this::taskState).toList();
        int minimum = cursor + tasks.stream().flatMap(task -> task.gaps().stream())
                .mapToInt(Gap::requiredEvents).sum();
        return new Snapshot(runId, cursor, minimum == cursor,
                tasks.stream().mapToLong(TaskState::observedTokens).sum(), hasUnknownUsage,
                minimum, minimum > MAX_EVENTS, tasks);
    }

    private TaskState taskState(Task task) {
        var attempts = histories.get(task.taskId());
        int latest = attempts.isEmpty() ? 0 : attempts.lastKey();
        Status status = latest == 0 ? Status.UNSEEN : attempts.get(latest).status();
        var gaps = new ArrayList<Gap>();
        long tokens = 0;
        for (int i = 1; i <= Math.max(latest, 1); i++) {
            Attempt attempt = attempts.get(i);
            if (attempt == null) {
                gaps.add(new Gap(i, List.of(1), true));
                continue;
            }
            tokens += attempt.tokens;
            var missing = attempt.missing();
            if (attempt.terminal == null || !missing.isEmpty()) {
                gaps.add(new Gap(i, missing, attempt.terminal == null));
            }
        }
        return new TaskState(task.taskId(), task.parentId(), latest, status,
                gaps.isEmpty(), tokens, List.copyOf(gaps));
    }
}
