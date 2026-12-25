package dev.agentdesk;

import dev.agentdesk.RunLog.*;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Set;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;

@RestController
@RequestMapping("/runs/{id}")
final class RunController {
    private static final int MAX_BYTES = 64 * 1024;
    private static final Set<String> TASK_FIELDS = Set.of("taskId", "parentId");
    private static final Set<String> EVENT_FIELDS = Set.of("eventId", "taskId", "attempt", "seq", "kind", "tokens");

    private final RunService runs;
    private final WriteAdmission admission;
    private final ObjectReader reader;

    RunController(RunService runs, ObjectMapper mapper, WriteAdmission admission) {
        this.runs = runs;
        this.admission = admission;
        this.reader = mapper.reader().with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
                DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    @GetMapping("/plan")
    Plan plan(@PathVariable String id) {
        return runs.plan(id);
    }

    @GetMapping
    Snapshot get(@PathVariable String id) {
        return runs.get(id);
    }

    @GetMapping("/verify")
    RunService.Verification verify(@PathVariable String id) {
        return runs.verify(id);
    }

    @PutMapping(consumes = "application/json")
    Snapshot create(@PathVariable String id, HttpServletRequest request) throws IOException {
        JsonNode root = parse(request);
        if (!root.isObject() || !Set.of("tasks", "sourceDigest").containsAll(root.propertyNames())
                || !root.path("tasks").isArray() || root.get("tasks").size() > 32) {
            throw new Invalid("Expected a tasks array of at most 32 items");
        }
        var tasks = new ArrayList<Task>();
        for (JsonNode item : root.get("tasks")) {
            fields(item, TASK_FIELDS);
            String parent = !item.has("parentId") || item.get("parentId").isNull()
                    ? null : text(item, "parentId");
            tasks.add(new Task(text(item, "taskId"), parent));
        }
        String digest = root.has("sourceDigest") ? text(root, "sourceDigest") : null;
        Plan plan = new Plan(tasks, digest);
        return admission.withPermit(id, () -> runs.create(id, plan));
    }

    @PostMapping(value = "/events", consumes = "application/json")
    Snapshot append(@PathVariable String id, HttpServletRequest request) throws IOException {
        JsonNode root = parse(request);
        if (!root.isArray() || root.size() > 128) throw new Invalid("Expected at most 128 events");
        var events = new ArrayList<Event>();
        for (JsonNode item : root) {
            fields(item, EVENT_FIELDS);
            Kind kind;
            try {
                kind = Kind.valueOf(text(item, "kind"));
            } catch (IllegalArgumentException e) {
                throw new Invalid("Unknown event kind");
            }
            events.add(new Event(text(item, "eventId"), text(item, "taskId"),
                    integer(item, "attempt"), integer(item, "seq"), kind,
                    item.has("tokens") ? integer(item, "tokens") : 0));
        }
        return admission.withPermit(id, () -> runs.append(id, events));
    }

    @PostMapping("/replay")
    Snapshot replay(@PathVariable String id) {
        return admission.withPermit(id, () -> runs.replay(id));
    }

    private JsonNode parse(HttpServletRequest request) throws IOException {
        byte[] body = request.getInputStream().readNBytes(MAX_BYTES + 1);
        if (body.length > MAX_BYTES) {
            throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE, "Body exceeds 64 KiB");
        }
        try {
            return reader.readTree(body);
        } catch (JacksonException e) {
            throw new Invalid("Invalid JSON");
        }
    }

    private static void fields(JsonNode item, Set<String> allowed) {
        if (!item.isObject() || !allowed.containsAll(item.propertyNames())) {
            throw new Invalid("Unexpected fields or object type");
        }
    }

    private static String text(JsonNode item, String name) {
        JsonNode value = item.path(name);
        if (!value.isString()) throw new Invalid("Expected string for " + name);
        return value.stringValue();
    }

    private static int integer(JsonNode item, String name) {
        JsonNode value = item.path(name);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) throw new Invalid("Expected integer for " + name);
        return value.intValue();
    }

    @ExceptionHandler(Journal.Corruption.class)
    ProblemDetail corrupt(Journal.Corruption error) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, error.getMessage());
    }

    @ExceptionHandler(Invalid.class)
    ProblemDetail invalid(Invalid error) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, error.getMessage());
    }

    @ExceptionHandler(Conflict.class)
    ProblemDetail conflict(Conflict error) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, error.getMessage());
    }

    @ExceptionHandler(WriteAdmission.Busy.class)
    ResponseEntity<ProblemDetail> overloaded() {
        var detail = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "Run writer limit reached. Retry with the same event IDs.");
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header("Retry-After", "1").body(detail);
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<ProblemDetail> databaseError(DataAccessException error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sql && "55P03".equals(sql.getSQLState())) {
                admission.recordTimeout();
                var detail = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                        "Run lock timed out. Retry with the same event IDs.");
                return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                        .header("Retry-After", "1").body(detail);
            }
        }
        throw error;
    }
}
