"""Import Agents SDK JSONL. Supply the same frozen --plan for every partial export."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from lab import call, require

TRACE = r"trace_[A-Za-z0-9_-]{1,58}"
SPAN = r"span_[A-Za-z0-9_-]{1,50}"


def unique_fields(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "Duplicate JSON field")
    return obj


def identifier(value, pattern=r"[A-Za-z0-9_-]{1,64}"):
    require(isinstance(value, str) and re.fullmatch(pattern, value), "Invalid identifier")
    return value


def validate(plan):
    require(isinstance(plan, dict) and set(plan) == {"traceId", "tasks", "spans"}, "Invalid plan")
    identifier(plan["traceId"], TRACE)
    tasks = plan["tasks"]
    require(isinstance(tasks, list) and 1 <= len(tasks) <= 32, "Expected 1 to 32 tasks")
    parents = {}
    for task in tasks:
        require(isinstance(task, dict) and set(task) == {"taskId", "parentId"}, "Invalid task")
        key = identifier(task["taskId"])
        require(key not in parents, "Duplicate task")
        parents[key] = None if task["parentId"] is None else identifier(task["parentId"])
    require(list(parents.values()).count(None) == 1, "Expected one root")
    for key in parents:
        path = set()
        while key is not None:
            require(key in parents and key not in path, "Unknown parent or cycle")
            path.add(key)
            key = parents[key]

    spans, slots, types = {}, set(), {}
    require(isinstance(plan["spans"], list), "Expected a span list")
    for span in plan["spans"]:
        fields = {"spanId", "taskId", "parentSpanId", "type", "attempt"}
        require(isinstance(span, dict) and set(span) == fields, "Invalid mapping")
        sid = identifier(span["spanId"], SPAN)
        task, number = identifier(span["taskId"]), span["attempt"]
        require(task in parents and type(number) is int and 1 <= number <= 16, "Invalid attempt")
        require(sid not in spans and (task, number) not in slots, "Duplicate span or attempt")
        require(span["type"] in ("agent", "generation", "custom") and
                types.setdefault(task, span["type"]) == span["type"], "Invalid task type")
        spans[sid] = span
        slots.add((task, number))
    require(set(types) == set(parents), "Every task needs a mapping")
    for span in spans.values():
        parent = span["parentSpanId"]
        if parent is not None:
            require(identifier(parent) in spans, "Unmapped parent span")
        actual = None if parent is None else spans[parent]["taskId"]
        require(actual == parents[span["taskId"]], "Span parent disagrees with task tree")
        n = span["attempt"]
        require(n == 1 or (span["taskId"], n - 1) in slots, "Missing attempt mapping")
    return spans


def usage_event(usage):
    if usage is None:
        return "USAGE_UNKNOWN", 0
    require(isinstance(usage, dict), "Invalid usage")
    counts = [usage.get(key) for key in ("input_tokens", "output_tokens")]
    require(all(type(n) is int and n >= 0 for n in counts) and sum(counts) <= 10**9,
            "Invalid token counts")
    return ("USAGE" if sum(counts) else "USAGE_ZERO"), sum(counts)


def canonical_mapping(plan):
    spans = validate(plan)
    canonical = dict(traceId=plan["traceId"], tasks=sorted(plan["tasks"],key=lambda t:t["taskId"]),
                     spans=[spans[key] for key in sorted(spans)])
    return json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()


def normalize(lines, plan=None):
    if plan is not None:
        spans = validate(plan)
    trace = None if plan is None else plan["traceId"]
    observed = {}
    for line in lines:
        if not line.strip():
            continue
        row = json.loads(line, object_pairs_hook=unique_fields)
        require(isinstance(row, dict) and row.get("object") == "trace.span", "Expected SDK span")
        trace = trace or identifier(row["trace_id"], TRACE)
        require(row["trace_id"] == trace, "Unexpected trace")
        sid = identifier(row["id"], SPAN)
        data = row["span_data"]
        require(isinstance(data, dict) and data.get("type") in ("agent", "generation", "custom"),
                "Unsupported span type")
        require(isinstance(row["started_at"], str) and row["started_at"].strip(), "Missing start")
        end, error = row["ended_at"], row["error"]
        require(end is None or isinstance(end, str) and end.strip(), "Invalid end")
        require(error is None or isinstance(error, dict), "Invalid span error")
        updates = [("START", 0)]
        if end:
            if data["type"] == "generation":
                updates.append(usage_event(data.get("usage")))
            updates.append(("FAILED" if error is not None else "SUCCEEDED", 0))
        else:
            require(error is None and data.get("usage") is None, "Unfinished span has final data")
        signature = (row["parent_id"], data["type"])
        old, previous = observed.get(sid, (signature, updates))
        require(old == signature and (len(previous) == 1 or len(updates) == 1 or previous == updates),
                "Contradictory span records")
        observed[sid] = signature, max(previous, updates, key=len)

    if plan is None:
        require(observed, "Empty export needs a plan")
        plan = dict(traceId=trace, tasks=[], spans=[])
        for sid, ((parent, kind), _) in observed.items():
            plan["tasks"].append(dict(taskId=sid, parentId=parent))
            plan["spans"].append(dict(spanId=sid, parentSpanId=parent, type=kind, taskId=sid, attempt=1))
        spans = validate(plan)
    events = []
    for sid, (signature, updates) in sorted(observed.items()):
        require(sid in spans, "Unmapped span")
        span = spans[sid]
        require(signature == (span["parentSpanId"], span["type"]), "Unexpected parent or type")
        for seq, (kind, tokens) in enumerate(updates, 1):
            events.append(dict(eventId=f"{sid}-{seq}", taskId=span["taskId"], attempt=span["attempt"],
                               seq=seq, kind=kind, tokens=tokens))
    require(len(events) <= 128, "Split the export into batches of at most 128 events")
    tasks = sorted(plan["tasks"], key=lambda t: t["taskId"])
    payload = canonical_mapping(plan)
    return trace, {"tasks": tasks, "sourceDigest": hashlib.sha256(payload).hexdigest()}, events


def ingest(file, run=None, plan=None):
    with file.open(encoding="utf-8") as src:
        trace, tree, events = normalize(src, plan)
    path = "/runs/" + identifier(trace if run is None else run)
    state = call("PUT", path, tree)
    return call("POST", path + "/events", events) if events else state


if __name__ == "__main__":
    from sdk_report import report
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jsonl", type=Path)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--run", help="Alternate run ID, for example a corrected copy")
    args = parser.parse_args()
    try:
        plan = None
        if args.plan:
            plan = json.loads(args.plan.read_text(encoding="utf-8"), object_pairs_hook=unique_fields)
            require(plan is not None, "Expected a plan object")
        state = ingest(args.jsonl, args.run, plan)
        print(json.dumps(report(state, plan), indent=2))
    except (AssertionError, ValueError, TypeError, KeyError, OSError) as exc:
        parser.error(str(exc))
