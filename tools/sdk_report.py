"""Read the committed cursor prefix for a single SDK import."""
from lab import call, frames, require
import hashlib
from sdk_import import canonical_mapping


def baseline(tasks, events):
    unique = {e["eventId"]: e for e in events}
    latest = {}
    for task in tasks:
        key = task["taskId"]
        rows = [e for e in unique.values() if e["taskId"] == key]
        n = max((e["attempt"] for e in rows), default=0)
        current = [e for e in rows if e["attempt"] == n]
        outcome = next((e["kind"] for e in current if e["kind"] in ("FAILED", "SUCCEEDED")),
                       "RUNNING" if current else "UNSEEN")
        known = [e["tokens"] for e in current if e["kind"] in ("USAGE", "USAGE_ZERO")]
        latest[key] = dict(attempt=n, outcome=outcome, tokens=sum(known) if known else None)
    return dict(latest=latest, observedTokens=sum(e["tokens"] for e in unique.values()),
                hasUnknownUsage=any(e["kind"] == "USAGE_UNKNOWN" for e in unique.values()))


def report(state, plan):
    if plan is not None:
        declaration = call("GET", "/runs/" + state["runId"] + "/plan")
        require(hashlib.sha256(canonical_mapping(plan)).hexdigest() == declaration.get("sourceDigest"),
                "Supplied mapping differs from the registered plan")
    journal = list(frames("/runs/" + state["runId"]))[:state["cursor"]]
    require([i for i, _ in journal] == list(range(1, state["cursor"] + 1)), "Missing SSE history")
    return summarize(state, plan, [e for _, e in journal])


def summarize(state, plan, events):
    """Plan coverage can extend beyond the highest attempt the service has observed."""
    slots = {(s["taskId"], s["attempt"]): s["spanId"] for s in plan["spans"]} if plan else {
        (t["taskId"], 1): t["taskId"] for t in state["tasks"]}
    groups = {slot: [] for slot in slots}
    for event in events:
        slot = event["taskId"], event["attempt"]
        require(slot in slots and event["eventId"] == f'{slots[slot]}-{event["seq"]}',
                "Journal does not match the supplied mapping")
        groups[slot].append(event)
    types = {s["spanId"]: s["type"] for s in plan["spans"]} if plan else {}
    attempts = []
    incomplete = []
    for (task, n), rows in sorted(groups.items()):
        outcome = next((e["kind"] for e in rows if e["kind"] in ("FAILED", "SUCCEEDED")),
                       "RUNNING" if rows else "UNSEEN")
        usage = next((e for e in rows if e["kind"].startswith("USAGE")), None)
        known = usage and usage["kind"] != "USAGE_UNKNOWN"
        if plan:
            kinds = {e["seq"]: e["kind"] for e in rows}
            target = 3 if types[slots[task, n]] == "generation" else 2
            if not (len(rows) == target and kinds.get(1) == "START"
                    and kinds.get(target) in ("FAILED", "SUCCEEDED")
                    and (target == 2 or kinds.get(2) in ("USAGE", "USAGE_UNKNOWN", "USAGE_ZERO"))):
                incomplete.append(dict(taskId=task, attempt=n, spanId=slots[task, n]))
        attempts.append(dict(taskId=task, attempt=n, outcome=outcome, spanId=slots[task, n],
                             usage=usage["kind"] if usage else "UNOBSERVED",
                             tokens=usage["tokens"] if known else None))
    coverage = None
    if plan:
        coverage = dict(expected=len(slots), finished=len(slots) - len(incomplete),
                        complete=not incomplete, incomplete=incomplete)
    return dict(snapshot=state, historyComplete=state["complete"], mappedCoverage=coverage,
                attempts=attempts, baseline=baseline(state["tasks"], events))
