"""Check frozen SDK imports and compare them with ID deduplication and latest outcomes."""
import argparse
from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from lab import ROOT, call, frames, name, require
from sdk_import import ingest, normalize
from sdk_report import baseline, report, summarize


def fixture(stem):
    base = ROOT / "examples"
    return (json.loads((base / f"{stem}-plan.json").read_text()),
            [json.loads(line) for line in (base / f"{stem}.jsonl").read_text().splitlines()])


single, (answer, review, lead) = fixture("sdk")
retry, (root, success, failure) = fixture("retry")


def usage(row, counts):
    return dict(row, span_data=dict(row["span_data"], usage=counts))


zero = usage(answer, dict(input_tokens=0, output_tokens=0))
corrected = usage(failure, dict(input_tokens=4, output_tokens=3))
started = usage(dict(answer, ended_at=None), None)


def normalize_rows(rows, plan):
    return normalize(map(json.dumps, rows), plan)


def offline():
    trace, tree, events = normalize_rows([answer, review, lead], None)
    require(trace == single["traceId"] and len(tree["tasks"]) == 3 and len(events) == 7, "Legacy")
    cases = [(answer, single, "USAGE", 42, "SUCCEEDED"),
             (zero, single, "USAGE_ZERO", 0, "SUCCEEDED"),
             (failure, retry, "USAGE_UNKNOWN", 0, "FAILED"),
             (usage(answer, None), single, "USAGE_UNKNOWN", 0, "SUCCEEDED"),
             (corrected, retry, "USAGE", 7, "FAILED")]
    for row, plan, kind, tokens, final in cases:
        _, _, batch = normalize_rows([row], plan)
        require([(e["seq"], e["kind"], e["tokens"]) for e in batch] ==
                [(1, "START", 0), (2, kind, tokens), (3, final, 0)], batch)
        require([e["eventId"] for e in batch] == [f'{row["id"]}-{n}' for n in (1, 2, 3)], batch)
    require(normalize_rows([answer, started, answer], single) == normalize_rows([answer], single),
            "Compatible duplicate changed the batch")
    require(normalize_rows([], single)[2] == [], "Empty export")
    _, tree, rows = normalize_rows([root, success, failure], retry)
    require(baseline(tree["tasks"], rows * 2)["observedTokens"] == 42, "Baseline dedup")
    partial = normalize_rows([root, failure], retry)[2]
    state = dict(tasks=tree["tasks"], complete=True)
    before = summarize(state, retry, partial)
    after = summarize(state, retry, rows)
    check_retry(before, after)
    require(summarize(dict(tasks=normalize_rows([lead], None)[1]["tasks"], complete=True),
                      None, normalize_rows([lead], None)[2])["mappedCoverage"] is None, "Inferred plan")
    invalid = {
        "empty without plan": ([], None),
        "missing parent without plan": ([answer], None),
        "wrong trace": ([dict(answer, trace_id=retry["traceId"])], single),
        "mixed traces": ([lead, root], None),
        "unknown span": ([dict(answer, id="span_other")], single),
        "wrong parent": ([dict(answer, parent_id=lead["id"])], single),
        "wrong type": ([dict(answer, span_data={"type": "agent"})], single),
        "changed usage": ([failure, corrected], retry),
        "changed terminal": ([answer, dict(answer, error={})], single),
        "invalid root": ([], dict(single, tasks=single["tasks"][1:])),
        "missing parent mapping": ([], dict(retry, spans=retry["spans"][1:])),
    }
    for field, value in [("attempt", 1), ("attempt", True), ("attempt", 17),
                         ("spanId", failure["id"]), ("parentSpanId", failure["id"])]:
        bad = deepcopy(retry)
        bad["spans"][2][field] = value
        invalid[f"bad {field} {value}"] = ([], bad)
    for n in [-1, True, 1.2, None, 10**9]:
        invalid[f"bad count {n}"] = ([usage(answer, dict(input_tokens=n, output_tokens=1))], single)
    rejected = {}
    for label, (batch, plan) in invalid.items():
        try:
            normalize_rows(batch, plan)
        except AssertionError as exc:
            rejected[label] = str(exc)
        else:
            raise AssertionError("Accepted " + label)
    return dict(legacy=True, usageCases=len(cases), rejected=rejected,
                retryCoverage=[item["mappedCoverage"] for item in (before, after)])


def check_retry(before, after):
    require(before["historyComplete"] and after["historyComplete"], "Observed history has gaps")
    require(before["mappedCoverage"] == dict(expected=3, finished=2, complete=False,
            incomplete=[dict(taskId="answer", attempt=2, spanId=success["id"])]), before)
    require(after["mappedCoverage"] == dict(expected=3, finished=3, complete=True, incomplete=[]), after)
    require([(r["outcome"], r["tokens"]) for r in before["attempts"] if r["taskId"] == "answer"]
            == [("FAILED", None), ("UNSEEN", None)], before)
    require([(r["outcome"], r["tokens"]) for r in after["attempts"] if r["taskId"] == "answer"]
            == [("FAILED", None), ("SUCCEEDED", 42)], after)


def live(file):
    results = {}
    submitted = {}

    def step(label, run, plan, rows, expected, outcome):
        file.write_text("".join(json.dumps(r) + "\n" for r in rows))
        state = ingest(file, run, plan)
        path = "/runs/" + run
        require(state == call("GET", path) == call("POST", path + "/replay") == call("GET", path),
                "Rebuild mismatch for " + label)
        observed = tuple(state[k] for k in ("cursor", "observedTokens", "complete", "hasUnknownUsage"))
        require(observed == expected, (label, observed, expected))
        task = next(t for t in state["tasks"] if t["taskId"] == "answer")
        require((task["latestAttempt"], task["status"]) == outcome, task)
        history = submitted.setdefault(run, {})
        for event in normalize_rows(rows, plan)[2]:
            require(history.setdefault(event["eventId"], event) == event, "Conflicting fixture")
        require(list(frames(path)) == list(enumerate(history.values(), 1)), "SSE content or order")
        result = report(state, plan)
        simple = result["baseline"]
        require((simple["observedTokens"], simple["hasUnknownUsage"]) == (expected[1], expected[3]),
                simple)
        require((simple["latest"]["answer"]["attempt"], simple["latest"]["answer"]["outcome"])
                == outcome, simple)
        results[label] = result
        return [a for a in result["attempts"] if a["taskId"] == "answer"]

    def conflict(label, run, plan, rows):
        path = "/runs/" + run
        before, journal = call("GET", path), list(frames(path))
        _, tree, events = normalize_rows(rows, plan)
        require(call("PUT", path, tree) == before, "Plan changed")
        if label == "newParentAndCorrectionRejected":
            prior = {e["eventId"] for _, e in journal}
            require(events[0]["eventId"] not in prior and events[-2]["eventId"] in prior,
                    "Need a new event followed by a conflict")
        status = call("POST", path + "/events", events, expect=409)
        require(call("GET", path) == before == call("POST", path + "/replay")
                and list(frames(path)) == journal, "Conflict changed data")
        results[label] = dict(status=status, unchanged=True, runId=run, cursor=before["cursor"])

    run = name("leaf")
    unseen, done, second = (0, "UNSEEN"), (1, "SUCCEEDED"), (2, "SUCCEEDED")
    step("empty", run, single, [], (0, 0, False, False), unseen)
    missing = step("missingLeaf", run, single, [lead, review], (4, 0, False, False), unseen)
    require(missing[0]["usage"] == "UNOBSERVED" and missing[0]["tokens"] is None, missing)
    edited = deepcopy(single)
    next(s for s in edited["spans"] if s["taskId"] == "answer")["spanId"] = "span_replacement"
    path = "/runs/" + run
    for bad in (edited, dict(single, traceId=retry["traceId"])):
        call("PUT", path, normalize_rows([], bad)[1], 409)
        require(call("GET", path) == results["missingLeaf"]["snapshot"], "Plan drift")
    results["unseenMappingRejected"] = dict(status=409, unchanged=True)
    reordered = dict(single, tasks=single["tasks"][::-1], spans=single["spans"][::-1])
    step("filled", run, reordered, [answer, review, lead], (7, 42, True, False), done)
    step("duplicate", run, single, [lead, review, answer], (7, 42, True, False), done)
    require(results["filled"] == results["duplicate"], "Duplicate changed the report")

    file.write_text(json.dumps(lead) + "\n" + json.dumps(root) + "\n")
    try:
        ingest(file, run, single)
    except AssertionError as error:
        require(str(error) == "Unexpected trace", error)
    else:
        raise AssertionError("Cross-trace export accepted")
    path = "/runs/" + run
    require(call("GET", path) == results["filled"]["snapshot"]
            and list(frames(path)) == list(enumerate(submitted[run].values(), 1)), "Trace contamination")
    results["crossTraceRejected"] = dict(runId=run, unchanged=True)

    run = name("mapped")
    step("mappedMissingRetry", run, retry, [root, failure], (5, 0, True, True), (1, "FAILED"))
    changed = deepcopy(retry)
    changed["spans"][2]["spanId"] = "span_unseen_changed"
    try:
        report(results["mappedMissingRetry"]["snapshot"], changed)
    except AssertionError as error:
        require("registered plan" in str(error), error)
    else:
        raise AssertionError("Accepted a mismatched independent plan")
    step("mappedLateRetry", run, retry, [success], (8, 42, True, True), second)
    step("mappedDuplicate", run, retry, [success], (8, 42, True, True), second)
    check_retry(results["mappedMissingRetry"], results["mappedLateRetry"])
    require(results["mappedLateRetry"] == results["mappedDuplicate"], "Retry duplicate changed report")

    run = name("retry")
    early = step("retryFirst", run, retry, [success, root], (5, 42, False, False), second)
    require(early[0]["outcome"] == "UNSEEN" and early[1]["tokens"] == 42, early)
    late = step("lateFailure", run, retry, [failure], (8, 42, True, True), second)
    require([(a["outcome"], a["usage"], a["tokens"]) for a in late] ==
            [("FAILED", "USAGE_UNKNOWN", None), ("SUCCEEDED", "USAGE", 42)], late)
    conflict("correctionRejected", run, retry, [corrected])
    moved = deepcopy(retry)
    moved["spans"][1]["attempt"], moved["spans"][2]["attempt"] = 2, 1
    _, changed, _ = normalize_rows([failure], moved)
    path = "/runs/" + run
    call("PUT", path, changed, 409)
    require(call("GET", path) == results["lateFailure"]["snapshot"], "Changed mapping")
    results["mappingRejected"] = dict(status=409, unchanged=True)
    fixed = step("correctedCopy", name("corrected"), retry, [root, success, corrected],
                 (8, 49, True, False), second)
    require(fixed[0]["outcome"] == "FAILED" and fixed[0]["tokens"] == 7, fixed)

    run = name("atomic")
    step("parentMissing", run, retry, [failure, success], (6, 42, False, True), second)
    conflict("newParentAndCorrectionRejected", run, retry, [root, corrected])

    run = name("zero")
    step("started", run, single, [lead, review, started], (5, 0, False, False), (1, "RUNNING"))
    known = step("knownZero", run, single, [zero], (7, 0, True, False), done)
    require(known[0]["tokens"] == 0 and known[0]["usage"] == "USAGE_ZERO", known)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="Check parsing without HTTP")
    args = parser.parse_args()
    output = dict(offline=offline())
    if not args.offline:
        with TemporaryDirectory() as folder:
            output["live"] = live(Path(folder) / "partial.jsonl")
    print(json.dumps(output, indent=2))
