"""Seal one frozen SDK ledger and check an isolated, quiescent restore over loopback."""
import argparse
from contextlib import closing
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import sqlite3
import uuid

from lab import PORT, require
import outbox
from sdk_import import identifier, unique_fields


def _plan_hash(plan):
    return outbox.digest(dict(plan, tasks=sorted(plan["tasks"], key=lambda t: t["taskId"])))


def _expected(data):
    require(data["version"] in (1, 2), "Unsupported seal")
    identifier(data["sealId"], r"[a-f0-9]{32}")
    batches = data["batches"]
    require(0 < len(batches) == data["through"], "Missing batch receipts")
    plans = data["plans"]
    captures = data["closedCaptures"] if data["version"] == 2 else {}
    require(isinstance(captures, dict) and captures.keys() <= plans.keys(), "Invalid captures")
    callbacks = {run: [] for run in captures}
    events = {}
    unconfirmed = []
    references = 0
    for i, batch in enumerate(batches, 1):
        run = identifier(batch["run"])
        require(i == batch["id"], "Missing receipt")
        hashes = batch["events"]
        require(0 < len(hashes) <= 128, "Missing receipt contents")
        if run in callbacks:
            callbacks[run].append(hashes)
        references += len(hashes)
        confirmed = events.setdefault(run, {})
        ack = batch["acked"]
        if ack is None:
            unconfirmed.append(dict(run=run, batch=i))
        else:
            require(type(ack) in (int, float) and math.isfinite(ack), "Invalid confirmation")
        for key, digest in hashes:
            identifier(key)
            identifier(digest, r"[a-f0-9]{64}")
            if ack is not None:
                require(confirmed.setdefault(key, digest) == digest, "Contradictory confirmations")
    require(references == data["references"], "Missing event references")
    require(set(events) == set(plans), "Missing run declaration or receipt")
    for digest in plans.values():
        identifier(digest, r"[a-f0-9]{64}")
    for run, expected in captures.items():
        require(outbox._coverage(expected, callbacks[run])["matches"], "Incomplete capture")
    return events, unconfirmed


def seal(db, output_path):
    """Freeze SDK evidence under one SQLite snapshot. Pin the returned digest independently."""
    if not Path(db).is_file():
        raise FileNotFoundError("No queue")
    with outbox._connect(db, readonly=True) as conn:
        conn.execute("BEGIN")
        through = conn.execute("SELECT seq FROM sqlite_sequence WHERE name='receipts'").fetchone()
        require(through and through[0], "No receipt history")
        plans, captures = {}, {}
        for row in conn.execute("SELECT * FROM runs"):
            plans[row["run"]] = _plan_hash(json.loads(row["tree"]))
            if "expected" in row.keys() and row["expected"] is not None:
                require(row["closed"] == 1, f'Open capture for {row["run"]}. Stop and preserve the source.')
                captures[row["run"]] = json.loads(row["expected"])
        batches = []
        references = 0
        for row in conn.execute("""SELECT id,run,acked,hashes,total_refs,payload
                                   FROM receipts LEFT JOIN batches USING(id) ORDER BY id"""):
            require((row["acked"] is None) == (row["payload"] is not None), "Missing batch or ACK")
            if row["acked"] is None:
                require(outbox._hashes(row["payload"]) == row["hashes"], "Pending batch changed")
            hashes = json.loads(row["hashes"])
            references += len(hashes)
            require(row["total_refs"] == references, "Missing event references")
            batches.append(dict(id=row["id"], run=row["run"], acked=row["acked"], events=hashes))
        require(conn.execute("PRAGMA foreign_key_check").fetchone() is None, "Lost ledger references")
    data = dict(version=2, closedCaptures=captures, sealId=uuid.uuid4().hex, through=through[0], references=references,
                plans=plans, batches=batches)
    _expected(data)
    raw = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    fd = os.open(output_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as file:
        file.write(raw)
        file.flush()
        os.fsync(file.fileno())
    return hashlib.sha256(raw).hexdigest()


def _read_run(port, run):
    base = "/runs/" + run
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=40)) as conn:
        conn.request("GET", base + "/verify")
        reply = conn.getresponse()
        if reply.status == 404:
            return None, {}
        require(reply.status == 200, "Verification unavailable")
        check = json.load(reply)
        require(check["runId"] == run and check["valid"] is True, "Invalid journal or projection")
        conn.request("GET", base + "/plan")
        reply = conn.getresponse()
        require(reply.status == 200, "Missing run declaration")
        plan = _plan_hash(json.load(reply))
        conn.request("GET", base + "/stream?seconds=0", headers={"Last-Event-ID": "0"})
        reply = conn.getresponse()
        require(reply.status == 200, "Journal unavailable")
        events = {}
        cursor = None
        for line in reply:
            if line.startswith(b"id: "):
                require(cursor is None, "Incomplete frame")
                cursor = int(line[4:])
            if line.startswith(b"data: "):
                event = json.loads(line[6:], object_pairs_hook=unique_fields)
                key = identifier(event["eventId"])
                require(cursor == len(events)+1 and key not in events, "Invalid event order")
                events[key] = outbox.digest(event)
                cursor = None
        require(cursor is None and len(events) == check["eventCount"] == check["committedCursor"],
                "Incomplete or changing journal")
        return plan, events


def compare(path, sha256, port=PORT):
    """Verify confirmed event contents. An invalid or unavailable input never grants clearance."""
    report = dict(valid=False, scope="confirmedEvents", reason="invalid_seal", missing=[], conflicts=[], unconfirmed=[],
                  unexpected=[], missingRuns=[], resetCursor=True, confirmedMissingCount=None)
    try:
        identifier(sha256, r"[a-f0-9]{64}")
        raw = Path(path).read_bytes()
        require(hashlib.sha256(raw).hexdigest() == sha256, "Wrong seal")
        data = json.loads(raw, object_pairs_hook=unique_fields)
        expected, unresolved = _expected(data)
        report.update(reason="unverified_service", closedCaptures=sorted(data["closedCaptures"]) if data["version"] == 2 else [],
                      sealId=data["sealId"], unconfirmed=unresolved,
                      eventCount=sum(map(len, expected.values())), runCount=len(expected))
        for run, wanted in expected.items():
            plan, seen = _read_run(port, run)
            if plan is None:
                report["missingRuns"].append(run)
            elif plan != data["plans"][run]:
                report["conflicts"].append(dict(run=run, field="plan"))
            for key, digest in wanted.items():
                if seen.get(key) != digest:
                    field = "conflicts" if key in seen else "missing"
                    report[field].append(dict(run=run, eventId=key))
            for key in sorted(seen.keys() - wanted.keys()):
                report["unexpected"].append(dict(run=run, eventId=key))
        if unresolved:
            report["reason"] = "unconfirmed"
        else:
            report["confirmedMissingCount"] = len(report["missing"])
            report["valid"] = not any(report[k] for k in ("conflicts", "missing", "unexpected", "missingRuns"))
            report["reason"] = "matched" if report["valid"] else "mismatch"
    except (OSError, ValueError, KeyError, TypeError, AssertionError, http.client.HTTPException,
            RecursionError, OverflowError):
        # Unavailable evidence is distinct from a complete check reporting zero missing events.
        pass
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    export = actions.add_parser("seal")
    export.add_argument("--db", type=Path, default=outbox.DEFAULT_DB)
    export.add_argument("--output", type=Path, required=True)
    check = actions.add_parser("compare")
    check.add_argument("--seal", type=Path, required=True)
    check.add_argument("--sha256", required=True)
    check.add_argument("--port", type=int, default=PORT)
    args = parser.parse_args()
    if args.action == "seal":
        try:
            print(seal(args.db, args.output))
        except (AssertionError, OSError, ValueError, sqlite3.Error, TypeError, KeyError) as error:
            parser.error(str(error))
        return
    result = compare(args.seal, args.sha256, args.port)
    print(json.dumps(result, indent=2))
    if not result["valid"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
