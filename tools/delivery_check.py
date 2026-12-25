"""Exercise the SQLite outbox against disposable loopback services."""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import multiprocessing
import os
from pathlib import Path
import signal
import socket
from tempfile import TemporaryDirectory
from threading import Thread
import time
from unittest.mock import patch

import lab
from lab import call, name, require
import outbox
from sdk_import import normalize


MARKER = "private-delivery-canary"
EXAMPLES = lab.ROOT / "examples"
PLAN = json.loads((EXAMPLES / "retry-plan.json").read_text())


def fixture():
    rows = [json.loads(line) for line in (EXAMPLES / "retry.jsonl").read_text().splitlines()]
    for row in rows:
        row["span_data"].update(input=MARKER, output=MARKER, model_config={"key": MARKER})
        if row["error"]:
            row["error"]["message"] = MARKER
    _, tree, events = normalize(map(json.dumps, rows), PLAN)
    expected = []
    for span, kinds in zip(PLAN["spans"], [
        ["START", "SUCCEEDED"],
        ["START", "USAGE_UNKNOWN", "FAILED"],
        ["START", "USAGE", "SUCCEEDED"],
    ], strict=True):
        for seq, kind in enumerate(kinds, 1):
            expected.append(dict(eventId=f"{span['spanId']}-{seq}", taskId=span["taskId"],
                                 attempt=span["attempt"], seq=seq, kind=kind,
                                 tokens=42 if kind == "USAGE" else 0))
    require(events == expected, "Retry fixture changed")
    return tree, events, expected


TREE, EVENTS, EXPECTED = fixture()


def verify(run):
    path = "/runs/" + run
    state = call("GET", path)
    require(state["runId"] == run and state["cursor"] == 8 and state["complete"]
            and state["observedTokens"] == 42 and state["hasUnknownUsage"], run)
    require(list(lab.frames(path)) == list(enumerate(EXPECTED, 1)), (run, "SSE journal"))
    require(call("POST", path + "/replay") == state == call("GET", path), (run, "replay"))
    return state


def kill_self(*args):
    os.kill(os.getpid(), signal.SIGKILL)


def enqueue_and_die(db, run):
    outbox.enqueue(db, run, TREE, EVENTS)
    kill_self()


def die_on_ack(db):
    with patch.object(outbox, "_ack", kill_self):
        outbox.drain(db)


def crash(target, db, *args):
    worker = multiprocessing.get_context("spawn").Process(target=target, args=(db, *args))
    worker.start()
    worker.join(45)
    if worker.is_alive():
        worker.kill()
        worker.join()
        raise TimeoutError(target.__name__)
    require(worker.exitcode == -signal.SIGKILL, (target.__name__, worker.exitcode))
    require(outbox.stats(db) == dict(pending=1, dead=0), "Lost pending row on SIGKILL")


@contextmanager
def fault_server(run, *, overload=False):
    posts = []
    statuses = []

    class Handler(BaseHTTPRequestHandler):
        def do_PUT(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            require(self.path == "/runs/" + run and json.loads(body) == TREE, "Incorrect plan")
            if overload:
                status = 429 if not statuses else 503
                statuses.append(status)
                self.reply(status, {"detail": MARKER})
            else:
                self.reply(200, call("PUT", self.path, body))

        def do_POST(self):
            require(not overload, "Unexpected POST after rejected PUT")
            body = self.rfile.read(int(self.headers["Content-Length"]))
            require(self.path == f"/runs/{run}/events" and json.loads(body) == EVENTS, "Incorrect batch")
            state = call("POST", self.path, body)
            posts.append(body)
            if len(posts) == 1:
                self.close_connection = True
                return
            self.reply(200, state)

        def reply(self, status, payload):
            data = json.dumps(payload).encode()
            self.send_response_only(status)
            if status == 429:
                self.send_header("Retry-After", "15")
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield server.server_port, posts, statuses
        finally:
            server.shutdown()
            thread.join()


def deliver(db, port=lab.PORT):
    result = outbox.drain(db, port)
    require(result["delivered"] == 1 and result["pending"] == result["dead"] == 0, result)
    require(outbox.drain(db, port)["attempted"] == 0, "Resent acknowledged batch")


def retry_at_due(db, port=lab.PORT):
    row, = outbox.inspect(db)
    require(row["attempts"] == 1 and not row["dead"] and row["error"] == "transport", row)
    with patch.object(outbox.time, "time", return_value=row["due"] + 0.01):
        deliver(db, port)


def offline(db, run):
    crash(enqueue_and_die, db, run)
    with socket.socket() as refused:
        refused.bind(("127.0.0.1", 0))
        result = outbox.drain(db, refused.getsockname()[1])
        require(result["attempted"] == result["pending"] == 1 and not result["delivered"], result)
    row, = outbox.inspect(db)
    require(row["attempts"] == 1 and row["error"] == "transport" and not row["dead"], row)
    print("PASS  SIGKILL after SQLite commit, transport error, batch still pending")


def exhaustion(db, run):
    key = outbox.enqueue(db, run, TREE, EVENTS)
    now = time.time() + 1
    with fault_server(run, overload=True) as (port, _, statuses):
        for attempt in range(1, 9):
            with patch.object(outbox.time, "time", return_value=now):
                require(outbox.drain(db, port)["attempted"] == 1, "Expected one attempt")
                row, = outbox.inspect(db)
                require(row["attempts"] == attempt and bool(row["dead"]) == (attempt == 8), row)
                require(outbox.drain(db, port)["attempted"] == 0, "Ignored backoff or dead state")
                if attempt < 8:
                    delay = row["due"] - now
                    ceiling = min(60, 2 ** attempt)
                    require(delay == 15 if attempt == 1 else ceiling / 2 <= delay <= ceiling,
                            ("Unexpected retry delay", attempt, delay))
                    now = row["due"] + 0.01
        require(statuses == [429] + [503] * 7, statuses)
    require(outbox.stats(db) == dict(pending=0, dead=1), "Retry budget exceeded")
    for file in db.parent.iterdir():
        if file.is_file():
            require(MARKER.encode() not in file.read_bytes(), "Private marker in outbox files")
    require(MARKER not in str(outbox.inspect(db)), "Private marker in diagnostics")
    outbox.requeue(db, key)
    row, = outbox.inspect(db)
    require(not row["dead"] and not row["attempts"] and row["id"] == key, "Manual requeue")
    print("PASS  429 + 7 x 503, retry delays, dead letter, manual requeue, no private marker")


def lost_response(db, run):
    outbox.enqueue(db, run, TREE, EVENTS)
    with fault_server(run) as (port, posts, _):
        result = outbox.drain(db, port)
        require(result["pending"] == 1 and result["delivered"] == 0 and len(posts) == 1, result)
        before = verify(run)
        retry_at_due(db, port)
        require(len(posts) == 2 and posts[0] == posts[1], "POST bytes changed on retry")
    require(verify(run) == before, "Duplicate delivery changed snapshot")
    print("PASS  committed POST lost its HTTP response, identical retransmission", run)


def conflict(db, run):
    other = name("independent")
    changed = [dict(e, tokens=43) if e["kind"] == "USAGE" else e for e in EVENTS]
    key = outbox.enqueue(db, run, TREE, changed)
    outbox.enqueue(db, other, TREE, EVENTS)
    result = outbox.drain(db)
    require(result["delivered"] == result["dead"] == 1 and result["pending"] == 0, result)
    row, = outbox.inspect(db)
    require(row["id"] == key and row["dead"] and row["attempts"] == 1
            and row["error"] == "HTTP 409", row)
    require(outbox.drain(db)["attempted"] == 0, "Retried a permanent conflict")
    verify(run)
    verify(other)
    print("PASS  conflicting 43-token batch quarantined on 409, independent run delivered", other)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="Skip calls to AgentDesk")
    args = parser.parse_args()
    if not args.offline:
        require(call("GET", "/health") == {"service": "agentdesk", "database": 1}, "AgentDesk health")
    with TemporaryDirectory() as directory:
        root = Path(directory)
        run, overload = name("offline"), name("overload")
        offline(root / "offline.db", run)
        exhaustion(root / "overload.db", overload)
        if args.offline:
            return
        retry_at_due(root / "offline.db")
        verify(run)
        deliver(root / "overload.db")
        verify(overload)
        print("PASS  offline recovery and manual retry", run, overload)
        ack = name("ack")
        db = root / "ack.db"
        outbox.enqueue(db, ack, TREE, EVENTS)
        crash(die_on_ack, db)
        before = verify(ack)
        deliver(db)
        require(verify(ack) == before, "ACK replay changed snapshot")
        print("PASS  SIGKILL after server ACK before delete, restarted sender", ack)
        lost_response(root / "lost.db", name("lost"))
        conflict(root / "conflict.db", ack)
        print("PASS  GET, SSE and replay agree on 8 unique events per run, 42 observed tokens, unknown first usage")


if __name__ == "__main__":
    main()
