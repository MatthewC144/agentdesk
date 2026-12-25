"""Persist normalized SDK callbacks and deliver due batches to local AgentDesk."""
import argparse
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
import fcntl
import hashlib
import http.client
import json
import os
from pathlib import Path
import random
import sqlite3
import stat
import signal
import threading
import time

from lab import PORT, ROOT, require
from sdk_import import identifier, normalize

DEFAULT_DB = ROOT / ".agentdesk/outbox/queue.sqlite3"
MAX_ATTEMPTS = 8
MAX_RUNS = 10000
MAX_REFERENCES = 128000
MAX_BATCHES = 10000
SCHEMA_VERSION = 5


def _private(path, directory=False):
    info = path.lstat()
    valid = stat.S_ISDIR(info.st_mode) if directory else (
        stat.S_ISREG(info.st_mode) and info.st_nlink == 1)
    if not valid or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError(f"Expected private, owned {'directory' if directory else 'file'}: {path}")


def _initialize(conn):
    version, = conn.execute("PRAGMA user_version").fetchone()
    if version == SCHEMA_VERSION:
        return
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        version, = conn.execute("PRAGMA user_version").fetchone()
        if version == SCHEMA_VERSION:
            return
        if version == 4:
            # Existing runs have no proof about callbacks omitted before acceptance.
            conn.execute("ALTER TABLE runs ADD COLUMN expected TEXT")
            conn.execute("ALTER TABLE runs ADD COLUMN closed INTEGER NOT NULL DEFAULT 0")
            conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            return
        if version or conn.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone():
            raise ValueError("Unsupported queue. Preserve it with its original sender and use a new file.")
        conn.execute("""CREATE TABLE runs(run TEXT PRIMARY KEY, tree TEXT NOT NULL,
                       expected TEXT, closed INTEGER NOT NULL DEFAULT 0)""")
        conn.execute("""CREATE TABLE receipts(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run TEXT NOT NULL REFERENCES runs(run),
            created REAL NOT NULL,
            acked REAL,
            hashes TEXT NOT NULL,
            total_refs INTEGER NOT NULL
        )""")
        conn.execute("""CREATE TABLE batches(
            id INTEGER PRIMARY KEY REFERENCES receipts(id),
            payload TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            due REAL NOT NULL DEFAULT 0,
            dead INTEGER NOT NULL DEFAULT 0,
            error TEXT
        )""")
        conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")


@contextmanager
def _connect(db, *, readonly=False):
    path = Path(db)
    if not readonly:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _private(path.parent, directory=True)
    if not readonly:
        try:
            os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
        except FileExistsError:
            pass
    _private(path)
    uri = path.absolute().as_uri() + ("?mode=ro" if readonly else "?mode=rw")
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA synchronous = FULL")
        conn.execute("PRAGMA foreign_keys = ON")
        if readonly:
            if conn.execute("PRAGMA user_version").fetchone()[0] not in (4, SCHEMA_VERSION):
                raise ValueError("Unsupported queue")
        else:
            _initialize(conn)
        yield conn
    finally:
        conn.close()


def _encode(tree, events):
    require(set(tree) == {"tasks", "sourceDigest"}, "Expected SDK declaration")
    identifier(tree["sourceDigest"], r"[0-9a-f]{64}")
    tasks = tree["tasks"]
    require(isinstance(tasks, list) and 1 <= len(tasks) <= 32, "Invalid tasks")
    for task in tasks:
        require(set(task) == {"taskId", "parentId"}, "Invalid task")
        identifier(task["taskId"])
        if task["parentId"] is not None:
            identifier(task["parentId"])
    require(isinstance(events, list) and 1 <= len(events) <= 128, "Invalid batch size")
    for event in events:
        require(set(event) == {"eventId", "taskId", "attempt", "seq", "kind", "tokens"},
                "Expected normalized events")
        identifier(event["eventId"])
        identifier(event["taskId"])
        require(event["kind"] in ("START", "USAGE", "USAGE_ZERO", "USAGE_UNKNOWN",
                                  "SUCCEEDED", "FAILED"), "Invalid event kind")
        for field, low, high in (("attempt", 1, 16), ("seq", 1, 256), ("tokens", 0, 10**9)):
            value = event[field]
            require(type(value) is int and low <= value <= high, "Invalid event number")
    declaration = dict(tree, tasks=sorted(tasks, key=lambda t: t["taskId"]))
    return (json.dumps(declaration, sort_keys=True, separators=(",", ":")),
            json.dumps(events, sort_keys=True, separators=(",", ":")))


def digest(value):
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


def _hashes(payload):
    return json.dumps([[event["eventId"], digest(event)] for event in json.loads(payload)])


def _register(conn, run, declaration, expected=None):
    if conn.execute("SELECT count(*) FROM runs").fetchone()[0] >= MAX_RUNS:
        raise OverflowError("Run registry full, callback not accepted")
    conn.execute("INSERT INTO runs(run,tree,expected) VALUES (?, ?, ?)", (run, declaration, expected))


def open_capture(db, run, plan):
    """Commit the fixed plan before any SDK callback can be lost."""
    identifier(run)
    _, tree, _ = normalize([], plan)
    expected = []
    for span in plan["spans"]:
        total = 3 if span["type"] == "generation" else 2
        keys = [f'{span["spanId"]}-{seq}' for seq in range(1, total+1)]
        expected.extend([keys[:1], keys])
    with _connect(db) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM runs WHERE run=?", (run,)).fetchone():
            raise ValueError("Capture requires a fresh run ID")
        declaration = json.dumps(tree, sort_keys=True, separators=(",", ":"))
        _register(conn, run, declaration, json.dumps(expected))


def _coverage(expected, batches):
    seen = {}
    keys = []
    for batch in batches:
        keys.append([key for key, _ in batch])
        for key, value in batch:
            require(seen.setdefault(key, value) == value, "Conflicting callback contents")
    return dict(expectedCallbacks=len(expected), acceptedCallbacks=len(keys),
                expectedReferences=sum(map(len, expected)), acceptedReferences=sum(map(len, keys)),
                uniqueEvents=len(seen), matches=sorted(keys) == sorted(expected))


def _capture(conn, run):
    row = conn.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone()
    if not row:
        raise ValueError("Unknown run")
    if "expected" not in row.keys() or row["expected"] is None:
        return dict(run=run, status="UNVERIFIED")
    hashes = conn.execute("SELECT hashes FROM receipts WHERE run=?", (run,))
    counts = _coverage(json.loads(row["expected"]), (json.loads(batch[0]) for batch in hashes))
    return dict(run=run, status="CLOSED" if row["closed"] and counts["matches"] else "OPEN", **counts)


def close_capture(db, run):
    with _connect(db) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        current = _capture(conn, run)
        require(current["status"] == "OPEN" and current["matches"], "Incomplete capture")
        conn.execute("UPDATE runs SET closed=1 WHERE run=?", (run,))
        return dict(current, status="CLOSED")


def capture(db, run):
    with _connect(db, readonly=True) as conn:
        conn.execute("BEGIN")
        return _capture(conn, run)


def enqueue(db, run, tree, events, *, limit=MAX_BATCHES, callback=False):
    identifier(run)
    declaration, payload = _encode(tree, events)
    with _connect(db) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT count(*) FROM batches").fetchone()[0] >= limit:
            raise OverflowError("Outbox full, callback not accepted")
        known = conn.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone()
        if known is None:
            require(not callback, "Capture not registered")
            _register(conn, run, declaration)
        elif known["closed"] or callback != (known["expected"] is not None):
            raise ValueError("Closed capture or wrong producer mode")
        elif known["tree"] != declaration:
            raise ValueError("Changed task tree or source digest")
        last = conn.execute("SELECT total_refs FROM receipts ORDER BY id DESC LIMIT 1").fetchone()
        total = (last[0] if last else 0) + len(events)
        if total > MAX_REFERENCES:
            raise OverflowError("Receipt ledger full. Preserve this queue and rotate to a new file.")
        row_id = conn.execute("""INSERT INTO receipts(run,created,hashes,total_refs)
                                 VALUES (?,?,?,?)""", (run, time.time(), _hashes(payload), total)).lastrowid
        conn.execute("INSERT INTO batches(id,payload) VALUES (?,?)", (row_id, payload))
        return row_id


def _counts(conn):
    row = conn.execute("SELECT count(*) AS total, coalesce(sum(dead),0) AS dead FROM batches").fetchone()
    return dict(pending=row["total"] - row["dead"], dead=row["dead"])


def capacity(db):
    with _connect(db, readonly=True) as conn:
        conn.execute("BEGIN")
        counts = _counts(conn)
        runs, = conn.execute("SELECT count(*) FROM runs").fetchone()
        last = conn.execute("SELECT total_refs FROM receipts ORDER BY id DESC LIMIT 1").fetchone()
        refs = last[0] if last else 0
        opened, closed = 0, 0
        if conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION:
            opened, closed = conn.execute("""SELECT count(*) FILTER (WHERE NOT closed),
                count(*) FILTER (WHERE closed) FROM runs WHERE expected IS NOT NULL""").fetchone()
        return dict(**counts, batchesRemaining=MAX_BATCHES - sum(counts.values()),
                    runs=runs, runsRemaining=MAX_RUNS - runs, references=refs,
                    referencesRemaining=MAX_REFERENCES - refs, openCaptures=opened,
                    closedCaptures=closed, unverifiedRuns=runs - opened - closed)


def stats(db):
    with _connect(db, readonly=True) as conn:
        return _counts(conn)


def metrics(db):
    with _connect(db, readonly=True) as conn:
        pending, dead, retrying, oldest = conn.execute("""
            SELECT count(*) FILTER (WHERE NOT dead), count(*) FILTER (WHERE dead),
                   count(*) FILTER (WHERE NOT dead AND attempts>0),
                   min(created) FILTER (WHERE NOT dead)
            FROM batches JOIN receipts USING(id)
        """).fetchone()
        return dict(pending=pending, dead=dead, retrying=retrying,
                    oldestPendingSeconds=max(0, time.time() - oldest) if oldest is not None else 0)


def inspect(db):
    with _connect(db, readonly=True) as conn:
        return [dict(row) for row in conn.execute(
            "SELECT id,run,attempts,due,dead,error FROM batches JOIN receipts USING(id) ORDER BY id")]


def requeue(db, row_id):
    with _connect(db) as conn, conn:
        count = conn.execute("""UPDATE batches SET attempts=0, due=0, dead=0, error=NULL
                                WHERE id=? AND dead=1""", (row_id,)).rowcount
        if not count:
            raise ValueError("No such dead batch")


def _retry_after(value):
    if value:
        value = value.strip()
        if value.isascii() and value.isdigit() and len(value) <= 12:
            return float(value)
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo:
                return max(0, date.timestamp() - time.time())
        except (TypeError, ValueError, OverflowError, OSError):
            pass
    return 0


def _deliver(port, row):
    run = row["run"]
    path = "/runs/" + run
    for method, url, body in (("PUT", path, row["tree"]),
                              ("POST", path + "/events", row["payload"])):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request(method, url, body.encode(), {"Content-Type": "application/json"})
            response = conn.getresponse()
            status = response.status
            if status != 200:
                retry = status in (408, 429) or 500 <= status < 600
                return f"HTTP {status}", retry, _retry_after(response.getheader("Retry-After"))
            state = json.loads(response.read())
            if (not isinstance(state, dict) or state.get("runId") != run
                    or type(state.get("cursor")) is not int or state["cursor"] < (1 if method == "POST" else 0)):
                return "invalid ACK", True, 0
        except (OSError, http.client.HTTPException, ValueError, RecursionError):
            return "transport", True, 0
        finally:
            conn.close()
    return None, False, 0


def _ack(conn, row_id):
    with conn:
        changed = conn.execute("UPDATE receipts SET acked=? WHERE id=? AND acked IS NULL",
                               (time.time(), row_id)).rowcount
        if changed != 1 or conn.execute("DELETE FROM batches WHERE id=?", (row_id,)).rowcount != 1:
            raise ValueError("Inconsistent receipt and pending batch")


@contextmanager
def _sender(db, port, limit):
    if not 1 <= port <= 65535 or limit <= 0:
        raise ValueError("Invalid port or batch limit")
    path = Path(db)
    lock = path.with_name(path.name + ".lock")
    with _connect(path) as conn:
        fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "r+b") as owner:
            _private(lock)
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # The previous process may have died during its last allowed attempt.
            with conn:
                conn.execute("UPDATE batches SET dead=1 WHERE dead=0 AND attempts>=?", (MAX_ATTEMPTS,))
            yield conn


def _send_due(conn, port, limit, stop):
    ready = conn.execute("""SELECT id FROM batches WHERE dead=0 AND due<=?
                            ORDER BY id LIMIT ?""", (time.time(), limit)).fetchall()
    delivered = 0
    attempted = 0
    for (row_id,) in ready:
        if stop.is_set():
            break
        attempted += 1
        with conn:
            conn.execute("""UPDATE batches SET attempts=attempts+1, error='unconfirmed'
                            WHERE id=?""", (row_id,))
        row = conn.execute("""SELECT * FROM batches JOIN receipts USING(id)
                              JOIN runs USING(run) WHERE id=?""", (row_id,)).fetchone()
        if not row or row["acked"] is not None or row["hashes"] != _hashes(row["payload"]):
            raise ValueError("Inconsistent receipt and pending batch")
        error, retry, after = _deliver(port, row)
        if error is None:
            _ack(conn, row_id)
            delivered += 1
            continue
        dead = not retry or row["attempts"] >= MAX_ATTEMPTS
        ceiling = min(60, 2 ** row["attempts"])
        due = 0 if dead else time.time() + max(after, random.uniform(ceiling / 2, ceiling))
        with conn:
            conn.execute("UPDATE batches SET dead=?,due=?,error=? WHERE id=?",
                         (dead, due, error, row_id))
    return dict(_counts(conn), delivered=delivered, attempted=attempted)


def drain(db, port=PORT, *, limit=1000):
    with _sender(db, port, limit) as conn:
        return _send_due(conn, port, limit, threading.Event())


def worker(db, port=PORT, *, limit=1000):
    stop = threading.Event()
    with _sender(db, port, limit) as conn:
        previous = signal.signal(signal.SIGINT, lambda *_: stop.set())
        try:
            print(json.dumps(dict(_counts(conn), worker="started")), flush=True)
            while not stop.is_set():
                result = _send_due(conn, port, limit, stop)
                if result["attempted"]:
                    print(json.dumps(result), flush=True)
                due, = conn.execute("SELECT min(due) FROM batches WHERE dead=0").fetchone()
                delay = 2 if due is None else min(2, max(0, due - time.time()))
                stop.wait(delay)
            return dict(_counts(conn), worker="stopped")
        finally:
            signal.signal(signal.SIGINT, previous)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--limit", type=int, default=1000, help="Maximum batches per drain")
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("stats", "metrics", "inspect", "capacity", "drain", "worker"):
        commands.add_parser(action)
    commands.add_parser("capture").add_argument("run")
    commands.add_parser("requeue").add_argument("id", type=int)
    args = parser.parse_args()
    try:
        if args.action == "drain":
            result = drain(args.db, args.port, limit=args.limit)
        elif args.action == "worker":
            result = worker(args.db, args.port, limit=args.limit)
        elif args.action == "capacity":
            result = capacity(args.db)
        elif args.action == "capture":
            result = capture(args.db, args.run)
        elif args.action == "metrics":
            result = metrics(args.db)
        elif args.action == "inspect":
            result = inspect(args.db)
        else:
            if args.action == "requeue":
                requeue(args.db, args.id)
            result = stats(args.db)
        print(json.dumps(result, indent=2))
        if args.action == "capture" and result["status"] == "OPEN":
            raise SystemExit(1)
        if args.action == "drain" and (result["pending"] or result["dead"]):
            raise SystemExit(1)
    except (AssertionError, ValueError, OSError, sqlite3.Error) as exc:
        parser.error(str(exc))
