"""Fault cases for recovery.py's private JVM and disposable PostgreSQL cluster."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import select
import subprocess
import threading
from time import monotonic

import lab


def elapsed(start):
    return round((monotonic() - start) * 1000, 2)


def verify(sql, path, events, expected):
    run = path.removeprefix("/runs/")
    tokens = sum(e["tokens"] for e in events)
    n = len(events)
    rows = sql(f"""SELECT count(*), count(DISTINCT event_id), coalesce(max(cursor),0),
                          coalesce(sum(tokens),0) FROM ad_event WHERE run_id='{run}'""")
    lab.require(rows == f"{n}|{n}|{n}|{tokens}", (path, rows))
    lab.require((expected["cursor"], expected["observedTokens"]) == (n, tokens), expected)
    lab.require(lab.call("GET", path) == expected, (path, "snapshot mismatch"))
    lab.require(list(lab.frames(path)) == list(enumerate(events, 1)), (path, "SSE mismatch"))


def rollback(sql):
    path = "/runs/rollback"
    lab.call("PUT", path, lab.plan("lead"))
    events = lab.attempt("lead", 1, 42)
    before = lab.call("POST", path + "/events", events[:1])
    projection = "SELECT snapshot, checkpoint FROM ad_run WHERE run_id='rollback'"
    saved = sql(projection)
    sql("""
        CREATE SEQUENCE fault_seen;
        CREATE FUNCTION fail_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF (SELECT count(*) FROM ad_event WHERE run_id = NEW.run_id) = 3
                AND (NEW.snapshot->>'cursor')::int = 3 THEN
                PERFORM nextval('fault_seen');
                RAISE EXCEPTION 'injected snapshot failure';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER interrupt_update BEFORE UPDATE OF snapshot ON ad_run
            FOR EACH ROW WHEN (NEW.run_id = 'rollback') EXECUTE FUNCTION fail_snapshot();
    """)
    start = monotonic()
    try:
        lab.call("POST", path + "/events", events[1:], 500)
        lab.require(sql("SELECT is_called FROM fault_seen") == "t", "fault never reached")
        lab.require(sql(projection) == saved, "projection changed after rollback")
        verify(sql, path, events[:1], before)
        lab.require(not list(lab.frames(path, 1)), "uncommitted suffix")
    finally:
        sql("DROP TRIGGER interrupt_update ON ad_run; DROP FUNCTION fail_snapshot(); DROP SEQUENCE fault_seen")
    retry = monotonic()
    after = lab.call("POST", path + "/events", events[1:])
    retry_ms = elapsed(retry)
    verify(sql, path, events, after)
    lab.require(after["complete"], after)
    print(f"PASS  snapshot trigger saw 3 rows, HTTP 500 left only cursor 1 in SQL/GET/SSE. "
          f"Retry committed 3 rows total, 42 tokens, 0 duplicates. retryMs={retry_ms} totalMs={elapsed(start)}")


def lost_reply(sql):
    path = "/runs/lost"
    lab.call("PUT", path, lab.plan("lead"))
    events = lab.attempt("lead", 1, 42)
    body = json.dumps(events).encode()
    headers = {"Content-Type": "application/json"}

    class DropReply(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            lab.require(self.path == path + "/events" and data == body, "unexpected proxy request")
            with closing(HTTPConnection("127.0.0.1", lab.PORT, timeout=5)) as upstream:
                upstream.request("POST", self.path, data, headers)
                response = upstream.getresponse()
                lab.require(response.status == 200, response.status)
                state = json.loads(response.read())
            verify(sql, path, events, state)
            self.server.committed = state
            self.close_connection = True

    with HTTPServer(("127.0.0.1", 0), DropReply) as proxy:
        proxy.timeout = 5
        with closing(HTTPConnection(*proxy.server_address, timeout=10)) as client:
            client.request("POST", path + "/events", body, headers)
            proxy.handle_request()
            try:
                client.getresponse()
            except RemoteDisconnected:
                start = monotonic()
            else:
                raise AssertionError("client received a reply")
    committed = proxy.committed
    lab.require(committed["complete"], committed)
    lab.require(lab.call("POST", path + "/events", body) == committed, "retry mismatch")
    retry_ms = elapsed(start)
    lab.call("POST", path + "/events", [dict(events[1], tokens=43)], 409)
    verify(sql, path, events, committed)
    print(f"PASS  dropped committed HTTP 200, client saw EOF. Same bytes returned original snapshot, "
          f"changed usage returned 409. 3 rows, 42 tokens, 0 duplicates. retryMs={retry_ms} totalMs={elapsed(start)}")


def probe(path, barrier=None, body=None):
    with closing(HTTPConnection("127.0.0.1", lab.PORT, timeout=6)) as conn:
        if barrier:
            barrier.wait(timeout=5)
        start = monotonic()
        conn.request("POST" if body else "GET", path, body, {"Content-Type": "application/json"})
        response = conn.getresponse()
        raw = response.read()
        sample = dict(status=response.status, ms=elapsed(start), retryAfter=response.getheader("Retry-After"))
        return sample, json.loads(raw) if response.status == 200 else None


def contention(sql, cid, guarded):
    expected = 4 if guarded else 10
    initial = lab.call("GET", "/metrics")
    lab.require(initial["writeGuard"] == guarded, initial)
    a, b = "/runs/held", "/runs/independent"
    before = lab.call("PUT", a, lab.plan("lead"))
    other = lab.call("PUT", b, lab.plan("lead"))
    events = lab.attempt("lead", 1, 42)
    body = json.dumps(events).encode()
    clients = 10
    gate = threading.Barrier(clients + 1)
    cmd = ["docker", "exec", "-i", cid, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "agentdesk"]

    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as holder:
        def query(statement):
            holder.stdin.write(statement + ";\n")
            holder.stdin.flush()
            if not select.select([holder.stdout], [], [], 5)[0]:
                raise TimeoutError("lock holder did not respond")
            result = holder.stdout.readline().strip()
            lab.require(result, "lock holder exited")
            return result

        try:
            lab.require(query("BEGIN; SET LOCAL idle_in_transaction_session_timeout='15s'; "
                              "SELECT run_id FROM ad_run WHERE run_id='held' FOR UPDATE") == "held", "lock")
            with ThreadPoolExecutor(clients + 2) as pool:
                writes = [pool.submit(probe, a + "/events", gate, body) for _ in range(clients)]
                gate.wait(timeout=5)
                start = monotonic()
                peak = 0
                while elapsed(start) < 350:
                    count = int(query("DO $$ BEGIN PERFORM pg_stat_clear_snapshot(); END $$; "
                                      "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                                      "AND wait_event_type='Lock' AND query ILIKE '%FOR UPDATE%'"))
                    peak = max(peak, count)
                    if peak == expected:
                        break
                observed = elapsed(start)
                read = pool.submit(probe, b)
                health = pool.submit(probe, "/health")
                blocked = [job.result()[0] for job in writes]
                run_sample, run_result = read.result()
                health_sample, health_result = health.result()
            print("LOCK  " + json.dumps(dict(peakWaiters=peak, sampleWindowMs=observed, heldPosts=blocked,
                                            independentGet=run_sample, health=health_sample)), flush=True)
            lab.require(peak == expected, ("unexpected SQL waiter count", peak))
            lab.require(all(s["status"] == 503 and s["ms"] < 3000 and
                            (s["retryAfter"] or "").isdigit() and int(s["retryAfter"]) > 0
                            for s in blocked), blocked)
            lab.require(run_result == other and health_result and health_result["database"] == 1,
                        (run_sample, health_sample))
            verify(sql, a, [], before)
            metrics = lab.call("GET", "/metrics")
            print("GUARD " + json.dumps(metrics))
            lab.require(metrics["admissionRejections"] - initial["admissionRejections"] == clients - expected
                        and metrics["lockTimeouts"] - initial["lockTimeouts"] == expected
                        and metrics["trackedRuns"] == 0, metrics)
        finally:
            lab.require(holder.poll() is None, "lock holder exited early")
            lab.require(query("ROLLBACK; SELECT 1") == "1", "lock release failed")
    start = monotonic()
    state = lab.call("POST", a + "/events", body)
    retry_ms = elapsed(start)
    lab.require(lab.call("POST", a + "/events", body) == state and state["complete"], state)
    verify(sql, a, events, state)
    print(f"PASS  10 writers returned 503 with Retry-After. Independent GET and health returned 200. "
          f"After release 3 rows, 42 tokens, 0 duplicates. retryMs={retry_ms} totalMs={elapsed(start)}")
