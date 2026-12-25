"""Loopback client, adversarial acceptance suite and paired benchmark. Python 3.10+."""
import argparse
import concurrent.futures as futures
import http.client
import json
import math
import os
import random
import threading
import time
import uuid
from pathlib import Path

PORT = int(os.environ.get("AD_PORT", "8717"))
ROOT = Path(__file__).resolve().parents[1]
LOCAL = threading.local()


def name(prefix):
    return prefix + "-" + uuid.uuid4().hex[:16]


def require(test, detail):
    if not test:
        raise AssertionError(detail)


def call(method, path, data=None, expect=200):
    if not hasattr(LOCAL, "conn"):
        LOCAL.conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=20)
    conn = LOCAL.conn
    body = data if isinstance(data, bytes) or data is None else json.dumps(data).encode()
    conn.request(method, path, body, {"Content-Type": "application/json"})
    response = conn.getresponse()
    raw = response.read()
    ok = (expect,) if isinstance(expect, int) else expect
    require(response.status in ok, (path, response.status, raw[:300]))
    if response.status != 200:
        return response.status
    return json.loads(raw)


def frames(path, after=0, seconds=0):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=40)
    try:
        conn.request("GET", f"{path}/stream?seconds={seconds}",
                     headers={"Last-Event-ID": str(after)})
        response = conn.getresponse()
        require(response.status == 200, ("stream", response.status))
        for raw in response:
            if raw.startswith(b"id: "):
                cursor = int(raw[4:])
            if raw.startswith(b"data: "):
                yield cursor, json.loads(raw[6:])
    finally:
        conn.close()


def plan(*tasks):
    return {"tasks": [dict(taskId=t, parentId=tasks[0] if i else None)
                      for i, t in enumerate(tasks)]}


def attempt(task, number, tokens, result="SUCCEEDED"):
    return [dict(eventId=f"{task}-{number}-{seq}", taskId=task, attempt=number,
                 seq=seq, kind=kind, tokens=value)
            for seq, (kind, value) in enumerate(
                [("START", 0), ("USAGE", tokens), (result, 0)], 1)]


def show(s, label):
    states = "  ".join(f"{t['taskId']}={t['status']}#{t['latestAttempt']}" for t in s["tasks"])
    print(f"{label:26} cursor {s['cursor']:3}   tokens {s['observedTokens']:4}   "
          f"{'complete' if s['complete'] else 'partial ':8}  {states}", flush=True)


def demo():
    path = "/runs/" + name("triage")
    print(f"Open http://127.0.0.1:{PORT}/#{path.split('/')[-1]}")
    tasks = plan("lead", "research", "tests")
    call("PUT", path, tasks)
    a = attempt("lead", 1, 31)
    b = attempt("research", 2, 19)
    c = attempt("tests", 1, 12)
    older = attempt("research", 1, 7, "FAILED")
    order = [*a, *reversed(b), *c[:2], *older, c[-1]]
    for label, batch, expected in [
        ("Parent finishes first", a, (3, 31, False)),
        ("Retry arrives backwards", b[::-1] + b[1:2], (6, 50, False)),
        ("Child still running", c[:2], (8, 62, False)),
        ("Earlier failure arrives", older, (11, 69, False)),
        ("Last receipt delivered", c[-1:], (12, 69, True)),
        ("Re-send entire log", order, (12, 69, True)),
    ]:
        state = call("POST", path + "/events", batch)
        require((state["cursor"], state["observedTokens"], state["complete"]) == expected, state)
        if expected[0] == 6:
            research = next(t for t in state["tasks"] if t["taskId"] == "research")
            require(research["status"] == "SUCCEEDED" and research["gaps"][0]["attempt"] == 1, state)
        show(state, label)
    require(all(t["status"] == "SUCCEEDED" for t in state["tasks"]), state)
    require(call("POST", path + "/replay") == state == call("GET", path), state)
    require(list(frames(path, 5)) == list(enumerate(order[5:], 6)), "SSE suffix mismatch")
    print("Rebuild matched. Last-Event-ID 5 returned exactly 6..12.")
    return path


def race(work):
    barrier = threading.Barrier(len(work))
    def run(f):
        barrier.wait(timeout=10)
        return f()
    with futures.ThreadPoolExecutor(len(work)) as pool:
        return list(pool.map(run, work))


def check():
    demo()
    path = "/runs/" + name("race")
    post = path + "/events"
    tasks = plan("lead")
    race([lambda: call("PUT", path, tasks)] * 6)
    call("PUT", path, plan("other"), 409)
    start, use, end = attempt("lead", 1, 42)
    def write(batch):
        return lambda: call("POST", post, batch)
    results = race([write([start, use, end])] * 12 + [lambda: call("POST", path + "/replay")])
    final = call("GET", path)
    require(all(v == final for v in results[:12]) and final["cursor"] == 3 and
            final["observedTokens"] == 42, results)
    print("PASS  6 concurrent declarations, 12 identical writers racing replay")
    valid = attempt("lead", 2, 18)[0]
    for bad in [dict(use, tokens=90), dict(use, eventId="dup-slot"),
                dict(end, eventId="second-end", seq=4), dict(use, eventId="late", seq=5)]:
        call("POST", post, [valid, bad], 409)
    for bad in [[], [dict(use, seq=256)], [dict(use, tokens=1.5)], [dict(use, attempt=17)],
                [dict(use, eventId="outside", taskId="foreign")], [dict(use, tokens=-1)], [None], [use]*129,
                [dict(use, prompt="reject")], b'[{"eventId":"a","eventId":"b"}]', b'[]{}']:
        call("POST", post, bad, 400)
    call("POST", post, b" " * 65537, 413)
    require(call("GET", path) == final and len(list(frames(path))) == 3, "non-atomic rejection")
    call("GET", path + "/stream?seconds=-1", expect=400)
    call("GET", "/runs/" + name("absent"), expect=404)
    print("PASS  conflicts roll back, malformed events and oversized bodies rejected")
    def contender(k):
        row = dict(valid, eventId=f"contender{k}")
        return lambda: call("POST", post, [row], (200, 409))
    results = race([contender(k) for k in range(8)])
    require(results.count(409) == 7 and call("GET", path)["cursor"] == 4, results)
    print("PASS  contested slot: 1 committed, 7 conflicts")
    path = "/runs/" + name("shuffle")
    post = path + "/events"
    call("PUT", path, plan("root", "b"))
    rows = [e for t in ("root","b") for n in range(1,17)
            for e in attempt(t,n,1_000_000_000,"FAILED" if n < 16 else "SUCCEEDED")]
    random.Random(129).shuffle(rows)
    stream = frames(path, 0, 5)
    with futures.ThreadPoolExecutor(1) as pool:
        first = pool.submit(next, stream)
        time.sleep(.35)
        race([write(rows[i::8]) for i in range(8)])
        item = first.result(timeout=6)
        require(item[0] == 1, item)
        stream.close()
    received = [item] + list(frames(path, 1))
    require([c for c,_ in received] == list(range(1,97)), "stream cursor order")
    require(sorted((e for _,e in received),key=lambda e:e['eventId']) ==
            sorted(rows,key=lambda e:e['eventId']), "stream content")
    s = call("GET", path)
    require(s["complete"] and s["observedTokens"] == 32_000_000_000
            and all(t["latestAttempt"] == 16 and t["status"] == "SUCCEEDED" for t in s["tasks"])
            and s == call("POST", path + "/replay"), s)
    print("PASS  8 shuffled writers; 32 attempts; 64-bit total; live SSE + paged resume")
    from sdk_import import ingest
    state = ingest(ROOT / "examples" / "sdk.jsonl", name("sdk"))
    require(state["complete"] and state["observedTokens"] == 42 and len(state["tasks"]) == 3, state)
    print("PASS  SDK span fixture: 3 tasks, 42 synthetic tokens")


def benchmark():
    # Each client owns one independent tree. Only POST and its committed response are timed.
    def trial(size, pool):
        specs = []
        for i in range(4):
            path = "/runs/" + name("bench")
            names = ["root","b","c","d"]
            call("PUT", path, plan(*names))
            rows = [e for t in names for n in range(1,9)
                    for e in attempt(t,n,n+i+1, "SUCCEEDED" if n == 8 else "FAILED")]
            random.Random(128+i).shuffle(rows)
            specs.append((path,rows))
        barrier = threading.Barrier(4)
        def writer(spec):
            path, rows = spec
            call("GET", path)
            payloads = [json.dumps(rows[i:i+size]).encode() for i in range(0,len(rows),size)]
            barrier.wait(timeout=10)
            start = time.perf_counter_ns()
            lat = []
            for idx, body in enumerate(payloads, 1):
                before = time.perf_counter_ns()
                state = call("POST", path + "/events", body)
                lat.append((time.perf_counter_ns()-before)/1e6)
                require(state["cursor"] == idx * size, state)
            return start, time.perf_counter_ns(), lat, state
        results = list(pool.map(writer, specs))
        elapsed = (max(r[1] for r in results)-min(r[0] for r in results))/1e9
        for (path,rows), (_,_,_,s) in zip(specs,results):
            require(s["complete"] and s["observedTokens"] == sum(e["tokens"] for e in rows), s)
            require(all(t["status"]=="SUCCEEDED" and t["latestAttempt"]==8 for t in s["tasks"]), s)
            require(s == call("GET", path) == call("POST", path + "/replay"), s)
            require(list(frames(path)) == list(enumerate(rows,1)), path)
        lat = sorted(x for _,_,xs,_ in results for x in xs)
        return dict(batch=size, clients=4, events=384, requests=len(lat), errors=0,
                    seconds=round(elapsed,6), eventsPerSecond=round(384/elapsed,1),
                    p95RequestMs=round(lat[math.ceil(.95*len(lat))-1],3),
                    rawRequestMs=[round(t,4) for t in lat])
    with futures.ThreadPoolExecutor(4) as pool:
        for cycle in range(7):
            for size in ((1,16) if cycle%2 == 0 else (16,1)):
                row = trial(size,pool)
                print(json.dumps(dict(cycle=cycle,warmup=cycle==0,**row)),flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["follow","check","demo","bench"])
    parser.add_argument("run",nargs="?")
    parser.add_argument("cursor",nargs="?",type=int,default=0)
    args = parser.parse_args()
    if args.action == "follow":
        if not args.run:
            parser.error("supply RUN [CURSOR]")
        for c,e in frames("/runs/"+args.run,args.cursor,30):
            print(c, json.dumps(e),flush=True)
    else:
        {"check":check,"demo":demo,"bench":benchmark}[args.action]()
