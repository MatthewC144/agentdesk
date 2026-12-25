"""Loopback workload scenarios. All writes use fresh, bounded synthetic runs."""
import argparse
import concurrent.futures as futures
import http.client
import json
import math
import random
import subprocess
import threading
import time

import lab
from lab import call, frames, name, plan, require

clock = time.perf_counter


def emit(**sample):
    print(json.dumps(sample, separators=(",", ":")), flush=True)


def stats(samples):
    ordered = sorted(samples)
    return {f"p{q}ms": round(ordered[math.ceil(q * len(ordered) / 100) - 1], 4)
            for q in (50, 95, 99)}


def history():
    for a in range(1, 17):
        for seq in range(1, 257):
            kind = "START" if seq == 1 else "SUCCEEDED" if seq == 256 else "USAGE"
            yield dict(taskId="root", eventId=f"a{a}s{seq}", seq=seq, attempt=a,
                       kind=kind, tokens=int(kind == "USAGE"))


def create(prefix, tasks=("root",)):
    path = "/runs/" + name(prefix)
    call("PUT", path, plan(*tasks))
    return path


def verify(path, rows, check_order=True):
    state = call("GET", path)
    require(state["cursor"] == len(rows) and
            state["observedTokens"] == sum(e["tokens"] for e in rows), state)
    require(state == call("POST", path + "/replay"), "projection mismatch")
    received = list(frames(path))
    require([c for c, _ in received] == list(range(1, len(rows)+1)), "non-contiguous SSE")
    events = [e for _, e in received]
    if check_order:
        require(events == rows, "SSE order/content")
    else:
        require({e["eventId"]: e for e in events} == {e["eventId"]: e for e in rows}, "SSE content")
    return state


def scale(mode, cycle, base):
    rows = list(history())[:base+64]
    path = create("scale")
    for offset in range(0, base, 128):
        call("POST", path+"/events", rows[offset:offset+128])
    lat = []
    bodies = [json.dumps([e]).encode() for e in rows[base:]]
    start = clock()
    for i, body in enumerate(bodies, base+1):
        before = clock()
        state = call("POST", path+"/events", body)
        lat.append((clock()-before)*1000)
        require(state["cursor"] == i, state)
    elapsed = clock()-start
    require(verify(path, rows) == state, "last response")
    emit(scenario="scale", mode=mode, cycle=cycle, prefix=base, requests=len(lat),
         errors=0, seconds=round(elapsed, 6), **stats(lat), rawMs=[round(t,4) for t in lat])


def concurrent(workers, shared, turns=24):
    tasks = [f"w{i}" for i in range(workers)]
    paths = ([create("hot", tasks)] * workers if shared else
             [create("split", [t]) for t in tasks])
    batches = [[dict(taskId=t, eventId=f"{t}-{i}", attempt=1, seq=i,
                     kind="START" if i == 1 else "SUCCEEDED" if i == turns else "USAGE",
                     tokens=int(1 < i < turns)) for i in range(1,turns+1)] for t in tasks]
    barrier = threading.Barrier(workers)

    def writer(item):
        path, batch = item
        call("GET", path)
        barrier.wait(timeout=20)
        start = clock()
        samples = []
        busy = 0
        for event in batch:
            begin = clock()
            for attempt in range(4):
                result = call("POST", path + "/events", [event], (200,503))
                if result != 503:
                    break
                busy += 1
                time.sleep(1 + random.random() * 0.2 * 2**attempt)
            require(result != 503, "saturated after bounded retry")
            samples.append((clock()-begin)*1000)
        return start, clock(), samples, busy

    with futures.ThreadPoolExecutor(workers) as pool:
        results = list(pool.map(writer, zip(paths, batches)))
    total = max(r[1] for r in results)-min(r[0] for r in results)
    lat = [t for r in results for t in r[2]]
    if shared:
        require(verify(paths[0], sum(batches,[]), False)["complete"], "missing worker")
    else:
        for path, batch in zip(paths,batches):
            require(verify(path,batch)["complete"], "incomplete run")
    return dict(scenario="hot" if shared else "independent", workers=workers, commits=len(lat),
                retry503=sum(r[3] for r in results), errors=0, seconds=round(total,6),
                eps=round(len(lat)/total,1), **stats(lat))


def resources(pid):
    if not pid:
        return {}
    cpu, rss = subprocess.check_output(["ps","-p",str(int(pid)),"-o","%cpu=,rss="],
                                       text=True).strip().split()
    return dict(jvmCpuPct=float(cpu), jvmRssKiB=int(rss))


def soak(seconds, pid):
    start = clock()
    cycle = 0
    elapsed = 0.0
    while elapsed < seconds:
        sample = concurrent(4, True, 32)
        elapsed = clock()-start
        emit(**sample, cycle=cycle, elapsed=round(elapsed,3), **resources(pid))
        cycle += 1


def stream():
    path = create("stream")
    events = list(history())[:80]
    sent = {}
    barrier = threading.Barrier(33)
    release = threading.Event()

    def reader():
        conn = http.client.HTTPConnection("127.0.0.1", lab.PORT, timeout=35)
        try:
            conn.request("GET", path+"/stream?seconds=20")
            resp = conn.getresponse()
            require(resp.status == 200, resp.status)
            barrier.wait(timeout=12)
            lat = []
            for raw in resp:
                if raw.startswith(b"id:"):
                    cursor = int(raw[3:])
                if raw.startswith(b"data:"):
                    require(cursor == len(lat)+1 and json.loads(raw[5:]) == events[cursor-1], cursor)
                    lat.append((clock()-sent[cursor])*1000)
                    if len(lat) == len(events):
                        release.wait(timeout=4)
                        return lat
            raise AssertionError("subscriber ended early")
        finally:
            conn.close()

    with futures.ThreadPoolExecutor(32) as pool:
        clients = [pool.submit(reader) for _ in range(32)]
        barrier.wait(timeout=12)
        call("GET",path+"/stream?seconds=0",expect=429)
        for i in range(0,len(events),8):
            now = clock()
            for c in range(i+1,i+9):
                sent[c] = now
            call("POST",path+"/events",events[i:i+8])
            time.sleep(.04)
        release.set()
        lat = sum([c.result(timeout=22) for c in clients],[])
    # The server learns about client closes on a subsequent heartbeat/write.
    for _ in range(60):
        conn = http.client.HTTPConnection("127.0.0.1",lab.PORT,timeout=5)
        conn.request("GET",path+"/stream?seconds=0",headers={"Last-Event-ID":"37"})
        response = conn.getresponse()
        raw = response.read()
        conn.close()
        if response.status == 200:
            require([int(x[3:]) for x in raw.splitlines() if x.startswith(b"id:")] == list(range(38,81)), "resume")
            break
        require(response.status == 429,response.status)
        time.sleep(.4)
    require(response.status == 200, "subscriber capacity did not recover")
    emit(scenario="stream",clients=32, delivered=len(lat),errors=0, excessStatus=429,
         resumedFrom=37, suffix=43, **stats(lat))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=["scale","hot","soak","stream"])
    parser.add_argument("--seconds",type=int,default=60)
    parser.add_argument("--pid",type=int)
    args = parser.parse_args()
    if args.scenario == "scale":
        for base in (0,1024,3840):
            scale("standalone",1,base)
    elif args.scenario == "hot":
        for i in range(6):
            for shared in ((True,False) if i%2 else (False,True)):
                emit(cycle=i,**concurrent(8,shared))
    elif args.scenario == "soak":
        soak(args.seconds,args.pid)
    else:
        stream()
