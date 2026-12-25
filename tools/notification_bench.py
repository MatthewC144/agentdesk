"""Compare loopback SSE readers. Creates only disposable databases and child JVMs."""
import argparse
import http.client
import json
import os
import platform
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from statistics import median

from cluster_check import Client, Node, check, emit
from lab import ROOT, name, plan, require
from load import stats
from recovery import docker
from vault import blank, local_engine

MODES = ("poll", "shared", "pg", "redis")
SHAPES = {"one": (1, 1), "same": (32, 1), "spread": (32, 32)}
clock = time.perf_counter


def wait_until(predicate, timeout=10):
    until = clock() + timeout
    while not predicate():
        require(clock() < until, "Timed out waiting for " + predicate.__name__)
        time.sleep(.05)


def metrics(client):
    return client.send("GET", "/stream-stats")


def resource_sample(client):
    client.http.request("GET", "/actuator/prometheus")
    response = client.http.getresponse()
    data = response.read().decode().splitlines()
    require(response.status == 200, response.status)
    values = {}
    for metric in ("process_cpu_time_ns_total", "process_cpu_usage", "jvm_memory_used_bytes",
                   "hikaricp_connections_active"):
        samples = [float(r.split()[-1]) for r in data if r.startswith((metric+"{",metric+" "))]
        if samples:
            values[metric] = sum(samples)
    return values


@contextmanager
def redis_instance():
    local_engine()
    cid = docker("run", "--rm", "-d", "-p", "127.0.0.1::6379", "redis:7-alpine",
                 "redis-server", "--save", "", "--appendonly", "no")
    try:
        wait_until(lambda: docker("exec", cid, "redis-cli", "ping") == "PONG")
        yield cid, docker("port",cid,"6379/tcp").split(":")[-1]
    finally:
        docker("stop", "-t","5",cid)


def start(stack, db, mode, port):
    node = Node(dict(db.env, AD_STREAM_MODE=mode, AD_REDIS_PORT=port))
    stack.callback(node.stop)
    node.start()
    client = stack.enter_context(closing(Client(node.port)))
    require(metrics(client)["mode"] == mode, metrics(client))
    if mode in ("pg","redis"):
        wait_until(lambda: metrics(client)["ready"])
    return node, client


def make_events(total):
    return [dict(taskId="root",eventId=f"e{seq}",attempt=1,seq=seq,
                 kind="START" if seq==1 else "SUCCEEDED" if seq==total else "USAGE",
                 tokens=int(1 < seq < total)) for seq in range(1,total+1)]


def read_live(port, path, seconds, ready, consume, after=0):
    with closing(http.client.HTTPConnection("127.0.0.1",port,timeout=seconds+8)) as conn:
        conn.request("GET",path+f"/stream?seconds={seconds}",headers={"Last-Event-ID":str(after)})
        response = conn.getresponse()
        require(response.status == 200,(path,response.status,response.read(100) if response.status!=200 else ""))
        ready.wait(timeout=10)
        n = after
        for line in response:
            if line.startswith(b"id: "):
                cursor = int(line[4:])
            if line.startswith(b"data: "):
                arrival = clock()
                require(cursor==n+1,(n,cursor))
                consume(cursor,json.loads(line[6:]),arrival)
                n = cursor
        return n


def trial(pair, mode, cycle, shape):
    (_,writer),(receiver,reader) = pair
    writer.close()
    reader.close()
    clients, runs = SHAPES[shape]
    paths = ["/runs/"+name("bench") for _ in range(runs)]
    for path in paths:
        writer.send("PUT",path,plan("root"))
    wait_until(lambda: metrics(reader)["active"]==0)
    events = make_events(128//runs)
    sent = {}
    barrier = threading.Barrier(clients+1)
    write_ms = []

    def subscriber(i):
        lat = []
        def consume(n,event,ts):
            require(event==events[n-1],(n,event))
            lat.append((ts-sent[i,n])*1000)
        n = read_live(receiver.port,paths[i],4,barrier,consume)
        require(n==len(events),(n,len(events)))
        return lat

    start_sample = resource_sample(reader)
    with ThreadPoolExecutor(clients) as pool:
        jobs = [pool.submit(subscriber, j%runs) for j in range(clients)]
        barrier.wait(timeout=12)
        before = metrics(reader)
        require(before["active"]==clients, before)
        idle = clock()
        time.sleep(2.12)
        quiet = metrics(reader)
        duration = clock()-idle
        # Same 8 bursts of 8 two-event POSTs. Each path has one ordered writer.
        writer.close()
        writer.send("GET", "/health")
        for k in range(64):
            if k and k%8==0:
                time.sleep(.045)
            i = k%runs
            offset = k//runs*2
            t = clock()
            sent[i,offset+1] = sent[i,offset+2] = t
            state = writer.send("POST",paths[i]+"/events",events[offset:offset+2])
            write_ms.append((clock()-t)*1000)
            require(state["cursor"]==offset+2,state)
        reader.close()
        during = reader.send("GET","/ops/overview")
        peak_sample = resource_sample(reader)
        lat = [v for job in jobs for v in job.result()]
    reader.close()
    end = metrics(reader)
    received = end["received"]-quiet["received"]
    if mode in ("pg","redis"):
        require(received>0,("no live hints",mode,quiet,end))
    require(len(lat)==clients*len(events), len(lat))
    for path in paths:
        state = reader.send("GET",path)
        require(state["complete"] and state["observedTokens"]==len(events)-2,state)
    emit("trial",mode=mode,cycle=cycle,shape=shape,readers=clients,runs=runs,
         frames=len(lat),errors=0,delivery=stats(lat),write=stats(write_ms),
         postMs=[round(v,3) for v in write_ms], worstFrameMs=round(max(lat),3),
         idleSeconds=round(duration,4),idleEmpty=quiet["empty"]-before["empty"],
         idlePerSec=round((quiet["empty"]-before["empty"])/duration,4),
         pageQueries=end["queries"]-before["queries"],hints=received,
         poolsWaiting=during["waiting"],resources=[start_sample,peak_sample])


def matrix(rounds):
    with ExitStack() as stack:
        db = stack.enter_context(blank())
        redis, port = stack.enter_context(redis_instance())
        emit("environment",java=subprocess.check_output(["java","-version"],stderr=subprocess.STDOUT,
             text=True).splitlines()[0],postgres=db.sql("SHOW server_version"),
             redis=docker("exec",redis,"redis-server","--version"),storage="tmpfs",
             os=platform.system(),cores=os.cpu_count(),load=os.getloadavg(),rounds=rounds)
        pairs = {}
        for mode in MODES:
            pairs[mode] = [start(stack,db,mode,port) for _ in range(2)]
        for cycle in range(rounds+1):
            for j, shape in enumerate(SHAPES):
                first = (cycle+j)%len(MODES)
                for mode in MODES[first:]+MODES[:first]:
                    trial(pairs[mode],mode,cycle,shape)
        emit("complete",load=os.getloadavg())


def summarize(path):
    with open(path) as f:
        rows = [json.loads(line) for line in f]
    require(rows[0]["test"]=="environment" and rows[-1]["test"]=="complete","partial benchmark")
    rounds = rows[0]["rounds"]
    require(rounds>=5,"use at least five measured rounds")
    def dist(xs):
        return dict(median=round(median(xs),4),low=min(xs),high=max(xs))
    for shape in SHAPES:
        for mode in MODES:
            cases = [r for r in rows if r.get("mode")==mode and r["shape"]==shape]
            require([r["cycle"] for r in cases]==list(range(rounds+1)),(mode,shape))
            measured = cases[1:]
            readers,runs = SHAPES[shape]
            require(all(r["errors"]==0 and r["frames"]==readers*128//runs and
                        len(r["postMs"])==64 for r in cases),cases)
            floor = dist([r["idlePerSec"] for r in measured])
            post = dist([r["write"]["p95ms"] for r in measured])
            latency = dist([r["delivery"]["p95ms"] for r in measured])
            if mode=="poll":
                idle_base, write_base = floor["median"], post["median"]
            delta = 100*(post["median"]/write_base-1)
            savings = 100*(1-floor["median"]/idle_base)
            emit("summary",shape=shape,mode=mode,n=rounds,idle=floor,post95=post,frame95=latency,
                 frame99=dist([r["delivery"]["p99ms"] for r in measured]),
                 pages=dist([r["pageQueries"] for r in measured]),writeChangePct=round(delta,2),
                 idleSavingsPct=round(savings,2),meetsMedians=latency["median"]<=100 and savings>=80 and delta<=10)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds",type=int,default=5)
    parser.add_argument("--summary")
    args = parser.parse_args()
    if args.summary:
        summarize(args.summary)
    else:
        os.chdir(ROOT)
        matrix(args.rounds)
