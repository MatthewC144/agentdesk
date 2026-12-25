"""Local two-JVM drill. SQL fault injection targets only a new disposable cluster."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import http.client
import json
import os
import secrets
import socket
import subprocess
import threading
import time

from lab import ROOT, attempt, plan, require
from load import stats
from recovery import docker


def emit(test, **values):
    print(json.dumps(dict(test=test, **values), separators=(",",":")), flush=True)


class Client:
    def __init__(self, port):
        self.http = http.client.HTTPConnection("127.0.0.1", port, timeout=10)

    def close(self):
        self.http.close()

    def send(self, method, path, obj=None, status=200):
        body = None if obj is None else json.dumps(obj).encode()
        self.http.request(method, path, body, {"Content-Type":"application/json"})
        response = self.http.getresponse()
        raw = response.read()
        require(response.status == status, (path, status, response.status, raw[:220]))
        return json.loads(raw) if raw else {}

    def stream(self, path, after=0, seconds=0):
        self.http.request("GET", path + f"/stream?seconds={seconds}",
                          headers={"Last-Event-ID": str(after)})
        response = self.http.getresponse()
        require(response.status == 200, response.status)
        for raw in response:
            if raw.startswith(b"id: "):
                cursor = int(raw[4:])
            if raw.startswith(b"data: "):
                yield cursor, json.loads(raw[6:])


class Node:
    def __init__(self, env):
        self.env = env
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]
        self.process = None

    def start(self):
        self.process = subprocess.Popen(["java", "-jar", "target/agentdesk-0.5.1.jar"],
                                        env=dict(self.env, AD_PORT=str(self.port)),
                                        stdout=subprocess.DEVNULL)
        for _ in range(150):
            require(self.process.poll() is None, "JVM exited during startup")
            try:
                with closing(Client(self.port)) as client:
                    if client.send("GET", "/health")["database"] == 1:
                        return
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(.2)
        raise TimeoutError("JVM did not become ready")

    def stop(self, crash=False):
        if self.process and self.process.poll() is None:
            if crash:
                self.process.kill()
            else:
                self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)


def check(client, path):
    result = client.send("GET", path+"/verify")
    require(result["valid"] and result["journalValid"] and result["replayMatches"], result)
    return result


def integrity(a, b, sql):
    # Each fault has its own run. The journal cases must remain damaged for diagnosis.
    changes = {
        "snapshot": "UPDATE ad_run SET snapshot=jsonb_set(snapshot,'{observedTokens}','900')",
        "checkpoint": "UPDATE ad_run SET checkpoint=jsonb_set(checkpoint,'{attempts,0,tokens}','900')",
        "tail": "DELETE FROM ad_event WHERE cursor=3",
        "tail_edit": "UPDATE ad_event SET kind='FAILED' WHERE cursor=3",
        "gap": "DELETE FROM ad_event WHERE cursor=2",
        "middle": "UPDATE ad_event SET tokens=49 WHERE cursor=2",
        "identity": "UPDATE ad_event SET event_id='replaced' WHERE cursor=2",
        "manifest": "UPDATE ad_run SET tasks=jsonb_set(tasks,'{tasks,0,taskId}','\"other\"')",
    }
    for label, statement in changes.items():
        run = f"damage_{label}"
        path = "/runs/"+run
        a.send("PUT", path, plan("lead"))
        events = attempt("lead",1,42)
        original = a.send("POST", path+"/events", events)
        check(b, path)
        join = " AND " if " WHERE " in statement else " WHERE "
        edited = sql(statement+join+f"run_id='{run}'")
        require(edited in ("UPDATE 1", "DELETE 1"),edited)
        snapshot = f"SELECT row_to_json(r)::text FROM ad_run r WHERE run_id='{run}'"
        before = sql(snapshot)
        result = b.send("GET", path+"/verify")
        require(not result["valid"] and sql(snapshot)==before, result)
        if label in ("checkpoint", "snapshot", "tail", "tail_edit", "manifest"):
            for method, suffix, body in (("GET","",None),("POST","/events",attempt("lead",2,7))):
                b.send(method,path+suffix,body,500)
            require(sql(snapshot) == before, "failed fast check changed state")
        repairable = label in ("checkpoint","snapshot")
        if repairable:
            require(result["journalValid"] and not result["projectionValid"],result)
            require(b.send("POST",path+"/replay")==original==a.send("GET",path),label)
            check(a,path)
            require(a.send("POST",path+"/events",events)==original, "retry after repair")
            require(list(b.stream(path)) == list(enumerate(events,1)), "repair changed history")
        else:
            require(not result["journalValid"], result)
            b.send("POST",path+"/replay",None,500)
            a.send("GET",path+"/stream?seconds=0",None,500)
            require(sql(snapshot)==before,"unsafe repair changed state")
        emit("damage", fault=label, diagnosis=result, outcome="repaired" if repairable else "refused")


def race(nodes):
    path = "/runs/shared"
    with closing(Client(nodes[0].port)) as c:
        c.send("PUT",path,plan("lead"))
    rows = attempt("lead",1,42)
    def compete(unique):
        gate = threading.Barrier(8)
        def writer(i):
            with closing(Client(nodes[i%2].port)) as c:
                gate.wait(timeout=10)
                body = [dict(attempt("lead",2,7)[0],eventId=f"writer{i}")] if unique else rows
                c.http.request("POST",path+"/events",json.dumps(body),{"Content-Type":"application/json"})
                r = c.http.getresponse()
                r.read()
                return r.status
        with ThreadPoolExecutor(8) as pool:
            return list(pool.map(writer,range(8)))
    same = compete(False)
    slots = compete(True)
    require(same==[200]*8 and sorted(slots)==[200]+[409]*7, (same,slots))
    for node in nodes:
        with closing(Client(node.port)) as c:
            check(c,path)
            s = c.send("GET",path)
            require(s["cursor"]==4 and s["observedTokens"]==42, s)
    emit("race", identical=same, contested=slots, cursor=4, tokens=42)


def failover(nodes):
    path = "/runs/takeover"
    a,b = nodes
    events = attempt("lead",1,7,"FAILED")+attempt("lead",2,42)
    with closing(Client(a.port)) as owner, closing(Client(b.port)) as peer:
        owner.send("PUT",path,plan("lead"))
        peer.send("POST",path+"/events",events[:3])
        stream = owner.stream(path,seconds=20)
        prefix = [next(stream),next(stream)]
        started = time.monotonic()
        a.stop(crash=True)
        stream.close()
        peer.send("POST",path+"/events",events[:3])
        final = peer.send("POST",path+"/events",events[3:])
        suffix = list(peer.stream(path,after=prefix[-1][0]))
        elapsed = time.monotonic()-started
        require(prefix+suffix==list(enumerate(events,1)), "suffix mismatch")
        require(final["cursor"]==6 and final["complete"] and final["observedTokens"]==49,final)
        check(peer,path)
    a.start()
    with closing(Client(a.port)) as restarted:
        check(restarted,path)
        require(restarted.send("POST",path+"/replay")==final,"restart mismatch")
    emit("failover",acknowledged=2,resumed=[i for i,_ in suffix], tokens=49,
         killThroughCatchupMs=round(elapsed*1000,2),restarted=True)


def trial(nodes, cycle, count):
    path=f"/runs/load{cycle}_{count}"
    keys=[f"w{i}" for i in range(4)]
    with closing(Client(nodes[0].port)) as c:
        c.send("PUT", path, plan(*keys))
    gate = threading.Barrier(4)
    def write(i):
        batch = [e for n in range(1,9) for e in attempt(keys[i],n,n)]
        with closing(Client(nodes[i%count].port)) as c:
            c.send("GET",path)
            gate.wait(timeout=10)
            start = time.perf_counter()
            lat, cursors = [],[]
            for e in batch:
                now = time.perf_counter()
                state = c.send("POST",path+"/events",[e])
                lat.append((time.perf_counter()-now)*1000)
                cursors.append(state["cursor"])
            return start,time.perf_counter(),lat,cursors,batch
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(write,range(4)))
    elapsed = max(r[1] for r in results) - min(r[0] for r in results)
    lat = [round(t,4) for r in results for t in r[2]]
    expected = sorted((n,e) for r in results for n,e in zip(r[3],r[4]))
    require([n for n,_ in expected]==list(range(1,97)), "cursor divergence")
    for node in nodes:
        with closing(Client(node.port)) as c:
            check(c,path)
            state=c.send("GET",path)
            require(state["complete"] and state["observedTokens"]==144, state)
            require(list(c.stream(path)) == expected,"committed journal differs")
    emit("trial",cycle=cycle,targets=count,requests=len(lat),errors=0,elapsed=round(elapsed,6),
         eps=round(96/elapsed,2),rawMs=lat,**stats(lat))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true")
    args=parser.parse_args()
    os.chdir(ROOT)
    endpoint = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    endpoint = endpoint or docker("context","inspect","--format","{{.Endpoints.docker.Host}}")
    require(endpoint.startswith("unix://"),"local Docker required")
    password = secrets.token_hex(24)
    with ExitStack() as stack:
        cid = docker("run","--rm","-d","-e","POSTGRES_USER=agentdesk","-e","POSTGRES_PASSWORD",
                     "-p","127.0.0.1::5432","--tmpfs","/var/lib/postgresql/data","postgres:16-alpine",
                     env=dict(os.environ,POSTGRES_PASSWORD=password))
        stack.callback(docker,"stop","-t","5",cid)
        port = docker("port",cid,"5432/tcp").split(":")[-1]
        for _ in range(120):
            if not subprocess.call(["docker","exec",cid,"pg_isready","-h","127.0.0.1","-U","agentdesk"],
                                   stdout=subprocess.DEVNULL):
                break
            time.sleep(.25)
        else:
            raise TimeoutError("PostgreSQL startup")
        env = {k:os.environ[k] for k in ("PATH","JAVA_HOME","HOME","TMPDIR") if k in os.environ}
        env.update(AD_PASSWORD=password, AD_JDBC=f"jdbc:postgresql://127.0.0.1:{port}/agentdesk",
                   SPRING_CONFIG_LOCATION="classpath:/application.properties",
                   AD_INCREMENTAL="true",AD_WRITE_GUARD="true")
        nodes=[]
        for _ in range(2):
            node=Node(env)
            stack.callback(node.stop)
            node.start()
            nodes.append(node)
        def sql(query):
            return docker("exec",cid,"psql","-X","-v","ON_ERROR_STOP=1","-U","agentdesk","-Atc",query)
        emit("environment",postgres=sql("SHOW server_version"),jvms=2,storage="tmpfs",poolPerJVM=10)
        with closing(Client(nodes[0].port)) as a, closing(Client(nodes[1].port)) as b:
            integrity(a,b,sql)
        race(nodes)
        failover(nodes)
        if not args.quick:
            for cycle in range(7):
                for n in ((1,2) if cycle%2==0 else (2,1)):
                    trial(nodes,cycle,n)
        emit("complete",quick=args.quick)


if __name__ == "__main__":
    main()
