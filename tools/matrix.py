"""Compare write targets, Prometheus scraping and integrity scans on isolated local databases."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from dataclasses import dataclass
import http.client
import json
import os
import secrets
from statistics import median
import subprocess
import threading
from time import perf_counter as clock, process_time, sleep

from cluster_check import Client, Node, check, docker, emit
from lab import ROOT, plan, require
from load import stats


def database(stack):
    secret = secrets.token_hex(24)
    cid = docker("run", "--rm", "-d", "-e", "POSTGRES_USER=agentdesk", "-e", "POSTGRES_PASSWORD",
                 "-p", "127.0.0.1::5432", "--tmpfs", "/var/lib/postgresql/data", "postgres:16-alpine",
                 env=dict(os.environ, POSTGRES_PASSWORD=secret))
    stack.callback(docker, "stop", "-t", "5", cid)
    port = docker("port", cid, "5432/tcp").split(":")[-1]
    for _ in range(120):
        if not subprocess.call(["docker", "exec", cid, "pg_isready", "-q", "-h", "127.0.0.1",
                                "-U", "agentdesk"]):
            break
        sleep(.25)
    else:
        raise TimeoutError("PostgreSQL startup")
    env = {k: os.environ[k] for k in ("PATH", "JAVA_HOME", "HOME", "TMPDIR") if k in os.environ}
    env.update(AD_PASSWORD=secret, AD_JDBC=f"jdbc:postgresql://127.0.0.1:{port}/agentdesk",
               SPRING_CONFIG_LOCATION="classpath:/application.properties",
               AD_WRITE_GUARD="true", AD_INCREMENTAL="true")
    return env


def start(stack, env, audit=False):
    node = Node(dict(env, AD_AUDIT=str(audit).lower(), AD_AUDIT_MS="100"))
    stack.callback(node.stop)
    node.start()
    return node.port


@dataclass(frozen=True)
class Case:
    group: str
    ports: tuple[int, ...]
    workers: int = 4
    scrape: bool = False
    audit: bool = False


def scan_count(case):
    with closing(Client(case.ports[0])) as client:
        state = client.send("GET", "/ops/audit")
    require(state["enabled"] == case.audit and (not case.audit or state["intervalMs"] == 100), state)
    require(state["invalid"] == state["errors"] == 0, state)
    return state["checked"]


def scrape_metrics(port, gate, finished):
    intervals = []
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)) as conn:
        gate.wait(timeout=20)
        while not finished.wait(.01 if not intervals else .1):
            begin = clock()
            conn.request("GET", "/actuator/prometheus")
            response = conn.getresponse()
            raw = response.read()
            end = clock()
            require(response.status == 200 and b"jvm_" in raw, ("scrape", response.status, len(raw)))
            intervals.append((begin, end, len(raw)))
    return intervals


def events(task, length):
    return [dict(eventId=f"{task}-{seq}", taskId=task, attempt=1, seq=seq,
                 kind="START" if seq == 1 else "SUCCEEDED" if seq == length else "USAGE",
                 tokens=int(1 < seq < length))
            for seq in range(1, length+1)]


def write(client, path, batch, gate):
    payloads = [json.dumps([event]).encode() for event in batch]
    samples = []
    gate.wait(timeout=20)
    start = clock()
    for body in payloads:
        begin = clock()
        try:
            client.http.request("POST", path+"/events", body, {"Content-Type": "application/json"})
            reply = client.http.getresponse()
            raw = reply.read()
            status = reply.status
            cursor = json.loads(raw)["cursor"] if status == 200 else None
        except (OSError, http.client.HTTPException) as error:
            client.close()
            status, cursor = type(error).__name__, None
        samples.append((str(status), cursor, round(1000*(clock() - begin), 4)))
    return start, clock(), samples


def verify(port, path, expected):
    ordered = sorted(expected, key=lambda row: row[0])
    with closing(Client(port)) as client:
        require([i for i, event in ordered] == list(range(1, len(ordered)+1)), "ack cursor mismatch")
        require(check(client, path)["eventCount"] == len(ordered), "wrong event count")
        state = client.send("GET", path)
        require(state["cursor"] == len(ordered) and
                state["observedTokens"] == sum(row["tokens"] for _, row in ordered), state)
        require(list(client.stream(path)) == ordered, "extra, missing or changed events")
        return state["complete"]


def trial(case, cycle):
    workers = case.workers
    tasks = [f"w{i:02d}" for i in range(workers)]
    batches = [events(task, 300//workers) for task in tasks]
    hot = workers == 4
    prefix = f"/runs/{case.group:0<8}_{cycle}_"
    paths = [prefix + ("00" if hot else f"{i:02d}") for i in range(workers)]
    gate = threading.Barrier(workers + int(case.scrape))
    finished = threading.Event()
    with ExitStack() as stack:
        clients = [stack.enter_context(closing(Client(case.ports[i % len(case.ports)])))
                   for i in range(workers)]
        pool = stack.enter_context(ThreadPoolExecutor(workers + int(case.scrape)))
        def prepare(i):
            if hot and i:
                clients[i].send("GET", paths[i])
            else:
                state = clients[i].send("PUT", paths[i], plan(*tasks) if hot else plan(tasks[i]))
                require(state["cursor"] == 0, "existing run")
        prepare(0)
        list(pool.map(prepare, range(1, workers)))
        before = scan_count(case)
        if case.scrape:
            scraper = pool.submit(scrape_metrics, case.ports[0], gate, finished)
        cpu = process_time()
        try:
            writes = [pool.submit(write, *row, gate) for row in zip(clients, paths, batches)]
            results = [job.result() for job in writes]
        finally:
            finished.set()
        cpu = process_time() - cpu
        after = scan_count(case)
        intervals = scraper.result() if case.scrape else []

    start = min(r[0] for r in results)
    stop = max(r[1] for r in results)
    elapsed = stop - start
    scrapes = [size for begin, end, size in intervals if start <= begin <= end <= stop]
    expected = {path: [] for path in paths}
    statuses, latencies, rejects = Counter(), [], []
    for path, batch, (_, _, samples) in zip(paths, batches, results, strict=True):
        for event, (status, cursor, ms) in zip(batch, samples, strict=True):
            statuses[status] += 1
            if status == "200":
                expected[path].append((cursor, event))
                latencies.append(ms)
            else:
                rejects.append([path, event["eventId"], status, ms])
    accepted = len(latencies)
    report = dict(group=case.group, cycle=cycle, targets=len(case.ports), runs=len(expected),
                  workers=workers, requests=sum(statuses.values()), accepted=accepted,
                  statuses=statuses, errors=len(rejects), rejects=rejects, elapsed=round(elapsed, 6),
                  eps=round(accepted / elapsed, 2), rawMs=latencies, scrapes=len(scrapes),
                  scrapeBytes=sum(scrapes), checks=after-before, clientCpuSeconds=round(cpu, 5),
                  **(stats(latencies) if accepted else {}))
    emit("trial", **report)
    with ThreadPoolExecutor(8) as readers:
        complete = list(readers.map(lambda path: verify(case.ports[-1], path, expected[path]), expected))
    require(accepted == 300 and all(complete), "incomplete workload")
    require(not case.scrape or scrapes, "no successful scrape inside the write interval")
    require((after > before) == case.audit, "audit activity mismatch")
    emit("verified", group=case.group, cycle=cycle, runs=len(expected), events=accepted)
    return report


def measure(cases):
    measured = defaultdict(list)
    for cycle in range(6):
        for case in cases if cycle % 2 == 0 else reversed(cases):
            result = trial(case, cycle)
            if cycle:
                measured[case.group].append(result)
    for group, results in measured.items():
        fields = {}
        for key in ("eps", "p50ms", "p95ms", "p99ms"):
            values = [r[key] for r in results]
            fields[key] = dict(median=median(values), low=min(values), high=max(values))
        emit("summary", group=group, cycles=len(results), requests=sum(r["requests"] for r in results),
             checks=sum(r["checks"] for r in results), scrapes=sum(r["scrapes"] for r in results),
             errors=sum(r["errors"] for r in results), **fields)


def main():
    os.chdir(ROOT)
    start_time = clock()
    endpoint = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    endpoint = endpoint or docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    require(endpoint.startswith("unix://"), "use local Docker")
    emit("environment", cpus=os.cpu_count(), load=os.getloadavg(), storage="tmpfs", poolPerJVM=10,
         image=docker("image", "inspect", "postgres:16-alpine", "--format", "{{.Id}}"))
    with ExitStack() as stack:
        db = database(stack)
        a, b = start(stack, db), start(stack, db)
        measure([Case("hot1", (a,)), Case("hot2", (a,b)), Case("wide1", (a,), 100),
                 Case("wide2", (a,b), 100), Case("scrape", (a,), scrape=True)])
    with ExitStack() as stack:
        control = start(stack, database(stack))
        enabled = start(stack, database(stack), audit=True)
        measure([Case("auditOff", (control,)), Case("auditOn", (enabled,), audit=True)])
    emit("complete", load=os.getloadavg(), seconds=round(clock()-start_time, 2))


if __name__ == "__main__":
    main()
