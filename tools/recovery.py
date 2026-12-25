"""Isolated crash drill. Only the disposable container and child JVM are touched."""
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time

import lab
import faults


def docker(*args, **kw):
    return subprocess.check_output(["docker", *args], text=True, **kw).strip()


def drill():
    mode = os.environ.get("AD_INCREMENTAL", "false").lower()
    lab.require(mode in ("true", "false"), "AD_INCREMENTAL must be true or false")
    guard = os.environ.get("AD_WRITE_GUARD","true").lower()
    lab.require(guard in ("true", "false"), "Invalid AD_WRITE_GUARD")
    endpoint = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    endpoint = endpoint or docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    lab.require(endpoint.startswith("unix://"), "use a local Unix-socket Docker context")
    print(f"Recovery drills AD_INCREMENTAL={mode}", flush=True)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        lab.PORT = s.getsockname()[1]
    password = secrets.token_hex(24)
    cid = docker("run", "--rm", "-d", "-e", "POSTGRES_USER=agentdesk",
                 "-e", "POSTGRES_PASSWORD", "-p", "127.0.0.1::5432",
                 "--tmpfs", "/var/lib/postgresql/data", "postgres:16-alpine",
                 env=dict(os.environ, POSTGRES_PASSWORD=password))
    proc = None
    try:
        port = docker("port", cid, "5432/tcp").split(":")[-1]
        env = {k: os.environ[k] for k in ("PATH", "JAVA_HOME", "HOME", "TMPDIR") if k in os.environ}
        env.update(AD_PORT=str(lab.PORT), AD_INCREMENTAL=mode, AD_WRITE_GUARD=guard,
                   SPRING_CONFIG_LOCATION="classpath:/application.properties",
                   AD_JDBC=f"jdbc:postgresql://127.0.0.1:{port}/agentdesk",
                   AD_PASSWORD=password)
        def start():
            nonlocal proc
            proc = subprocess.Popen(["java", "-jar", "target/agentdesk-0.5.1.jar"],
                                    stdout=subprocess.DEVNULL, env=env)
            for _ in range(120):
                lab.require(proc.poll() is None, "JVM exited")
                try:
                    if lab.call("GET", "/health")["database"] == 1:
                        return
                except (OSError, lab.http.client.HTTPException):
                    lab.LOCAL.conn.close()
                time.sleep(.2)
            raise TimeoutError("JVM not ready")

        for _ in range(90):
            if not subprocess.call(["docker","exec",cid,"pg_isready","-h","127.0.0.1","-U","agentdesk"],
                                   stdout=subprocess.DEVNULL):
                break
            time.sleep(.25)
        else:
            raise TimeoutError("disposable PostgreSQL not ready")
        start()
        def sql(q):
            return docker("exec", cid, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "agentdesk", "-Atc", q)

        p = "/runs/crash"
        lab.call("PUT", p, lab.plan("coordinator","worker"))
        events = lab.attempt("coordinator", 1, 100) + lab.attempt("worker", 1, 13)
        before = lab.call("POST", p+"/events", events)
        checkpoint = sql("SELECT (checkpoint IS NOT NULL)::text FROM ad_run WHERE run_id='crash'")
        lab.require(checkpoint == mode, ("unexpected checkpoint mode", mode, checkpoint))
        client = lab.frames(p, 0, 15)
        lab.require([next(client) for _ in range(2)] == list(enumerate(events[:2],1)), "prefix")
        killed = time.monotonic()
        proc.kill()
        proc.wait(timeout=10)
        client.close()
        lab.LOCAL.conn.close()
        start()
        lab.require(lab.call("GET", p) == before, "restart snapshot")
        restart_ms = faults.elapsed(killed)
        lab.require(lab.call("POST", p+"/events", events) == before, "retry after restart")
        lab.require(list(lab.frames(p, 2)) == list(enumerate(events[2:], 3)), "resume after crash")
        faults.verify(sql, p, events, before)
        print(f"PASS  JVM SIGKILL after commit. Restarted at cursor 6, SSE resumed 3..6, "
              f"0 duplicates. restartToGetMs={restart_ms}")
        repair = time.monotonic()
        lab.require(sql("UPDATE ad_run SET snapshot = '{}', checkpoint = '{}' WHERE run_id='crash'") == "UPDATE 1", "inject")
        lab.require(lab.call("POST", p+"/replay") == before == lab.call("GET", p), "materialized repair")
        repair_ms = faults.elapsed(repair)
        faults.verify(sql, p, events, before)
        print(f"PASS  erased disposable snapshot. Replay restored 6 events and 113 tokens, "
              f"0 duplicates. injectToGetMs={repair_ms}")
        faults.rollback(sql)
        faults.lost_reply(sql)
        faults.contention(sql, cid, guard == "true")
    finally:
        try:
            if proc and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        finally:
            docker("stop", "-t", "5", cid)


if __name__ == "__main__":
    os.chdir(Path(__file__).resolve().parents[1])
    drill()
