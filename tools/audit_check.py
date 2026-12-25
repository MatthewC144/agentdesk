"""Run two local audit workers against an isolated PostgreSQL container."""
from contextlib import ExitStack, closing
import os
import secrets
import subprocess
import time

from cluster_check import Client, Node, check, emit
from lab import ROOT, attempt, plan, require
from recovery import docker


def until(probe, label, seconds=12):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(.06)
    raise TimeoutError(label)


def exercise(nodes, sql):
    disabled, peer = nodes
    disabled.start()
    with closing(Client(disabled.port)) as client:
        for run in ("dirty", "healthy"):
            path = "/runs/" + run
            client.send("PUT", path, plan("lead"))
            client.send("POST", path + "/events", attempt("lead", 1, 42))
            check(client, path)
        require(sql("UPDATE ad_event SET tokens=49 WHERE run_id='dirty' AND cursor=2") == "UPDATE 1",
                "failed to inject corruption")
        require(client.send("GET", "/runs/dirty")["observedTokens"] == 42, "expected intact projection")
        require(not client.send("GET", "/runs/dirty/verify")["valid"], "missing corruption")
        time.sleep(.35)
        status = client.send("GET", "/ops/audit")
        require(not status["enabled"] and not status["latest"] and status["checked"] == 0, status)
        emit("disabled", status=status)
    disabled.stop()
    ledger = """SELECT row_to_json(r) FROM ad_run r ORDER BY run_id"""
    events = """SELECT row_to_json(e) FROM ad_event e ORDER BY run_id,cursor"""
    before = sql(ledger), sql(events)
    sql("""
        UPDATE ad_audit SET due_at='infinity';
        CREATE SEQUENCE first_scan;
        CREATE FUNCTION delay_scan() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.run_id='dirty' AND nextval('first_scan')=1 THEN
                PERFORM pg_sleep(3);
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER delay_scan BEFORE UPDATE OF status ON ad_audit
          FOR EACH ROW EXECUTE FUNCTION delay_scan();
    """)
    for node in nodes:
        node.env["AD_AUDIT"] = "true"
        node.start()
    sql("""UPDATE ad_audit SET due_at=clock_timestamp() -
           CASE WHEN run_id='dirty' THEN interval '2 hours' ELSE interval '1 hour' END""")
    owner = until(lambda: sql("""
        SELECT application_name FROM pg_stat_activity
        WHERE wait_event='PgSleep' AND application_name IN ('audit0','audit1')
          AND EXISTS (SELECT 1 FROM ad_audit WHERE run_id='healthy' AND status='VALID')
    """), "peer did not verify the healthy run during the stalled scan", seconds=3)
    require(owner in ("audit0", "audit1"), owner)
    index = int(owner[-1])
    nodes[index].stop(crash=True)
    survivor = nodes[1-index]
    with closing(Client(survivor.port)) as client:
        def detected():
            state = client.send("GET", "/ops/audit")
            statuses = {r["runId"]: (r["status"], r["cursor"]) for r in state["latest"]}
            if (state["enabled"] and state["invalid"] > 0 and
                    statuses == {"dirty": ("INVALID", 3), "healthy": ("VALID", 3)}):
                return state
        status = until(detected, "survivor did not detect middle edit")
        require(sql("SELECT last_value FROM first_scan").isdigit(), "delay missing")
        require(sql("SELECT generation FROM ad_audit WHERE run_id='healthy'") != "0", status)
        check(client, "/runs/healthy")
        require(not client.send("GET", "/runs/dirty/verify")["journalValid"], "unwanted repair")
        emit("takeover", stalledWorker=owner, status=status)
    survivor.stop()
    nodes[index].start()
    with closing(Client(nodes[index].port)) as client:
        def resumed():
            status = client.send("GET", "/ops/audit")
            if status["invalid"] > 0 and status["checked"] > status["invalid"]:
                return status
        status = until(resumed, "restarted worker did not resume both checks")
        require((sql(ledger), sql(events)) == before, "auditor modified ledger")
        emit("resumed", status=status, ledgerUnchanged=True)


def main():
    os.chdir(ROOT)
    endpoint = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    endpoint = endpoint or docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    require(endpoint.startswith("unix://"), "local Docker required")
    password = secrets.token_hex(24)
    with ExitStack() as stack:
        cid = docker("run", "--rm", "-d", "-e", "POSTGRES_USER=agentdesk", "-e", "POSTGRES_PASSWORD",
                     "-p", "127.0.0.1::5432", "--tmpfs", "/var/lib/postgresql/data", "postgres:16-alpine",
                     env=dict(os.environ, POSTGRES_PASSWORD=password))
        stack.callback(docker, "stop", "-t", "5", cid)
        port = docker("port", cid, "5432/tcp").split(":")[-1]
        until(lambda: subprocess.call(["docker", "exec", cid, "pg_isready", "-h", "127.0.0.1",
                                        "-U", "agentdesk"], stdout=subprocess.DEVNULL) == 0,
              "PostgreSQL not ready", seconds=30)
        env = {k: os.environ[k] for k in ("PATH", "JAVA_HOME", "HOME", "TMPDIR") if k in os.environ}
        env.update(AD_PASSWORD=password, SPRING_CONFIG_LOCATION="classpath:/application.properties",
                   AD_AUDIT_MS="100")
        nodes = []
        for i in range(2):
            jdbc = f"jdbc:postgresql://127.0.0.1:{port}/agentdesk?ApplicationName=audit{i}"
            node = Node(dict(env, AD_JDBC=jdbc))
            stack.callback(node.stop)
            nodes.append(node)

        def sql(query):
            return docker("exec", cid, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "agentdesk",
                          "-Atc", query)
        exercise(nodes, sql)
        emit("complete", passed=True)


if __name__ == "__main__":
    main()
