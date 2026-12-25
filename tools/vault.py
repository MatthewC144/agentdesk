"""Export a trusted local database or validate its backup on a disposable read-only clone."""
import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time

from cluster_check import Node, Client, check
from lab import ROOT, require
from recovery import docker
import reconcile


def local_engine():
    endpoint = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    endpoint = endpoint or docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    require(endpoint.startswith("unix://"), "Local Docker required")


def checksum(file):
    h = hashlib.sha256()
    while piece := file.read(1024*1024):
        h.update(piece)
    file.seek(0)
    return h.hexdigest()


def backup(container, output):
    local_engine()
    require(re.fullmatch("[a-f0-9]{12,64}",container), "Use the PostgreSQL container ID")
    with os.fdopen(os.open(output, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600), "w+b") as file:
        subprocess.run(["docker","exec",container,"pg_dump","-U","agentdesk","-Fc",
                        "--no-owner","--no-acl","agentdesk"], stdout=file, check=True)
        file.flush()
        os.fsync(file.fileno())
        file.seek(0)
        return checksum(file)


class Clone:
    def __init__(self, cid, port, password):
        self.cid = cid
        self.env = {k:os.environ[k] for k in ("PATH","JAVA_HOME","HOME","TMPDIR") if k in os.environ}
        self.env.update(AD_PASSWORD=password, AD_JDBC=f"jdbc:postgresql://127.0.0.1:{port}/agentdesk",
                        SPRING_CONFIG_LOCATION="classpath:/application.properties")

    def sql(self, query):
        return docker("exec", self.cid, "psql", "-X", "-U", "agentdesk", "-v", "ON_ERROR_STOP=1",
                      "-Atc", query)

    def restore(self, path, sha256):
        with path.open("rb") as file:
            require(checksum(file)==sha256, "Untrusted backup checksum")
            subprocess.run(["docker","exec","-i",self.cid,"pg_restore","-U","agentdesk",
                            "--single-transaction","--no-owner","--no-acl","-d","agentdesk"],
                           stdin=file, check=True)

    def reader(self):
        secret = secrets.token_hex(24)
        # Read-only verification must not migrate or repair the restored copy.
        query = f"""CREATE ROLE ad_reader LOGIN PASSWORD '{secret}';
                    GRANT USAGE ON SCHEMA public TO ad_reader;
                    GRANT SELECT ON ALL TABLES IN SCHEMA public TO ad_reader;
                    ALTER ROLE ad_reader SET default_transaction_read_only = on;"""
        subprocess.run(["docker","exec","-i",self.cid,"psql","-X","-U","agentdesk","-v","ON_ERROR_STOP=1"],
                       input=query.encode(), check=True, stdout=subprocess.DEVNULL)
        return dict(self.env, SPRING_DATASOURCE_USERNAME="ad_reader",AD_PASSWORD=secret,
                    SPRING_FLYWAY_ENABLED="false", SPRING_DATASOURCE_HIKARI_READ_ONLY="true")


@contextmanager
def blank():
    local_engine()
    password = secrets.token_hex(24)
    cid = docker("run","--rm","-d","-e","POSTGRES_USER=agentdesk","-e","POSTGRES_PASSWORD",
                 "-p","127.0.0.1::5432","--tmpfs","/var/lib/postgresql/data","postgres:16-alpine",
                 env=dict(os.environ,POSTGRES_PASSWORD=password))
    try:
        port = docker("port",cid,"5432/tcp").split(":")[-1]
        for _ in range(120):
            if not subprocess.call(["docker","exec",cid,"pg_isready","-q","-h","127.0.0.1","-U","agentdesk"]):
                yield Clone(cid,port,password)
                return
            time.sleep(.25)
        raise TimeoutError("PostgreSQL startup")
    finally:
        docker("stop","-t","5",cid)


@contextmanager
def service(env):
    node = Node(env)
    try:
        node.start()
        with closing(Client(node.port)) as client:
            yield client,node.port
    finally:
        node.stop()


def schema(cid):
    ddl = docker("exec",cid,"pg_dump","-U","agentdesk","--schema-only","--no-owner","--no-acl","agentdesk")
    return [line for line in ddl.splitlines() if not line.startswith(("\\restrict ", "\\unrestrict "))]


def check_all(clone, client):
    runs = clone.sql("SELECT run_id FROM ad_run ORDER BY run_id").splitlines()
    for run in runs:
        require(re.fullmatch("[a-zA-Z0-9_-]{1,64}",run), "invalid run")
        check(client, "/runs/"+run)
    return len(runs)


def migrate_clone(clone):
    # Only disposable copies matching the exact 0.3 schema qualify for baselining.
    with blank() as reference:
        reference.sql((ROOT/"src/main/resources/db/migration/V1__journal.sql").read_text())
        require(schema(reference.cid) == schema(clone.cid), "Unrecognized legacy schema")
    with service(dict(clone.env,SPRING_FLYWAY_ENABLED="false")) as (client,_):
        before = check_all(clone, client)
    with service(dict(clone.env,SPRING_FLYWAY_BASELINE_ON_MIGRATE="true",
                      SPRING_FLYWAY_BASELINE_VERSION="1")) as (client,_):
        require(check_all(clone,client)==before, "migration lost runs")
        require(int(clone.sql("SELECT count(*) FROM ad_audit"))==before, "missing audit rows")
        require(clone.sql("SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank DESC LIMIT 1")=="2",
                "Migration incomplete")


def inspect(path, backup_sha, seal, target, legacy=False):
    started = time.monotonic()
    with blank() as clone:
        clone.restore(path, backup_sha)
        restored = time.monotonic()
        if legacy:
            migrate_clone(clone)
        with service(clone.reader()) as (client, port):
            runs = check_all(clone,client)
            result = reconcile.compare(seal,target,port)
            result.update(verifiedJournals=runs, coverage="sealed SDK runs only", migratedClone=legacy,
                          deploymentReadiness="not evaluated",
                          restoreMs=round((restored-started)*1000,2),
                          throughCheckMs=round((time.monotonic()-started)*1000,2))
            return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_subparsers(dest="action", required=True)
    export = action.add_parser("backup")
    export.add_argument("--output", type=Path, required=True)
    test = action.add_parser("inspect")
    test.add_argument("--backup", type=Path, required=True)
    test.add_argument("--backup-sha256", required=True)
    test.add_argument("--seal", type=Path, required=True)
    test.add_argument("--sha256", required=True)
    test.add_argument("--from-v03",action="store_true")
    args = parser.parse_args()
    os.chdir(ROOT)
    try:
        if args.action == "backup":
            env = dict(os.environ, AD_PASSWORD="read-only-discovery")
            cid = docker("compose","ps","-q","db",env=env)
            print(backup(cid,args.output))
            return
        result = inspect(args.backup,args.backup_sha256,args.seal,args.sha256,args.from_v03)
    except (AssertionError, ValueError, OSError, RuntimeError, subprocess.CalledProcessError,
            ConnectionError) as exc:
        result = dict(valid=False, reason="unverified", confirmedMissingCount=None, error=type(exc).__name__)
    print(json.dumps(result,indent=2))
    if not result["valid"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
