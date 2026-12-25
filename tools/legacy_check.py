"""Verify a trusted, separately supplied 0.3.0 JAR against a fresh isolated database."""
import argparse
from contextlib import closing
import os
from pathlib import Path
import subprocess
import tempfile
import time

from cluster_check import Client, Node, emit
from delivery_check import TREE, EXPECTED
from lab import ROOT, require
import outbox
import reconcile
import vault


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("jar", type=Path)
    jar = cli.parse_args().jar.resolve(strict=True)
    os.chdir(ROOT)
    with vault.blank() as db, tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        old = Node(db.env)
        old.process = subprocess.Popen(["java","-jar",str(jar)],env=dict(db.env,AD_PORT=str(old.port)),
                                       stdout=subprocess.DEVNULL)
        try:
            for _ in range(120):
                require(old.process.poll() is None, "0.3 startup failed")
                try:
                    with closing(Client(old.port)) as client:
                        if client.send("GET","/health")["database"] == 1:
                            break
                except OSError:
                    time.sleep(.2)
            else:
                raise TimeoutError("0.3 unavailable")
            outbox.enqueue(root/"witness.db","from_v03",TREE,EXPECTED)
            require(outbox.drain(root/"witness.db",old.port)["delivered"]==1, "no delivery")
            pin = reconcile.seal(root/"witness.db",root/"target.json")
        finally:
            old.stop()
        sha = vault.backup(db.cid, root/"v03.dump")
        report = vault.inspect(root/"v03.dump",sha,root/"target.json",pin,True)
        require(report["valid"] and report["eventCount"]==8,report)
        require(db.sql("SELECT to_regclass('public.ad_audit')")=="","original schema changed")
        require(db.sql("SELECT count(*) FROM ad_event")=="8","source changed")
        with jar.open("rb") as file:
            emit("legacy-jar",sha256=vault.checksum(file),**report)


if __name__ == "__main__":
    main()
