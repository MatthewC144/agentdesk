"""Independent oracle for restoring a stale but internally consistent local backup."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import outbox
import reconcile
import vault
from cluster_check import check, emit
from delivery_check import TREE, EXPECTED
from lab import ROOT, require

RUN = "restore"
PATH = "/runs/" + RUN


def export(db, seal, port, rows):
    outbox.enqueue(db, RUN, TREE, rows)
    delivery = outbox.drain(db, port)
    require(delivery["delivered"] == 1 and not delivery["dead"], delivery)
    return reconcile.seal(db, seal)


def drill(folder):
    db = folder / "receipts.db"
    dump = folder / "stale.backup"
    old = folder / "old.json"
    seal = folder / "target.json"
    with vault.blank() as source:
        with vault.service(source.env) as (client,port):
            export(db, old, port, EXPECTED[:6])
            require(list(client.stream(PATH)) == list(enumerate(EXPECTED[:6],1)), "initial prefix")
        archive_sha = vault.backup(source.cid, dump)
        with vault.service(source.env) as (client,port):
            target = export(db, seal, port, EXPECTED[6:])
            require(list(client.stream(PATH)) == list(enumerate(EXPECTED,1)), "full source")
            require(reconcile.compare(seal,target,port)["valid"], "initial receipt mismatch")
            state = client.send("GET",PATH)
            require(state["observedTokens"]==42 and state["hasUnknownUsage"], state)
    stale = vault.inspect(dump,archive_sha,seal,target)
    require(not stale["valid"] and stale["verifiedJournals"]==1 and stale["confirmedMissingCount"]==2,stale)
    require({e["eventId"] for e in stale["missing"]} == {e["eventId"] for e in EXPECTED[6:]}, stale)
    emit("stale", **stale)
    with vault.blank() as clone:
        try:
            clone.restore(dump, "0"*64)
        except AssertionError:
            require(clone.sql("SELECT to_regclass('public.ad_run')")=="","wrote before checking")
        else:
            raise AssertionError("accepted wrong backup")
        clone.restore(dump,archive_sha)
        with vault.service(clone.reader()) as (client,port):
            require(check(client,PATH)["committedCursor"]==6, "stale prefix not intact")
            for key in (target,None):
                status = reconcile.compare(old,key,port)
                require(not status["valid"] and status["confirmedMissingCount"] is None,status)
            require(clone.sql("SELECT has_table_privilege('ad_reader','ad_event','INSERT')")=="f","writable")
            emit("blocked", corruptBackup=True, missingPin=True, oldSeal=True, readonly=True)
        with vault.service(clone.env) as (client,port):
            for _ in range(2):
                after = client.send("POST", PATH+"/events", EXPECTED[6:][::-1])
                require(state==after,"recovery mismatch")
            require(reconcile.compare(seal,target,port)["valid"],"failed to reconcile")
            replay = [e for _,e in client.stream(PATH)]
            require(replay != EXPECTED and len(replay)==8, "order did not change")
            dedup = {e["eventId"]:e for e in EXPECTED[:7]+replay}
            require(dedup=={e["eventId"]:e for e in EXPECTED},"full resync lost events")
            require(sum(e["tokens"] for e in dedup.values())==42, "double counted")
            emit("resync", cursor=8, resetCursor=True, unknown=after["hasUnknownUsage"], tokens=42)
            outbox.enqueue(db, RUN, TREE, EXPECTED)
            pending = folder / "pending.json"
            pin = reconcile.seal(db,pending)
            status = reconcile.compare(pending,pin,port)
            require(not status["valid"] and status["unconfirmed"] and status["confirmedMissingCount"] is None,status)
        fresh = folder / "repaired.dump"
        sha = vault.backup(clone.cid, fresh)
    repaired = vault.inspect(fresh,sha,seal,target)
    require(repaired["valid"] and repaired["confirmedMissingCount"]==0,repaired)
    emit("repaired", **repaired)
    with vault.blank() as clone:
        with vault.service(clone.env) as (client,port):
            missing = reconcile.compare(seal,target,port)
            require(missing["missingRuns"] == [RUN] and missing["confirmedMissingCount"]==8, missing)
            client.send("PUT",PATH,TREE)
            altered = [dict(e,tokens=49) if e["kind"]=="USAGE" else e for e in EXPECTED]
            client.send("POST",PATH+"/events",altered)
            require(check(client,PATH)["committedCursor"] == 8, "wrong cursor")
            mismatch = reconcile.compare(seal,target,port)
            require(not mismatch["valid"] and len(mismatch["conflicts"])==1, mismatch)
            emit("counterexamples", missingRunEvents=8, sameCursorConflicts=len(mismatch["conflicts"]), pendingBlocked=True)
    with vault.blank() as legacy:
        legacy.sql((ROOT/"src/main/resources/db/migration/V1__journal.sql").read_text())
        with vault.service(dict(legacy.env,SPRING_FLYWAY_ENABLED="false")) as (client,port):
            client.send("PUT",PATH,TREE)
            client.send("POST",PATH+"/events",EXPECTED)
        original = folder / "legacy.dump"
        sha = vault.backup(legacy.cid,original)
        result = vault.inspect(original,sha,seal,target,True)
        require(result["valid"] and result["migratedClone"], result)
        require(legacy.sql("SELECT to_regclass('public.ad_audit')")=="","source changed")
        emit("migration",fromSchema="0.3", sourceUntouched=True, **result)
        legacy.sql("ALTER TABLE ad_run DROP COLUMN journal_digest")
        try:
            vault.migrate_clone(legacy)
        except AssertionError as failure:
            require(str(failure)=="Unrecognized legacy schema",failure)
        else:
            raise AssertionError("unsafe migration")
    emit("complete", legacyWithoutDigestRefused=True)


if __name__ == "__main__":
    os.chdir(ROOT)
    with TemporaryDirectory() as root:
        drill(Path(root))
