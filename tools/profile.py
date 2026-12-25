"""Untimed PostgreSQL work counters. Run alone on the localhost Compose stack."""
import json
import subprocess
import time
from lab import name, plan, attempt, require, call


def counters():
    # PostgreSQL backends may publish counters on their next trip through idle.
    for _ in range(12):
        call("GET", "/health")
    query = """SELECT
        (SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname='ad_run'),
        n_tup_ins, idx_tup_fetch + seq_tup_read FROM pg_stat_user_tables WHERE relname='ad_event'"""
    values = subprocess.check_output(["docker","compose","exec","-T","db","psql","-U","agentdesk",
                                      "-Atc",query],text=True).strip()
    return list(map(int,values.split("|")))


for count in (1,16):
    path = "/runs/" + name("probe")
    tasks = ["lead","b","c","d"]
    call("PUT",path,plan(*tasks))
    events = [e for t in tasks for n in range(1,9) for e in attempt(t,n,n)]
    time.sleep(2)
    before = counters()
    for i in range(0,96,count):
        result = call("POST",path+"/events",events[i:i+count])
    require(result["complete"] and result["cursor"] == 96, result)
    time.sleep(2)
    after = counters()
    updates, inserted, reads = [x-y for x,y in zip(after,before)]
    require(inserted == 96 and updates == 96//count, (before,after,"Counters unstable. Stop other clients and retry."))
    print(json.dumps(dict(batch=count,snapshotUpdates=updates,eventsInserted=inserted,
                          journalTupleReads=reads)),flush=True)
